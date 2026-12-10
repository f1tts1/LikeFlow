#!/usr/bin/env python3
"""Verify the deployed S3 Jar against a dedicated Compose project and fresh schema."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time
import uuid

from reconcile_s3 import redis_pairs, verify_sets

ROOT = Path(__file__).resolve().parents[1]
LARGE = 9007199254740993


def until(check, seconds=25):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(.05)
    raise AssertionError(f"Timed out waiting for {check.__name__}")


class Deployment:
    def __init__(self, args):
        self.args = args
        self.epoch = str(uuid.uuid4())
        self.schema = "likeflow_test_" + self.epoch.replace("-", "")
        self.prefix = "likeflow:s3:" + self.epoch + ":"
        self.env = dict(os.environ, LIKEFLOW_S3_EPOCH=self.epoch,
                        LIKEFLOW_DB_URL=f"jdbc:mysql://127.0.0.1:{os.environ['LIKEFLOW_MYSQL_PORT']}/{self.schema}",
                        LIKEFLOW_DB_USER=self.schema[:30], LIKEFLOW_DB_PASSWORD=uuid.uuid4().hex,
                        LIKEFLOW_SESSION_NAMESPACE=f"likeflow:test-session:{self.schema}",
                        LIKEFLOW_PORT=str(args.port),
                        LIKEFLOW_S3_SLICE_MILLIS=str(args.slice_millis))
        self.env["SPRING_DATASOURCE_HIKARI_CONNECTION_TIMEOUT"] = "2500"
        self.process = None

    def compose(self, *command, **options):
        return subprocess.run(["docker", "compose", "-p", self.args.project, *command],
                              cwd=ROOT, text=True, check=True, **options)

    def sql(self, query, schema=True):
        command = ["exec", "-T", "mysql", "sh", "-c",
                   'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -NB "$@"', "mysql"]
        if schema:
            command.append(self.schema)
        return self.compose(*command, input=query, capture_output=True).stdout.strip()

    @property
    def mysql_lock_command(self):
        return ["docker", "compose", "-p", self.args.project, "exec", "-T", "mysql", "sh", "-c",
                'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -NB --unbuffered "$@"',
                "mysql", self.schema]

    def redis(self, *command):
        response = subprocess.check_output(
            ["redis-cli", "-h", "127.0.0.1", "-p", self.env["LIKEFLOW_REDIS_PORT"], "--json", *command],
            text=True, timeout=10)
        return json.loads(response)

    def provision(self, ddl_path=ROOT / "sql/create_table.sql"):
        user, secret = self.env["LIKEFLOW_DB_USER"], self.env["LIKEFLOW_DB_PASSWORD"]
        self.sql(f"CREATE DATABASE {self.schema}; CREATE USER '{user}'@'%' IDENTIFIED BY '{secret}';",
                 schema=False)
        ddl = ddl_path.read_text()
        self.sql(ddl)
        self.sql(ddl)
        self.sql(f"GRANT SELECT ON {self.schema}.* TO '{user}'@'%';"
                 f"GRANT UPDATE ON {self.schema}.blog TO '{user}'@'%';"
                 f"GRANT INSERT, DELETE ON {self.schema}.thumb TO '{user}'@'%';")
        if "thumb_flush_slice" in ddl:
            self.sql(f"GRANT INSERT, UPDATE ON {self.schema}.thumb_flush_slice TO '{user}'@'%';")

    def app(self, jar=None, *, writes=False, init=False):
        assert self.process is None
        env = dict(self.env, LIKEFLOW_S3_WRITES=str(writes).lower())
        java = str(Path(env["JAVA_HOME"]) / "bin/java") if "JAVA_HOME" in env else "java"
        command = [java, "-jar", str(jar or self.args.jar)]
        logfile = self.args.logs / ("init.log" if init else "app.log")
        if init:
            command += ["--spring.main.web-application-type=none", "--likeflow.s3.action=initialize"]
        with logfile.open("a") as log:
            if init:
                subprocess.run(command, env=env, check=True, stdout=log, stderr=subprocess.STDOUT, timeout=40)
                return
            self.process = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)

        def ready():
            if self.process.poll() is not None:
                raise AssertionError(f"Jar exited with {self.process.returncode}. See {logfile}")
            try:
                self.http("/blog/list")
                return True
            except (OSError, AssertionError):
                return False

        until(ready)
        if jar is None:
            # The servlet binds before ApplicationRunner drains the previous process's work.
            cookie = getattr(self, "ready_cookie", None)
            if cookie:
                until(lambda: self.http("/blog/get?blogId=201", cookie, allowed=(200, 503))[0] == 200)

    def stop(self, crash=False):
        if self.process is not None:
            if self.process.poll() is None:
                if crash:
                    self.process.kill()
                else:
                    self.process.terminate()
            self.process.wait(timeout=35)
            self.process = None

    def http(self, path, cookie=None, blog=None, allowed=(200,), timeout=5):
        headers = {"Cookie": cookie} if cookie else {}
        if blog is not None:
            headers["Content-Type"] = "application/json"
        body = json.dumps({"blogId": str(blog)}) if blog is not None else None
        with closing(HTTPConnection("127.0.0.1", self.args.port, timeout=timeout)) as conn:
            conn.request("GET" if blog is None else "POST", "/api" + path, body, headers)
            reply = conn.getresponse()
            response = json.loads(reply.read())
            assert reply.status in allowed, (path, reply.status, response)
            return reply.status, response, reply.getheader("Set-Cookie")

    def login(self, user):
        _, result, header = self.http(f"/user/login?userId={user}")
        assert result["data"]["id"] == str(user)
        return header.split(";", 1)[0]

    def change(self, cookie, blog, like, expected=200, timeout=5):
        status, result, _ = self.http("/thumb/do" if like else "/thumb/undo", cookie, blog,
                                      allowed=(200, 409, 503, 404), timeout=timeout)
        if expected is not None:
            assert status == expected, result
            if expected == 200:
                assert result["data"] is True
        return status, result["code"]

    def state(self, cookie, blog, liked):
        detail = self.http(f"/blog/get?blogId={blog}", cookie)[1]["data"]
        listing = self.http("/blog/list", cookie)[1]["data"]
        assert detail["id"] == str(blog)
        assert detail["hasThumb"] is liked
        assert next(row for row in listing if row["id"] == str(blog))["hasThumb"] is liked
        return detail["thumbCount"]

    def drained(self):
        return self.redis("LLEN", self.prefix + "sealed") == 0 and not self.redis(
            "HEXISTS", self.prefix + "meta", "first")

    def reconcile(self, expected):
        return verify_sets(self.sql, redis_pairs(self.redis, self.prefix), expected)


def crash_at_commit_boundaries(deploy, cookie, expected, writer_jar=None):
    inserts = f"SELECT COALESCE(SUM(inserted), 0) FROM thumb_flush_slice WHERE epoch='{deploy.epoch}'"
    committed_before = int(deploy.sql(inserts))
    deploy.stop()
    deploy.app(writer_jar, writes=True)
    until(lambda: deploy.http("/blog/get?blogId=201", cookie, allowed=(200, 503))[0] == 200)
    with subprocess.Popen(deploy.mysql_lock_command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True) as lock:
        lock.stdin.write("START TRANSACTION; SELECT id FROM blog WHERE id=201 FOR UPDATE;\n"
                         "SELECT CONNECTION_ID(); SELECT SLEEP(60);\n")
        lock.stdin.flush()
        assert lock.stdout.readline().strip() == "201"
        connection = int(lock.stdout.readline())
        try:
            deploy.change(cookie, 201, True)

            def waiting_to_update():
                return bool(deploy.sql("SELECT waiting_pid FROM sys.innodb_lock_waits "
                                       f"WHERE locked_table_schema='{deploy.schema}' AND locked_table_name='blog' "
                                       "AND REGEXP_LIKE(waiting_query, '^UPDATE[[:space:]]+blog"
                                       "[[:space:]]+SET[[:space:]]+thumbCount', 'i')", schema=False))

            until(waiting_to_update)
            assert deploy.sql("SELECT COUNT(*) FROM thumb WHERE blogId=201") == "0"
            deploy.stop(crash=True)
        finally:
            deploy.sql(f"KILL CONNECTION {connection}", schema=False)

    assert deploy.redis("ACL", "SETUSER", "default", "-hset") == "OK"
    try:
        # Starting in maintenance replays the immutable head immediately.
        deploy.ready_cookie = None
        deploy.app(writer_jar, writes=False)

        def committed_without_cleanup():
            return deploy.sql("SELECT COUNT(*) FROM thumb WHERE blogId=201") == "1" and (
                deploy.redis("LLEN", deploy.prefix + "sealed") == 1)

        until(committed_without_cleanup)
        head = deploy.redis("LINDEX", deploy.prefix + "sealed", "0")
        seq = int(head.split(":", 1)[0])
        marker_sql = (f"SELECT inserted, deleted, blogs_updated, committed_at FROM thumb_flush_slice "
                      f"WHERE epoch='{deploy.epoch}' AND seq={seq}")
        marker = deploy.sql(marker_sql)
        assert marker.split("\t")[:3] == ["1", "0", "1"]
        assert int(deploy.redis("HGET", deploy.prefix + "meta", "cleaned")) == seq - 1
        assert deploy.redis("HGETALL", deploy.prefix + f"delta:{seq}") == {"102:201": "1"}
        deploy.stop(crash=True)
    finally:
        assert deploy.redis("ACL", "SETUSER", "default", "+hset") == "OK"
    deploy.ready_cookie = cookie
    deploy.app(writes=False)
    until(deploy.drained)
    deploy.reconcile(expected | {(102, 201)})
    assert deploy.state(cookie, 201, True) == 1
    assert deploy.sql(marker_sql) == marker
    assert int(deploy.redis("HGET", deploy.prefix + "meta", "cleaned")) == seq
    assert deploy.redis("EXISTS", deploy.prefix + f"delta:{seq}") == 0
    assert int(deploy.sql(inserts)) == committed_before + 1
    print("Precommit rollback and postcommit crash before cleanup replayed without a duplicate", flush=True)


def verify(deploy):
    def say(message):
        print(message, flush=True)

    deploy.provision()
    deploy.sql((ROOT / "sql/seed.sql").read_text())
    if deploy.args.baseline:
        deploy.app(deploy.args.baseline)
        first = deploy.login(101)
        second = deploy.login(102)
        deploy.change(first, LARGE, True)
        assert deploy.state(second, LARGE, False) == 1
        deploy.stop()
    else:
        deploy.sql(f"INSERT INTO thumb(userId,blogId) VALUES(101,{LARGE});"
                   f"UPDATE blog SET thumbCount=1 WHERE id={LARGE};")

    deploy.app(init=True)
    deploy.reconcile({(101, LARGE)})
    try:
        deploy.reconcile({(102, LARGE)})
    except ValueError:
        pass
    else:
        raise AssertionError("Reconciliation accepted a different member with the same count")
    deploy.app(writes=True)
    if not deploy.args.baseline:
        first, second = deploy.login(101), deploy.login(102)
    until(lambda: deploy.http(f"/blog/get?blogId={LARGE}", first, allowed=(200, 503))[0] == 200)
    assert deploy.state(first, LARGE, True) == 1
    assert deploy.state(second, LARGE, False) == 1
    assert deploy.state(None, LARGE, None) == 1
    assert deploy.change(first, 12345, True, 404) == (404, 40400)
    if deploy.args.smoke:
        subprocess.run(["python3", str(ROOT / "scripts/smoke.py"), "--port", str(deploy.args.port)],
                       check=True, timeout=65)
    say("Migration preserved stored relationship, large ID, counts and two independent sessions")

    deploy.ready_cookie = first
    for like in (True, False):
        with ThreadPoolExecutor(max_workers=12) as pool:
            responses = list(pool.map(lambda _: deploy.change(second, 201, like, None), range(12)))
        assert responses.count((200, 0)) == 1 and responses.count((409, 40900)) == 11, responses
        assert deploy.state(second, 201, like) == 0
    deploy.change(second, LARGE, True)
    deploy.stop(crash=True)
    deploy.app(writes=False)
    until(deploy.drained)
    deploy.reconcile({(101, LARGE), (102, LARGE)})
    if deploy.args.smoke:
        expected_file = deploy.args.logs / "expected.tsv"
        expected_file.write_text(f"101\t{LARGE}\n102\t{LARGE}\n")
        result = subprocess.check_output(
            ["python3", str(ROOT / "scripts/reconcile_s3.py"), "--db", deploy.schema, "--epoch", deploy.epoch,
             "--mysql-user", deploy.env["LIKEFLOW_DB_USER"], "--mysql-port", deploy.env["LIKEFLOW_MYSQL_PORT"],
             "--redis-port", deploy.env["LIKEFLOW_REDIS_PORT"], "--expected", str(expected_file)],
            env=dict(os.environ, MYSQL_PWD=deploy.env["LIKEFLOW_DB_PASSWORD"]), text=True, timeout=20)
        assert json.loads(result)["relationships"] == 2, result
    deploy.change(second, 201, True, 503)
    assert deploy.state(first, LARGE, True) == deploy.state(second, LARGE, True) == 2
    say("Concurrent duplicate transitions, active-slice recovery and maintenance gate passed")

    crash_at_commit_boundaries(deploy, second, {(101, LARGE), (102, LARGE)})

    if deploy.args.previous_v3:
        deploy.stop()
        deploy.app(writes=True)
        deploy.change(second, 201, False)
        until(deploy.drained)
        crash_at_commit_boundaries(deploy, second, {(101, LARGE), (102, LARGE)}, deploy.args.previous_v3)
        print(f"Previous v3 head cleaned exactly once by candidate in epoch {deploy.epoch}", flush=True)

    if deploy.args.baseline:
        deploy.stop()
        deploy.app(deploy.args.baseline)
        assert deploy.state(first, LARGE, True) == deploy.state(second, LARGE, True) == 2
        deploy.change(second, LARGE, False)
        assert deploy.state(first, LARGE, True) == 1
        assert not deploy.sql((ROOT / "sql/reconcile.sql").read_text())
        say("Rollback v2 preserved both accepted relationships and original cookies")


def verify_clock_and_late_request(deploy):
    prefix = deploy.prefix + "clock:"
    script = (ROOT / "src/main/resources/redis/thumb.lua").read_text()
    assert "local time = redis.call('TIME')" in script
    script = script.replace("local time = redis.call('TIME')",
                            "local time = {ARGV[#ARGV], '0'}", 1)
    # 23:59:59 UTC followed by midnight, then another midnight and a clock rollback.
    before_midnight = 1796687999
    assert deploy.redis("HSET", prefix + "meta", "active", "1", "cleaned", "0") == 2

    def run(op, seconds, *arguments):
        return deploy.redis("EVAL", script, "1", prefix, op, "512", "32", *arguments, str(seconds))

    with ThreadPoolExecutor(max_workers=1) as pool:
        observed, release = threading.Event(), threading.Event()

        def late_request():
            assert deploy.redis("HGET", prefix + "meta", "active") == "1"
            observed.set()
            assert release.wait(5)
            return run("write", before_midnight + 1, "101", "201", "-1", "30000")

        assert run("write", before_midnight, "101", "201", "1", "30000")[0] == "1"
        late = pool.submit(late_request)
        assert observed.wait(5)
        assert run("seal", before_midnight + 1, "timed", "1000") == 1
        release.set()
        assert late.result()[0] == "2"
    assert deploy.redis("HGETALL", prefix + "delta:1") == {"101:201": "1"}
    assert deploy.redis("HGETALL", prefix + "delta:2") == {"101:201": "-1"}
    assert run("seal", before_midnight + 86401, "force", "1000") == 1
    # A shortened age limit deliberately prevents writing over a day-old backlog.
    assert run("write", before_midnight + 86401, "101", "201", "1", "30000") == 0
    assert run("clean", before_midnight + 86401,
               deploy.redis("LINDEX", prefix + "sealed", "0")) == 1
    assert run("clean", before_midnight + 86401,
               deploy.redis("LINDEX", prefix + "sealed", "0")) == 1
    assert run("write", before_midnight - 60, "101", "201", "1", "30000")[0] == "3"
    assert run("seal", before_midnight - 59, "timed", "1000") == 1
    assert run("write", before_midnight - 59, "101", "201", "-1", "30000")[0] == "4"
    print("Redis Lua sealed across ordinary minutes and midnight, with no sequence reuse after clock rollback",
          flush=True)


def verify_client_timeout(deploy, cookie):
    accepted = threading.Event()
    client_done = threading.Event()
    outcome = []

    class DropReply(BaseHTTPRequestHandler):
        def do_POST(self):
            # Forward to the real API and withhold its receipt from this client.
            outcome.append(deploy.change(cookie, 201, False, None))
            accepted.set()
            client_done.wait(5)

    with HTTPServer(("127.0.0.1", 0), DropReply) as proxy:
        with ThreadPoolExecutor(max_workers=1) as pool:
            proxy.timeout = 5
            dispatched = pool.submit(proxy.handle_request)
            try:
                with closing(HTTPConnection("127.0.0.1", proxy.server_port, timeout=.2)) as connection:
                    connection.request("POST", "/api/thumb/undo", "{}")
                    try:
                        connection.getresponse()
                    except socket.timeout:
                        pass
                    else:
                        raise AssertionError("Expected client timeout without a receipt")
                assert accepted.wait(5)
                assert outcome == [(200, 0)]
            finally:
                client_done.set()
            dispatched.result()
    deploy.state(cookie, 201, False)
    until(deploy.drained)
    print("Client timed out on a withheld receipt and read the accepted state on reconnect", flush=True)


def verify_faults(deploy):
    deploy.env.update(LIKEFLOW_S3_MAX_PAIRS="2", LIKEFLOW_S3_MAX_SEALED="3")
    deploy.provision()
    deploy.sql((ROOT / "sql/seed.sql").read_text())
    deploy.app(init=True)
    deploy.app(writes=True)
    first, second = deploy.login(101), deploy.login(102)
    deploy.ready_cookie = first
    until(lambda: deploy.http("/blog/get?blogId=201", first, allowed=(200, 503))[0] == 200)
    verify_clock_and_late_request(deploy)
    script = (ROOT / "src/main/resources/redis/thumb.lua").read_text()

    def force_seal():
        # The test is the extra rotation trigger, not a second writer.
        assert deploy.redis("EVAL", script, "1", deploy.prefix, "seal", "2", "3", "force", "10000") == 1

    assert deploy.redis("ACL", "SETUSER", "default", "-unlink") == "OK"
    try:
        for like in (True, False, True):
            deploy.change(first, 201, like)
            force_seal()
        assert deploy.state(first, 201, True) in (0, 1)
        assert deploy.redis("LLEN", deploy.prefix + "sealed") == 3
        assert deploy.change(second, LARGE, True, 503) == (503, 50300)
        assert deploy.state(second, LARGE, False) == 0
        # Hold the failed cleanup for the agreed consumer fault window.
        time.sleep(30)
        assert deploy.sql(f"SELECT COUNT(*) FROM thumb_flush_slice WHERE epoch='{deploy.epoch}' AND seq>0") == "1"
        deploy.stop(crash=True)
    finally:
        assert deploy.redis("ACL", "SETUSER", "default", "+unlink") == "OK"
    start = time.monotonic()
    deploy.app(writes=True)
    until(deploy.drained, 60)
    deploy.reconcile({(101, 201)})
    assert deploy.sql(f"SELECT inserted,deleted FROM thumb_flush_slice WHERE epoch='{deploy.epoch}' "
                      "AND seq>0 ORDER BY seq") == "1\t0\n0\t1\n1\t0"
    elapsed = time.monotonic() - start
    assert elapsed <= 60, elapsed
    print(f"Three ordered slices and capacity rejection passed, catch-up {elapsed:.3f}s", flush=True)

    deploy.change(second, LARGE, True)
    deploy.compose("kill", "-s", "SIGKILL", "redis", capture_output=True)
    deploy.compose("up", "-d", "--wait", "redis", capture_output=True)
    until(deploy.drained)
    deploy.reconcile({(101, 201), (102, LARGE)})
    assert deploy.state(second, LARGE, True) == 1
    print("Redis SIGKILL and AOF recovery preserved accepted work and the existing cookie", flush=True)

    deploy.change(first, LARGE, True)
    deploy.compose("stop", "-t", "0", "mysql", capture_output=True)
    try:
        assert deploy.change(second, 201, True, 503, timeout=12) == (503, 50300)
    finally:
        deploy.compose("up", "-d", "--wait", "mysql", capture_output=True)
    until(deploy.drained, 60)
    deploy.reconcile({(101, 201), (101, LARGE), (102, LARGE)})
    print("MySQL outage rejected unverifiable writes and recovered pending work", flush=True)

    assert deploy.redis("ACL", "SETUSER", "default", "-waitaof") == "OK"
    try:
        assert deploy.change(second, 201, True, 503) == (503, 50301)
        assert deploy.state(second, 201, True) == 1
        assert deploy.change(first, 201, False, 503) == (503, 50300)
    finally:
        assert deploy.redis("ACL", "SETUSER", "default", "+waitaof") == "OK"
    deploy.stop()
    deploy.app(writes=False)
    until(deploy.drained)
    deploy.reconcile({(101, 201), (101, LARGE), (102, 201), (102, LARGE)})
    print("Unknown durability result closed the gate and replay preserved the executed transition", flush=True)
    deploy.stop()
    deploy.app(writes=True)
    verify_client_timeout(deploy, second)
    deploy.reconcile({(101, 201), (101, LARGE), (102, LARGE)})


def verify_batch_rollback(deploy):
    deploy.provision()
    deploy.sql((ROOT / "sql/seed.sql").read_text())
    deploy.sql("INSERT INTO blog(id,userId,content) VALUES (202,101,'batch');"
               "INSERT INTO thumb(userId,blogId) VALUES (101,201);"
               "UPDATE blog SET thumbCount=1 WHERE id=201;")
    deploy.env.update(LIKEFLOW_S3_SLICE_MILLIS="60000", LIKEFLOW_S3_MAX_AGE_MILLIS="120000")
    deploy.app(init=True)
    deploy.app(writes=True)
    first, second = deploy.login(101), deploy.login(102)
    until(lambda: deploy.http("/blog/get?blogId=201", first, allowed=(503, 200))[0] == 200)
    deploy.change(first, 201, False)
    deploy.change(second, 201, True)
    deploy.change(first, 202, True)
    deploy.change(first, LARGE, True)
    deploy.stop(crash=True)
    # Damage one durable input at a time while the isolated deployment is stopped.
    for damage, repair in [
        ("DELETE FROM thumb WHERE userId=101 AND blogId=201", "INSERT INTO thumb(userId,blogId) VALUES (101,201)"),
        (f"UPDATE blog SET thumbCount=2147483647 WHERE id={LARGE}", f"UPDATE blog SET thumbCount=0 WHERE id={LARGE}"),
    ]:
        deploy.sql(damage)
        snapshot = "SELECT userId,blogId FROM thumb ORDER BY userId,blogId; SELECT id,thumbCount FROM blog ORDER BY id"
        before = deploy.sql(snapshot)
        log = deploy.args.logs / "app.log"
        offset = log.stat().st_size
        deploy.app()

        def failed_head():
            with log.open("rb") as stream:
                stream.seek(offset)
                return b"S3 recovery requires inspection" in stream.read()

        until(failed_head)
        assert deploy.redis("LLEN", deploy.prefix + "sealed") == 1
        assert deploy.sql("SELECT MAX(seq) FROM thumb_flush_slice") == "0"
        assert deploy.sql(snapshot) == before
        assert deploy.http("/blog/get?blogId=201", first, allowed=(503,))[1]["code"] == 50300
        deploy.stop()
        deploy.sql(repair)
    deploy.app()
    until(deploy.drained)
    deploy.reconcile({(102, 201), (101, 202), (101, LARGE)})
    assert deploy.sql("SELECT inserted,deleted,blogs_updated FROM thumb_flush_slice WHERE seq=1") == "3\t1\t2"
    until(lambda: deploy.http("/blog/get?blogId=201", first, allowed=(503, 200))[0] == 200)
    deploy.stop()
    deploy.ready_cookie = second
    deploy.app(writes=True)
    deploy.change(second, 202, True)
    deploy.change(second, 202, False)
    deploy.stop(crash=True)
    deploy.app(writes=False)
    until(deploy.drained)
    assert deploy.sql("SELECT inserted,deleted,blogs_updated FROM thumb_flush_slice WHERE seq=2") == "0\t0\t0"
    deploy.reconcile({(102, 201), (101, 202), (101, LARGE)})

    meta = deploy.prefix + "meta"
    deploy.redis("RENAME", meta, meta + ":saved")
    try:
        for path in ("/blog/get?blogId=201", "/blog/list"):
            deploy.http(path, first, allowed=(500, 503))
    finally:
        deploy.redis("RENAME", meta + ":saved", meta)
    print("Missing detail and overflowing count rolled back the whole slice; repaired replay updated two blogs", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, help="dedicated likeflow-s3-* Compose project")
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--baseline", type=Path, help="clean v2.0.0 Jar for cookie migration and rollback")
    parser.add_argument("--previous-v3", type=Path, help="original v3 Jar for committed-head takeover")
    parser.add_argument("--port", type=int, default=19237)
    parser.add_argument("--smoke", action="store_true", help="also run the public smoke and reconciliation commands")
    parser.add_argument("--slice-millis", type=int, default=10000)
    scenarios = parser.add_mutually_exclusive_group()
    scenarios.add_argument("--faults", action="store_true")
    scenarios.add_argument("--batch", action="store_true", help="batch row-count and rollback checks")
    scenarios.add_argument("--empty", action="store_true")
    parser.add_argument("--logs", type=Path, required=True)
    args = parser.parse_args()
    if not args.project.startswith("likeflow-s3-"):
        parser.error("use an isolated likeflow-s3-* project")
    args.logs.mkdir(parents=True, exist_ok=True)
    deploy = Deployment(args)
    print(f"Verifying epoch {deploy.epoch} against schema {deploy.schema}", flush=True)
    try:
        if args.empty:
            deploy.provision()
            deploy.app(init=True)
            deploy.app()
            assert deploy.http("/blog/list")[1]["data"] == []
            assert deploy.reconcile(set()) == 0
            print("Empty database initialized and reconciled", flush=True)
        elif args.batch:
            verify_batch_rollback(deploy)
        else:
            (verify_faults if args.faults else verify)(deploy)
    finally:
        deploy.stop()


if __name__ == "__main__":
    main()
