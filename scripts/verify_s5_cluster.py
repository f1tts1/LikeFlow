#!/usr/bin/env python3
"""Exercise a disposable S5 Compose project with two instances and the seed data."""
import argparse
import json
from contextlib import closing
from http.client import HTTPConnection
import re
import subprocess
import time

from benchmark import request
from reconcile_s4 import status, verify
from verify_s3 import until


class Cluster:
    def __init__(self, command, epoch, redis_port=None):
        self.command = command
        self.epoch = epoch
        self.redis_port = redis_port

    def compose(self, *args, **kwargs):
        return subprocess.run([*self.command, *args], text=True, capture_output=True, check=True,
                              timeout=120, **kwargs).stdout.strip()

    def sql(self, query):
        return self.compose("exec", "-T", "mysql", "sh", "-c",
                            'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --default-character-set=utf8mb4 -uroot -NB likeflow',
                            input=query)

    def redis(self, *args):
        if self.redis_port:
            result = subprocess.check_output(["redis-cli", "-p", str(self.redis_port), "--json", *args],
                                             text=True, timeout=5)
        else:
            result = self.compose("exec", "-T", "redis", "redis-cli", "--json", *args)
        return json.loads(result)

    def mq(self, command, *args):
        return self.compose("exec", "-T", "broker", "sh", "mqadmin", command, "-n", "namesrv:9876", *args)

    def node(self, app, path, cookie=None, method="GET", blog=None, code=0):
        options = ["-sS", "-i", "-X", method]
        if cookie:
            options += ["-H", "Cookie: " + cookie]
        if blog:
            options += ["-H", "Content-Type: application/json", "--data", json.dumps({"blogId": blog})]
        raw = self.compose("exec", "-T", app, "curl", *options, "http://127.0.0.1:9199/api" + path)
        headers, payload = raw.split("\n\n", 1)
        cookies = [line.split(": ", 1)[1].split(";", 1)[0] for line in headers.splitlines()
                   if line.lower().startswith("set-cookie: ")]
        result = json.loads(payload)
        assert result["code"] == code, result
        return result["data"], (cookies or [None])[0]

    def drained(self, expected):
        def caught_up():
            report = status(self.sql, self.redis, self.epoch)
            return report["drained"]
        until(caught_up, seconds=90)
        return verify(self.sql, self.redis, self.epoch, expected)

    def ready(self, *apps):
        self.compose("up", "-d", "--no-deps", "--wait", *apps)


def verify_gateway(cluster, port, cookie):
    before = cluster.compose("logs", "web").splitlines()
    with closing(HTTPConnection("127.0.0.1", port, timeout=10)) as conn:
        for _ in range(12):
            user, _ = request(conn, "/user/get/login", cookie)
            assert user["id"] == "101"
    lines = cluster.compose("logs", "web").splitlines()[len(before):]
    upstreams = {match.group(1) for line in lines
                 if (match := re.search(r"GET /api/user/get/login 200 upstream=(\S+)", line))}
    assert len(upstreams) == 2, lines
    print("One Cookie served without affinity by " + ", ".join(sorted(upstreams)), flush=True)


def verify_maintenance(cluster):
    lock = "CONCAT('lf:',LEFT(SHA2(DATABASE(),256),60))"
    holder = subprocess.Popen(
        [*cluster.command, "exec", "-T", "mysql", "sh", "-c",
         'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -NB likeflow'],
        text=True, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    command = ("run", "--rm", "--no-deps", "app-a", "--spring.main.web-application-type=none",
               "--likeflow.s4.action=reconcile", "--likeflow.s4.writes=false")
    holder.stdin.write(f"SELECT GET_LOCK({lock},0); DO SLEEP(45);\n")
    holder.stdin.close()
    try:
        until(lambda: cluster.sql(f"SELECT IS_FREE_LOCK({lock})") == "0")
        try:
            cluster.compose(*command)
        except subprocess.CalledProcessError as error:
            assert "Another S4 maintenance operation is active" in error.stdout, error.stdout
        else:
            raise AssertionError("maintenance ran while its lock was held")
    finally:
        session = cluster.sql(f"SELECT IS_USED_LOCK({lock})")
        if session.isdecimal():
            cluster.sql(f"KILL {int(session)}")
        holder.wait(timeout=10)
    cluster.compose(*command)
    print("Concurrent maintenance refused. Lock holder disconnected and reconciliation took over.", flush=True)


def verify_shared_gate(cluster, cookie, blog):
    assert cluster.node("app-a", "/thumb/do", cookie, "POST", blog)[0] is True
    cluster.drained({(101, int(blog))})
    before = status(cluster.sql, cluster.redis, cluster.epoch)
    cluster.redis("ACL", "SETUSER", "default", "-hdel")
    try:
        cluster.node("app-a", "/thumb/undo", cookie, "POST", blog, code=50301)
    finally:
        cluster.redis("ACL", "SETUSER", "default", "+hdel")
    cluster.compose("kill", "-s", "SIGKILL", "app-a")
    cluster.node("app-b", "/thumb/do", cookie, "POST", "201", code=50300)
    cluster.node("app-b", f"/blog/get?blogId={blog}", cookie, code=50300)
    cluster.ready("app-a")
    pending = status(cluster.sql, cluster.redis, cluster.epoch)
    assert pending["pending"] == 1 and pending["published"] == before["published"], pending
    assert pending["max_committed_version"] == before["max_committed_version"], pending
    cluster.compose("stop", "app-a", "app-b")
    cluster.compose("run", "--rm", "--no-deps", "app-a", "--spring.main.web-application-type=none",
                    "--likeflow.s4.action=recover", "--likeflow.s4.writes=false")
    cluster.ready("app-a", "app-b")
    cluster.drained(set())
    print("Partial admission fenced both replicas across a restart. Offline recovery settled the original version.",
          flush=True)


def verify_cluster(cluster, port):
    # A clean seed deployment starts with no likes.
    cluster.drained(set())
    large = "9007199254740993"
    _, cookie = cluster.node("app-a", "/user/login?userId=101")
    assert cluster.node("app-b", "/user/get/login", cookie)[0]["id"] == "101"
    verify_gateway(cluster, port, cookie)
    assert cluster.node("app-b", "/thumb/do", cookie, "POST", large)[0] is True
    assert cluster.node("app-a", "/blog/get?blogId=" + large, cookie)[0]["hasThumb"] is True
    cluster.drained({(101, int(large))})

    start = time.monotonic()
    cluster.compose("kill", "-s", "SIGKILL", "app-a")
    assert cluster.node("app-b", "/thumb/undo", cookie, "POST", large)[0] is True
    cluster.drained(set())
    print(f"SIGKILL A then B undo and independent settlement in {time.monotonic() - start:.3f}s", flush=True)
    cluster.ready("app-a")

    start = time.monotonic()
    cluster.compose("kill", "-s", "SIGKILL", "app-b")
    assert cluster.node("app-a", "/thumb/do", cookie, "POST", large)[0] is True
    cluster.drained({(101, int(large))})
    print(f"SIGKILL B then A like and independent settlement in {time.monotonic() - start:.3f}s", flush=True)
    cluster.ready("app-b")

    # Recreate one instance at a time with traffic served by its peer.
    for leaving, staying in (("app-a", "app-b"), ("app-b", "app-a")):
        cluster.compose("stop", leaving)
        assert cluster.node(staying, "/blog/get?blogId=" + large, cookie)[0]["hasThumb"] is True
        cluster.compose("up", "-d", "--no-deps", "--force-recreate", "--wait", leaving)
        assert cluster.node(leaving, "/user/get/login", cookie)[0]["id"] == "101"

    cluster.compose("stop", "broker")
    try:
        assert cluster.node("app-b", "/thumb/undo", cookie, "POST", large)[0] is True
        during = status(cluster.sql, cluster.redis, cluster.epoch)
        assert during["pending"] > 0 and during["max_committed_version"] < during["sequence"], during
        print(f"Broker unavailable with {during['pending']} accepted pending", flush=True)
    finally:
        cluster.ready("broker")
    start = time.monotonic()
    cluster.drained(set())
    print(f"Broker restart to reconciliation in {time.monotonic() - start:.3f}s", flush=True)
    verify_shared_gate(cluster, cookie, large)
    assert cluster.node("app-b", "/user/logout", cookie, "POST")[0] is True
    for app in ("app-a", "app-b"):
        assert cluster.node(app, "/user/get/login", cookie)[0] is None
    print(json.dumps(cluster.drained(set())), flush=True)
    def broker_drained():
        progress = cluster.mq("consumerProgress", "-g", "thumb-subscription")
        rows = [line.split() for line in progress.splitlines() if line.startswith(("thumb-topic ", "%RETRY%"))]
        if rows and all(row[5:7] == ["0", "0"] for row in rows):
            print(progress, flush=True)
            return True
        return False

    until(broker_drained, seconds=45)
    verify_maintenance(cluster)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--epoch", required=True)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--redis-port", type=int, help="Use the test Redis host port for independent reconciliation")
    parser.add_argument("compose", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.compose or args.compose[0] != "--" or len(args.compose) < 2:
        parser.error("append -- followed by the disposable Compose command and its options")
    verify_cluster(Cluster(args.compose[1:], args.epoch, args.redis_port), args.port)


if __name__ == "__main__":
    main()
