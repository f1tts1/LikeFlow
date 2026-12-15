#!/usr/bin/env python3
"""Verify one like and undo across a real S3 to S4 Jar cutover."""
import argparse
import json
from pathlib import Path
import subprocess
from time import monotonic, sleep
import uuid

from reconcile_s3 import redis_pairs, verify_sets
from verify_s3 import Deployment, LARGE, ROOT, until
from verify_s4_consumer import verify_batch, verify_single
from verify_s4_recovery import (maintenance, rollback_to_s3, verify_lost_reply, verify_outages,
                                verify_partial_admission, verify_repair)
from rocket_response_gate import ResponseGate


def verify(deploy, gate=None):
    args = deploy.args
    deploy.provision()
    deploy.sql((ROOT / "sql/seed.sql").read_text())
    deploy.app(args.s3_jar, init=True)
    deploy.app(args.s3_jar, writes=True)
    cookie = deploy.login(101)
    until(lambda: deploy.http("/blog/get?blogId=201", cookie, allowed=(200, 503))[0] == 200)
    deploy.change(cookie, LARGE, True)
    deploy.stop()
    deploy.app(args.s3_jar)
    until(deploy.drained)
    expected = {(101, LARGE)}
    deploy.reconcile(expected)
    deploy.stop()

    deploy.sql((ROOT / "sql/upgrade_s4.sql").read_text())
    account = deploy.env["LIKEFLOW_DB_USER"]
    for table in ("thumb_active_epoch", "thumb_event_watermark"):
        deploy.sql(f"GRANT INSERT, UPDATE ON {deploy.schema}.{table} TO '{account}'@'%';")
    deploy.sql(f"GRANT DELETE ON {deploy.schema}.thumb_active_epoch TO '{account}'@'%';")
    epoch = initialize(deploy)
    prefix = f"likeflow:s4:{epoch}:"
    assert deploy.redis("HGET", prefix + "target:101", str(LARGE)) == "0:1"
    deploy.app()
    until(lambda: deploy.http(f"/blog/get?blogId={LARGE}", cookie, allowed=(200, 503))[0] == 200)
    assert deploy.state(cookie, LARGE, True) == 1
    assert deploy.state(cookie, 201, False) == 0
    assert deploy.change(cookie, 201, True, expected=503) == (503, 50300)
    deploy.stop()
    print("S3 drained, old Jar stopped, original Cookie reads S4 list and detail", flush=True)

    deploy.env["LIKEFLOW_S4_WRITES"] = "true"
    serve(deploy, cookie)
    for version, like in [(2, True), (3, False)]:
        one_change(deploy, cookie, prefix, epoch, version, like)
    verify_sets(deploy.sql, redis_pairs(deploy.redis, prefix), expected)
    assert deploy.redis("HGET", prefix + "target:101", "201") == "3:0"
    print(f"Independent expected relation set and per-blog counts verified for S4 epoch {epoch}", flush=True)
    if args.broker_compose:
        verify_retired_message(deploy, cookie, epoch, expected)
    if args.pressure:
        verify_pressure(deploy, cookie, expected)
    if args.consumer or args.batch:
        deploy.env["LIKEFLOW_S4_WRITES"] = "true"
        deploy.stop()
        serve(deploy, cookie)
        if args.consumer:
            verify_single(deploy, cookie, expected, serve, publish, topic_end, group_offset)
        if args.batch:
            verify_batch(deploy, cookie, expected, serve, publish, topic_end, group_offset)
    if args.repair:
        deploy.stop()
        deploy.env["LIKEFLOW_S4_WRITES"] = "true"
        serve(deploy, cookie)
        verify_repair(deploy, cookie, expected, serve)
        rollback_to_s3(deploy, cookie, expected, topic_end, group_offset)
    if args.lost_reply or args.outages or args.partial_admission:
        deploy.stop()
        deploy.env["LIKEFLOW_S4_WRITES"] = "true"
        serve(deploy, cookie)
        if args.lost_reply:
            assert gate is not None, "--lost-reply requires --response-gate-upstream"
            verify_lost_reply(deploy, cookie, expected, gate, serve, topic_end)
        if args.outages:
            verify_outages(deploy, cookie, expected, topic_end)
        if args.partial_admission:
            verify_partial_admission(deploy, cookie, expected, serve)


def initialize(deploy):
    args = deploy.args
    epoch = str(uuid.uuid4())
    deploy.env.update(LIKEFLOW_THUMB_MODE="s4", LIKEFLOW_S4_EPOCH=epoch,
                      LIKEFLOW_S4_NAMESERVER=args.nameserver, LIKEFLOW_S4_WRITES="false")
    java = Path(deploy.env["JAVA_HOME"]) / "bin/java"
    with (args.logs / "s4-init.log").open("a") as log:
        subprocess.run([java, "-jar", args.jar, "--spring.main.web-application-type=none",
                        "--likeflow.s4.action=initialize"], env=deploy.env,
                       stdout=log, stderr=subprocess.STDOUT, check=True, timeout=40)
    assert deploy.sql("SELECT epoch FROM thumb_active_epoch WHERE id=1") == epoch
    return epoch


def serve(deploy, cookie):
    deploy.app()
    until(lambda: deploy.http("/blog/get?blogId=201", cookie, allowed=(200, 503))[0] == 200)


def one_change(deploy, cookie, prefix, epoch, version, like):
    with subprocess.Popen(deploy.mysql_lock_command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True) as lock:
        lock.stdin.write("START TRANSACTION; SELECT id FROM blog WHERE id=201 FOR UPDATE;\n")
        lock.stdin.flush()
        assert lock.stdout.readline().strip() == "201"
        try:
            start = monotonic()
            assert deploy.change(cookie, 201, like) == (200, 0)
            accepted = monotonic()
            assert deploy.state(cookie, 201, like) == int(not like)
            until(lambda: deploy.redis("HGET", prefix + "meta", "published") == f"{version}-0")
            assert deploy.redis("XLEN", prefix + "outbox") == 1
            drain_start = monotonic()
        finally:
            lock.stdin.write("ROLLBACK;\n")
            lock.stdin.close()
            lock.wait(timeout=10)
    until(lambda: deploy.sql("SELECT version FROM thumb_event_watermark "
                             f"WHERE epoch='{epoch}' AND userId=101 AND blogId=201") == str(version))
    committed = monotonic()
    until(lambda: deploy.redis("XLEN", prefix + "outbox") == 0)
    assert deploy.state(cookie, 201, like) == int(like)
    assert deploy.sql("SELECT COUNT(*) FROM thumb WHERE userId=101 AND blogId=201") == str(int(like))
    print(f"version={version} like={like} http={accepted - start:.3f}s "
          f"commit_after_release={committed - drain_start:.3f}s "
          f"settled_after_release={monotonic() - drain_start:.3f}s", flush=True)


def broker_admin(deploy, *args):
    return subprocess.run(["docker", "compose", "-p", deploy.args.broker_project,
                           "-f", deploy.args.broker_compose, "exec", "-T", "broker",
                           "sh", "mqadmin", args[0], "-n", "namesrv:9876", *args[1:]],
                          capture_output=True, text=True, check=True, timeout=20).stdout


def group_offset(deploy):
    progress = broker_admin(deploy, "consumerProgress", "-g", "thumb-subscription")
    rows = [row.split() for row in progress.splitlines() if row.startswith("thumb-topic ")]
    return int(rows[0][4]) if len(rows) == 1 else -1


def topic_end(deploy, topic, missing_ok=False):
    status = broker_admin(deploy, "topicStatus", "-t", topic)
    rows = [row.split() for row in status.splitlines() if row.startswith("likeflow-s4-broker ")]
    if not rows and missing_ok:
        return 0
    assert len(rows) == 1, status
    return int(rows[0][3])


def publish(deploy, key, event):
    sent = broker_admin(deploy, "sendMessage", "-t", "thumb-topic", "-k", key, "-p", json.dumps(event))
    assert "SEND_OK" in sent, sent
    with (deploy.args.logs / "broker-send.log").open("a") as log:
        log.write(sent + "\n")


def verify_retired_message(deploy, cookie, old_epoch, expected):
    deploy.stop()
    epoch = initialize(deploy)
    java = Path(deploy.env["JAVA_HOME"]) / "bin/java"
    with (deploy.args.logs / "retired-startup.log").open("w") as log:
        retired = subprocess.run([java, "-jar", deploy.args.jar, "--spring.main.web-application-type=none"],
                                 env=dict(deploy.env, LIKEFLOW_S4_EPOCH=old_epoch),
                                 stdout=log, stderr=subprocess.STDOUT, timeout=20)
    assert retired.returncode != 0
    assert "S4 configured epoch is not active" in (deploy.args.logs / "retired-startup.log").read_text()
    serve(deploy, cookie)
    key = old_epoch + ":4"
    event = dict(userId="101", blogId="201", type="INCR", eventTime="2026-12-11T00:00:00",
                 schemaVersion=1, epoch=old_epoch, version="4")
    retry_topic = "%RETRY%thumb-subscription"
    retry_before = topic_end(deploy, retry_topic)
    offset = topic_end(deploy, "thumb-topic")
    publish(deploy, key, event)
    assert topic_end(deploy, "thumb-topic") == offset + 1

    def caught_up():
        progress = broker_admin(deploy, "consumerProgress", "-g", "thumb-subscription")
        return any(row.split()[0] == "thumb-topic" and int(row.split()[4]) > offset
                   for row in progress.splitlines() if row.startswith("thumb-topic "))

    until(caught_up, seconds=30)
    assert topic_end(deploy, retry_topic) == retry_before
    assert (deploy.args.logs / "app.log").read_text().count(f"Skipped inactive thumb event key={key}") == 1
    assert deploy.sql(f"SELECT version FROM thumb_event_watermark WHERE epoch='{epoch}' AND blogId=201") == ""
    verify_sets(deploy.sql, redis_pairs(deploy.redis, f"likeflow:s4:{epoch}:"), expected)
    print(f"Fixed group acknowledged retired event {key} without DB changes or retry", flush=True)


def verify_pressure(deploy, cookie, expected):
    if not deploy.args.broker_compose:
        raise ValueError("--pressure requires --broker-compose")
    prime = deploy.login(102)
    epoch = deploy.env["LIKEFLOW_S4_EPOCH"]
    prefix = f"likeflow:s4:{epoch}:"
    stream = prefix + "outbox"
    deploy.stop()
    deploy.env.update(LIKEFLOW_S4_WRITES="true", LIKEFLOW_S4_MAX_PENDING="1")
    serve(deploy, cookie)
    with subprocess.Popen(deploy.mysql_lock_command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True) as lock:
        lock.stdin.write("START TRANSACTION; SELECT id FROM blog WHERE id=201 FOR UPDATE;\n")
        lock.stdin.flush()
        assert lock.stdout.readline().strip() == "201"
        try:
            assert deploy.change(cookie, 201, True) == (200, 0)
            assert deploy.redis("XLEN", stream) == 1
            assert deploy.change(prime, 201, True, expected=503) == (503, 50300)
            assert deploy.state(prime, 201, False) == 0
        finally:
            lock.stdin.write("ROLLBACK;\n")
            lock.stdin.close()
            lock.wait(timeout=10)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    assert deploy.change(cookie, 201, False) == (200, 0)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    print("Count gate: one of one pending rejected a different relation; settlement reopened writes", flush=True)

    deploy.stop()
    deploy.env.update(LIKEFLOW_S4_MAX_PENDING="10000", LIKEFLOW_S4_MAX_AGE_MILLIS="1400",
                      LIKEFLOW_S4_MAX_RETRIES="2")
    serve(deploy, cookie)
    dlq = "%DLQ%thumb-subscription"
    before = topic_end(deploy, dlq, missing_ok=True)
    deploy.sql("UPDATE blog SET thumbCount=2147483647 WHERE id=201")
    try:
        assert deploy.change(cookie, 201, True) == (200, 0)
        sleep(1.5)
        assert deploy.redis("XLEN", stream) == 1
        assert deploy.change(prime, 201, True, expected=503) == (503, 50300)
        assert deploy.state(prime, 201, False) == 2147483647
        until(lambda: topic_end(deploy, dlq, missing_ok=True) == before + 1, seconds=70)
        assert deploy.sql("SELECT COUNT(*) FROM thumb WHERE blogId=201") == "0"
        [(identifier, fields)] = deploy.redis("XRANGE", stream, "-", "+")
        fields = dict(zip(fields[::2], fields[1::2]))
        assert fields["like"] == "1"
        version = identifier.split("-")[0]
        assert deploy.redis("HGET", prefix + "meta", "published") == identifier
    except BaseException:
        deploy.sql("UPDATE blog SET thumbCount=0 WHERE id=201")
        raise

    start = monotonic()
    maintenance(deploy, "repair-counts")
    maintenance(deploy, "redrive", f"--likeflow.s4.redrive-version={version}")
    until(lambda: deploy.redis("XLEN", stream) == 0)
    assert deploy.state(cookie, 201, True) == 1
    assert deploy.change(cookie, 201, False) == (200, 0)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    verify_sets(deploy.sql, redis_pairs(deploy.redis, prefix), expected)
    print(f"Age gate: one pending event blocked writes, reached DLQ and settled on redrive in "
          f"{monotonic() - start:.3f}s including final undo and reconciliation", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--s3-jar", type=Path, required=True)
    parser.add_argument("--logs", type=Path, required=True)
    parser.add_argument("--port", type=int, default=41919)
    parser.add_argument("--slice-millis", type=int, default=250)
    parser.add_argument("--nameserver", default="127.0.0.1:49876")
    parser.add_argument("--broker-compose", type=Path)
    parser.add_argument("--broker-project", default="likeflow-s4-probe")
    parser.add_argument("--pressure", action="store_true")
    parser.add_argument("--consumer", action="store_true")
    parser.add_argument("--batch", action="store_true")
    parser.add_argument("--repair", action="store_true")
    parser.add_argument("--outages", action="store_true")
    parser.add_argument("--lost-reply", action="store_true")
    parser.add_argument("--partial-admission", action="store_true")
    parser.add_argument("--response-gate-upstream", type=int, help="Broker host port behind proxy on 41011")
    arguments = parser.parse_args()
    arguments.logs.mkdir(parents=True, exist_ok=True)
    deployment = Deployment(arguments)
    try:
        if arguments.response_gate_upstream:
            with ResponseGate(41011, arguments.response_gate_upstream).run() as gate:
                verify(deployment, gate)
        else:
            verify(deployment)
    finally:
        deployment.stop()
