"""Run S4 operator commands, reconcile injected drift, and roll back to S3."""
from pathlib import Path
import subprocess
from time import monotonic
import uuid

from reconcile_s4 import verify as reconcile
from verify_s3 import until
from verify_s4_consumer import interrupted_at


def maintenance(deploy, action, *options, succeeds=True):
    java = Path(deploy.env["JAVA_HOME"]) / "bin/java"
    log_path = deploy.args.logs / f"maintenance-{action}.log"
    with log_path.open("a") as log:
        command = [java, "-jar", deploy.args.jar, "--spring.main.web-application-type=none",
                   f"--likeflow.s4.action={action}", *options]
        result = subprocess.run(command, env=dict(deploy.env, LIKEFLOW_S4_WRITES="false"),
                                stdout=log, stderr=subprocess.STDOUT, timeout=30)
    assert (result.returncode == 0) == succeeds, (action, result.returncode, log_path)


def verify_repair(deploy, cookie, expected, serve):
    epoch = deploy.env["LIKEFLOW_S4_EPOCH"]
    prefix = f"likeflow:s4:{epoch}:"
    stream = prefix + "outbox"
    kept_user, kept_blog = next(iter(expected))
    other = deploy.login(102)
    deploy.change(other, 201, True)
    deploy.change(other, 201, False)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    deploy.stop()
    maintenance(deploy, "reconcile")
    reconcile(deploy.sql, deploy.redis, epoch, expected)
    deploy.sql(f"UPDATE blog SET thumbCount=7 WHERE id={kept_blog}")
    maintenance(deploy, "reconcile", succeeds=False)
    maintenance(deploy, "repair")
    reconcile(deploy.sql, deploy.redis, epoch, expected)

    target_key = prefix + f"target:{kept_user}"
    target = deploy.redis("HGET", target_key, str(kept_blog))
    deploy.redis("HDEL", target_key, str(kept_blog))
    maintenance(deploy, "repair", succeeds=False)
    assert deploy.redis("XLEN", stream) == 0
    deploy.redis("HSET", target_key, str(kept_blog), target)
    where = f"epoch='{epoch}' AND userId={kept_user} AND blogId={kept_blog}"
    version = deploy.sql(f"SELECT version FROM thumb_event_watermark WHERE {where}")
    deploy.sql(f"UPDATE thumb_event_watermark SET version=10000 WHERE {where}")
    maintenance(deploy, "repair", succeeds=False)
    deploy.sql(f"UPDATE thumb_event_watermark SET version={version} WHERE {where}")

    # Same count, different user: the independent expected set rejects it.
    deploy.sql(f"UPDATE thumb SET userId=102 WHERE userId={kept_user} AND blogId={kept_blog}")
    try:
        reconcile(deploy.sql, deploy.redis, epoch, expected)
    except ValueError:
        pass
    else:
        raise AssertionError("Equal counts hid the wrong relationship")
    maintenance(deploy, "repair", succeeds=False)
    deploy.sql(f"DELETE FROM thumb WHERE blogId={kept_blog}")
    deploy.sql("INSERT INTO thumb(userId,blogId) VALUES (102,201)")
    maintenance(deploy, "reconcile", succeeds=False)
    maintenance(deploy, "repair")
    assert deploy.redis("XLEN", stream) == 2
    deploy.env["LIKEFLOW_S4_WRITES"] = "false"
    serve(deploy, cookie)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    reconciliation = reconcile(deploy.sql, deploy.redis, epoch, expected)
    assert reconciliation["target_versions"] >= 2
    deploy.stop()
    maintenance(deploy, "reconcile")
    print("Maintenance verified missing/extra relationships, final undo, count-only drift, wrong member, "
          "missing Redis evidence, and leading DB watermark", flush=True)


def rollback_to_s3(deploy, cookie, expected, topic_end, group_offset):
    epoch = deploy.env["LIKEFLOW_S4_EPOCH"]
    stream = f"likeflow:s4:{epoch}:outbox"
    deploy.env["LIKEFLOW_S4_WRITES"] = "true"
    deploy.app()
    until(lambda: deploy.http("/blog/get?blogId=201", cookie, allowed=(200, 503))[0] == 200)
    deploy.change(cookie, 201, True)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    reconcile(deploy.sql, deploy.redis, epoch, expected | {(101, 201)})
    deploy.stop()
    latest = topic_end(deploy, "thumb-topic")
    until(lambda: group_offset(deploy) >= latest, seconds=30)
    maintenance(deploy, "retire")
    assert deploy.sql("SELECT epoch FROM thumb_active_epoch") == ""
    deploy.epoch = str(uuid.uuid4())
    deploy.prefix = f"likeflow:s3:{deploy.epoch}:"
    deploy.env.update(LIKEFLOW_THUMB_MODE="s3", LIKEFLOW_S3_EPOCH=deploy.epoch)
    deploy.app(deploy.args.s3_jar, init=True)
    deploy.app(deploy.args.s3_jar, writes=True)
    until(lambda: deploy.http("/blog/get?blogId=201", cookie, allowed=(200, 503))[0] == 200)
    assert deploy.state(cookie, 201, True) == 1
    deploy.change(cookie, 201, False)
    deploy.stop()
    deploy.app(deploy.args.s3_jar)
    until(deploy.drained)
    deploy.reconcile(expected)
    print("Retired S4 and initialized a new S3 epoch with S4 writes and original Cookie preserved", flush=True)


def verify_lost_reply(deploy, cookie, expected, gate, serve, topic_end):
    epoch = deploy.env["LIKEFLOW_S4_EPOCH"]
    prefix = f"likeflow:s4:{epoch}:"
    stream = prefix + "outbox"
    offset = topic_end(deploy, "thumb-topic")
    previous = deploy.redis("HGET", prefix + "meta", "published")
    version = int(deploy.redis("HGET", prefix + "meta", "sequence")) + 1
    gate.key = f"{epoch}:{version}"
    second = deploy.login(102)
    with interrupted_at(deploy, cookie, "com.likeflow.thumb.service.mq.ThumbOutbox",
                        "try (var tx = jedis.multi())", serve) as paused:
        paused()
        deploy.change(cookie, 201, True)
        deploy.change(second, 201, True)
    assert gate.received.wait(timeout=25), "Broker response did not reach the loopback proxy"
    assert topic_end(deploy, "thumb-topic") >= offset + 2
    assert deploy.redis("HGET", prefix + "meta", "published") == previous
    assert deploy.redis("XLEN", stream) == 2
    deploy.stop(crash=True)
    gate.key = None
    serve(deploy, cookie)
    until(lambda: deploy.redis("XLEN", stream) == 0, seconds=35)
    reconcile(deploy.sql, deploy.redis, epoch, expected | {(101, 201), (102, 201)})
    deploy.change(cookie, 201, False)
    deploy.change(second, 201, False)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    reconcile(deploy.sql, deploy.redis, epoch, expected)
    print("Broker stored both events while the batch reply was withheld; killed publisher replayed both keys",
          flush=True)


def verify_outages(deploy, cookie, expected, topic_end):
    epoch = deploy.env["LIKEFLOW_S4_EPOCH"]
    prefix = f"likeflow:s4:{epoch}:"
    stream = prefix + "outbox"
    broker_command = ["docker", "compose", "-p", deploy.args.broker_project, "-f", deploy.args.broker_compose]

    def broker(*command):
        subprocess.run([*broker_command, *command, "broker"], check=True, timeout=45,
                       stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)

    offset = topic_end(deploy, "thumb-topic")
    broker("stop")
    try:
        start = monotonic()
        deploy.change(cookie, 201, True)
        assert deploy.redis("XLEN", stream) == 1
        assert deploy.state(cookie, 201, True) == 0
        deploy.compose("stop", "mysql", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        try:
            assert deploy.change(cookie, 201, False, expected=503, timeout=10) == (503, 50300)
            assert deploy.redis("HGET", prefix + "user:101", "201") == "1"
        finally:
            deploy.compose("up", "-d", "--wait", "mysql", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    finally:
        broker("start")
    until(lambda: deploy.redis("XLEN", stream) == 0, seconds=55)
    def broker_caught_up():
        try:
            return topic_end(deploy, "thumb-topic") >= offset + 1
        except AssertionError:
            return False

    until(broker_caught_up, seconds=30)
    reconcile(deploy.sql, deploy.redis, epoch, expected | {(101, 201)})
    deploy.change(cookie, 201, False)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    reconcile(deploy.sql, deploy.redis, epoch, expected)
    print(f"Broker and MySQL stopped and restarted, accepted state recovered in "
          f"{monotonic() - start:.3f}s including outages and final undo", flush=True)


def verify_partial_admission(deploy, cookie, expected, serve):
    epoch = deploy.env["LIKEFLOW_S4_EPOCH"]
    prefix = f"likeflow:s4:{epoch}:"
    stream = prefix + "outbox"
    deploy.change(cookie, 201, True)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    assert deploy.redis("ACL", "SETUSER", "default", "-hdel") == "OK"
    try:
        assert deploy.change(cookie, 201, False, expected=503) == (503, 50301)
        unfinished = deploy.redis("HGET", prefix + "meta", "inFlight")
        assert unfinished and deploy.redis("XLEN", stream) == 1
        assert deploy.redis("HGET", prefix + "user:101", "201") == "1"
        assert deploy.http("/blog/get?blogId=201", cookie, allowed=(503,))[0] == 503
        deploy.stop(crash=True)
    finally:
        assert deploy.redis("ACL", "SETUSER", "default", "+hdel") == "OK"
    deploy.compose("kill", "-s", "SIGKILL", "redis", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    deploy.compose("up", "-d", "--wait", "redis", stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    assert deploy.redis("HGET", prefix + "meta", "inFlight") == unfinished
    maintenance(deploy, "recover")
    serve(deploy, cookie)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    assert deploy.state(cookie, 201, False) == 0
    reconcile(deploy.sql, deploy.redis, epoch, expected)
    print("Lua failure after XADD returned 50301; app and Redis SIGKILL preserved and repaired the journal",
          flush=True)
