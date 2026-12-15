"""Real single-event replay and crash scenarios used by verify_s4.py."""
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
import re
import socket
import subprocess

from reconcile_s3 import redis_pairs, verify_sets
from verify_s3 import ROOT, until


@contextmanager
def interrupted_at(deploy, cookie, source, marker, serve):
    with socket.socket() as address:
        address.bind(("127.0.0.1", 0))
        port = address.getsockname()[1]
    deploy.stop()
    option = f"-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:{port}"
    inherited = deploy.env.get("JAVA_TOOL_OPTIONS")
    deploy.env["JAVA_TOOL_OPTIONS"] = f"{inherited} {option}" if inherited else option
    try:
        serve(deploy, cookie)
    finally:
        if inherited is None:
            del deploy.env["JAVA_TOOL_OPTIONS"]
        else:
            deploy.env["JAVA_TOOL_OPTIONS"] = inherited
    path = ROOT / "src/main/java" / Path(source.replace(".", "/") + ".java")
    [line] = [i for i, text in enumerate(path.read_text().splitlines(), 1) if marker in text]
    log = deploy.args.logs / f"debugger-{source.rsplit('.', 1)[1]}-{line}.log"
    java = Path(deploy.env["JAVA_HOME"]) / "bin/java"
    with log.open("w") as output, subprocess.Popen(
            [java, ROOT / "scripts/StopAtLine.java", str(port), source, str(line)],
            stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT) as debugger:
        def reached(message):
            return message in log.read_text() or (
                debugger.poll() is not None and fail(log.read_text()))

        try:
            until(lambda: reached("breakpoint armed"))
            yield lambda: until(lambda: reached("breakpoint hit"))
        finally:
            debugger.stdin.close()
            debugger.wait(timeout=10)


def fail(message):
    raise AssertionError(message)


def stream_events(deploy, stream, epoch):
    for entry_id, fields in deploy.redis("XRANGE", stream, "-", "+"):
        values = dict(zip(fields[::2], fields[1::2]))
        event_time = datetime.fromtimestamp(int(values["time"]) / 1000, timezone.utc).replace(tzinfo=None)
        yield dict(userId=values["user"], blogId=values["blog"], version=entry_id.split("-")[0],
                   type="INCR" if values["like"] == "1" else "DECR", eventTime=event_time.isoformat(),
                   schemaVersion=1, epoch=epoch)


def verify_single(deploy, cookie, expected, serve, publish, topic_end, group_offset):
    epoch = deploy.env["LIKEFLOW_S4_EPOCH"]
    prefix = f"likeflow:s4:{epoch}:"
    stream = prefix + "outbox"
    deploy.env["LIKEFLOW_S4_CONSUME_BATCH_SIZE"] = "1"
    deploy.env["LOGGING_LEVEL_COM_LIKEFLOW_THUMB_CONFIG"] = "DEBUG"
    offset = topic_end(deploy, "thumb-topic")
    until(lambda: group_offset(deploy) >= offset, seconds=30)
    with interrupted_at(deploy, cookie, "com.likeflow.thumb.config.ThumbConsumerConfig",
                        'log.debug("Committed or covered thumb event', serve) as paused:
        deploy.change(cookie, 201, True)
        paused()
        like_version = deploy.redis("HGET", prefix + "meta", "sequence")
        thumb_id = deploy.sql("SELECT id FROM thumb WHERE userId=101 AND blogId=201")
        assert thumb_id
        assert deploy.sql("SELECT thumbCount FROM blog WHERE id=201") == "1"
        assert group_offset(deploy) == offset
        deploy.stop(crash=True)
    serve(deploy, cookie)
    until(lambda: group_offset(deploy) > offset, seconds=30)
    assert deploy.sql("SELECT id FROM thumb WHERE userId=101 AND blogId=201") == thumb_id
    assert deploy.sql("SELECT thumbCount FROM blog WHERE id=201") == "1"
    replay = dict(userId="101", blogId="201", version=like_version, type="INCR",
                  eventTime="2026-12-15T00:00:00", schemaVersion=1, epoch=epoch)
    offset = topic_end(deploy, "thumb-topic")
    publish(deploy, f"{epoch}:{like_version}", replay)
    until(lambda: group_offset(deploy) > offset, seconds=30)
    assert deploy.sql("SELECT id FROM thumb WHERE userId=101 AND blogId=201") == thumb_id
    assert deploy.sql("SELECT thumbCount FROM blog WHERE id=201") == "1"

    deploy.change(cookie, 201, False)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    previous = deploy.redis("HGET", prefix + "meta", "published")
    with interrupted_at(deploy, cookie, "com.likeflow.thumb.service.mq.ThumbOutbox",
                        "var result = messages.size() == 1", serve) as paused:
        deploy.change(cookie, 201, True)
        paused()
        deploy.change(cookie, 201, False)
        assert deploy.redis("HGET", prefix + "meta", "published") == previous
        assert deploy.sql("SELECT COUNT(*) FROM thumb WHERE blogId=201") == "0"
        like, undo = list(stream_events(deploy, stream, epoch))
        deploy.stop(crash=True)
    offset = topic_end(deploy, "thumb-topic")
    for event in (undo, like):
        publish(deploy, f"{epoch}:{event['version']}", event)
    serve(deploy, cookie)
    until(lambda: group_offset(deploy) >= offset + 2, seconds=30)
    until(lambda: deploy.redis("XLEN", stream) == 0)
    assert deploy.sql(f"SELECT version,target FROM thumb_event_watermark WHERE epoch='{epoch}' "
                      "AND userId=101 AND blogId=201") == f"{undo['version']}\t0"
    verify_sets(deploy.sql, redis_pairs(deploy.redis, prefix), expected)
    print("Single-event duplicate, new undo before old like, pre-send crash, and DB commit before ACK verified",
          flush=True)


def verify_batch(deploy, cookie, expected, serve, publish, topic_end, group_offset):
    epoch = deploy.env["LIKEFLOW_S4_EPOCH"]
    prefix = f"likeflow:s4:{epoch}:"
    stream = prefix + "outbox"
    deploy.env["LIKEFLOW_S4_CONSUME_BATCH_SIZE"] = "16"
    deploy.env["LOGGING_LEVEL_COM_LIKEFLOW_THUMB_LISTENER_THUMB"] = "DEBUG"
    second = deploy.login(102)
    other_blog = next(iter(expected))[1]
    with interrupted_at(deploy, cookie, "com.likeflow.thumb.service.mq.ThumbOutbox",
                        "var result = messages.size() == 1", serve) as paused:
        deploy.change(cookie, 201, True)
        paused()
        deploy.change(second, other_blog, True)
        first, second_event = list(stream_events(deploy, stream, epoch))
        deploy.stop(crash=True)

    deploy.sql(f"UPDATE blog SET thumbCount=2147483647 WHERE id={other_blog}")
    offset = topic_end(deploy, "thumb-topic")
    try:
        publish(deploy, f"{epoch}:{first['version']}", first)
        publish(deploy, f"{epoch}:{second_event['version']}", second_event)
        publish(deploy, "s4-malformed-fixture", {"bad": True})
        serve(deploy, cookie)
        log = deploy.args.logs / "app.log"
        until(lambda: "Expected 2 affected rows, got 1" in log.read_text(), seconds=30)
        assert deploy.sql("SELECT userId,blogId FROM thumb") == f"101\t{other_blog}"
        assert deploy.sql("SELECT thumbCount FROM blog WHERE id=201") == "0"
        assert deploy.sql(f"SELECT COUNT(*) FROM thumb_event_watermark WHERE epoch='{epoch}' AND version>0") == "0"
    finally:
        deploy.sql(f"UPDATE blog SET thumbCount=1 WHERE id={other_blog}")
    until(lambda: group_offset(deploy) >= offset + 3, seconds=35)
    until(lambda: deploy.redis("XLEN", stream) == 0, seconds=65)
    verify_sets(deploy.sql, redis_pairs(deploy.redis, prefix),
                expected | {(101, 201), (102, other_blog)})
    assert any("Thumb consumption failed batch size=" in line and "s4-malformed-fixture" in line
               and f"{epoch}:{first['version']}" in line and f"{epoch}:{second_event['version']}" in line
               for line in log.read_text().splitlines())
    assert "Invalid thumb message key=s4-malformed-fixture" in log.read_text()
    print("True Broker batch: two MySQL inserts and CASE counters rolled back together with watermarks; retry settled",
          flush=True)

    with interrupted_at(deploy, cookie, "com.likeflow.thumb.service.mq.ThumbOutbox",
                        "var result = messages.size() == 1", serve) as paused:
        deploy.change(cookie, 201, False)
        paused()
        deploy.change(second, 201, True)
        swap = list(stream_events(deploy, stream, epoch))
        deploy.stop(crash=True)
    for event in swap:
        publish(deploy, f"{epoch}:{event['version']}", event)
    serve(deploy, cookie)
    until(lambda: deploy.redis("XLEN", stream) == 0, seconds=40)
    verify_sets(deploy.sql, redis_pairs(deploy.redis, prefix),
                expected | {(102, 201), (102, other_blog)})
    assert re.search(r"S4 committed time=\d+ pairs=2 insert=1 delete=1 blogs=0", log.read_text())
    print("Single-blog replacement committed two detail changes and no count update", flush=True)
