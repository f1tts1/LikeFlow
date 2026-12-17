#!/usr/bin/env python3
"""Check S6 monitoring and fault behavior in a disposable, seeded Compose deployment."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
import math
import subprocess
import time
from urllib.parse import urlencode

from reconcile_s4 import status
from verify_s3 import until
from verify_s5_cluster import Cluster


def http(port, path, method="GET", cookie=None, body=None):
    headers = {"Cookie": cookie} if cookie else {}
    if body is not None:
        headers["Content-Type"] = "application/json"
    with closing(HTTPConnection("127.0.0.1", port, timeout=8)) as connection:
        connection.request(method, path, body, headers)
        with connection.getresponse() as reply:
            return reply.status, reply.read(), reply.getheaders()


def values(args, expression):
    code, raw, _ = http(args.prometheus_port, "/api/v1/query?" + urlencode({"query": expression}))
    assert code == 200, raw
    result = json.loads(raw)
    assert result["status"] == "success", result
    return [float(row["value"][1]) for row in result["data"]["result"]
            if math.isfinite(float(row["value"][1]))]


def deliveries(args):
    code, raw, _ = http(args.receiver_port, "/alerts")
    assert code == 200, raw
    return json.loads(raw)


def alert_marker(args):
    return max((event["sequence"] for event in deliveries(args)), default=0)


def alert(args, name, state, since, instance=None):
    return any(event["sequence"] > since and rule["status"] == state
               and rule["labels"]["alertname"] == name
               and (instance is None or rule["labels"].get("instance") == instance)
               for event in deliveries(args) for rule in event["alerts"])


def monitoring(cluster, args):
    cluster.drained(set())
    assert http(args.port, "/actuator/prometheus")[0] == 404
    until(lambda: values(args, 'sum(up{job="likeflow"})') == [2.0], seconds=40)
    initial_success = sum(values(args, "thumb_success_count_total"))
    initial_failure = sum(values(args, "thumb_failure_count_total"))
    initial_accepted = sum(values(args, 'likeflow_thumb_requests_total{outcome="accepted"}'))
    _, cookie = cluster.node("app-a", "/user/login?userId=101")
    assert cluster.node("app-b", "/thumb/do", cookie, "POST", "201")[0] is True
    cluster.node("app-a", "/thumb/do", cookie, "POST", "201", code=40900)
    assert cluster.node("app-a", "/thumb/undo", cookie, "POST", "201")[0] is True
    cluster.drained(set())
    until(lambda: values(args, "sum(thumb_success_count_total)") == [initial_success + 1], seconds=25)
    assert values(args, "sum(thumb_failure_count_total)") == [initial_failure + 1]
    assert values(args, 'sum(likeflow_thumb_requests_total{outcome="accepted"})') == [initial_accepted + 2]
    assert values(args, 'sum(likeflow_thumb_commit_age_seconds_count)')[0] > 0
    until(lambda: values(args, "max(likeflow_thumb_broker_pending)") == [0.0], seconds=30)
    assert values(args, "max(likeflow_thumb_broker_dlq_retained)") == [0.0]
    assert values(args, 'sum(http_server_requests_seconds_bucket{le="+Inf",method="POST"})')[0] >= 3
    print("Both targets scraped; legacy counts, do/undo outcomes and HTTP/commit histograms verified.", flush=True)
    def no_previous_app_alerts():
        code, raw, _ = http(args.alertmanager_port, "/api/v2/alerts")
        assert code == 200, raw
        return all(item["labels"]["alertname"] != "LikeFlowAppTargetDown" for item in json.loads(raw))
    until(no_previous_app_alerts, seconds=90)
    alert_start = alert_marker(args)
    cluster.compose("stop", "app-a")
    try:
        until(lambda: alert(args, "LikeFlowAppTargetDown", "firing", alert_start, "app-a:9200"), seconds=55)
        assert cluster.node("app-b", "/user/get/login", cookie)[0]["id"] == "101"
    finally:
        cluster.ready("app-a")
    until(lambda: alert(args, "LikeFlowAppTargetDown", "resolved", alert_start, "app-a:9200"), seconds=55)
    print("Alertmanager delivered firing and resolved while the surviving instance served the original Cookie.", flush=True)

    cluster.compose("stop", "prometheus", "alert-receiver")
    try:
        assert cluster.node("app-a", "/thumb/do", cookie, "POST", "201")[0] is True
        cluster.drained({(101, 201)})
        assert cluster.node("app-b", "/thumb/undo", cookie, "POST", "201")[0] is True
        cluster.drained(set())
    finally:
        cluster.ready("prometheus", "alert-receiver")
    print("Prometheus and webhook downtime did not affect durable admission or settlement.", flush=True)


def broker_failure(cluster, args):
    cluster.drained(set())
    _, cookie = cluster.node("app-a", "/user/login?userId=101")
    _, other = cluster.node("app-b", "/user/login?userId=102")
    alert_start = alert_marker(args)
    cluster.compose("stop", "broker")
    start = time.monotonic()
    try:
        assert cluster.node("app-a", "/thumb/do", cookie, "POST", "201")[0] is True
        until(lambda: values(args, 'sum(likeflow_thumb_circuit_transitions_total{dependency="broker_publish",state="open"})'), seconds=35)
        until(lambda: alert(args, "LikeFlowOutboxPressure", "firing", alert_start), seconds=40)
        until(lambda: status(cluster.sql, cluster.redis, cluster.epoch)["oldest_ms"] >= 30_000, seconds=40)
        cluster.node("app-b", "/thumb/do", other, "POST", "201", code=50300)
    finally:
        cluster.ready("broker")
    restored = time.monotonic()
    cluster.drained({(101, 201)})
    until(lambda: values(args, 'sum(likeflow_thumb_circuit_transitions_total{dependency="broker_publish",state="half_open"})'),
          seconds=35)
    until(lambda: alert(args, "LikeFlowOutboxPressure", "resolved", alert_start), seconds=60)
    assert cluster.node("app-a", "/thumb/undo", cookie, "POST", "201")[0] is True
    cluster.drained(set())
    print(f"Broker circuit, durable admission, age rejection, half-open and alert recovery: "
          f"{time.monotonic() - start:.2f}s total, {time.monotonic() - restored:.2f}s after Broker start.", flush=True)


def database_failure(cluster, args):
    cluster.drained(set())
    _, cookie = cluster.node("app-a", "/user/login?userId=101")
    prefix = f"likeflow:s4:{cluster.epoch}:meta"
    before = cluster.redis("HGET", prefix, "sequence")
    command = [*cluster.command, "exec", "-T", "mysql", "sh", "-c",
               'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -NB --unbuffered likeflow']
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as connection:
        connection.stdin.write("LOCK TABLES blog WRITE; SELECT 'locked';\n")
        connection.stdin.flush()
        assert connection.stdout.readline().strip() == "locked"
        started = time.monotonic()
        try:
            for _ in range(5):
                cluster.node("app-a", "/thumb/do", cookie, "POST", "201", code=50300)
            elapsed = time.monotonic() - started
            assert elapsed < 18, elapsed
            until(lambda: values(args, 'sum(likeflow_thumb_circuit_transitions_total{dependency="blog_db",state="open"})'), seconds=25)
            cluster.node("app-a", "/thumb/do", cookie, "POST", "201", code=50300)
            assert cluster.redis("HGET", prefix, "sequence") == before
        finally:
            connection.stdin.write("UNLOCK TABLES;\n")
            connection.stdin.close()
            assert connection.wait(timeout=10) == 0
    time.sleep(5.1)
    assert cluster.node("app-a", "/thumb/do", cookie, "POST", "201")[0] is True
    cluster.drained({(101, 201)})
    until(lambda: values(args, 'sum(likeflow_thumb_circuit_transitions_total{dependency="blog_db",state="half_open"})'),
          seconds=30)
    assert cluster.node("app-a", "/thumb/undo", cookie, "POST", "201")[0] is True
    cluster.drained(set())
    print(f"Five real MySQL lock timeouts in {elapsed:.2f}s, open-circuit refusal before Redis, successful half-open.",
          flush=True)



def redis_failure(cluster, args):
    cluster.drained(set())
    _, cookie = cluster.node("app-a", "/user/login?userId=101")
    key = f"likeflow:s4:{cluster.epoch}:meta"
    before = cluster.redis("HGET", key, "sequence")
    cluster.compose("stop", "redis")
    try:
        code, served, _ = http(args.port, "/api/blog/list")
        assert code == 200 and all(blog["hasThumb"] is None for blog in json.loads(served)["data"])
        code, refused, _ = http(args.port, "/api/thumb/do", "POST", cookie, '{"blogId":"201"}')
        assert code in (500, 503) and json.loads(refused)["code"] in (50001, 50300, 50301)
    finally:
        cluster.ready("redis")
    assert cluster.redis("HGET", key, "sequence") == before
    assert cluster.node("app-b", "/user/get/login", cookie)[0]["id"] == "101"
    assert cluster.node("app-b", "/thumb/do", cookie, "POST", "201")[0] is True
    cluster.drained({(101, 201)})
    assert cluster.node("app-a", "/thumb/undo", cookie, "POST", "201")[0] is True
    cluster.drained(set())
    print("Redis unavailable: anonymous read retained unknown personal state; authenticated write did not reach Lua.",
          flush=True)


def rate_limit(cluster, args):
    cluster.drained(set())
    users = range(2101, 2293)
    cluster.sql("INSERT IGNORE INTO user (id, username) VALUES " +
                ",".join(f"({uid},'s6-rate-{uid}')" for uid in users))
    cookies = {}
    for uid in users:
        code, body, headers = http(args.port, f"/api/user/login?userId={uid}")
        assert code == 200 and json.loads(body)["data"]["id"] == str(uid)
        cookies[uid] = next(value.split(";", 1)[0] for name, value in headers if name.lower() == "set-cookie")
    key = f"likeflow:s4:{cluster.epoch}:meta"
    before = int(cluster.redis("HGET", key, "sequence"))
    prior = len(cluster.compose("logs", "web").splitlines())

    def post(uid):
        code, data, headers = http(args.port, "/api/thumb/do", "POST", cookies[uid], '{"blogId":"201"}')
        result = json.loads(data)
        if code == 200:
            assert result["code"] == 0 and result["data"] is True
        elif code == 429:
            assert result["code"] == 42900, result
            assert any(name.lower() == "retry-after" for name, _ in headers)
        else:
            assert code == 503 and result["code"] == 50300, (code, result)
        return uid, code

    with ThreadPoolExecutor(max_workers=48) as pool:
        responses = dict(pool.map(post, users))
    expected = {(uid, 201) for uid, code in responses.items() if code == 200}
    rejected = sum(code == 429 for code in responses.values())
    assert expected and rejected
    assert int(cluster.redis("HGET", key, "sequence")) - before == len(expected)
    cluster.drained(expected)
    logs = cluster.compose("logs", "web").splitlines()[prior:]
    assert sum("POST /api/thumb/do 429 upstream=- limit=REJECTED" in line for line in logs) == rejected
    for uid, _ in expected:
        cluster.node("app-a", "/thumb/undo", cookies[uid], "POST", "201")
    assert http(args.port, "/api/blog/list")[0] == 200
    cluster.drained(set())
    print(f"Gateway rejected {rejected} of {len(responses)} posts; {len(expected)} admissions and sequence increments; "
          f"{len(responses) - len(expected) - rejected} other known rejections.",
          flush=True)


def offline(cluster, *options):
    cluster.compose("run", "--rm", "--no-deps", "app-a", "--spring.main.web-application-type=none",
                    "--likeflow.s4.writes=false", *options)


def reconcile_alert(cluster, args):
    cluster.drained(set())
    since = alert_marker(args)
    cluster.sql("UPDATE blog SET thumbCount=7 WHERE id=201")
    try:
        cluster.redis("HDEL", f"likeflow:s4:{cluster.epoch}:meta", "lastInspection")
        until(lambda: alert(args, "LikeFlowReconcileDifference", "firing", since), seconds=100)
    finally:
        cluster.compose("stop", "app-a", "app-b")
        offline(cluster, "--likeflow.s4.action=repair-counts")
        cluster.ready("app-a", "app-b")
    cluster.drained(set())
    print("Stable count drift triggered Alertmanager; maintenance restored the independent expected set.", flush=True)


def dead_letter_alert(cluster, args):
    cluster.drained(set())
    _, cookie = cluster.node("app-a", "/user/login?userId=101")
    since = alert_marker(args)
    until(lambda: values(args, "max(likeflow_thumb_broker_dlq_retained)"), seconds=35)
    prior = values(args, "max(likeflow_thumb_broker_dlq_retained)")[0]
    prefix = f"likeflow:s4:{cluster.epoch}:"
    cluster.sql("UPDATE blog SET thumbCount=2147483647 WHERE id=201")
    try:
        assert cluster.node("app-a", "/thumb/do", cookie, "POST", "201")[0] is True
        until(lambda: any(v > prior for v in values(args, "max(likeflow_thumb_broker_dlq_retained)")), seconds=110)
        until(lambda: alert(args, "LikeFlowNewDeadLetters", "firing", since), seconds=50)
        [(identifier, _)] = cluster.redis("XRANGE", prefix + "outbox", "-", "+")
        version = identifier.split("-", 1)[0]
        assert cluster.sql("SELECT COUNT(*) FROM thumb WHERE blogId=201") == "0"
    finally:
        cluster.compose("stop", "app-a", "app-b")
        offline(cluster, "--likeflow.s4.action=repair-counts")
    offline(cluster, "--likeflow.s4.action=redrive", f"--likeflow.s4.redrive-version={version}")
    cluster.ready("app-a", "app-b")
    cluster.drained({(101, 201)})
    assert cluster.node("app-a", "/thumb/undo", cookie, "POST", "201")[0] is True
    cluster.drained(set())
    print("True RocketMQ dead letter alerted, then offline repair and same-version redrive settled.", flush=True)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--epoch", required=True)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--redis-port", type=int, help="Use the test Redis host port for independent reconciliation")
    parser.add_argument("--prometheus-port", type=int, default=9090)
    parser.add_argument("--receiver-port", type=int, default=9081)
    parser.add_argument("--alertmanager-port", type=int, default=9093)
    parser.add_argument("--scenario", choices=("monitoring", "database", "broker", "redis", "rate", "reconcile", "dlq"), required=True)
    parser.add_argument("compose", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.compose or args.compose[0] != "--" or len(args.compose) < 2:
        parser.error("append -- followed by the command and options for your test Compose project")
    scenarios = {"monitoring": monitoring, "database": database_failure, "broker": broker_failure,
                 "redis": redis_failure, "rate": rate_limit, "reconcile": reconcile_alert, "dlq": dead_letter_alert}
    scenarios[args.scenario](Cluster(args.compose[1:], args.epoch, args.redis_port), args)


if __name__ == "__main__":
    main()
