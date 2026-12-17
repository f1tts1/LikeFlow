#!/usr/bin/env python3
"""Run one S5 HTTP benchmark sample against the benchmark profile in an isolated Compose project."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
import os
import random
import re
import threading
import time

from benchmark import percentiles, request
from reconcile_s4 import status
from verify_s5_cluster import Cluster
from verify_s3 import until


def sample(args, cluster):
    assert cluster.sql("SELECT COUNT(*) FROM thumb") == "0", "Start with empty relationships"
    cluster.sql("INSERT IGNORE INTO user(id,username) VALUES " +
                ",".join(f"({i},'bench-{i}')" for i in range(1001, 2001)) + ";\n" +
                "INSERT IGNORE INTO blog(id,userId,title,content) VALUES " +
                ",".join(f"({i},1001,'bench-{i}','LikeFlow S5')" for i in range(1001, 1101)) + ";")
    cookies = {}
    with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
        for user in range(1001, 2001):
            data, cookie = request(conn, f"/user/login?userId={user}")
            assert data["id"] == str(user)
            cookies[user] = cookie.split(";", 1)[0]

    barrier = threading.Barrier(args.concurrency + 1, action=lambda: clocks.extend((time.monotonic(), time.time())))
    clocks = []
    offset = args.warmup
    period = args.concurrency / args.rate

    def load(worker):
        rng = random.Random(42 + worker)
        users = list(range(1001 + worker, 2001, args.concurrency))
        liked = set()
        latencies = []
        counts = Counter()
        threads = set()
        missed = 0
        barrier.wait(timeout=20)
        with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
            total = int((offset + args.seconds) / period)
            for tick in range(total):
                user = rng.choice(users)
                blog = 1001 if args.pattern == "hot" else rng.randrange(1001, 1101)
                writing = rng.randrange(100) < args.write_percent
                scheduled = clocks[0] + tick * period + worker / args.rate
                remaining = scheduled - time.monotonic()
                if remaining > 0:
                    time.sleep(remaining)
                elif remaining < -period:
                    if tick * period >= offset:
                        missed += 1
                    continue
                pair = user, blog
                start = time.monotonic()
                headers = {"Cookie": cookies[user]}
                if writing:
                    headers["Content-Type"] = "application/json"
                    action = "undo" if pair in liked else "do"
                    conn.request("POST", "/api/thumb/" + action, json.dumps({"blogId": str(blog)}), headers)
                else:
                    conn.request("GET", f"/api/blog/get?blogId={blog}", headers=headers)
                with conn.getresponse() as reply:
                    result = json.loads(reply.read())
                    thread = reply.getheader("X-Request-Virtual")
                    code = (reply.status, result["code"])
                if code == (200, 0) and writing:
                    liked.symmetric_difference_update({pair})
                elif code not in {(200, 0), (503, 50300)} and not (writing and code == (429, 42900)):
                    raise AssertionError((code, result))
                if tick * period >= offset:
                    if code != (429, 42900):
                        threads.add(thread)
                    role = "write" if writing else "read"
                    counts[role, code[1]] += 1
                    latencies.append((role, code[1], time.monotonic() - start))
        return liked, counts, latencies, threads, missed

    stopped = threading.Event()
    samples = []

    def monitor():
        while not stopped.is_set():
            with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
                conn.request("GET", "/api/ready")
                with conn.getresponse() as response:
                    pools = {k: v for k, v in response.getheaders() if k.lower().startswith(("x-db-", "x-redis-"))}
                    response.read()
            detail = status(cluster.sql, cluster.redis, cluster.epoch)
            when = time.monotonic()
            if clocks and when >= clocks[0] + offset:
                samples.append(dict(detail, pools=pools))
            stopped.wait(2)

    with ThreadPoolExecutor(max_workers=args.concurrency + 1) as pool:
        observer = pool.submit(monitor)
        tasks = [pool.submit(load, worker) for worker in range(args.concurrency)]
        barrier.wait(timeout=20)
        try:
            reports = [task.result() for task in tasks]
        finally:
            stopped.set()
        end = time.monotonic()
        observer.result()
    expected = set().union(*(report[0] for report in reports))
    until(lambda: cluster.redis("XLEN", f"likeflow:s4:{cluster.epoch}:outbox") == 0, seconds=90)
    catchup = time.monotonic() - end
    drained = cluster.drained(expected)
    counters = sum((report[1] for report in reports), Counter())
    min_time = (clocks[1] + offset) * 1000
    max_time = (clocks[1] + end - clocks[0]) * 1000
    logs = cluster.compose("logs", *args.apps)
    commits = [(int(at), int(ins), int(dele)) for at, ins, dele in re.findall(
        r"S4 committed time=(\d+) pairs=\d+ insert=(\d+) delete=(\d+) blogs=\d+", logs)
               if min_time <= int(at) <= max_time]
    threads = set().union(*(report[3] for report in reports))
    assert threads == {args.virtual}
    metrics = dict(offered_rps=args.rate, warmup_s=offset, seconds=args.seconds, concurrency=args.concurrency,
                   pattern=args.pattern, apps=args.apps, write_percent=args.write_percent,
                   threads=list(threads), offered_missed=sum(report[4] for report in reports),
                   catchup_s=round(catchup, 3), reconciliation=drained,
                   measurement_batches=len(commits), physical_changes=sum(ins + dele for _, ins, dele in commits),
                   peak_pending=max((item["pending"] for item in samples), default=0),
                   peak_oldest_ms=max((item["oldest_ms"] for item in samples), default=0),
                   pool_samples=[item["pools"] for item in samples])
    for role in ("read", "write"):
        success = [sample for _, _, latencies, _, _ in reports for name, code, sample in latencies
                   if name == role and code == 0]
        metrics[role] = dict(success=counters[role, 0], unavailable=counters[role, 50300],
                             limited=counters[role, 42900], rps=round(counters[role, 0] / args.seconds, 2),
                             latency=percentiles(success) if success else {})
    print(json.dumps(metrics), flush=True)

    # Restore the same relationship baseline before the next paired sample.
    with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
        for user, blog in sorted(expected):
            for attempt in range(3):
                conn.request("POST", "/api/thumb/undo", json.dumps({"blogId": str(blog)}),
                             {"Cookie": cookies[user], "Content-Type": "application/json"})
                with conn.getresponse() as reply:
                    result = json.loads(reply.read())
                    if (reply.status, result["code"]) == (429, 42900) and attempt < 2:
                        time.sleep(1)
                        continue
                    assert (reply.status, result["code"], result["data"]) == (200, 0, True), result
                    break
    cluster.drained(set())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--epoch", required=True)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--redis-port", type=int, default=int(os.getenv("LIKEFLOW_REDIS_PORT", "0")))
    parser.add_argument("--apps", nargs="+", choices=["app-a", "app-b"], default=["app-a", "app-b"])
    parser.add_argument("--virtual", choices=["true", "false"], required=True)
    parser.add_argument("--rate", type=int, default=160)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--warmup", type=int, default=30)
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--pattern", choices=["uniform", "hot"], default="uniform")
    parser.add_argument("--write-percent", type=int, choices=range(0, 101), default=20)
    parser.add_argument("compose", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not (1 <= args.concurrency <= 1000 and args.seconds > 0 and args.warmup >= 0 and args.rate > 0):
        parser.error("invalid rate, concurrency or duration")
    if len(args.compose) < 2 or args.compose[0] != "--":
        parser.error("append -- followed by the disposable Compose command")
    sample(args, Cluster(args.compose[1:], args.epoch, args.redis_port))


if __name__ == "__main__":
    main()
