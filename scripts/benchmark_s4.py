#!/usr/bin/env python3
"""Benchmark S4 writes on a fresh schema using the S3 data size and seed."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
import random
import re
import threading
import time

from benchmark import percentiles, request
from benchmark_s3 import BenchmarkDeployment
from reconcile_s4 import status, verify
from verify_s3 import ROOT, until
from verify_s4 import initialize


def benchmark(deploy, pattern):
    args = deploy.args
    deploy.provision()
    deploy.sql((ROOT / "sql/upgrade_s4.sql").read_text())
    account = deploy.env["LIKEFLOW_DB_USER"]
    deploy.sql("".join(f"GRANT INSERT, UPDATE ON {deploy.schema}.{table} TO '{account}'@'%';"
                       for table in ("thumb_active_epoch", "thumb_event_watermark")))
    deploy.sql("INSERT INTO user (id,username) VALUES " +
               ",".join(f"({i},'bench-{i}')" for i in range(1, 1001)) + ";" +
               "INSERT INTO blog (id,userId,title,content) VALUES " +
               ",".join(f"({i},1,'bench-{i}','LikeFlow benchmark')" for i in range(1, 101)) + ";")
    epoch = initialize(deploy)
    deploy.env.update(LIKEFLOW_S4_WRITES="true", LOGGING_LEVEL_COM_LIKEFLOW_THUMB_LISTENER_THUMB="DEBUG")
    deploy.app()
    cookies = {}
    with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
        for user in range(1, 1001):
            data, cookie = request(conn, f"/user/login?userId={user}")
            assert int(data["id"]) == user
            cookies[user] = cookie.split(";", 1)[0]
    until(lambda: deploy.http("/blog/get?blogId=1", cookies[1], allowed=(200, 503))[0] == 200)

    windows = []
    barrier = threading.Barrier(args.concurrency, action=lambda: windows.append((time.monotonic(), time.time())))

    def load(worker):
        users = list(range(worker + 1, 1001, args.concurrency))
        rng = random.Random(42 + worker)
        expected = set()
        latencies = []
        accepted, rejected = 0, 0
        try:
            with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
                for index, duration in enumerate((args.warmup, args.seconds)):
                    barrier.wait(timeout=30)
                    end = windows[index][0] + duration
                    while time.monotonic() < end:
                        pair = (rng.choice(users), 1 if pattern == "hot" else rng.randrange(1, 101))
                        action = "undo" if pair in expected else "do"
                        headers = {"Cookie": cookies[pair[0]], "Content-Type": "application/json"}
                        start = time.monotonic()
                        conn.request("POST", f"/api/thumb/{action}", json.dumps({"blogId": str(pair[1])}), headers)
                        reply = conn.getresponse()
                        result = json.loads(reply.read())
                        if (reply.status, result["code"]) == (200, 0):
                            expected.symmetric_difference_update({pair})
                            if index:
                                accepted += 1
                                latencies.append(time.monotonic() - start)
                        elif (reply.status, result["code"]) == (503, 50300):
                            rejected += int(index == 1)
                        else:
                            raise AssertionError((reply.status, result))
        except BaseException:
            barrier.abort()
            raise
        return expected, latencies, accepted, rejected

    samples = []
    stopped = threading.Event()

    def sample():
        while not stopped.is_set():
            detail = status(deploy.sql, deploy.redis, epoch)
            if len(windows) == 2:
                samples.append(detail)
            stopped.wait(1)

    with ThreadPoolExecutor(max_workers=args.concurrency + 1) as pool:
        monitor = pool.submit(sample)
        futures = [pool.submit(load, index) for index in range(args.concurrency)]
        try:
            reports = [future.result() for future in futures]
            last_request = time.monotonic()
            until(lambda: deploy.redis("XLEN", f"likeflow:s4:{epoch}:outbox") == 0, seconds=90)
            drained = time.monotonic()
        finally:
            stopped.set()
        monitor.result()
    expected = set().union(*(report[0] for report in reports))
    checked = verify(deploy.sql, deploy.redis, epoch, expected)
    elapsed = last_request - windows[1][0]
    min_time = windows[1][1] * 1000
    max_time = min_time + elapsed * 1000
    log = (args.logs / "app.log").read_text()
    pattern_commit = r"S4 committed time=(\d+) pairs=\d+ insert=(\d+) delete=(\d+) blogs=\d+"
    committed = [(int(at), int(ins), int(dele)) for at, ins, dele in re.findall(pattern_commit, log)
                 if min_time <= int(at) <= max_time]
    accepted = sum(report[2] for report in reports)
    actual = sum(ins + dele for _, ins, dele in committed)
    latencies = [value for report in reports for value in report[1]]
    return dict(pattern=pattern, concurrency=args.concurrency, warmup=args.warmup, elapsed_s=round(elapsed, 3),
                accepted=accepted, accepted_rps=round(accepted / elapsed, 2), http=percentiles(latencies),
                pressure_rejections=sum(report[3] for report in reports), mysql_commits=len(committed),
                physical_changes=actual, physical_changes_rps=round(actual / elapsed, 2),
                peak_pending=max(sample["pending"] for sample in samples),
                peak_oldest_ms=max(sample["oldest_ms"] for sample in samples),
                catchup_s=round(drained - last_request, 3), relationships=checked["relationships"],
                reconciliation_s=round(time.monotonic() - drained, 3))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--logs", required=True, type=Path)
    parser.add_argument("--nameserver", default="127.0.0.1:49876")
    parser.add_argument("--pattern", nargs="+", choices=["uniform", "hot"], default=["uniform", "hot"])
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--port", type=int, default=41929)
    args = parser.parse_args()
    args.slice_millis = 250
    root_logs = args.logs
    for pattern in args.pattern:
        args.logs = root_logs / pattern
        args.logs.mkdir(parents=True, exist_ok=False)
        deploy = BenchmarkDeployment(args)
        try:
            print(json.dumps(benchmark(deploy, pattern)), flush=True)
        finally:
            deploy.stop()


if __name__ == "__main__":
    main()
