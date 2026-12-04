#!/usr/bin/env python3
"""Exercise LikeFlow with real sessions and compare the final relationship set with MySQL."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
import math
import random
import re
import subprocess
import threading
import time
from collections import defaultdict


def request(connection, path, cookie=None, blog=None):
    headers = {"Cookie": cookie} if cookie else {}
    method, body = "GET", None
    if blog is not None:
        method = "POST"
        body = json.dumps({"blogId": str(blog)})
        headers["Content-Type"] = "application/json"
    connection.request(method, "/api" + path, body, headers)
    response = connection.getresponse()
    data = json.loads(response.read())
    if response.status != 200 or data["code"] != 0:
        raise RuntimeError(f"{method} {path}: HTTP {response.status} / code {data['code']}")
    return data["data"], response.getheader("Set-Cookie")


def percentiles(times):
    ordered = sorted(times)
    return {f"p{p}_ms": round(ordered[math.ceil(len(ordered) * p / 100) - 1] * 1000, 3)
            for p in (50, 95, 99)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, help="new, empty likeflow_bench_* schema")
    parser.add_argument("--mysql-host", default="127.0.0.1")
    parser.add_argument("--mysql-port", type=int, default=33316)
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--app-port", type=int, default=9199)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 8, 32])
    parser.add_argument("--warmup", type=float, default=30)
    parser.add_argument("--seconds", type=float, default=120)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--cooldown", type=float, default=2)
    args = parser.parse_args()
    if not re.fullmatch(r"likeflow_bench_[a-zA-Z0-9_]+", args.db):
        parser.error("--db must start with likeflow_bench_")
    if (min(args.concurrency) < 1 or max(args.concurrency) > 1000 or args.seconds <= 0
            or args.warmup < 0 or args.cooldown < 0 or args.rounds < 1):
        parser.error("invalid duration, concurrency or round count")

    def sql(query):
        result = subprocess.run(["mysql", "--protocol=TCP", "--batch", "--skip-column-names",
                                 "-h", args.mysql_host, "-P", str(args.mysql_port), "-u", args.mysql_user,
                                 args.db], input=query, text=True, check=True, stdout=subprocess.PIPE)
        return result.stdout.strip()

    if sql("SHOW TABLES"):
        parser.error("--db must be freshly created and empty")
    root = Path(__file__).resolve().parents[1]
    sql((root / "sql/create_table.sql").read_text())
    reconciliation = (root / "sql/reconcile.sql").read_text()
    sql("INSERT INTO user (id,username) VALUES " +
        ",".join(f"({i},'bench-{i}')" for i in range(1, 1001)) + ";"
        "INSERT INTO blog (id,userId,title,content) VALUES " +
        ",".join(f"({i},1,'bench-{i}','LikeFlow benchmark')" for i in range(1, 101)) + ";")

    cookies = {}
    with closing(HTTPConnection("127.0.0.1", args.app_port, timeout=15)) as connection:
        for user in range(1, 1001):
            data, cookie = request(connection, f"/user/login?userId={user}")
            if data["id"] != str(user) or not cookie:
                raise RuntimeError("unexpected login response")
            cookies[user] = cookie.split(";", 1)[0]

    def status():
        counters = dict(line.split("\t") for line in sql("""
SHOW GLOBAL STATUS WHERE Variable_name IN ('Com_select','Com_insert','Com_delete','Com_update',
 'Com_commit','Innodb_row_lock_waits','Innodb_row_lock_time');
""").splitlines())
        if len(counters) != 7:
            raise RuntimeError(f"missing MySQL status counters: {list(counters)}")
        return counters

    def run_case(workload, pattern, concurrency, round_number):
        phases = threading.Barrier(concurrency + 1, timeout=max(30, args.warmup + args.seconds + 30))

        def worker(index):
            rng = random.Random(42 + index)
            users = list(range(index + 1, 1001, concurrency))
            liked = set()
            samples = defaultdict(list)
            with closing(HTTPConnection("127.0.0.1", args.app_port, timeout=15)) as connection:
                for duration, measure in ((args.warmup, False), (args.seconds, True)):
                    phases.wait()
                    deadline = time.monotonic() + duration
                    while time.monotonic() < deadline:
                        user = rng.choice(users)
                        blog = 1 if pattern == "hot" else rng.randint(1, 100)
                        pair = user, blog
                        read = workload == "read" or (workload == "mixed" and rng.random() < 0.8)
                        start = time.monotonic()
                        if read:
                            data, _ = request(connection, f"/blog/get?blogId={blog}", cookies[user])
                            if data["hasThumb"] is not (pair in liked):
                                raise RuntimeError("unexpected hasThumb")
                        else:
                            action = "undo" if pair in liked else "do"
                            data, _ = request(connection, f"/thumb/{action}", cookies[user], blog)
                            if data is not True:
                                raise RuntimeError("write did not change state")
                            liked.symmetric_difference_update({pair})
                        if measure:
                            samples["read" if read else "write"].append(time.monotonic() - start)
                    phases.wait()
            return liked, samples

        try:
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                def run_worker(index):
                    try:
                        return worker(index)
                    except Exception:
                        phases.abort()
                        raise

                jobs = [pool.submit(run_worker, i) for i in range(concurrency)]
                phases.wait()
                phases.wait()
                before = status()
                started_at = time.time()
                cpu_start = time.process_time()
                start = time.monotonic()
                phases.wait()
                phases.wait()
                elapsed = time.monotonic() - start
                driver_cores = (time.process_time() - cpu_start) / elapsed
                after = status()
                results = [job.result() for job in jobs]
        except threading.BrokenBarrierError:
            for job in jobs:
                job.result()
            raise

        expected = set().union(*(liked for liked, _ in results))
        actual = {tuple(map(int, row.split("\t"))) for row in sql(
            "SELECT userId,blogId FROM thumb").splitlines()}
        if actual != expected or sql(reconciliation):
            raise RuntimeError("SQL reconciliation failed")
        record = dict(workload=workload, pattern=pattern, concurrency=concurrency, round=round_number,
                      started_at=started_at, seconds=round(elapsed, 3), final_relationships=len(actual), discrepancies=0,
                      errors=0, conflicts=0, driver_cores=round(driver_cores, 3),
                      mysql_delta={name: int(after[name]) - int(before[name]) for name in before})
        for kind in ("read", "write"):
            times = [t for _, samples in results for t in samples[kind]]
            record[kind] = {"requests": len(times), "rps": round(len(times) / elapsed, 2)}
            if times:
                record[kind].update(percentiles(times))
        print(json.dumps(record), flush=True)
        # Reset through the application so cached relationships are invalidated as well.
        with closing(HTTPConnection("127.0.0.1", args.app_port, timeout=15)) as connection:
            for user, blog in sorted(expected):
                value, _ = request(connection, "/thumb/undo", cookies[user], blog)
                if value is not True:
                    raise RuntimeError("could not reset benchmark relationship")
        if sql("SELECT userId,blogId FROM thumb") or sql(reconciliation):
            raise RuntimeError("benchmark reset did not reconcile")
        time.sleep(args.cooldown)

    print(json.dumps({"users": 1000, "blogs": 100, "seed": 42, "initial_relationships": 0,
                      "warmup_s": args.warmup, "sample_s": args.seconds,
                      "rounds": args.rounds, "cooldown_s": args.cooldown}), flush=True)
    for workload in ("read", "write", "mixed"):
        for pattern in ("uniform", "hot"):
            for concurrency in args.concurrency:
                for round_number in range(1, args.rounds + 1):
                    run_case(workload, pattern, concurrency, round_number)


if __name__ == "__main__":
    main()
