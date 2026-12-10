#!/usr/bin/env python3
"""Compare fixed S2 workloads on isolated v2/v3 deployments and reconcile every window."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import itertools
import json
import os
from pathlib import Path
import random
import re
import subprocess
import threading
import time

from benchmark import percentiles, request
from verify_s3 import Deployment, ROOT, until
from reconcile_s3 import redis_pairs, verify_sets

ACCEPTED = re.compile(r"s3 accepted seq=(\d+) time=(\d+) confirmed=(\d+) user=\d+ blog=\d+ like=(?:true|false)")
COMMITTED = re.compile(r"s3 committed seq=(\d+) first=(\d+) time=(\d+)")


class BenchmarkDeployment(Deployment):
    def sql(self, query, schema=True):
        # Use the host CLI so timing probes do not launch an exec in the server container.
        command = ["mysql", "--protocol=TCP", "-h127.0.0.1", "-P", self.env["LIKEFLOW_MYSQL_PORT"],
                   "-uroot", "-NB"]
        if schema:
            command.append(self.schema)
        return subprocess.run(command, env=dict(os.environ, MYSQL_PWD=os.environ["MYSQL_ROOT_PASSWORD"]),
                              input=query, text=True, check=True, capture_output=True).stdout.strip()

    def counters(self):
        mysql = self.sql("""
            SHOW GLOBAL STATUS WHERE Variable_name IN ('Com_select','Com_insert','Com_delete','Com_update',
            'Com_commit','Innodb_row_lock_waits','Innodb_row_lock_time');
            """)
        return {name: int(count) for name, count in (line.split() for line in mysql.splitlines())}


def run_case(deploy, workload, pattern, concurrency):
    args = deploy.args
    async_mode = not args.sync
    ddl_root = args.baseline_source if args.sync else ROOT
    deploy.provision(ddl_root / "sql/create_table.sql")
    deploy.sql("INSERT INTO user (id,username) VALUES " +
               ",".join(f"({i},'bench-{i}')" for i in range(1, 1001)) + ";"
               "INSERT INTO blog (id,userId,title,content) VALUES " +
               ",".join(f"({i},1,'bench-{i}','LikeFlow benchmark')" for i in range(1, 101)) + ";")
    if async_mode:
        deploy.env["LOGGING_LEVEL_COM_LIKEFLOW_THUMB_SERVICE_FLUSH"] = "DEBUG"
        deploy.env["LOGGING_LEVEL_COM_LIKEFLOW_THUMB_JOB"] = "DEBUG"
        deploy.app(init=True)
    deploy.app(writes=True)
    cookies = {}
    with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
        for user in range(1, 1001):
            data, cookie = request(conn, f"/user/login?userId={user}")
            assert data["id"] == str(user)
            cookies[user] = cookie.split(";", 1)[0]
    before = deploy.counters()
    timeline = {}
    sync = threading.Barrier(concurrency, action=lambda: timeline.update(
        start=time.monotonic(), wall=time.time()))
    host_before = time.time()
    redis_time = deploy.redis("TIME")
    clock_offset = float(redis_time[0]) + float(redis_time[1]) / 1e6 - (host_before + time.time()) / 2
    cpu_start = time.process_time()

    def drive(index):
        rng = random.Random(42 + index)
        users = list(range(index + 1, 1001, concurrency))
        liked = set()
        reads, writes = [], []
        with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
            for duration, measure in ((args.warmup, False), (args.seconds, True)):
                sync.wait(timeout=30)
                deadline = timeline["start"] + duration
                while time.monotonic() < deadline:
                    user = rng.choice(users)
                    blog = 1 if pattern == "hot" else rng.randint(1, 100)
                    pair = user, blog
                    read = workload == "read" or (workload == "mixed" and rng.random() < .8)
                    start = time.monotonic()
                    if read:
                        data, _ = request(conn, f"/blog/get?blogId={blog}", cookies[user])
                        assert data["hasThumb"] is (pair in liked)
                    else:
                        action = "undo" if pair in liked else "do"
                        result, _ = request(conn, f"/thumb/{action}", cookies[user], blog)
                        assert result is True
                        liked.symmetric_difference_update({pair})
                    if measure:
                        (reads if read else writes).append(time.monotonic() - start)
        return liked, reads, writes

    def worker(index):
        try:
            return drive(index)
        except Exception:
            sync.abort()
            raise

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        jobs = [pool.submit(worker, i) for i in range(concurrency)]
        results = [job.result() for job in jobs]
    stopped = time.monotonic()
    process_sample = subprocess.check_output(
        ["ps", "-o", "rss=,time=", "-p", str(deploy.process.pid)], text=True).strip().split()
    elapsed = stopped - timeline["start"]
    driver_cpu = (time.process_time() - cpu_start) / (elapsed + args.warmup)
    if async_mode:
        until(deploy.drained, 60)
    drained = time.monotonic()
    after = deploy.counters()
    expected = set().union(*(result[0] for result in results))
    realtime = redis_pairs(deploy.redis, deploy.prefix) if async_mode else expected
    verify_sets(deploy.sql, realtime, expected)
    reconciled = time.monotonic()
    measures = {}
    for label, pos in (("read", 1), ("write", 2)):
        times = list(itertools.chain.from_iterable(result[pos] for result in results))
        measures[label] = dict(count=len(times), rps=round(len(times) / elapsed, 2),
                               **(percentiles(times) if times else {}))

    record = dict(mode="s3" if async_mode else "v2", workload=workload, pattern=pattern,
                  concurrency=concurrency, elapsed_s=round(elapsed, 3), clock_offset_s=clock_offset,
                  catchup_s=round(drained - stopped, 3), reconciliation_s=round(reconciled - drained, 3),
                  relationship_count=len(expected), discrepancies=0, errors=0, conflicts=0,
                  driver_cores=round(driver_cpu, 3), jvm_rss_kb=int(process_sample[0]), jvm_cpu_time=process_sample[1],
                  mysql_delta={key: after[key] - value for key, value in before.items()}, **measures)
    if async_mode:
        epoch = deploy.epoch
        log = (args.logs / "app.log").read_text()
        commits = {int(seq): (int(first), int(end)) for seq, first, end in COMMITTED.findall(log)}
        start_ms = (timeline["wall"] + clock_offset) * 1000
        end_ms = start_ms + elapsed * 1000
        measured = [(int(seq), int(confirmed)) for seq, _, confirmed in ACCEPTED.findall(log)
                    if start_ms <= int(confirmed) + clock_offset * 1000 <= end_ms]
        touched = {seq for seq, _ in measured}
        assert touched <= commits.keys()
        any_committed = [max(0, (commits[seq][1] - start) / 1000)
                         for seq, start in measured]
        ages = [max(0, (commits[seq][1] - commits[seq][0]) / 1000 + clock_offset) for seq in touched]
        totals = [tuple(map(int, line.split())) for line in deploy.sql(
            f"SELECT seq,inserted,deleted,blogs_updated FROM thumb_flush_slice WHERE epoch='{epoch}' AND seq>0"
        ).splitlines()]
        complete = [seq for seq, (first, end) in commits.items()
                    if start_ms <= first and end <= timeline["wall"] * 1000 + elapsed * 1000]
        window_commits = {seq for seq, (_, end) in commits.items()
                          if timeline["wall"] * 1000 <= end <= timeline["wall"] * 1000 + elapsed * 1000}

        def changes(slices):
            return {name: sum(row[index] for row in totals if row[0] in slices)
                    for index, name in enumerate(("inserted", "deleted", "blogs_updated"), 1)}

        record.update(complete_slices=len(complete), observed_receipts=len(measured),
                      affected_slices=len(touched), slice_length_ms=args.slice_millis,
                      commits_in_window=len(window_commits),
                      window_changes=changes(window_commits), touched_slice_changes=changes(touched),
                      actual_detail_tps=round(sum(changes(window_commits)[name]
                                                  for name in ("inserted", "deleted")) / elapsed, 2),
                      oldest_uncommitted_s=round(max(ages, default=0), 3),
                      receipt_to_commit_ms=percentiles(any_committed) if any_committed else {})
    else:
        record["window_changes"] = {"detail_changes": measures["write"]["count"]}
        record["actual_detail_tps"] = measures["write"]["rps"]
        record["oldest_uncommitted_s"] = 0
        # In v2 the MySQL commit precedes the success receipt; HTTP latency includes it.
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--logs", required=True, type=Path)
    parser.add_argument("--port", type=int, default=19238)
    parser.add_argument("--sync", action="store_true", help="clean v2.0.0 build using defaults")
    parser.add_argument("--baseline-source", type=Path, help="clean v2.0.0 source for synchronous schema")
    parser.add_argument("--workload", nargs="+", choices=["read", "write", "mixed"],
                        default=["read", "write", "mixed"])
    parser.add_argument("--pattern", nargs="+", choices=["uniform", "hot"], default=["uniform", "hot"])
    parser.add_argument("--concurrency", nargs="+", type=int, default=[1, 8, 32])
    parser.add_argument("--warmup", type=float, default=30)
    parser.add_argument("--seconds", type=float, default=120)
    parser.add_argument("--cooldown", type=float, default=1)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--slice-millis", type=int, default=10000)
    args = parser.parse_args()
    if not args.project.startswith("likeflow-s3-") or not all(1 <= n <= 1000 for n in args.concurrency):
        parser.error("use an isolated likeflow-s3-* project and 1–1000 workers")
    if args.sync and args.baseline_source is None:
        parser.error("--sync requires --baseline-source")
    args.logs.mkdir(parents=True, exist_ok=True)
    probe = BenchmarkDeployment(args)
    expected_aof = "everysec" if args.sync else "always"
    assert probe.redis("CONFIG", "GET", "appendfsync") == {"appendfsync": expected_aof}
    base = args.logs
    for workload, pattern, concurrency, round_no in itertools.product(
            args.workload, args.pattern, args.concurrency, range(1, args.rounds + 1)):
        args.logs = base / f"{workload}-{pattern}-{concurrency}-{round_no}"
        args.logs.mkdir(exist_ok=False)
        deploy = BenchmarkDeployment(args)
        try:
            record = run_case(deploy, workload, pattern, concurrency)
            print(json.dumps(dict(record, round=round_no, epoch=deploy.epoch, seed=42,
                                  warmup_s=args.warmup, sample_s=args.seconds)), flush=True)
        finally:
            deploy.stop()
        time.sleep(args.cooldown)


if __name__ == "__main__":
    main()
