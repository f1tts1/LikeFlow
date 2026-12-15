#!/usr/bin/env python3
"""Inspect S4 outbox or verify a stopped, drained deployment."""
import argparse
import json
from pathlib import Path
import subprocess
import uuid

from reconcile_s3 import redis_pairs, verify_sets


def status(sql, redis, epoch):
    prefix = f"likeflow:s4:{epoch}:"
    if sql("SELECT epoch FROM thumb_active_epoch WHERE id=1") != str(epoch):
        raise ValueError("The supplied S4 epoch is not active")
    state = redis("HGETALL", prefix + "meta")
    if state.get("ready") != "1" or redis("TYPE", prefix + "outbox") != "stream":
        raise ValueError("The S4 Redis epoch is missing")
    pending = redis("XLEN", prefix + "outbox")
    oldest = redis("XRANGE", prefix + "outbox", "-", "+", "COUNT", "1")
    now_s, now_us = map(int, redis("TIME"))
    age = max(0, now_s * 1000 + now_us // 1000 - int(oldest[0][1][1])) if oldest else 0
    committed = int(sql(f"SELECT COALESCE(MAX(version),0) FROM thumb_event_watermark WHERE epoch='{epoch}'"))
    return dict(sequence=int(state["sequence"]), published=int(state["published"].split("-")[0]),
                max_committed_version=committed, pending=pending, oldest_ms=age,
                drained=not pending and "inFlight" not in state)


def verify(sql, redis, epoch, expected):
    prefix = f"likeflow:s4:{epoch}:"
    before = status(sql, redis, epoch)
    if not before["drained"]:
        raise ValueError(f"Close ingress and drain before checking relations: {before}")
    targets = {}
    cursor = "0"
    while True:
        cursor, keys = redis("SCAN", cursor, "MATCH", prefix + "target:*", "COUNT", "128")
        for key in keys:
            user = int(key.rsplit(":", 1)[1])
            for blog, target in redis("HGETALL", key).items():
                version, liked = map(int, target.split(":"))
                if not 0 <= version <= before["sequence"] or liked not in (0, 1):
                    raise ValueError(f"Invalid S4 target at {user}:{blog}")
                targets[user, int(blog)] = version, liked
        if cursor == "0":
            break
    watermarks = {}
    for row in sql(f"SELECT userId,blogId,version,target FROM thumb_event_watermark WHERE epoch='{epoch}'").splitlines():
        user, blog, version, liked = map(int, row.split())
        watermarks[user, blog] = version, liked
    if targets != watermarks:
        raise ValueError("Redis target versions or states disagree with MySQL watermarks")
    personal = redis_pairs(redis, prefix)
    if personal != {pair for pair, target in targets.items() if target[1]}:
        raise ValueError("Redis personal state disagrees with its targets")
    pairs = verify_sets(sql, personal, expected)
    if status(sql, redis, epoch) != before:
        raise ValueError("S4 admissions changed during reconciliation")
    return dict(before, relationships=pairs, target_versions=len(targets))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--epoch", type=uuid.UUID, required=True)
    parser.add_argument("--mysql-port", type=int, default=33316)
    parser.add_argument("--mysql-user", default="likeflow")
    parser.add_argument("--redis-port", type=int, default=36379)
    parser.add_argument("--status", action="store_true", help="show backlog without asserting drain")
    parser.add_argument("--expected", type=Path, help="independently expected userId/blogId TSV set")
    args = parser.parse_args()

    def redis(*command):
        return json.loads(subprocess.check_output(["redis-cli", "-p", str(args.redis_port), "--json", *command],
                                                 text=True))

    def sql(query):
        result = subprocess.run(["mysql", "--protocol=TCP", "-h127.0.0.1", "-P", str(args.mysql_port),
                                 "-u", args.mysql_user, "-NB", "--database", args.db],
                                input=query, text=True, check=True, capture_output=True)
        return result.stdout.strip()

    expected = None if args.expected is None else {
        tuple(map(int, row.split())) for row in args.expected.read_text().splitlines()
    }
    print(json.dumps(status(sql, redis, args.epoch) if args.status else verify(sql, redis, args.epoch, expected)))


if __name__ == "__main__":
    main()
