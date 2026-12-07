#!/usr/bin/env python3
"""Inspect S3 backlog or verify the deployment after maintenance-mode drain."""
import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[1]


def redis_pairs(redis, prefix):
    cursor = "0"
    pairs = set()
    script = """
local rows = {}
for _,key in ipairs(KEYS) do
    local fields = redis.call('HGETALL',key)
    for i=1,#fields,2 do
        if fields[i+1] ~= '1' then error('unexpected relationship value') end
        rows[#rows+1] = { string.match(key, ':(%d+)$'), fields[i] }
    end
end
return rows
"""
    while True:
        cursor, keys = redis("SCAN", cursor, "MATCH", prefix + "user:*", "COUNT", "128")
        for offset in range(0, len(keys), 128):
            batch = keys[offset:offset + 128]
            pairs.update((int(user), int(blog)) for user, blog in
                         redis("EVAL", script, str(len(batch)), *batch))
        if cursor == "0":
            return pairs


def verify_sets(sql, realtime, expected=None):
    actual = {tuple(map(int, row.split())) for row in
              sql("SELECT userId,blogId FROM thumb").splitlines()}
    if expected is None:
        expected = actual
    if realtime != expected or actual != expected:
        raise ValueError(f"Redis missing={len(expected - realtime)} surplus={len(realtime - expected)}; "
                         f"MySQL missing={len(expected - actual)} surplus={len(actual - expected)}")
    totals = Counter(blog for _, blog in expected)
    counts = dict(tuple(map(int, row.split())) for row in
                  sql("SELECT id,thumbCount FROM blog").splitlines())
    if counts != {blog: totals[blog] for blog in counts} or sql((ROOT / "sql/reconcile.sql").read_text()):
        raise ValueError("MySQL blog totals, duplicate rows or orphan rows failed reconciliation")
    return len(expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--epoch", type=uuid.UUID, required=True)
    parser.add_argument("--mysql-port", type=int, default=33316)
    parser.add_argument("--mysql-user", default="likeflow")
    parser.add_argument("--redis-port", type=int, default=36379)
    parser.add_argument("--status", action="store_true", help="show live backlog without asserting drain")
    parser.add_argument("--expected", type=Path, help="optional expected userId/blogId TSV set")
    args = parser.parse_args()
    prefix = f"likeflow:s3:{args.epoch}:"

    def redis(*command):
        output = subprocess.check_output(["redis-cli", "-p", str(args.redis_port), "--json", *command], text=True)
        return json.loads(output)

    def sql(query):
        result = subprocess.run(["mysql", "--protocol=TCP", "-h127.0.0.1", "-P", str(args.mysql_port),
                                 "-u", args.mysql_user, "-NB", "--database", args.db],
                                input=query, text=True, check=True, capture_output=True)
        return result.stdout.strip()

    def backlog():
        meta = redis("HGETALL", prefix + "meta")
        sealed = [tuple(map(int, entry.split(":"))) for entry in redis("LRANGE", prefix + "sealed", "0", "-1")]
        committed = sql(f"SELECT MAX(seq) FROM thumb_flush_slice WHERE epoch='{args.epoch}'")
        if not meta or committed == "NULL":
            raise ValueError("Epoch is missing or unpublished")
        committed = int(committed)
        seconds, microseconds = redis("TIME")
        now = int(seconds) * 1000 + int(microseconds) // 1000
        firsts = [first for seq, first, _ in sealed if seq > committed]
        if "first" in meta:
            firsts.append(int(meta["first"]))
        active, cleaned = int(meta["active"]), int(meta["cleaned"])
        drained = not sealed and "first" not in meta and active == cleaned + 1 and cleaned == committed
        return dict(active=active, cleaned=cleaned, committed=committed,
                    active_pairs=redis("HLEN", prefix + f"delta:{active}"),
                    sealed=len(sealed), sealed_pairs=sum(size for _, _, size in sealed),
                    committed_awaiting_cleanup=sum(seq <= committed for seq, _, _ in sealed),
                    oldest_uncommitted_ms=max(0, now - min(firsts, default=now)), drained=drained)

    detail = backlog()
    if not args.status:
        if not detail["drained"] or detail["active_pairs"]:
            raise ValueError(f"Close ingress and drain before reconciliation: {detail}")
        expected = None if args.expected is None else {
            tuple(map(int, row.split())) for row in args.expected.read_text().splitlines()
        }
        detail["relationships"] = verify_sets(sql, redis_pairs(redis, prefix), expected)
        if {key: value for key, value in detail.items() if key != "relationships"} != backlog():
            raise ValueError("S3 watermarks changed during reconciliation")
    print(json.dumps(detail))


if __name__ == "__main__":
    main()
