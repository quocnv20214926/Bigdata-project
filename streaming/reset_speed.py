"""Clear only Pair 2's Redis keys before a full replay.

Stop the streaming job first. This does not remove Spark checkpoints; those
must be reset separately so Spark reads Kafka from the intended offset.
Run without --execute to preview the keys that would be removed.
"""

from __future__ import annotations

import argparse
import os

import redis


PATTERNS = (
    "user:recent:*", "user:bought:*", "rec:rt:*", "sim:cooc:*",
    "trend:cat:*", "rt:*",
)
EXACT_KEYS = ("trend:global",)


def speed_keys(r):
    seen = set()
    for pattern in PATTERNS:
        for key in r.scan_iter(match=pattern, count=1000):
            if key not in seen:
                seen.add(key)
                yield key
    for key in EXACT_KEYS:
        if key not in seen and r.exists(key):
            yield key


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--execute", action="store_true", help="delete the listed speed-layer keys")
    p.add_argument("--confirm", default="", help="required with --execute: REBUILD_SPEED_ONLY")
    args = p.parse_args()
    if args.execute and args.confirm != "REBUILD_SPEED_ONLY":
        p.error("--execute requires --confirm REBUILD_SPEED_ONLY")
    r = redis.Redis(host=os.getenv("REDIS_HOST", "localhost"),
                    port=int(os.getenv("REDIS_PORT", "6379")),
                    db=int(os.getenv("REDIS_DB", "0")), decode_responses=True)
    keys = list(speed_keys(r))
    print(f"speed-layer keys: {len(keys)}")
    for key in keys[:30]:
        print(key)
    if len(keys) > 30:
        print(f"... and {len(keys) - 30} more")
    if args.execute:
        for start in range(0, len(keys), 1000):
            r.unlink(*keys[start:start + 1000])
        print(f"deleted {len(keys)} speed-layer keys; reset checkpoints before restarting")
    else:
        print("preview only; no keys deleted")


if __name__ == "__main__":
    main()
