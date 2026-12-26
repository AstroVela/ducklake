#!/usr/bin/env python3
"""Exercise the native cache experiment protocol without an object store."""

import argparse
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_vane_vortex_remote_static_b_sql import sql_client
from test_vane_vortex_s3_cache_pressure import CACHE_STATS, REINSERTION
from test_vane_vortex_s3_cache_workload import CACHE_BYTES, CLOSE_CACHE
from vortex_remote_backend import require


def exercise(sql):
    pid = None
    for policy, other in (("off", "recent"), ("recent", "deferred"), ("deferred", "off")):
        for mode in ("TIMED", "DIAGNOSTIC"):
            opened = json.loads(sql(f"VORTEX CACHE OPEN {policy.upper()} {mode}"))
            if pid is None:
                pid = opened["pid"]
            require(opened["policy"] == policy and opened["budget"] == CACHE_BYTES
                    and opened["pid"] == pid > 0, "WRONG_CACHE_OPEN")
            sql(f"VORTEX CACHE OPEN {other.upper()} DIAGNOSTIC", error="fresh node")
            if mode == "TIMED":
                require(opened["initial"] is None, "UNEXPECTED_TIMED_STATS")
                sql(CACHE_STATS, error="Cache statistics were not enabled at open")
                require(sql(CLOSE_CACHE) == "true", "TIMED_CACHE_CLOSE")
                continue
            expected = None if policy == "off" else {
                "history_bytes": 1 << 20, "credit_bytes": 0, **dict.fromkeys(REINSERTION, 0)}
            for first, snapshot in ((True, opened["initial"]), (False, json.loads(sql(CACHE_STATS))),
                                    (False, json.loads(sql("VORTEX CACHE CLOSE STATS")))):
                require(snapshot["opened"] is first and snapshot["pid"] == pid and snapshot["budget"] == CACHE_BYTES
                        and snapshot["reinsertion"] == expected and snapshot["disk_hit_aligned_bytes"] == 0,
                        "WRONG_CACHE_STATS")
    # Opening via the original stats probe must never inherit the last policy.
    default = json.loads(sql(CACHE_STATS))
    require(default["pid"] == pid and default["opened"] and default["reinsertion"] is None, "WRONG_DEFAULT_CACHE")
    require(sql(CLOSE_CACHE) == "true", "DEFAULT_CACHE_CLOSE")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--driver", type=Path, required=True)
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        with sql_client(args.driver, Path(tmp) / "unused.sock", Path(tmp) / "cache") as client:
            exercise(client)
    print("Native open, policy isolation, timed and diagnostic close, and default reopen passed")
