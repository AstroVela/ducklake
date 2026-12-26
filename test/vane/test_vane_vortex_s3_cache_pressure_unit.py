#!/usr/bin/env python3
"""Offline tests for R6 cache pressure measurement and qualification."""

from contextlib import contextmanager
from copy import deepcopy
import json
import os
from pathlib import Path
import random
import sys
from tempfile import TemporaryDirectory
from threading import Lock
from types import SimpleNamespace
import unittest
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_cache_pressure as p
import test_vane_vortex_s3_cache_workload as w
from vortex_remote_backend import ContractError


def counters():
    return {
        **{key: {"entries": 0, "bytes": 0} for key in p.COUNTERS},
        **dict.fromkeys(p.CUMULATIVE, 0),
        "pid": os.getpid(), "budget": w.CACHE_BYTES.copy(), "opened": True, "memory_used_bytes": 0,
    }


class PressureMathTests(unittest.TestCase):
    def test_fixed_cycles_and_matched_hot_control(self):
        for count, sizes in ((8, [4, 8]), (100, [4, 32, 64, 100])):
            plan = dict(p.plans(count))
            self.assertEqual(plan, dict(p.plans(count)))
            if count == 100:
                self.assertEqual(sum(len(ids) for phases in plan.values() for ids in phases.values()) * 2, 2728)
            self.assertEqual(list(plan), [f"cycle_{size}" for size in sizes] + ["mixed"])
            for size in sizes:
                phases = plan[f"cycle_{size}"]
                self.assertEqual(phases["fill"], list(range(size)))
                self.assertEqual(phases["replay"], phases["fill"] * (len(phases["replay"]) // size))
                self.assertGreaterEqual(len(phases["replay"]), 2 * size)
            mixed = plan["mixed"]["replay"]
            self.assertEqual(mixed[::2], plan["cycle_4"]["replay"])
            for half in range(2):
                tail = mixed[1::2][half * (count - 4):(half + 1) * (count - 4)]
                self.assertEqual(sorted(tail), list(range(4, count)))
        with self.assertRaisesRegex(ContractError, "PRESSURE_QUERY_COUNT"):
            list(p.plans(64))

    def test_overlaps_gaps_and_versions(self):
        intervals = p.Coverage()
        self.assertEqual(intervals.add("a", "1", 5, 4), 4)
        self.assertEqual(intervals.add("a", "1", 12, 2), 2)
        self.assertEqual(intervals.add("a", "1", 8, 5), 3)
        self.assertEqual(intervals.add("a", "1", 7, 6), 0)
        self.assertEqual(intervals.add("a", "1", 0, 20), 11)
        self.assertEqual(intervals.add("a", "2", 7, 6), 6)
        self.assertEqual(intervals.add("b", "1", 7, 6), 6)
        self.assertEqual(intervals.ranges["a", "1"], [(0, 20)])
        with self.assertRaises(ContractError):
            intervals.add("a", "1", 0, -1)

    def test_first_seen_matches_independent_byte_sets(self):
        rng = random.Random(147)
        intervals, seen = p.Coverage(), set()
        for _ in range(500):
            key, version, start, size = rng.randrange(3), rng.randrange(3), rng.randrange(500), rng.randint(1, 50)
            expected = {(key, version, pos) for pos in range(start, start + size)}
            self.assertEqual(intervals.add(key, version, start, size), len(expected - seen))
            seen.update(expected)

    def test_snapshot_rejects_reopen_wrong_limits_and_nonempty_cache(self):
        with TemporaryDirectory() as directory:
            cache = Path(directory)
            with (cache / "blocks").open("wb") as device:
                device.truncate(w.CACHE_BYTES["disk"])
            def take(**updates):
                return p.snapshot(lambda _: json.dumps({**counters(), **updates}), cache, initial=True)
            result = take(device_read_request_bytes=4096)
            self.assertGreater(result["worker_rss_bytes"], 0)
            self.assertEqual(result["allocated_bytes"], 0)
            for bad in ({"opened": False}, {"budget": {}}, {"memory_used_bytes": 1},
                        {"memory_evictions": 1}, {"disk_hits": {"entries": 1, "bytes": 4096}},
                        {"device_write_request_bytes": False}):
                with self.subTest(bad=bad), self.assertRaises(ContractError):
                    take(**bad)
            with self.assertRaisesRegex(ContractError, "PRESSURE_EMPTY_CACHE"):
                p.snapshot(lambda _: json.dumps({**counters(), "opened": False}), cache)
            (cache / "blocks").write_bytes(b"")
            with self.assertRaisesRegex(ContractError, "PRESSURE_DEVICE_SIZE"):
                take()

    def test_shares_use_totals_and_exclude_evictions_and_device_io(self):
        before = {**counters(), **dict.fromkeys(p.RESOURCE_BYTES, 100),
                  "opened": False, "device_read_request_bytes": 4096}
        after = deepcopy(before)
        after.update(memory_hits={"entries": 1, "bytes": 17}, disk_hits={"entries": 1, "bytes": 4096},
                     memory_evictions=9, disk_hit_aligned_bytes=8192, device_read_request_bytes=12288)
        end = deepcopy(after)
        end.update(source_fills={"entries": 2, "bytes": 8192}, memory_used_bytes=52)
        totals = p.cache_summary([{"cache": p.delta(before, after)}, {"cache": p.delta(after, end)}])
        self.assertEqual(totals["resolved_entries"], 4)
        self.assertEqual(totals["resolved_bytes"], 12305)
        self.assertAlmostEqual(totals["memory_hits"]["bytes_share"], 17 / 12305)
        self.assertEqual(totals["source_fills"]["entries_share"], 0.5)
        self.assertEqual(totals["sampled_peak"]["memory_used_bytes"], 100)
        self.assertEqual(totals["memory_evictions"], 9)
        self.assertEqual(totals["device_read_request_bytes"], 8192)
        self.assertEqual(totals["disk_hit_aligned_bytes"], 8192)
        for update in ({"disk_hit_aligned_bytes": 4096}, {"device_read_request_bytes": 8192}):
            with self.assertRaisesRegex(ContractError, "PRESSURE_DISK_READS"):
                p.delta(before, {**after, **update})
        for bad in ({"memory_evictions": 0}, {"device_read_request_bytes": 0}, {"pid": -1},
                    {"memory_hits": {"entries": 1, "bytes": 25}}, {"disk_hits": {"entries": 0, "bytes": 0}}):
            with self.subTest(bad=bad), self.assertRaises(ContractError):
                p.delta(after, {**end, **bad})
        with self.assertRaisesRegex(ContractError, "PRESSURE_NO_RESOLUTIONS"):
            p.delta(after, after)
        with self.assertRaisesRegex(ContractError, "PRESSURE_NO_COLD_FILL"):
            p.delta({**before, "opened": True}, after)


class PressureWorkerTests(unittest.TestCase):
    def fixture(self, directory, *, reverse=False, change=False, leak=False, unfinished=False, recall=1.0,
                fault=None):
        args = SimpleNamespace(query_count=8, reverse=reverse, s3_range_mss_bytes=None, output_dir=directory)
        workload = p.PressureWorkload.__new__(p.PressureWorkload)
        workload.args = args
        workload.object_roles = {("source-name", "v1"): "source", ("index-name", "v1"): "index"}
        workload.rows, workload.routes, workload.identity = {}, {}, {}
        workload.store = SimpleNamespace(origin_lock=Lock(), origin_events=[])
        events = workload.store.origin_events
        queries = [SimpleNamespace(number=i) for i in range(8)]
        observed, opened = [], []

        def get(obj, offset, length, complete=True):
            token = object()
            entry = (*obj, offset, length)
            events.append(("attempt", token, entry))
            if complete:
                events.append(("success", token, entry))

        @contextmanager
        def prepare(cache, worker):
            self.assertFalse(cache.exists())
            cache.mkdir()
            with (cache / "blocks").open("wb") as device:
                device.truncate(w.CACHE_BYTES["disk"])
            nonlocal counts, seen
            counts, seen = counters(), set()
            observed.append([])
            opened.append(False)
            def query(command, error=None):
                if command == w.CLOSE_CACHE:
                    if leak:
                        get(("source-name", "v1"), 0, 100)
                    return "true"
                self.assertEqual(command, "VORTEX CACHE STATS")
                if error:
                    self.assertFalse(opened[-1])
                    self.assertTrue(observed[-1])
                    self.assertIn("not enabled", error)
                    return error
                self.assertTrue(opened[-1] or not observed[-1])
                if fault == "snapshot" and len(observed[-1]) == 4:
                    raise TimeoutError("snapshot")
                result = json.dumps(counts)
                opened[-1] = True
                counts["opened"] = False
                return result
            start = workload.range_mark()
            workload.observe_ranges(start, worker.setdefault("startup", {}))
            with workload.range_observation(start, worker.setdefault("worker_total", {})):
                yield query

        counts, seen = None, None

        def measure(sql, query, sample):
            mark = workload.range_mark()
            number = query.number
            observed[-1].append(number)
            if number not in seen:
                seen.add(number)
                for obj in workload.object_roles:
                    get(obj, number * 1024, 2048)
                counts["source_fills"]["entries"] += 2
                counts["source_fills"]["bytes"] += 4096
                counts["memory_used_bytes"] += 4096 + 2 * 40
            elif fault != "stall" or len(observed[-1]) != 7:
                counts["memory_hits"]["entries"] += 2
                counts["memory_hits"]["bytes"] += 4096
            if unfinished:
                get(("source-name", "v1"), 0, 1, complete=False)
            workload.observe_ranges(mark, sample)
            if fault == "sql" and len(observed[-1]) == 4:
                raise TimeoutError("sql")
            sample["latency_ns"] = 1_000_000_000 if opened[-1] else 10_000
            return [number, change and len(observed) > 1]

        workload.measure, workload.prepared_client = measure, prepare
        report = self.report = {"query_count": 8}
        workload.configure(report, args)
        def validate(result, *args):
            if fault == "sql" and result[0] == 1:
                raise ContractError("BAD_EARLY_RESULT")
            return {"recall_at_10": recall}
        with patch.object(w, "oracle_for"), patch.object(w, "validate_result", side_effect=validate):
            workload.execute(queries, report)
        workload.finish_origin_accounting(report, 0, len(events), complete=True)
        report = json.loads(json.dumps(report))
        return report, workload.gates(report), observed, opened

    def test_orders_are_paired_and_diagnostics_never_enter_latency(self):
        for reverse in (False, True):
            with self.subTest(reverse=reverse), TemporaryDirectory() as root:
                report, gates, observed, opened = self.fixture(Path(root), reverse=reverse)
                self.assertTrue(all(gates.values()))
                order = ["cycle_4", "cycle_8", "mixed"]
                if reverse:
                    order.reverse()
                self.assertEqual([r["scenario"] for r in report["runs"]], [name for name in order for _ in range(2)])
                self.assertEqual(opened, [reverse, not reverse] * 3)
                self.assertEqual(observed[::2], observed[1::2])
                for run in report["runs"]:
                    self.assertEqual(run.get("disabled_stats_verified", False), run["mode"] == "timed")
                self.assertEqual(list(Path(root).iterdir()), [])
                replay = report["pressure_summary"]["mixed"]["replay"]
                for mode in p.MODES:
                    self.assertEqual(replay[mode]["hot"]["queries"], 8)
                    self.assertEqual(replay[mode]["background"]["queries"], 8)
                    self.assertEqual(replay[mode]["s3_bytes"], 4 * 4096)
                    self.assertEqual(replay[mode]["s3_repeated_bytes"], 4 * 2048)
                self.assertEqual(replay["timed"]["p99_ms"], 0.01)
                self.assertNotIn("p99_ms", replay["diagnostic"])
                self.assertEqual(replay["diagnostic"]["cache"]["memory_hits"]["entries"], 24)
                self.assertNotIn("source-name", json.dumps(report))

    def test_drift_rejected_and_private_device_cleaned(self):
        with TemporaryDirectory() as root:
            with self.assertRaisesRegex(ContractError, "PRESSURE_RESULT_CHANGED"):
                self.fixture(Path(root), change=True)
            self.assertEqual(list(Path(root).iterdir()), [])

    def test_one_stalled_probe_fails_an_otherwise_warm_replay(self):
        with TemporaryDirectory() as root:
            with self.assertRaisesRegex(ContractError, "PRESSURE_NO_RESOLUTIONS"):
                self.fixture(Path(root), fault="stall")
            replay = self.report["runs"][-1]["phases"]["replay"]
            self.assertEqual(replay["completed_queries"], 3)
            self.assertNotIn("summary", replay)

    def test_failed_batches_retain_ranges_and_do_not_mask_primary_failure(self):
        for fault, count in (("sql", 3), ("snapshot", 4)):
            with self.subTest(fault=fault), TemporaryDirectory() as root:
                with self.assertRaisesRegex(TimeoutError, fault):
                    self.fixture(Path(root), reverse=fault == "snapshot", fault=fault)
                run = self.report["runs"][0]
                self.assertEqual(run["state"], "failed")
                self.assertEqual(run["failure"]["type"], "TimeoutError")
                phase = run["phases"]["fill"]
                self.assertGreater(phase["wall_ns"], 0)
                self.assertEqual(phase["completed_queries"], count)
                self.assertNotIn("summary", phase)
                self.assertEqual([s["s3_repeated_bytes"] for s in phase["samples"]], [0, 2048, 2048, 2048])
                self.assertEqual(len(phase["samples"][-1]["ranges"]), 2)
                self.assertEqual(phase["samples"][count - 1]["recall_at_10"], 1.0)
                if fault == "sql":
                    self.assertEqual(phase["validation_failure"]["check"], "BAD_EARLY_RESULT")
                    self.assertEqual(phase["samples"][1]["validation_failure"]["check"], "BAD_EARLY_RESULT")
                self.assertEqual(list(Path(root).iterdir()), [])

    def test_gates_reject_missing_get_success_off_clock_get_and_low_recall(self):
        for kwargs, gate in (({"unfinished": True}, "workers"), ({"leak": True}, "workers"), ({"recall": 0.7}, "recall")):
            with self.subTest(kwargs=kwargs), TemporaryDirectory() as root:
                _, gates, _, _ = self.fixture(Path(root), **kwargs)
                self.assertFalse(gates[gate])

    def test_broker_join_counts_late_get_and_rejects_cross_query_attribution(self):
        work = p.PressureWorkload.__new__(p.PressureWorkload)
        token, entry = object(), ("private", "v1", 0, 7)
        work.store = SimpleNamespace(origin_lock=Lock(), origin_events=[("attempt", token, entry)])
        work.object_roles = {entry[:2]: "index"}
        sample, worker = {}, {"worker_total": {}}
        work.observe_ranges(0, sample)
        work.observe_ranges(0, worker["worker_total"])
        work.store.origin_events.append(("success", token, entry))
        report = {"runs": [{"worker": worker, "phases": {"fill": {"samples": [sample]}}}]}
        work.finish_origin_accounting(report, 0, 1, complete=True)
        self.assertFalse(report["origin_accounting"]["passed"])
        self.assertEqual(report["origin_accounting"]["during_broker_shutdown"]["s3_bytes"], 7)
        self.assertEqual(sample["origin_after_broker_join"]["s3_bytes"], 7)
        self.assertEqual(sample["s3_bytes"], 0)


if __name__ == "__main__":
    unittest.main()
