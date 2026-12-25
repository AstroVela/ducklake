#!/usr/bin/env python3
"""Offline tests for the reclaim experiment and its paired report reader."""

from copy import deepcopy
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import test_vane_vortex_s3_cache_disk_pressure as d
import vortex_reinsertion as a
from test_vane_vortex_s3_cache_pressure_unit import counters
from vortex_remote_backend import ContractError


def decisions():
    return {"history_bytes": 1 << 20, **dict.fromkeys(a.DECISIONS, 0)}


def initial(policy):
    return {**counters(), "reinsertion": decisions() if policy == "recent" else None}


def worker(policy):
    obj = d.DiskPressureWorkload.__new__(d.DiskPressureWorkload)
    obj.args = SimpleNamespace(reinsertion=policy, query_count=100)
    return obj


class ComparisonDriverTests(unittest.TestCase):
    def test_no_sequence_observer_in_comparison(self):
        for policy in ("off", "recent"):
            args = SimpleNamespace(reinsertion=policy, s3_range_mss_bytes=None, observe_regions=True)
            with self.assertRaisesRegex(ContractError, "DISK_REINSERTION_OBSERVER"):
                d.DiskPressureWorkload.configure({}, args)

    def test_both_policies_open_before_timing(self):
        for policy in ("off", "recent"):
            for mode in ("diagnostic", "timed"):
                with self.subTest(policy=policy, mode=mode), TemporaryDirectory() as root:
                    cache = Path(root)
                    with (cache / "blocks").open("wb") as blocks:
                        blocks.truncate(a.BUDGET["disk"])
                    run = {"mode": mode}
                    response = {
                        "pid": os.getpid(), "budget": a.BUDGET, "policy": policy,
                        "initial": initial(policy) if mode == "diagnostic" else None,
                    }

                    def sql(command):
                        self.assertEqual(command, f"VORTEX CACHE OPEN {policy.upper()} {mode.upper()}")
                        return json.dumps(response)

                    previous = worker(policy).open_worker_cache(sql, cache, run)
                    self.assertEqual(previous is None, mode == "timed")
                    self.assertEqual(run["cache_open"]["policy"], policy)
                    response["policy"] = "other"
                    with self.assertRaisesRegex(ContractError, "DISK_EXPERIMENT_IDENTITY"):
                        worker(policy).open_worker_cache(sql, cache, run)

    def test_timed_worker_cannot_collect_counters(self):
        reply = {"policy": "recent", "budget": a.BUDGET, "pid": os.getpid(), "initial": initial("recent")}
        with self.assertRaisesRegex(ContractError, "DISK_TIMED_COUNTERS"):
            worker("recent").open_worker_cache(lambda _: json.dumps(reply), None, {"mode": "timed"})

    def test_close_cannot_drop_device_bytes_or_ship_an_inert_policy(self):
        run = {"mode": "diagnostic", "scenario": "disk", "initial": initial("recent")}
        previous = {**initial("recent"), "opened": False, "device_write_request_bytes": 1024}
        previous["source_fills"] = {"entries": 5, "bytes": 20480}
        previous["reinsertion"].update(examined=5, selected=2, selected_aligned_bytes=8192, enqueue_attempts=1)

        def close(**kwargs):
            def sql(command):
                self.assertEqual(command, "VORTEX CACHE CLOSE STATS")
                return json.dumps({**previous, **kwargs})
            worker("recent").close_worker_cache(sql, run, previous)

        with patch.object(d.p, "rss", return_value={"worker_hwm_bytes": 32768}) as sample:
            close(device_write_request_bytes=2048)
            sample.assert_called_once_with(previous["pid"])
        self.assertEqual(run["closed_stats"]["worker_hwm_bytes"], 32768)
        self.assertEqual(run["closed_stats"]["device_write_request_bytes"], 2048)
        for bad in ({"pid": 0}, {"device_write_request_bytes": 512}, {"source_fills": {}}, {"memory_evictions": 1}):
            with self.assertRaisesRegex(ContractError, "DISK_EXPERIMENT_CLOSE"):
                close(**bad)
        with self.assertRaisesRegex(ContractError, "REINSERTION_REGRESSION"):
            close(reinsertion={**previous["reinsertion"], "examined": 1, "selected": 1, "selected_aligned_bytes": 4096})
        previous["reinsertion"]["enqueue_attempts"] = 0
        with self.assertRaisesRegex(ContractError, "DISK_NO_COPY_ATTEMPT"):
            close()

    def test_per_query_reinsertion_totals_are_monotone_and_kept_for_audit(self):
        before = {**initial("recent"), "opened": False, **dict.fromkeys(d.p.RESOURCE_BYTES, 4096)}
        before["reinsertion"].update(examined=5, over_budget=1, selected=2, selected_aligned_bytes=8192,
                                     enqueue_attempts=1)
        after = {**before, "memory_hits": {"entries": 1, "bytes": 512}}
        self.assertEqual(d.p.delta(before, after)["reinsertion_totals"], before["reinsertion"])
        for field in a.DECISIONS:
            bad = {**before["reinsertion"], field: 0}
            with self.subTest(field=field), self.assertRaisesRegex(ContractError, "REINSERTION_REGRESSION"):
                d.p.delta(before, {**after, "reinsertion": bad})
        for invalid in (None, {**before["reinsertion"], "history_bytes": 4096}):
            with self.assertRaisesRegex(ContractError, "REINSERTION_REGRESSION"):
                d.p.delta(before, {**after, "reinsertion": invalid})


class WriteMeasurementTests(unittest.TestCase):
    def setUp(self):
        before = initial("recent")
        before["worker_hwm_bytes"] = 1024
        before["device_read_request_bytes"] = 4096
        end = initial("recent")
        end["worker_hwm_bytes"] = 32768
        end.update(opened=False, memory_used_bytes=4096, device_read_request_bytes=8192, device_write_request_bytes=32768)
        end["source_fills"] = {"entries": 4, "bytes": 16384}
        end["reinsertion"].update(examined=8, over_budget=2, selected=2, enqueue_attempts=1,
                                  selected_aligned_bytes=8192)
        self.run_record = {"cache_open": {"pid": before["pid"]}, "initial": before, "closed_stats": end}
        self.samples = [{"cache": {**end, "device_read_request_bytes": 4096, "memory_used_bytes": 4096,
                                    "worker_hwm_bytes": 16384,
                                    "reinsertion_totals": deepcopy(end["reinsertion"]),
                                    "device_write_request_bytes": 24576}, "s3_bytes": 20000}]

    def test_uses_verified_fill_bytes_and_includes_the_last_flush(self):
        cost = a.write_cost(self.run_record, "recent", self.samples)
        self.assertEqual(cost["device_read_request_bytes"], 4096)
        self.assertEqual(cost["after_last_device_write_request_bytes"], 8192)
        self.assertEqual(cost["peak_worker_hwm_bytes"], 32768)
        self.assertEqual(cost["write_amplification"], 2)
        self.assertEqual(cost["enqueue_attempts"], 1)
        self.assertEqual(cost["selected"], 2)

    def test_rejects_mislabelled_or_unbalanced_counters(self):
        with self.assertRaisesRegex(ValueError, "Unexpected reinsertion"):
            a.write_cost(self.run_record, "off", self.samples)
        for update in ({"device_write_request_bytes": 1}, {"source_fills": {"entries": 3, "bytes": 16384}}):
            other = deepcopy(self.run_record)
            other["closed_stats"].update(update)
            with self.assertRaises(ValueError):
                a.write_cost(other, "recent", self.samples)
        for change in ({"enqueue_attempts": 3}, {"over_budget": 7}, {"selected_aligned_bytes": 16384},
                       {"selected_aligned_bytes": 4095}, {"selected": False}, {"history_bytes": 0}):
            other = deepcopy(self.run_record)
            other["closed_stats"]["reinsertion"].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                a.write_cost(other, "recent", self.samples)

    def test_rechecks_decisions_between_samples_and_through_close(self):
        prior = deepcopy(self.samples[0])
        for tier in a.TIERS:
            prior["cache"][tier] = {"entries": 0, "bytes": 0}
        prior["cache"].update(device_read_request_bytes=0, device_write_request_bytes=0)
        for trace in ([prior, *self.samples], [*self.samples, prior]):
            prior["cache"]["reinsertion_totals"]["examined"] = 9
            with self.assertRaisesRegex(ValueError, "Reinsertion counters"):
                a.write_cost(self.run_record, "recent", trace)


class MatchedRunsTests(unittest.TestCase):
    def setUp(self):
        report = dict.fromkeys(a.INPUTS)
        tables = {name: {"rows": {"B": 9800, "F": 192, "T": 8}, "base_source_bytes": 100, "index_bundle_bytes": 200}
                  for name in d.TABLES}
        report.update(boot_sha256="a" * 64, elapsed_seconds=1, run_start_ns=1, run_end_ns=10**9 + 1,
                      tables=list(d.TABLES), snapshot={"tables": tables})
        self.report = report

    def test_rejects_shared_schedule_with_an_unrelated_boot(self):
        with patch.object(a, "summarize", return_value={}):
            with self.assertRaisesRegex(ValueError, "Changed boot"):
                a.analyze([self.report, {**self.report, "boot_sha256": "b" * 64}])

    def test_checks_each_rebuilt_table_before_pairing(self):
        for field, value in (("base_source_bytes", 101), ("index_bundle_bytes", 201), ("rows", {"B": 10000})):
            other = deepcopy(self.report)
            other["snapshot"]["tables"]["background_2"][field] = value
            with self.subTest(field=field), patch.object(a, "summarize", return_value={}):
                with self.assertRaisesRegex(ValueError, "table sizes"):
                    a.analyze([self.report, other])

    def test_sql_only_window_cannot_stand_in_for_setup_and_cleanup(self):
        with self.assertRaisesRegex(ValueError, "Incomplete run interval"):
            a.measurement_window({"elapsed_seconds": 10, "run_start_ns": 1, "run_end_ns": 8 * 10**9})

    def test_background_repeats_keep_overlapping_objects_separate(self):
        rows = [
            {"ranges": [[0, 5, 12], [1, 5, 12]], "s3_bytes": 24, "s3_repeated_bytes": 0},
            {"ranges": [[0, 4, 5], [0, 7, 3]], "s3_bytes": 8, "s3_repeated_bytes": 7},
        ]
        self.assertEqual(a.repeated_bytes(rows), 7)
        rows[1]["s3_repeated_bytes"] = 6
        with self.assertRaisesRegex(ValueError, "overlap"):
            a.repeated_bytes(rows)

    def test_groups_keep_original_query_ids_and_positions(self):
        phases = {k: {"samples": [{"query_id": q} for q in plan]}
                  for k, plan in d.plans(100, "stripe", 20, 10)["disk"].items()}
        active, background = a.split_sweeps(phases, 20, 10)
        self.assertEqual((len(active), len(background)), (200, 1000))
        with self.assertRaisesRegex(ValueError, "position"):
            a.split_sweeps(phases, 20, 0)
        phases["replay"]["samples"][10]["query_id"] = 1
        with self.assertRaisesRegex(ValueError, "group order"):
            a.split_sweeps(phases, 20, 10)

    def test_each_policy_needs_nonoverlapping_forward_and_reverse_runs(self):
        rows = []
        for i, policy in enumerate(("off", "recent", "recent", "off")):
            row = dict(background_order="natural", hot_every=20, hot_shift=0, probe_after="fill",
                       reverse=i > 1, reinsertion=policy, hot_p95_ms=100 if policy == "off" else 50,
                       hot_gets=0, hot_bytes=0, background_bytes=22, background_gets=2,
                       background_repeated_bytes=4, sweep_bytes=22, disk_worker_bytes=32,
                       peak_worker_hwm_bytes=4096, device_read_request_bytes=64,
                       device_write_request_bytes=32, fill_bytes=16, write_amplification=2)
            rows.append((2 * i, 2 * i + 1, row))
        _, pairs = a.compare(reversed(rows))
        self.assertEqual([p["hot_p95_ms_change_pct"] for p in pairs], [-50, -50])
        self.assertIsNone(pairs[0]["hot_gets_change_pct"])
        for invalid in (rows[:3], rows + [(10, 11, rows[0][2])], [(0, 3, rows[0][2]), *rows[1:]],
                        [(0, 1, rows[1][2]), (2, 3, rows[0][2]), *rows[2:]]):
            with self.assertRaises(ValueError):
                a.compare(invalid)

        def combine(order):
            return [(i * 2, i * 2 + 1, {**rows[index][2], "background_order": name})
                    for i, (index, name) in enumerate(order)]

        forward = [(i, name) for name in ("natural", "stripe") for i in (0, 1)]
        reverse = [(i + 2, name) for i, name in forward]
        with self.assertRaisesRegex(ValueError, "reversed schedule"):
            a.compare(combine(forward + reverse))
        self.assertEqual(len(a.compare(combine(forward + reverse[2:] + reverse[:2]))[1]), 4)


if __name__ == "__main__":
    unittest.main()
