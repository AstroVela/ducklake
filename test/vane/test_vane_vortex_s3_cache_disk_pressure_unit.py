#!/usr/bin/env python3
"""Offline checks for the multi-table cache capacity test."""

from copy import deepcopy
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

import test_vane_vortex_s3_cache_disk_pressure as d
from test_vane_vortex_s3_cache_pressure_unit import counters
from vortex_remote_backend import ContractError


class DiskPlanTests(unittest.TestCase):
    def test_fixed_sweeps_only_touch_the_probe_at_boundaries(self):
        for count, total in ((8, 342), (100, 2822)):
            plan = d.plans(count)
            self.assertEqual(sum(len(ids) for phases in plan.values() for ids in phases.values()) * 2, total)
            disk = plan["disk"]
            self.assertEqual(plan["seed"]["cold"], [d.PROBE])
            self.assertEqual(disk["recovered"], disk["revisit"])
            self.assertEqual(disk["recovered"], [d.PROBE])
            self.assertEqual(disk["fill"], disk["replay"])
            self.assertEqual(disk["prime"], plan["control"]["fill"])
            hot = [q for q in disk["fill"] if q < 4]
            self.assertEqual(hot * 2, plan["control"]["replay"])
            self.assertEqual(
                [divmod(q, 100) for q in disk["fill"] if q >= 4],
                [(table, i) for table in range(2, 7) for i in range(count)],
            )
        for count in (4, 32, 64):
            with self.assertRaisesRegex(ContractError, "DISK_QUERY_COUNT"):
                d.plans(count)

    def test_disjoint_tables_preserve_oracle_and_encode_table_in_sql(self):
        rng = random.Random(148)
        def vector():
            return [float(rng.randrange(256)) for _ in range(128)]
        rows = {
            i: {"id": i, "embedding": vector(), "category": "c1", "payload": str(i)}
            for i in range(32)
        }
        routes = {i: ("B", "F", "T")[i % 3] for i in rows}
        points = vector()
        tables = d.DiskPressureWorkload.table_rows(rows)
        expected = d.w.oracle_for(d.w.Query(1, points, "c1"), rows, routes)
        self.assertEqual(list(tables), list(d.TABLES))
        self.assertEqual(len({tuple(table[0]["embedding"]) for table in tables.values()}), 7)
        self.assertEqual(len({table[0]["payload"] for table in tables.values()}), 7)
        for slot, (table, data) in enumerate(tables.items()):
            shifted = d.w.Query(100 * slot + 1, d.rotate(points, slot), "c1", table)
            self.assertEqual(d.w.oracle_for(shifted, data, routes), expected)
            self.assertIn(f"'main','{table}','knn'", shifted.statement())
            self.assertIn("category:='c1'", shifted.statement())

    def test_frozen_ranges_reject_cross_table_get(self):
        worker = d.DiskPressureWorkload.__new__(d.DiskPressureWorkload)
        worker.object_ids = {("obj", "version"): 0}
        worker.range_tables = ["probe"]
        worker.store = SimpleNamespace(
            origin_lock=Lock(), origin_events=[("success", object(), ("obj", "version", 0, 32))],
        )
        sample = {"query_id": 200, "origin_event_start": 0, "origin_event_end": 1, "s3_bytes": 32}
        with self.assertRaisesRegex(ContractError, "DISK_CROSS_TABLE_READ"):
            worker.account_sample(sample, d.p.Coverage())
        self.assertEqual(sample["ranges"], [[0, 0, 32]])

    def test_seed_and_recovery_share_device_but_control_and_modes_do_not(self):
        for reverse in (False, True):
            with TemporaryDirectory() as root:
                worker = d.DiskPressureWorkload.__new__(d.DiskPressureWorkload)
                worker.args = SimpleNamespace(
                    query_count=8, output_dir=Path(root), s3_range_mss_bytes=None, reverse=reverse,
                )
                worker.rows, worker.routes, worker.object_roles = {}, {}, {}
                report, paths, calls = {}, [], []
                worker.configure(report, worker.args)

                def measure(cache, coverage, record, phases, queries, *args, recovered):
                    calls.append((record["scenario"], record["mode"]))
                    if recovered:
                        self.assertEqual(paths[-1], (cache, coverage))
                        self.assertEqual(calls[-2], ("seed", record["mode"]))
                        self.assertTrue((cache / "blocks").exists())
                    else:
                        self.assertFalse(cache.exists())
                        cache.mkdir()
                        (cache / "blocks").touch()
                        paths.append((cache, coverage))
                    for ids in phases.values():
                        for number in ids:
                            self.assertEqual(queries[number].table, d.TABLES[number // 100])
                            self.assertEqual(queries[number].number, number)

                worker.measure_worker = measure
                queries = [d.w.Query(i, [0.0] * 128, None) for i in range(8)]
                with patch.object(d.w, "oracle_for"), patch.object(d, "evidence"):
                    worker.execute(queries, report)
                names = ("timed", "diagnostic") if not reverse else ("diagnostic", "timed")
                controls = [("control", mode) for mode in names]
                pairs = [(phase, mode) for mode in names for phase in ("seed", "disk")]
                self.assertEqual(calls, pairs + controls if reverse else controls + pairs)
                self.assertEqual(len(set(path for path, _ in paths)), 4)
                self.assertEqual(len(set(coverage for _, coverage in paths)), 4)
                self.assertFalse(list(Path(root).iterdir()))


def sample(ranges, first_seen, fills):
    return {
        "ranges": ranges, "s3_bytes": sum(size for _, _, size in ranges), "s3_first_seen_bytes": first_seen,
        "cache": {"source_fills": {"bytes": fills}},
    }


class CapacityProofTests(unittest.TestCase):
    def test_fills_omit_gaps_and_repeated_ranges_do_not_inflate_capacity(self):
        a = sample([(0, 0, 10), (0, 2, 5), (1, 0, 4)], 14, 17)
        b = sample([(0, 5, 10), (0, 5, 3), (1, 0, 4)], 5, 16)
        result = d.working_set([a], [b], diagnostic=True)
        self.assertEqual(result["first"]["distinct_fill_lower_bound"], 12)
        self.assertEqual(result["second"]["distinct_fill_lower_bound"], 13)
        self.assertEqual(result["overlap_get_bytes"], 9)
        self.assertEqual(result["refill_lower_bound"], 6)
        timed = d.working_set([a], [b], diagnostic=False)
        self.assertNotIn("refill_lower_bound", timed)
        self.assertNotIn("distinct_fill_lower_bound", timed["first"])
        b["cache"]["source_fills"]["bytes"] = 6
        self.assertEqual(d.working_set([a], [b], diagnostic=True)["refill_lower_bound"], 0)
        a["s3_first_seen_bytes"] = 13
        with self.assertRaisesRegex(ContractError, "DISK_UNEXPECTED_PREWARM"):
            d.working_set([a], [b], diagnostic=True)

    def test_random_gaps_never_overstate_set_or_intersection(self):
        rng = random.Random(148)
        for _ in range(100):
            history = set()
            windows, verified = [], []
            for _ in range(2):
                ranges, used, unique = [], [], set()
                for _ in range(16):
                    obj, offset, size = rng.randrange(3), rng.randrange(32), rng.randrange(1, 16)
                    ranges.append((obj, offset, size))
                    for byte in range(offset, offset + size):
                        unique.add((obj, byte))
                        if rng.randrange(7):
                            used.append((obj, byte))
                windows.append([sample(ranges, len(unique - history), len(used))])
                history.update(unique)
                verified.append(set(used))
            bounds = d.working_set(*windows, diagnostic=True)
            self.assertLessEqual(bounds["first"]["distinct_fill_lower_bound"], len(verified[0]))
            self.assertLessEqual(bounds["second"]["distinct_fill_lower_bound"], len(verified[1]))
            self.assertLessEqual(bounds["refill_lower_bound"], len(verified[0] & verified[1]))

    def test_recovery_needs_verified_disk_hits_and_an_actual_read_request(self):
        start = counters()
        start.update(dict.fromkeys(d.p.RESOURCE_BYTES, 0))
        end = deepcopy(start)
        end.update(opened=False, disk_hits={"entries": 1, "bytes": 4096},
                   memory_used_bytes=4136, device_read_request_bytes=8192)
        self.assertEqual(d.p.delta(start, end, recovered=True)["disk_hits"]["entries"], 1)
        with self.assertRaisesRegex(ContractError, "PRESSURE_NO_COLD_FILL"):
            d.p.delta(start, end)
        for update in (
            {"source_fills": {"entries": 1, "bytes": 4096}},
            {"device_read_request_bytes": 0},
            {"disk_hits": {"entries": 0, "bytes": 0}, "memory_hits": {"entries": 1, "bytes": 4096}},
        ):
            with self.assertRaisesRegex(ContractError, "PRESSURE_NOT_RECOVERED"):
                d.p.delta(start, {**end, **update}, recovered=True)

    def success(self, count):
        report = {"query_count": count, "origin_accounting": {"passed": True}}
        d.DiskPressureWorkload.configure(report, SimpleNamespace(s3_range_mss_bytes=None, query_count=count, reverse=False))
        for plan in report["scenarios"].values():
            for ids in plan.values():
                for i in ids:
                    report["quality"][str(i)] = {"recall_at_10": 1}
        disk = d.w.CACHE_BYTES["disk"]

        def pair(cache):
            return {"diagnostic": {"cache": cache, "s3_range_get_attempts": 0},
                    "timed": {"s3_range_get_attempts": 0}}

        report["disk_summary"] = {
            "control": {"replay": pair({"memory_hits": {"entries": 250}, "resolved_entries": 250, "memory_evictions": 0})},
            "seed": {"cold": pair({"source_fills": {"entries": 5, "bytes": 20_000}, "memory_evictions": 0})},
            "disk": {
                "recovered": pair({
                    "disk_hits": {"entries": 5, "bytes": 20_000}, "device_read_request_bytes": 8192,
                    "source_fills": {"bytes": 0}, "memory_evictions": 0,
                }),
                "fill": pair({"memory_evictions": 1, "device_write_request_bytes": 8192}),
            },
        }
        report["evidence"] = {
            "diagnostic": {"background": {"first": {"distinct_fill_lower_bound": disk + 1}, "refill_lower_bound": 1},
                           "probe": {"refill_lower_bound": 1}},
            "timed": {"background": {"first": {"unique_get_bytes": disk + 1}, "overlap_get_bytes": 1},
                      "probe": {"overlap_get_bytes": 1}},
        }
        return report

    def test_strictly_over_capacity_and_repeated_source_fills_required(self):
        gate = d.DiskPressureWorkload.gates
        report = self.success(100)
        self.assertTrue(all(gate(report).values()))
        limit = d.w.CACHE_BYTES["disk"]
        for mode, field in [("timed", "unique_get_bytes"), ("diagnostic", "distinct_fill_lower_bound")]:
            bad = deepcopy(report)
            bad["evidence"][mode]["background"]["first"][field] = limit
            self.assertFalse(gate(bad)["over_capacity"])
        for group in ("background", "probe"):
            for mode, field in [("diagnostic", "refill_lower_bound"), ("timed", "overlap_get_bytes")]:
                bad = deepcopy(report)
                bad["evidence"][mode][group][field] = 0
                self.assertFalse(gate(bad)[f"{group}_refetch"])

    def test_smoke_cannot_claim_disk_pressure_and_must_prove_recovery(self):
        gate = d.DiskPressureWorkload.gates
        report = self.success(8)
        self.assertNotIn("over_capacity", gate(report))
        self.assertTrue(all(gate(report).values()))
        report["disk_summary"]["disk"]["recovered"]["timed"]["s3_range_get_attempts"] = 1
        self.assertFalse(gate(report)["disk_recovery"])
        report = self.success(8)
        report["disk_summary"]["seed"]["cold"]["diagnostic"]["cache"]["source_fills"]["bytes"] += 1
        self.assertFalse(gate(report)["disk_recovery"])
        report["quality"].pop(str(d.PROBE))
        with self.assertRaisesRegex(ContractError, "DISK_MISSING_QUERY"):
            gate(report)


if __name__ == "__main__":
    unittest.main()
