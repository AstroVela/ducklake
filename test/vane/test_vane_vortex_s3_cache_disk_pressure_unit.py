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
from zlib import crc32

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_cache_disk_pressure as d
import vortex_foyer_residency as r
import vortex_hot_refetch as analysis
from test_vane_vortex_s3_cache_pressure_unit import counters
from vortex_remote_backend import ContractError


class DiskPlanTests(unittest.TestCase):
    def test_probe_position_preserves_the_work_and_sweep_order(self):
        for count, every in ((8, 4), (100, 10), (100, 20)):
            middle = d.plans(count, every=every)
            end = d.plans(count, every=every, probe_after="replay")
            self.assertEqual(middle, end)  # Same phase contents, different execution order.
            self.assertEqual(list(middle["disk"]), ["recovered", "prime", "fill", "revisit", "replay"])
            self.assertEqual(list(end["disk"]), ["recovered", "prime", "fill", "replay", "revisit"])
        with self.assertRaisesRegex(ContractError, "DISK_PROBE_AFTER"):
            d.plans(100, probe_after="prime")

    def test_order_cadence_and_phase_are_independent(self):
        for count, slice_size, steps in ((8, 4, (4, 8)), (100, 20, (10, 20, 25, 50))):
            for every in steps:
                for order in d.ORDERS:
                    for shift in (0, every // 2, every - 1):
                        plan = d.plans(count, order, every, shift)
                        fill = plan["disk"]["fill"]
                        self.assertEqual(fill, plan["disk"]["replay"])
                        background, at, hot = [], [], []
                        for number in fill:
                            if number >= d.BACKGROUND:
                                background.append(divmod(number, d.w.QUERY_ROWS))
                            else:
                                if number == 0:
                                    at.append(len(background))
                                hot.append(number)
                        self.assertEqual(at, list(range(every - shift, count * 5 + 1, every)))
                        self.assertEqual(hot, [0, 1, 2, 3] * len(at))
                        self.assertEqual(plan["control"]["replay"], hot * 2)
                        step = slice_size if order == "stripe" else count
                        tables = [3, 4, 5, 6, 2] if order == "rotate" else [2, 3, 4, 5, 6]
                        self.assertEqual([slot for slot, _ in background],
                                         [slot for slot in tables for _ in range(step)] * (count // step))
                        for slot in tables:
                            self.assertEqual([i for s, i in background if s == slot], list(range(count)))
        self.assertEqual(d.plans(100), d.plans(100, "natural", 20, 0))
        for args in ((100, "unknown"), (8, "stripe", 20), (100, "rotate", 8),
                     (100, "natural", 20, -1), (100, "stripe", 20, 20)):
            with self.assertRaises(ContractError):
                d.plans(*args)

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
                    background_order="natural", hot_every=None, hot_shift=0, observe_regions=False, probe_after="fill",
                    reinsertion=None,
                )
                worker.rows, worker.routes, worker.object_roles = {}, {}, {}
                report, paths, calls = {}, [], []
                worker.configure(report, worker.args)

                def measure(cache, coverage, record, phases, queries, *args, recovered, observe):
                    self.assertIsNone(observe)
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


class RegionTests(unittest.TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.blocks = (Path(root.name) / "blocks").open("w+b", buffering=0)
        self.addCleanup(self.blocks.close)
        self.blocks.truncate(r.REGION * r.SLOTS)
        with patch.object(r, "checksum_function", return_value=crc32):
            self.observer = r.HotRegions(self.blocks, [200, 201, 0, 1, 2, 3], 4, 0)

    def index(self, slot, rows, *, cursor=0, corrupt=False, length=4096):
        page = bytearray(r.PAGE)
        for i, (seq, key) in enumerate(rows):
            r.ENTRY.pack_into(page, r.HEADER.size + r.ENTRY.size * i, key, seq, (i + 1) * r.PAGE, length)
        r.HEADER.pack_into(page, 0, 0, len(rows))
        r.HEADER.pack_into(page, 0, crc32(page[8:]) + int(corrupt), len(rows))
        self.blocks.seek(slot * r.REGION + cursor)
        self.blocks.write(page)

    def test_active_prefix_stops_at_old_pages_or_a_cleaned_head(self):
        offset = (1 + r.FULL) * r.PAGE
        self.index(0, [(i, 1000 + i) for i in range(100, 100 + r.FULL)])
        self.index(0, [(1, 2)], cursor=offset)
        heads, entries = r.scan(self.blocks.fileno(), crc32)
        self.assertEqual(heads[0], 100)
        self.assertEqual(len(entries), r.FULL)
        self.index(0, [(300, 4)], cursor=offset)
        self.assertEqual(r.scan(self.blocks.fileno(), crc32)[1][300], (0, 4))
        self.blocks.seek(0)
        self.blocks.write(bytes(r.PAGE))
        self.assertEqual(r.scan(self.blocks.fileno(), crc32), ([0] * r.SLOTS, {}))

    def test_missing_sequences_and_unexpected_truncation_fail_closed(self):
        self.index(1, [(1, 111), (3, 112)])
        with self.assertRaisesRegex(ContractError, "REGION_INCOMPLETE_WRITES"):
            self.observer.observe("recovered", 3, False)
        self.index(1, [(1, 111), (2, 112)])
        self.observer.observe("recovered", 2, False)
        self.index(1, [(1, 111)])
        with self.assertRaisesRegex(ContractError, "REGION_PREFIX_CHANGED"):
            self.observer.observe("revisit", 2, False)

    def test_invalid_headers_out_of_bounds_and_duplicate_keys(self):
        self.index(0, [(1, 123)], corrupt=True)
        with self.assertRaisesRegex(ContractError, "REGION_FIRST_PAGE_CHECKSUM"):
            self.observer.read(1)
        self.index(0, [(1, 123)], length=r.REGION)
        with self.assertRaisesRegex(ContractError, "REGION_EXTENT"):
            self.observer.read(1)
        self.index(0, [(1, 123), (2, 123)])
        with self.assertRaisesRegex(ContractError, "REGION_DUPLICATE_HASH"):
            self.observer.read(2)

    def test_complete_sequence_can_still_be_waiting_for_reclaim(self):
        # Recovery and two identical reads cannot by themselves distinguish
        # this transient state from a settled, full device.
        self.index(0, [(1, 800)])
        self.observer.observe("recovered", 1, False)
        for slot in range(1, r.SLOTS):
            self.index(slot, [(slot + 1, 800 + slot)])
        with self.assertRaisesRegex(ContractError, "REGION_PENDING_RECLAIM"):
            self.observer.observe("fill", r.SLOTS, False)
        self.assertEqual(self.observer.last, 1)
        self.blocks.seek(0)
        self.blocks.write(bytes(r.PAGE))
        observed = self.observer.observe("fill", r.SLOTS, False)
        self.assertEqual(observed["heads"], [0, *range(2, r.SLOTS + 1)])

    def test_placement_is_anonymous_and_follows_a_region_rewrite(self):
        def result(phase, q, n):
            point = {"query_id": q}
            self.observer(phase, point, {"source_fills": {"entries": n}, "disk_hits": {"entries": 1}})
            return point.get("regions")

        self.index(0, [(1, 412)])
        result("recovered", d.PROBE, 0)
        self.index(1, [(2, 4200), (3, 4210)])
        self.assertIsNone(result("prime", 0, 1))
        prime = result("prime", 3, 2)
        self.assertEqual(prime["placed"], [[0, 1], [1, 1]])
        self.assertEqual(prime["hot_per_region"][1], 2)
        self.index(1, [(4, 5221)])
        self.assertEqual(sum(result("fill", 201, 3)["hot_per_region"]), 0)
        self.index(3, [(5, 4210)])
        hot = result("fill", 3, 4)
        self.assertEqual(hot["placed"], [[1, 3]])
        self.assertEqual(sum(hot["hot_per_region"]), 1)
        self.index(4, [(6, 4200)])
        with self.assertRaisesRegex(ContractError, "REGION_BACKGROUND_HOT_WRITE"):
            result("replay", 201, 5)


class RefetchAnalysisTests(unittest.TestCase):
    def test_reordered_hot_groups_cannot_move_a_burst_to_an_earlier_boundary(self):
        def event(q, start, gets):
            return dict(query_id=q, origin_event_start=start, origin_event_end=start + 2 * gets,
                        s3_range_get_attempts=gets, s3_range_gets=gets)

        def replay(events):
            cursor = 0
            for row in events:
                cursor = analysis.advance_cursor(row, cursor)
            return cursor

        hits = [event(q, 0, 0) for q in range(4)]
        background = [event(200, 0, 1)]
        burst = [event(q, 2 + q * 2, 1) for q in range(4)]
        self.assertEqual(replay(hits + background + burst), 10)
        with self.assertRaisesRegex(ValueError, "origin events"):
            replay(burst + background + hits)
        with self.assertRaisesRegex(ValueError, "origin events"):
            replay([{**background[0], "origin_event_end": 1}])

    def test_recovery_and_revisit_observations_are_required(self):
        for phase in ("recovered", "revisit"):
            with self.subTest(phase=phase), self.assertRaisesRegex(ValueError, "observation point"):
                list(analysis.region_windows({phase: {"samples": [{"query_id": 100}]}}))

    def test_region_windows_count_reuse_and_report_out_of_order_retirements(self):
        def row(q, heads=None, counts=None):
            item = dict(query_id=q, s3_range_gets=1, cache=dict(source_fills={"bytes": 4096}, memory_evictions=2))
            if heads is not None:
                item["regions"] = dict(heads=heads + [0] * 13, hot_per_region=counts + [0] * 13, placed=[])
            return item

        samples = [row(200), row(209, [1, 3, 5], [3, 2, 4]), row(219, [0, 3, 7], [0, 2, 0]),
                   row(229, [9, 0, 7], [0, 0, 0])]
        phases = {"fill": {"samples": samples}}
        first, reused, cleared = list(analysis.region_windows(phases))
        self.assertEqual((first["queries"], first["fill_bytes"], first["memory_evictions"]), (2, 8192, 4))
        self.assertIsNone(first["oldest_retired"])
        self.assertEqual((reused["regions_retired"], reused["regions_added"], reused["hot_lost"]), (2, 1, 7))
        self.assertFalse(reused["oldest_retired"])
        self.assertTrue(cleared["oldest_retired"])
        self.assertEqual(cleared["hot_lost"], 2)
        del samples[1]["regions"]
        with self.assertRaisesRegex(ValueError, "observation point"):
            list(analysis.region_windows(phases))

    def test_pair_rejects_device_or_environment_change(self):
        report = dict.fromkeys(analysis.INPUT_FIELDS, "fixed")
        report.update(cache_nvme={"major_minor": "259:2"}, minio_object_device="259:2",
                      minio_and_cache_share_device=True, environment={"kernel": "6.17"})
        ref = analysis.check_inputs(report, None)
        analysis.check_inputs({**report, "reverse": True, "hot_every": 10}, ref)
        for changes in (
            {"minio_object_device": "259:3", "minio_and_cache_share_device": False},
            {"cache_nvme": {"major_minor": "259:2", "filesystem": "ext4"}},
            {"environment": {"kernel": "6.18"}},
        ):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "differ across runs"):
                analysis.check_inputs({**report, **changes}, ref)

    def test_rejects_incomplete_gate_set(self):
        gates = dict.fromkeys(("recall", "workers", "hot_control", "disk_recovery", "origin_accounting"), True)
        analysis.check_gates(8, gates)
        with self.assertRaisesRegex(ValueError, "gates"):
            analysis.check_gates(100, gates)
        gates.update(over_capacity=True, background_refetch=True, probe_refetch=True)
        analysis.check_gates(100, gates)
        for name in gates:
            with self.subTest(gate=name), self.assertRaisesRegex(ValueError, "gates"):
                analysis.check_gates(100, {**gates, name: False})

    def test_rejects_inconsistent_origin_counts_before_grouping(self):
        totals = dict(s3_range_get_attempts=2, s3_range_gets=2, s3_bytes=1052672)
        row = dict(**totals, ranges=[[0, 0, 4096], [0, 4096, 1048576]],
                   response_complete=True, origin_after_broker_join=totals)
        analysis.check_origin(row)
        for key, value in (
            ("s3_range_gets", 0), ("s3_range_get_attempts", 1), ("s3_bytes", 0),
            ("ranges", [[0, 0, 4096], [0, 4096, 4096]]), ("response_complete", False),
            ("origin_after_broker_join", {**totals, "s3_bytes": 1}),
        ):
            with self.subTest(field=key), self.assertRaisesRegex(ValueError, "origin"):
                analysis.check_origin({**row, key: value})

    def test_schedule_rejects_mislabelled_table_or_worker_order(self):
        runs = [{"scenario": name, "mode": mode} for name, mode in (
            ("seed", "diagnostic"), ("disk", "diagnostic"), ("seed", "timed"),
            ("disk", "timed"), ("control", "diagnostic"), ("control", "timed"),
        )]
        for order in d.ORDERS:
            report = dict(query_count=100, scenarios=d.plans(100, order, 10, 3), runs=runs,
                          background_order=order, hot_every=10, hot_shift=3, reverse=True)
            self.assertEqual(analysis.check_schedule(report), "fill")
            later = d.plans(100, order, 10, 3, probe_after="replay")
            self.assertEqual(analysis.check_schedule({**report, "scenarios": later}), "replay")
            later["disk"] = {k: later["disk"][k] for k in ("recovered", "prime", "revisit", "fill", "replay")}
            with self.assertRaisesRegex(ValueError, "phase order"):
                analysis.check_schedule({**report, "scenarios": later})
            with self.assertRaisesRegex(ValueError, "worker order"):
                analysis.check_schedule({**report, "reverse": False})
            other = "rotate" if order == "natural" else "natural"
            with self.assertRaisesRegex(ValueError, "Background order"):
                analysis.check_schedule({**report, "background_order": other})

    def test_replay_distinguishes_absence_before_and_reuse_during_the_group(self):
        def row(q, fills=0, mark=None):
            data = {
                "query_id": q, "s3_range_gets": int(fills > 0),
                "cache": {"source_fills": {"entries": fills}, "disk_hits": {"entries": 0},
                          "memory_hits": {"entries": 1}},
            }
            if mark is not None:
                heads, last, counts, placed = mark
                data["regions"] = {
                    "heads": heads + [0] * (16 - len(heads)), "last": last, "placed": placed,
                    "hot_per_region": counts + [0] * (16 - len(counts)),
                }
            return data

        def group(fills, mark):
            return [row(0, fills), row(1), row(2), row(3, mark=mark)]

        initial = ([1, 2, 3], 3, [0, 1, 1], [[0, 1], [1, 2]])
        before = ([1, 4, 3], 4, [0, 0, 1], [])
        after = ([1, 4, 5], 6, [0, 0, 2], [[0, 2], [1, 2]])
        retained = ([1, 4, 5], 6, [0, 0, 2], [])
        phases = {
            "recovered": {"samples": [row(100, mark=([1], 1, [0], []))]},
            "prime": {"samples": group(2, initial)},
            "fill": {"samples": [row(200, 1, before), *group(2, after)]},
            "revisit": {"samples": [row(100, mark=retained)]},
            "replay": {"samples": [row(200, mark=retained), *group(0, retained)]},
        }
        first, repeated = list(analysis.hot_groups(phases, 1))
        self.assertEqual((first["absent_before"], first["absent_after"]), (1, 0))
        self.assertEqual((first["refilled_absent"], first["refilled_present"]), (1, 1))
        self.assertEqual((first["regions_retired_between"], first["regions_retired_during"]), (1, 1))
        self.assertEqual(repeated["refilled_absent"] + repeated["refilled_present"], 0)
        self.assertEqual(repeated["background_position"], 2)
        deferred = {k: phases[k] for k in ("recovered", "prime", "fill", "replay")}
        deferred["revisit"] = {"samples": [row(100, 1, ([1, 4, 7], 7, [0, 0, 0], []))]}
        self.assertEqual(list(analysis.hot_groups(deferred, 1)), [first, repeated])
        bad = deepcopy(phases)
        bad["fill"]["samples"][-1]["regions"]["hot_per_region"][2] = 1
        with self.assertRaisesRegex(ValueError, "inventory differs"):
            list(analysis.hot_groups(bad, 1))
        bad = deepcopy(phases)
        del bad["replay"]["samples"][0]["regions"]
        with self.assertRaisesRegex(ValueError, "Missing hot boundary"):
            list(analysis.hot_groups(bad, 1))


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
                   memory_used_bytes=4136, disk_hit_aligned_bytes=8192, device_read_request_bytes=8192)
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
        d.DiskPressureWorkload.configure(report, SimpleNamespace(
            s3_range_mss_bytes=None, query_count=count, reverse=False,
            background_order="natural", hot_every=None, hot_shift=0, observe_regions=False, probe_after="fill",
            reinsertion=None,
        ))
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
