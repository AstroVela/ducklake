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
    return {"history_bytes": 1 << 20, "credit_bytes": 0, **dict.fromkeys(a.DECISIONS, 0)}


def initial(policy):
    return {**counters(), "reinsertion": decisions() if policy != "off" else None}


def worker(policy):
    obj = d.DiskPressureWorkload.__new__(d.DiskPressureWorkload)
    obj.args = SimpleNamespace(reinsertion=policy, query_count=100)
    return obj


class ComparisonDriverTests(unittest.TestCase):
    def test_no_sequence_observer_in_comparison(self):
        for policy in a.POLICIES:
            args = SimpleNamespace(reinsertion=policy, s3_range_mss_bytes=None, observe_regions=True)
            with self.assertRaisesRegex(ContractError, "DISK_REINSERTION_OBSERVER"):
                d.DiskPressureWorkload.configure({}, args)

    def test_all_policies_open_before_timing(self):
        for policy in a.POLICIES:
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
        run = {"mode": "diagnostic", "scenario": "disk", "initial": initial("recent"),
               "cache_open": {"policy": "recent"}}
        previous = {**initial("recent"), "opened": False, "device_write_request_bytes": 1024}
        previous["source_fills"] = {"entries": 5, "bytes": 20480}
        previous["device_read_request_bytes"] = 4096
        previous["reinsertion"].update(examined=5, selected=2, selected_aligned_bytes=8192, credit_bytes=4096,
                                       enqueue_attempts=1,
                                       enqueued_aligned_bytes=4096, copy_read_requests=1, copy_read_request_bytes=4096)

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
        previous.update(disk_hits={"entries": 1, "bytes": 1024}, disk_hit_aligned_bytes=4096)
        with self.assertRaisesRegex(ContractError, "DISK_COPY_READS"):
            close()
        previous["device_read_request_bytes"] += 4096
        previous["reinsertion"].update(enqueue_attempts=0, enqueued_aligned_bytes=0)
        with self.assertRaisesRegex(ContractError, "DISK_NO_COPY_ATTEMPT"):
            close()

    def test_per_query_reinsertion_totals_are_monotone_and_kept_for_audit(self):
        before = {**initial("recent"), "opened": False, **dict.fromkeys(d.p.RESOURCE_BYTES, 4096)}
        before["reinsertion"].update(examined=5, over_budget=1, selected=2, selected_aligned_bytes=8192,
                                     enqueue_attempts=1, enqueued_aligned_bytes=4096, copy_read_requests=1,
                                     copy_read_request_bytes=4096)
        before["source_fills"] = {"entries": 4, "bytes": 16384}
        before["device_read_request_bytes"] = 4096
        run = {"cache_open": {"policy": "recent"}, "initial": initial("recent")}
        after = {**before, "memory_hits": {"entries": 1, "bytes": 512}}
        self.assertEqual(d.p.delta(before, after, run=run)["reinsertion_totals"], before["reinsertion"])
        for field in a.DECISIONS:
            bad = {**before["reinsertion"], field: before["reinsertion"][field] - 1}
            with self.subTest(field=field), self.assertRaisesRegex(ContractError, "REINSERTION_REGRESSION"):
                d.p.delta(before, {**after, "reinsertion": bad}, run=run)
        for invalid in (None, {**before["reinsertion"], "history_bytes": 4096}):
            with self.assertRaisesRegex(ContractError, "REINSERTION_REGRESSION"):
                d.p.delta(before, {**after, "reinsertion": invalid}, run=run)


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
                                  selected_aligned_bytes=8192, enqueued_aligned_bytes=4096, copy_read_requests=1,
                                  copy_read_request_bytes=4096)
        self.run_record = {"cache_open": {"pid": before["pid"], "policy": "recent"},
                           "initial": before, "closed_stats": end}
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
        self.assertEqual(cost["disk_rehit_pct"], 0)
        self.assertEqual(cost["unhit_copies"], 1)
        self.assertEqual(cost["noncopy_device_read_request_bytes"], 0)
        self.assertEqual(cost["unreturned_copy_reads"], 1)
        self.assertEqual(cost["unreturned_copy_read_bytes"], 4096)

    def test_verified_hits_and_bytes_use_published_generations(self):
        for counters in (self.run_record["closed_stats"], self.samples[0]["cache"]):
            counters["disk_hits"] = {"entries": 3, "bytes": 12000}
            counters["memory_hits"] = {"entries": 1, "bytes": 4000}
            counters["memory_evictions"] = 1
            counters["disk_hit_aligned_bytes"] = 3 * 4096
            counters["device_read_request_bytes"] += 2 * 4096
            counters.get("reinsertion_totals", counters["reinsertion"]).update(
                disk_rehits=1, rehit_aligned_bytes=4096, eviction_enqueues=1, deferred=4,
                selected=1, selected_aligned_bytes=4096, credit_bytes=8192,
                reserved_enqueues=1, reserved_aligned_bytes=4096,
                copy_read_requests=0, copy_read_request_bytes=0,
                eviction_rehits=1, eviction_rehit_aligned_bytes=4096, eviction_aligned_bytes=4096,
            )
        cost = a.write_cost(self.run_record, "deferred", self.samples)
        self.assertEqual(cost["disk_rehit_pct"], 100)
        self.assertEqual(cost["rehit_byte_pct"], 100)
        self.assertEqual(cost["eviction_rehit_pct"], 100)
        self.assertIsNone(cost["immediate_rehit_pct"])
        self.assertEqual(cost["noncopy_device_read_request_bytes"], 3 * 4096)
        self.assertEqual(cost["disk_hit_aligned_bytes"], 3 * 4096)
        self.assertEqual(cost["other_device_read_request_bytes"], 0)
        self.assertEqual(cost["unhit_copies"], 0)
        with self.assertRaisesRegex(ValueError, "deferred count"):
            a.write_cost(self.run_record, "recent", self.samples)
        for counters in (self.run_record["closed_stats"], self.samples[0]["cache"]):
            counters["memory_evictions"] = 0
        with self.assertRaisesRegex(ValueError, "observed evictions"):
            a.write_cost(self.run_record, "deferred", self.samples)
        for counters in (self.run_record["closed_stats"], self.samples[0]["cache"]):
            counters["memory_evictions"] = 1
        for counters in (self.run_record["closed_stats"], self.samples[0]["cache"]):
            counters["memory_hits"] = {"entries": 0, "bytes": 0}
        with self.assertRaisesRegex(ValueError, "reserved credit"):
            a.write_cost(self.run_record, "deferred", self.samples)
        for counters in (self.run_record["closed_stats"], self.samples[0]["cache"]):
            counters.update(memory_hits={"entries": 1, "bytes": 4000}, disk_hits={"entries": 0, "bytes": 0},
                            disk_hit_aligned_bytes=0)
        with self.assertRaisesRegex(ValueError, "exceed verified"):
            a.write_cost(self.run_record, "deferred", self.samples)

    def test_ordinary_selection_must_leave_the_reserve_online_and_offline(self):
        self.run_record["cache_open"]["policy"] = "deferred"
        before = self.run_record["initial"]
        end, sample = self.run_record["closed_stats"], self.samples[0]["cache"]
        for balance in (0, 8 * a.hot.MIB - 1, 8 * a.hot.MIB):
            for counters in (end, sample):
                counters["source_fills"] = {"entries": 12, "bytes": balance + 16384}
                counters.get("reinsertion_totals", counters["reinsertion"])["credit_bytes"] = balance
            if balance == 8 * a.hot.MIB:
                d.p.check_reinsertion(before, end, self.run_record)
                a.write_cost(self.run_record, "deferred", self.samples)
                continue
            with self.assertRaisesRegex(ContractError, "PRESSURE_RESERVED_CREDIT"):
                d.p.check_reinsertion(before, end, self.run_record)
            with self.assertRaisesRegex(ValueError, "reserved credit"):
                a.write_cost(self.run_record, "deferred", self.samples)

    def test_only_reserved_ram_writes_can_follow_a_selection_at_the_floor(self):
        floor = 8 * a.hot.MIB
        before = dict(decisions(), credit_bytes=floor + 8192)
        after = dict(before, selected=2, selected_aligned_bytes=8192, credit_bytes=floor - 8192,
                     eviction_enqueues=1, eviction_aligned_bytes=4096,
                     reserved_enqueues=1, reserved_aligned_bytes=4096)
        hits = {"entries": 1, "bytes": 4000}
        self.assertTrue(a.valid_reserve(before, after, "deferred", hits))
        self.assertFalse(a.valid_reserve(before, after, "deferred", dict(hits, bytes=4005)))
        for fields in ({"credit_bytes": floor - 8193}, {"reserved_enqueues": 0},
                       {"reserved_aligned_bytes": 8192}, {"eviction_enqueues": 0},
                       {"reserved_enqueues": 0, "reserved_aligned_bytes": 0}):
            self.assertFalse(a.valid_reserve(before, {**after, **fields}, "deferred", hits))
        high = dict(before, credit_bytes=floor + 16384)
        self.assertFalse(a.valid_reserve(high, dict(after, credit_bytes=floor), "deferred", hits))
        # The first of two pages reaches the floor exactly. Only the second
        # one can need the reserve, even if both RAM entries were reused.
        both = dict(after, eviction_enqueues=2, eviction_aligned_bytes=8192,
                    reserved_enqueues=2, reserved_aligned_bytes=8192)
        two = {"entries": 2, "bytes": 8000}
        self.assertFalse(a.valid_reserve(before, both, "deferred", two))
        self.assertTrue(a.valid_reserve(before, dict(both, reserved_enqueues=1, reserved_aligned_bytes=4096),
                                        "deferred", two))

    def test_copy_reads_cannot_also_pay_for_foreground_disk_hits(self):
        end, sample = self.run_record["closed_stats"], self.samples[0]["cache"]
        for s in (end, sample):
            s.update(disk_hits={"entries": 1, "bytes": 1024}, disk_hit_aligned_bytes=4096)
            s.get("reinsertion_totals", s["reinsertion"]).update(disk_rehits=1, rehit_aligned_bytes=4096)
        with self.assertRaisesRegex(ValueError, "Invalid copy reads"):
            a.write_cost(self.run_record, "recent", self.samples)
        # A later scan during shutdown cannot retroactively cover the copy.
        with self.assertRaisesRegex(ContractError, "DISK_COPY_READS"):
            d.p.check_reinsertion(self.run_record["initial"], end, self.run_record)
        end["device_read_request_bytes"] += 4096
        with self.assertRaisesRegex(ValueError, "Invalid copy reads"):
            a.write_cost(self.run_record, "recent", self.samples)
        sample["device_read_request_bytes"] += 4096
        d.p.check_reinsertion(self.run_record["initial"], end, self.run_record)
        cost = a.write_cost(self.run_record, "recent", self.samples)
        self.assertEqual(cost["other_device_read_request_bytes"], 0)
        self.assertEqual(cost["after_last_device_read_request_bytes"], 0)
        # A background read can also finish between two samples. Its device
        # byte counter can lead the copy counter but never trail it.
        sample["reinsertion_totals"] = dict(sample["reinsertion_totals"], copy_read_requests=0,
                                             copy_read_request_bytes=0, enqueue_attempts=0,
                                             enqueued_aligned_bytes=0, disk_rehits=0, rehit_aligned_bytes=0)
        end["reinsertion"].update(disk_rehits=0, rehit_aligned_bytes=0)
        self.assertEqual(a.write_cost(self.run_record, "recent", self.samples)["copy_read_requests"], 1)

    def test_noncopy_hits_need_their_own_device_pages(self):
        end, sample = self.run_record["closed_stats"], self.samples[0]["cache"]
        for s in (end, sample):
            s.update(disk_hits={"entries": 3, "bytes": 12000}, disk_hit_aligned_bytes=3 * 4096)
        end["device_read_request_bytes"] += 3 * 4096
        with self.assertRaisesRegex(ValueError, "Invalid foreground disk reads"):
            a.write_cost(self.run_record, "recent", self.samples)
        sample["device_read_request_bytes"] += 3 * 4096
        self.assertEqual(a.write_cost(self.run_record, "recent", self.samples)["disk_hit_aligned_bytes"], 12288)
        end["disk_hit_aligned_bytes"] += 4096
        with self.assertRaisesRegex(ValueError, "Invalid foreground disk reads"):
            a.write_cost(self.run_record, "recent", self.samples)

    def test_unpublished_writes_and_missing_sequences_fail_both_checks(self):
        seed = [[1, 4]]
        end = [[7, 9]]
        closed = self.run_record["closed_stats"]
        cost = a.write_cost(self.run_record, "recent", self.samples)
        index = {("seed", "diagnostic"): {"cold": {"samples": [{"cache": closed}]}},
                 ("disk", "diagnostic"): {"recovered": {"samples": [{"cache": {"disk_hits": {"entries": 4}}}]}}}

        def reconcile(counts):
            d.reconcile(counts, 4, closed)

        def check(counts):
            report = {"inventory": counts, "reinsertion": "recent"}
            a.check_inventory(report, index, cost)

        valid = {"seed": seed, "end": end, "snapshots": [[[2, 6]], [[2, 5], [7, 8]]]}
        for validate, error in ((reconcile, ContractError), (check, ValueError)):
            validate(valid)
            # Repeated observations of old entries cannot account for a missing 6.
            for broken in ({"seed": [[1, 3]]}, {"snapshots": [[[1, 5]], [[3, 5], [7, 8]]]},
                           {"end": [[7, 8]]}, {"snapshots": [[[4, 10]]]}):
                with self.assertRaises(error):
                    validate({**valid, **broken})

    def test_end_of_run_retirement_is_a_lower_bound_per_path(self):
        def query(fills, attempts, ram):
            return {"cache": {"source_fills": {"entries": fills},
                              "reinsertion_totals": {"enqueue_attempts": attempts, "eviction_enqueues": ram}}}

        # Seed 1..4. Complete intervals end at 10, 14, and 18. If sequence
        # 13 remains, even the submissions in the second interval are unknown.
        samples = [query(2, 4, 1), query(0, 8, 3), query(2, 10, 4)]
        inventory = {"seed": [[1, 4]], "end": [[13, 13], [16, 18]]}
        returns = {"disk_rehits": 3, "eviction_rehits": 2}
        self.assertEqual(a.retired_unhit_min(inventory, samples, returns), {
            "unhit_retired_min": 2, "unhit_retired_immediate_min": 2, "unhit_retired_ram_min": 0,
        })
        inventory["end"] = [[15, 18]]
        self.assertEqual(a.retired_unhit_min(inventory, samples, returns), {
            "unhit_retired_min": 5, "unhit_retired_immediate_min": 4, "unhit_retired_ram_min": 1,
        })
        inventory["end"] = [[1, 18]]
        self.assertEqual(a.retired_unhit_min(inventory, samples, returns)["unhit_retired_min"], 0)

    def test_retirement_excludes_unobserved_write_order_and_late_hits(self):
        inventory = {"seed": [[1, 4]], "end": [[9, 12]]}
        first = {"cache": {"source_fills": {"entries": 1},
                           "reinsertion_totals": {"enqueue_attempts": 3, "eviction_enqueues": 2}}}
        last = {"cache": {"source_fills": {"entries": 1},
                          "reinsertion_totals": {"enqueue_attempts": 6, "eviction_enqueues": 3}}}
        returns = {"disk_rehits": 4, "eviction_rehits": 2}
        self.assertEqual(a.retired_unhit_min(inventory, [first, last], returns)["unhit_retired_min"], 0)
        default = [{"cache": {"source_fills": {"entries": 4}}}] * 2
        self.assertEqual(a.retired_unhit_min(inventory, default, dict(disk_rehits=0, eviction_rehits=0)),
                         dict(unhit_retired_min=0, unhit_retired_ram_min=0, unhit_retired_immediate_min=0))

    def test_recovery_cannot_consume_a_copy_submitted_later(self):
        end = self.run_record["closed_stats"]
        end["disk_hits"] = {"entries": 1, "bytes": 1024}
        early = deepcopy(self.run_record["initial"])
        early["disk_hits"] = end["disk_hits"]
        early["disk_hit_aligned_bytes"] = end["disk_hit_aligned_bytes"] = 4096
        early["device_read_request_bytes"] += 4096
        end["device_read_request_bytes"] += 4096
        for s in (early["reinsertion"], self.samples[0]["cache"]["reinsertion_totals"], end["reinsertion"]):
            s.update(disk_rehits=1, rehit_aligned_bytes=4096)
        with self.assertRaisesRegex(ContractError, "PRESSURE_REHIT_TRANSITION"):
            d.p.check_reinsertion(self.run_record["initial"], early, self.run_record)
        early.update(device_read_request_bytes=4096, device_write_request_bytes=0,
                     reinsertion_totals=early["reinsertion"])
        with self.assertRaisesRegex(ValueError, "Invalid copy transition"):
            a.write_cost(self.run_record, "recent", [{"cache": early}, *self.samples])

    def test_ram_eviction_cannot_spend_an_older_selection(self):
        pending = dict(decisions(), examined=2, deferred=1, selected=1, selected_aligned_bytes=8192)
        later = dict(pending, enqueue_attempts=1, enqueued_aligned_bytes=8192,
                     eviction_enqueues=1, eviction_aligned_bytes=8192)
        self.assertTrue(a.valid_copy_transition(decisions(), pending))
        self.assertFalse(a.valid_copy_transition(pending, later))
        small = dict(later, selected=2, selected_aligned_bytes=12288)
        self.assertFalse(a.valid_copy_transition(pending, small))
        self.assertTrue(a.valid_copy_transition(pending, dict(small, selected_aligned_bytes=16384)))
        self.assertFalse(a.valid_copy_reads(dict(later, copy_read_request_bytes=4096), 4096))
        # The disk load really can complete one sample later.
        immediate = dict(pending, enqueue_attempts=1, enqueued_aligned_bytes=8192,
                         copy_read_requests=1, copy_read_request_bytes=8192)
        self.assertTrue(a.valid_copy_transition(pending, immediate))

    def test_each_path_obeys_its_own_submission_count_and_bytes(self):
        start = decisions()
        sent = dict(start, examined=5, selected=3, selected_aligned_bytes=16384,
                    enqueue_attempts=3, enqueued_aligned_bytes=16384, deferred=1,
                    eviction_enqueues=1, eviction_aligned_bytes=8192, copy_read_requests=2, copy_read_request_bytes=8192)
        hit = dict(sent, disk_rehits=1, rehit_aligned_bytes=8192, eviction_rehits=1,
                   eviction_rehit_aligned_bytes=8192)
        self.assertTrue(a.valid_copy_transition(start, sent))
        self.assertTrue(a.valid_copy_transition(sent, hit))
        for fields in ({"eviction_rehits": 0}, {"eviction_rehit_aligned_bytes": 4096},
                       {"disk_rehits": 2, "eviction_rehits": 2},
                       {"disk_rehits": 3, "eviction_rehits": 0, "eviction_rehit_aligned_bytes": 0},
                       {"eviction_enqueues": 2, "deferred": 2}):
            with self.subTest(fields=fields):
                self.assertFalse(a.valid_copy_transition(sent, {**hit, **fields}))

    def test_a_later_fill_cannot_fund_a_recovered_copy(self):
        end = self.run_record["closed_stats"]
        end["disk_hits"] = {"entries": 1, "bytes": 1024}
        early = deepcopy(self.run_record["initial"])
        early["disk_hits"] = end["disk_hits"]
        early["disk_hit_aligned_bytes"] = end["disk_hit_aligned_bytes"] = 4096
        early["device_read_request_bytes"] += 8192
        early["reinsertion"].update(examined=1, selected=1, selected_aligned_bytes=4096,
                                    enqueue_attempts=1, enqueued_aligned_bytes=4096,
                                    copy_read_requests=1, copy_read_request_bytes=4096)
        for s in (early["reinsertion"], self.samples[0]["cache"]["reinsertion_totals"], end["reinsertion"]):
            s.update(disk_rehits=1, rehit_aligned_bytes=4096)
        end["device_read_request_bytes"] += 8192
        with self.assertRaisesRegex(ContractError, "PRESSURE_REHIT_TRANSITION"):
            d.p.check_reinsertion(self.run_record["initial"], early, self.run_record)
        early.update(device_read_request_bytes=8192, device_write_request_bytes=0,
                     reinsertion_totals=early["reinsertion"])
        with self.assertRaisesRegex(ValueError, "Invalid copy budget"):
            a.write_cost(self.run_record, "recent", [{"cache": early}, *self.samples])

    def test_copy_bytes_must_fit_measured_disk_reads_and_verified_payload(self):
        start = decisions()
        aligned = a.hot.MIB + 4096
        hit = dict(start, examined=1, selected=1, selected_aligned_bytes=aligned, enqueue_attempts=1,
                   enqueued_aligned_bytes=aligned, disk_rehits=1, rehit_aligned_bytes=aligned,
                   copy_read_requests=1, copy_read_request_bytes=aligned)
        self.assertTrue(a.valid_copy_sample(start, hit, aligned * 2, 1, a.hot.MIB, aligned))
        self.assertFalse(a.valid_copy_sample(start, hit, aligned * 2, 1, 4096, aligned))
        self.assertFalse(a.valid_copy_sample(start, hit, aligned * 2, 1, a.hot.MIB, 8192))
        self.assertFalse(a.valid_copy_reads(dict(hit, copy_read_request_bytes=0), aligned))

    def test_only_immediate_selections_can_pay_for_copy_reads(self):
        ram = dict(decisions(), selected=1, selected_aligned_bytes=8192, enqueue_attempts=1, enqueued_aligned_bytes=8192,
                   eviction_enqueues=1, eviction_aligned_bytes=8192)
        self.assertTrue(a.valid_copy_reads(ram, 4096))
        self.assertFalse(a.valid_copy_reads(dict(ram, copy_read_requests=1, copy_read_request_bytes=4096), 4096))
        pending = dict(ram, selected=2, selected_aligned_bytes=16384)
        self.assertTrue(a.valid_copy_reads(pending, 65536))
        for loaded, valid in ((0, False), (4096, False), (8192, True), (12288, False)):
            active = dict(pending, copy_read_requests=1, copy_read_request_bytes=loaded)
            self.assertEqual(a.valid_copy_reads(active, 65536), valid)

    def test_deferred_decision_cannot_fund_a_disk_read(self):
        old = decisions()
        bad = dict(old, examined=1, deferred=1, selected=1, selected_aligned_bytes=8192,
                   copy_read_requests=1, copy_read_request_bytes=8192)
        self.assertFalse(a.valid_copy_transition(old, bad))
        self.assertTrue(a.valid_copy_transition(old, dict(bad, deferred=0)))
        # A previous real selection can complete while only RAM decisions are made.
        prior = dict(old, examined=1, selected=1, selected_aligned_bytes=8192)
        self.assertTrue(a.valid_copy_transition(prior, dict(bad, examined=2)))

    def test_caps_apply_to_each_disk_hit_group(self):
        large = a.hot.MIB + 4096
        full, tiny = (1, large), (1, 4096)
        self.assertTrue(a.fits_payload(a.hot.MIB + 4004, full, tiny))
        self.assertFalse(a.fits_payload(a.hot.MIB + 4096, full, tiny))
        self.assertTrue(a.fits_payload(a.hot.MIB + 4096, (2, large + 4096)))
        self.assertTrue(a.fits_payload(4006, (2, 12288)))
        self.assertFalse(a.fits_payload(4005, (2, 12288)))
        after = dict(decisions(), disk_rehits=1, rehit_aligned_bytes=large)
        self.assertFalse(a.valid_copy_sample(decisions(), after, 0, 2, a.hot.MIB + 4096, large + 4096))

    def test_credit_overflow_cannot_fund_later_queries(self):
        m = a.hot.MIB
        full = dict(decisions(), credit_bytes=32 * m)
        self.assertTrue(a.valid_credit(decisions(), full, 64 * m))
        self.assertFalse(a.valid_credit(decisions(), dict(full, credit_bytes=33 * m), 64 * m))
        self.assertTrue(a.valid_credit(full, dict(decisions(), selected_aligned_bytes=16 * m), 0))
        self.assertFalse(a.valid_credit(full, dict(decisions(), selected_aligned_bytes=17 * m), 0))
        # Fills and copies can land on either side of the sample's peak.
        for credit in (28, 30, 32):
            mixed = dict(decisions(), selected_aligned_bytes=2 * m, credit_bytes=credit * m)
            self.assertTrue(a.valid_credit(full, mixed, 4 * m))
        self.assertFalse(a.valid_credit(full, dict(mixed, credit_bytes=27 * m), 4 * m))

    def test_unearned_balance_is_rejected_online_and_offline(self):
        end = self.run_record["closed_stats"]
        end["reinsertion"]["credit_bytes"] = 4096
        self.samples[0]["cache"]["reinsertion_totals"]["credit_bytes"] = 4096
        with self.assertRaisesRegex(ContractError, "PRESSURE_REHIT_TRANSITION"):
            d.p.check_reinsertion(self.run_record["initial"], end, self.run_record)
        with self.assertRaisesRegex(ValueError, "Invalid copy budget"):
            a.write_cost(self.run_record, "recent", self.samples)

    def test_publication_audit_samples_only_after_write_progress(self):
        class Blocks:
            def fileno(self):
                return 4

        with patch.object(d.residency, "checksum_function"), patch.object(d.residency, "scan") as scan:
            scan.return_value = ([], dict.fromkeys((2, 1, 4, 6, 5)))
            audit = d.PublicationAudit(Blocks())
            for distance in (1, 4, 5, 8):
                audit(None, None, {"device_write_request_bytes": distance * d.residency.REGION})
        self.assertEqual(scan.call_count, 3)
        self.assertEqual(audit.counts["seed"], [[1, 2], [4, 6]])
        self.assertEqual(audit.counts["snapshots"], [audit.counts["seed"]] * 2)

    def test_rejects_mislabelled_or_unbalanced_counters(self):
        with self.assertRaisesRegex(ValueError, "Unexpected reinsertion"):
            a.write_cost(self.run_record, "off", self.samples)
        for update in ({"device_write_request_bytes": 1}, {"source_fills": {"entries": 3, "bytes": 16384}}):
            other = deepcopy(self.run_record)
            other["closed_stats"].update(update)
            with self.assertRaises(ValueError):
                a.write_cost(other, "recent", self.samples)
        for change in ({"enqueue_attempts": 3}, {"over_budget": 7}, {"selected_aligned_bytes": 16384},
                       {"selected_aligned_bytes": 4095}, {"selected": False}, {"history_bytes": 0},
                       {"tracking_gaps": 1}, {"disk_rehits": 1}, {"rehit_aligned_bytes": 4096},
                       {"copy_read_request_bytes": 8192}, {"eviction_enqueues": 2}, {"deferred": 1}, {"reserved_skips": 1},
                       {"eviction_rehits": 1}, {"eviction_aligned_bytes": 4096},
                       {"enqueued_aligned_bytes": 12288}):
            other = deepcopy(self.run_record)
            other["closed_stats"]["reinsertion"].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                a.write_cost(other, "recent", self.samples)

    def test_rechecks_decisions_between_samples_and_through_close(self):
        prior = deepcopy(self.samples[0])
        for tier in a.TIERS:
            prior["cache"][tier] = {"entries": 0, "bytes": 0}
        prior["cache"].update(device_read_request_bytes=0, device_write_request_bytes=0)
        prior["cache"]["reinsertion_totals"] = decisions()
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
        for i, policy in enumerate((*a.POLICIES, *reversed(a.POLICIES))):
            row = dict(background_order="natural", hot_every=20, hot_shift=0, probe_after="fill",
                       reverse=i > 2, reinsertion=policy, hot_p95_ms={"off": 100, "recent": 50, "deferred": 40}[policy],
                       hot_bursts=0, enqueue_attempts=0, disk_rehits=0, unhit_copies=0, unhit_aligned_bytes=0,
                       copy_read_requests=0, copy_read_request_bytes=0, noncopy_device_read_request_bytes=64,
                       unreturned_copy_reads=0, unreturned_copy_read_bytes=0,
                       disk_hit_aligned_bytes=0, other_device_read_request_bytes=64,
                       hot_gets=0, hot_bytes=0, background_bytes=22, background_gets=2,
                       background_repeated_bytes=4, sweep_bytes=22, disk_worker_bytes=32,
                       peak_worker_hwm_bytes=4096, device_read_request_bytes=64,
                       device_write_request_bytes=32, fill_bytes=16, write_amplification=2)
            rows.append((2 * i, 2 * i + 1, row))
        _, pairs = a.compare(reversed(rows))
        self.assertEqual([p["hot_p95_ms_deferred_vs_off_pct"] for p in pairs], [-60, -60])
        self.assertEqual([p["hot_p95_ms_deferred_vs_recent_pct"] for p in pairs], [-20, -20])
        self.assertIsNone(pairs[0]["hot_gets_deferred_vs_off_pct"])
        for invalid in (rows[:5], rows + [(12, 13, rows[0][2])], [(0, 3, rows[0][2]), *rows[1:]],
                        [(0, 1, rows[1][2]), (2, 3, rows[0][2]), *rows[2:]]):
            with self.assertRaises(ValueError):
                a.compare(invalid)

        def combine(order):
            return [(i * 2, i * 2 + 1, {**rows[index][2], "background_order": name})
                    for i, (index, name) in enumerate(order)]

        forward = [(i, name) for name in ("natural", "stripe") for i in range(3)]
        reverse = [(i + 3, name) for i, name in forward]
        with self.assertRaisesRegex(ValueError, "reversed schedule"):
            a.compare(combine(forward + reverse))
        self.assertEqual(len(a.compare(combine(forward + reverse[3:] + reverse[:3]))[1]), 4)


if __name__ == "__main__":
    unittest.main()
