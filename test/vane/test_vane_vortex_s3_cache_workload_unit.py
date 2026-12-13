#!/usr/bin/env python3
"""Offline tests for the cache workload's input identity, ranking and measurement math."""

import copy
from contextlib import contextmanager, nullcontext
import hashlib
import http.client
import json
import os
import signal
import socket
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from threading import Event, Lock, Thread
import unittest
from unittest.mock import Mock, patch

from psycopg.conninfo import conninfo_to_dict

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_cache_workload as w
from vortex_attached_catalog import attached_offsets, source_identity
from vortex_bound_catalog import pack_binding
from vortex_remote_backend import ContractError
from test_vane_vortex_remote_static_b_sql import (
    CompleteSQLResponseError, SQLWorkerCleanupError, private_sql_home, read_sql_line, sql_client,
)


def origin_sample(gets=0, size=0, *, attempts=None):
    return {"s3_range_get_attempts": gets if attempts is None else attempts, "s3_range_gets": gets, "s3_bytes": size}


def worker_for(samples, *, traced=False):
    startup = origin_sample()
    if traced:
        startup.update(logical_device_read_calls=0, logical_device_read_bytes=0, ambiguous_device_events=0)
    total = {key: sum(sample[key] for sample in samples) for key in origin_sample()}
    worker = {"startup": startup, "worker_total": total}
    if traced:
        worker["device_gaps"] = {
            name: {"logical_device_read_calls": 0, "logical_device_read_bytes": 0, "ambiguous_device_events": 0}
            for name in ("before_first", "between_phases", "before_close")
        }
        worker["shutdown_device"] = {"ambiguous_device_events": 0}
    return worker


def trace_line(at=None, duration=1000, result=4096):
    timestamp = time.time_ns() if at is None else at
    sec, nanos = divmod(timestamp, 1_000_000_000)
    ds, dn = divmod(duration, 1_000_000_000)
    return f'{sec}.{nanos:09d} read(7, "x", 4096) = {result} <{ds}.{dn:09d}>\n'.encode()


def origin_events(*entries):
    events = []
    for entry in entries:
        token = object()
        events.extend((("attempt", token, entry), ("success", token, entry)))
    return events


class ColdRangeProfileTests(unittest.TestCase):
    def test_receive_progress_uses_one_body_read_and_restores_methods(self):
        class Socket:
            def recv_into(self, buf):
                buf[:] = b"ab"
                return 2

        class Response:
            def read(self, n):
                sizes.append(n)
                a, b = bytearray(2), bytearray(2)
                for block in (a, b):
                    sock.recv_into(block)
                return b"h" + a + b

        class Channel:
            def getresponse(self):
                return reply

        class Transport:
            def open(self, *args):
                return channel

        sizes = []
        sock, reply, channel, transport = Socket(), Response(), Channel(), Transport()
        channel.sock = sock
        for _ in range(2):
            row = {}
            with w.cold_profile.observe(transport, row):
                response = transport.open().getresponse()
                self.assertEqual(response.read(5), b"habab")
            self.assertEqual((row["received_bytes"], row["receives"]), (4, 2))
            self.assertEqual(row["longest_receive"]["bytes"], 2)
            self.assertIn(row["longest_receive"]["previous_bytes"], (0, 2))
            self.assertLessEqual(row["longest_receive"]["ns"], row["body_ns"])
            self.assertLessEqual(row["headers_ns"] + row["body_ns"], row["stop"] - row["start"])
            for obj, name in [(sock, "recv_into"), (channel, "getresponse"), (reply, "read"), (transport, "open")]:
                self.assertNotIn(name, vars(obj))
        self.assertEqual(sizes, [5, 5])

    def test_buffered_body_and_failed_receive(self):
        sock = Mock()
        sock.recv_into = Mock(side_effect=TimeoutError("read"))
        previous = sock.recv_into
        row = {}
        self.assertEqual(w.cold_profile.read_body(lambda n: b"abc", sock, row, 3), b"abc")
        self.assertEqual((row["receives"], row["received_bytes"], row["longest_receive"]), (0, 0, None))
        previous.assert_not_called()
        with self.assertRaisesRegex(TimeoutError, "read"):
            w.cold_profile.read_body(lambda: sock.recv_into(bytearray(3)), sock, {})
        self.assertIs(sock.recv_into, previous)
        previous.assert_called_once()

    def test_http_read_excludes_body_buffered_during_headers(self):
        class LocalSocket(socket.socket):
            pass

        left, peer = socket.socketpair()
        with peer, LocalSocket(fileno=left.detach()) as sock:
            data = b"a" * 16384
            peer.sendall(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 16384\r\n\r\n" + data)
            peer.shutdown(socket.SHUT_WR)
            with http.client.HTTPResponse(sock) as reply:
                reply.begin()
                row = {}
                self.assertEqual(w.cold_profile.read_body(reply.read, sock, row, len(data)), data)
                self.assertGreater(row["received_bytes"], 0)
                self.assertLess(row["received_bytes"], len(data))
                self.assertNotIn("recv_into", vars(sock))

    def test_timeout_retains_partial_progress_and_restores_hooks(self):
        sock = Mock()
        sock.recv_into = Mock(side_effect=[2, TimeoutError("read")])
        original = sock.recv_into

        def read(n):
            sock.recv_into(bytearray(n))
            sock.recv_into(bytearray(n - 2))

        reply, conn, transport = Mock(read=read), Mock(sock=sock), Mock()
        conn.getresponse = Mock(return_value=reply)
        transport.open = Mock(return_value=conn)
        row = {}
        with self.assertRaisesRegex(TimeoutError, "read"), w.cold_profile.observe(transport, row):
            transport.open().getresponse().read(5)
        self.assertIs(sock.recv_into, original)
        self.assertIs(reply.read, read)
        self.assertEqual((row["received_bytes"], row["receives"]), (2, 1))
        self.assertEqual(row["longest_receive"]["bytes"], 2)
        self.assertLessEqual(row["failed_receive_ns"], row["body_ns"])
        self.assertLessEqual(row["headers_ns"] + row["body_ns"], row["stop"] - row["start"])

    def fixture(self):
        marks = [f"{key}={n * 100}" for n, (key, _) in enumerate(w.cold_profile.BOUNDARIES)]
        encoded = ",".join(marks) + "\t[]"
        entry = ("private-key", "private-version", 4096, 512)
        events = origin_events(entry, entry)
        timings = {
            events[0][1]: dict(start=420, stop=490, headers_ns=10, body_ns=35),
            events[2][1]: dict(start=710, stop=790, headers_ns=11, body_ns=62),
        }
        return encoded, events, timings, {entry[:2]: "source"}

    def test_match_repeated_extent_by_attempt_and_isolate_projection(self):
        encoded, events, timings, roles = self.fixture()
        before = {key: dict(row) for key, row in timings.items()}
        data, rows, _ = w.cold_profile.decode(encoded, 0, 1000, events, timings, roles)
        self.assertEqual(timings, before)
        self.assertEqual(data, "[]")
        self.assertEqual([r["stage"] for r in rows], ["base_rescore", "ranked_take"])
        self.assertEqual([r["body_ns"] for r in rows], [35, 62])
        self.assertEqual([r["adapter_ns"] for r in rows], [70, 80])
        self.assertNotIn("private", json.dumps(rows))

    def test_failed_sql_retains_complete_partial_and_late_ranges_after_join(self):
        _, events, timings, roles = self.fixture()
        workload = object.__new__(w.Workload)
        workload.deadline = 100
        workload.store = Mock(origin_lock=Lock(), origin_events=[])
        workload.object_roles = roles
        late = events.pop()
        failed = object()
        timings[failed] = dict(start=800, stop=930, received_bytes=2, failed_receive_ns=100)
        events.append(("attempt", failed, late[2]))

        def sql(*_, **__):
            workload.store.origin_events.extend(events)
            raise TimeoutError("SQL deadline")

        sample = {}
        with (patch.object(w, "monotonic", return_value=1), patch.object(w, "perf_counter_ns", side_effect=(10, 900)),
              self.assertRaisesRegex(TimeoutError, "SQL deadline")):
            workload.measure(sql, w.Query(0, [0.] * w.DIMENSION, None), sample, cold_trace=(timings, None))
        self.assertNotIn("cold_ranges", sample)
        self.assertNotIn("latency_ns", sample)
        workload.store.origin_events.append(late)
        workload.finish_origin_accounting({"pairs": [{"cold": sample}]}, 0, len(events), complete=False)
        rows = sample["failed_cold_ranges_after_join"]
        self.assertEqual([r["state"] for r in rows], ["complete", "late", "failed"])
        self.assertEqual([r["adapter_ns"] for r in rows], [70, 80, 130])
        self.assertEqual(rows[-1]["received_bytes"], 2)
        self.assertNotIn("private", json.dumps(sample))

    def test_invalid_range_values_never_reach_the_failure_report(self):
        store = object.__new__(w.WorkloadObjects)
        store.origin_lock, store.origin_events = Lock(), []
        store.origin_guard, store.prefix = None, "fixture/"
        key = "fixture/private-key"
        roles = {(key, "version"): "source"}
        with store.capture_cold_ranges() as timings:
            for offset, length in [("private", {"reason": "private"}), (True, 3), (0, 1.5)]:
                with self.assertRaisesRegex(ContractError, "BAD_OBJECT_RANGE"):
                    store.read_range_once(key, "version", "tag", 4, offset, length, connection=Mock())
        rows = w.cold_profile.failed_rows(0, store.origin_events, timings, roles, {})
        self.assertEqual([(r["offset"], r["length"]) for r in rows], [(None, None), (None, 3), (0, None)])
        self.assertNotIn("private", json.dumps(rows))

    def test_ambiguous_timestamps_and_unpaired_attempts_fail(self):
        for mode in ("missing", "duplicate", "crossing", "mismatch", "reused", "late", "clock", "partial"):
            with self.subTest(mode=mode):
                encoded, events, timings, roles = self.fixture()
                if mode == "missing":
                    encoded = encoded.replace("remote_ann=300,", "")
                elif mode == "duplicate":
                    encoded = encoded.replace("remote_ann=300", "remote_ann=300,remote_ann=310")
                elif mode == "crossing":
                    timings[events[0][1]]["stop"] = 501
                elif mode == "mismatch":
                    events[1], events[3] = events[3], events[1]
                elif mode == "reused":
                    events[2:] = events[:2]
                elif mode == "late":
                    events.pop()
                elif mode == "clock":
                    encoded = encoded.replace("remote_ann=300", "remote_ann=199")
                else:
                    timings[events[0][1]].pop("body_ns")
                with self.assertRaisesRegex(ContractError, "COLD_PROFILE_"):
                    w.cold_profile.decode(encoded, 0, 1000, events, timings, roles)

    def test_capture_is_scoped_and_aborts_cleanly(self):
        store = object.__new__(w.WorkloadObjects)
        store.origin_lock, store.origin_events = Lock(), []
        with self.assertRaisesRegex(RuntimeError, "cancelled"):
            with store.capture_cold_ranges() as timings:
                token = object()
                self.assertIs(store.record_origin("attempt", token, ()), timings[token])
                with self.assertRaisesRegex(ContractError, "COLD_PROFILE_ACTIVE"):
                    with store.capture_cold_ranges():
                        self.fail("nested trace accepted")
                raise RuntimeError("cancelled")
        self.assertIsNone(store.record_origin("attempt", object(), ()))
        self.assertEqual(len(timings), 1)


class WarmProfileTests(unittest.TestCase):
    def setUp(self):
        self.scale = 1_000_000
        self.stamps = [i * self.scale for i in range(1, len(w.warm.MARKERS) + 1)]
        self.end = self.stamps[-1] + self.scale
        self.events = [
            (name, 7_000_000 + (i + 1) * 50_000)
            for i, (name, _) in enumerate(w.warm.ADMISSION_MARKERS)
        ]
        self.retirement = [
            (name, 20_400_000 + i * 50_000)
            for i, (name, _) in enumerate(w.warm.CLOSE_MARKERS[2:])
        ]
        self.checks = [
            ("reader", True, 7_600_000, 7_650_000),
            self.check(8),
            # Starts during ANN and ends during B rescoring.
            ("reader", False, 10_300_000, 11_100_000),
            # B scan entry, first batch delivery and exhaustion.
            ("reader", False, 11_180_000, 11_220_000),
            ("reader", False, 11_300_000, 11_360_000),
            ("reader", False, 11_850_000, 11_950_000),
            *(self.check(i) for i in (12, 13, 15, 16, 19, 20)),
        ]

    def check(self, stage):
        start = stage * self.scale + 200_000
        return "reader", False, start, start + 100_000

    def frames(self, checks):
        return [(a + 1_000, b - 1_000) for _, _, a, b in checks[1:]]

    def decode(self, checks, *, inline_hit=False, filtered=False, response=None, end=None, frames=None,
               base_hit=True, fresh_hit=False, phase="same_process_repeat", closed_reader="reader"):
        if frames is None:
            frames = self.frames(checks)
        return w.warm.decode_profile(
            self.response(base_hit, fresh_hit, phase) if response is None else response,
            0, self.end if end is None else end,
            w.warm.WarmTrace(checks, self.events, frames, self.retirement, closed_reader),
            phase=phase, inline_hit=inline_hit, filtered=filtered,
            b_candidates=10, base_hit=base_hit, fresh_hit=fresh_hit,
        )

    def response(self, base_hit=True, fresh_hit=False, phase="same_process_repeat"):
        events = []
        for (name, _), stamp in zip(w.warm.MARKERS, self.stamps, strict=True):
            events.append(f"{name}={stamp}")
            if name == "capture":
                for i, (key, _) in enumerate(w.warm.CAPTURE_MARKERS, 1):
                    events.append(f"{key}={stamp + i * 100_000}")
            if name == "remote_open" and stamp == 4_000_000:
                events.append(f"{w.warm.NODE_MARKERS[phase]}=4100000")
            if name == "remote_admitted":
                offsets = (100_000, 250_000, 400_000, 700_000, 900_000)
                for (key, _), offset in zip(w.warm.base_open_markers(phase), offsets, strict=True):
                    events.append(f"{key}={stamp + offset}")
                    if key == "remote_metadata_stage":
                        events.extend(("remote_meta_read=8450000", "remote_meta_hash=8500000", "remote_meta_write=8600000"))
            if name == "remote_b_vectors":
                events.extend(("remote_b_decode_10=11400000", "remote_b_distance=11600000", "remote_b_next=11800000"))
            if name == "remote_ranked_take":
                if base_hit:
                    events.extend(("remote_take_b_read=15100000", "remote_take_b_decode=15300000"))
                if fresh_hit:
                    events.extend(("remote_take_f_read=15400000", "remote_take_f_decode=15700000"))
                events.append("remote_take_restore=15900000")
        return ",".join(events) + '\t{"hits":[]}'

    def cold_opening(self):
        # These markers use the same driver as a restarted worker. The
        # first GET and its initial recheck both fit in source_open.
        raw = self.response(phase="nvme_restart").split("\t")[0]
        native = [(k, int(t)) for k, t in (entry.split("=") for entry in raw.split(","))]
        requests = [dict(stage="base_index_open", role="source", start_ns=8_190_000, adapter_ns=50_000)]
        checks = [self.checks[0], ("reader", False, 8_110_000, 8_150_000), *self.checks[2:]]
        trace = w.warm.WarmTrace(checks, list(self.events), self.frames(checks), closed_reader="reader")
        return native, requests, trace

    def test_first_get_ends_before_adapter_and_counts_each_check_once(self):
        native, requests, trace = self.cold_opening()
        profile = w.cold_profile.first_get(0, native, requests, trace)
        self.assertEqual(profile["elapsed_ns"], requests[0]["start_ns"])
        self.assertEqual(profile["stage_offsets_ns"], [
            0, 1_000_000, 2_000_000, 3_000_000, 4_000_000, 7_000_000, 8_000_000, 8_100_000, 8_190_000,
        ])
        self.assertEqual(sum(profile["stage_ns"].values()), profile["elapsed_ns"])
        for field, stage in (("capture", "native_capture"), ("local", "local_prepare"),
                             ("admission", "broker_admission")):
            self.assertEqual(sum(profile[field + "_ns"].values()), profile["stage_ns"][stage])
        self.assertEqual(profile["capture_ns"]["snapshot"], 100_000)
        self.assertEqual(profile["local_ns"], {"acquire_node": 100_000, "prepare_files": 2_900_000})
        self.assertEqual(profile["admission_ns"]["postgres_connect"], 100_000)
        self.assertEqual(profile["admission_ns"]["initial_check"], 50_000)
        self.assertEqual(profile["recheck_offsets_ns"], [[8_110_000, 8_150_000]])
        self.assertEqual((profile["recheck_ns"], profile["transaction_ns"]), (40_000, 38_000))
        self.assertNotIn("reader", json.dumps(profile))

    def test_first_get_rejects_ambiguous_opening_or_broker_checks(self):
        for mode in ("missing", "reused", "duplicate", "order", "empty", "index", "early", "late", "owner",
                     "initial", "admission", "recheck", "frame", "crossing", "no_check"):
            with self.subTest(mode=mode):
                native, requests, trace = self.cold_opening()
                if mode == "missing":
                    native.pop(3)
                elif mode == "reused":
                    native[10] = ("remote_node_reused", 4_100_000)
                elif mode == "duplicate":
                    native.append(("remote_open", self.end))
                elif mode == "order":
                    native[11] = ("remote_open_f", 4_000_000)
                elif mode == "empty":
                    requests.clear()
                elif mode == "index":
                    requests[0]["role"] = "index"
                elif mode == "early":
                    requests[0]["start_ns"] = 8_090_000
                elif mode == "late":
                    requests[0]["adapter_ns"] = 61_000
                elif mode == "owner":
                    trace.closed_reader = "other"
                elif mode == "initial":
                    trace.checks[0] = ("reader", True, 7_600_000, 7_700_000)
                elif mode == "admission":
                    trace.admission.pop(1)
                elif mode == "recheck":
                    trace.checks[1] = ("other", False, 8_110_000, 8_150_000)
                elif mode == "frame":
                    trace.transactions[0] = (8_120_000, 8_151_000)
                elif mode == "crossing":
                    trace.checks[1] = ("reader", False, 8_110_000, 8_190_001)
                elif mode == "no_check":
                    trace.checks.pop(1)
                    trace.transactions.pop(0)
                with self.assertRaisesRegex(ContractError, "PROFILE_"):
                    w.cold_profile.first_get(0, native, requests, trace)

    def test_invalid_opening_keeps_failed_range_evidence_after_broker_join(self):
        native, _, trace = self.cold_opening()
        workload = object.__new__(w.Workload)
        workload.store = Mock(origin_lock=Lock(), origin_events=[])
        workload.deadline = 100
        entry = ("private-key", "private-version", 4096, 512)
        workload.object_roles = {entry[:2]: "source"}
        events = origin_events(entry)
        timings = {events[0][1]: dict(start=8_190_000, stop=8_240_000, headers_ns=100, body_ns=200)}

        def sql(*_, **__):
            workload.store.origin_events.extend(events)
            marks = (f"{k}={t}" for k, t in native if k != "remote_node_opened")
            return ",".join(marks) + "\t[]"

        sample = {}
        with (patch.object(w, "monotonic", return_value=1), patch.object(w, "perf_counter_ns", side_effect=(0, self.end)),
              self.assertRaisesRegex(ContractError, "COLD_PROFILE_OPEN_SEQUENCE")):
            workload.measure(sql, w.Query(0, [0.] * w.DIMENSION, None), sample, cold_trace=(timings, trace))
        self.assertNotIn("first_get", sample)
        self.assertNotIn("cold_ranges", sample)
        self.assertNotIn("failed_cold_ranges_after_join", sample)
        workload.finish_origin_accounting({"pairs": [{"cold": sample}]}, 0, len(events), complete=False)
        row, = sample["failed_cold_ranges_after_join"]
        self.assertEqual((row["state"], row["body_ns"]), ("complete", 200))
        self.assertNotIn("stage", row)
        self.assertNotIn("private", json.dumps(sample))

    def test_first_get_summary_ranks_the_actual_prefix_and_breaks_ties_by_id(self):
        pairs = []
        for i in range(100):
            native, requests, trace = self.cold_opening()
            requests[0]["start_ns"] += min(i, 98) * 100
            profile = w.cold_profile.first_get(0, native, requests, trace)
            pairs.append({"query_id": i, "group": "filtered" if i % 2 else "unfiltered",
                          "cold": {"latency_ns": self.end - i, "first_get": profile}})
        summary = w.summarize_first_get(pairs[::-1])
        self.assertEqual(summary["all"]["queries"], 100)
        self.assertEqual(summary["filtered"]["queries"], 50)
        self.assertEqual(summary["unfiltered"]["tail"]["max"]["query_id"], 98)
        for field, i in (("p95", 94), ("p99", 98), ("max", 99)):
            tail = summary["all"]["tail"][field]
            self.assertEqual(tail["query_id"], i)
            self.assertEqual(tail["elapsed_ns"], sum(tail["stage_ns"].values()))
            self.assertEqual(summary["all"][field + "_ms"], round(tail["elapsed_ns"] / 1e6, 3))

    def test_restart_requires_new_node_and_warm_requires_reuse(self):
        for phase, other in (("nvme_restart", "same_process_repeat"), ("same_process_repeat", "nvme_restart")):
            _, sample = self.decode(self.checks, phase=phase)
            self.assertEqual(sample["capture_offsets_ns"], [
                2_000_000, 2_100_000, 2_200_000, 2_300_000, 2_400_000, 2_500_000, 2_600_000, 3_000_000,
            ])
            self.assertEqual(sum(sample["capture_ns"].values()), sample["stage_ns"]["native_capture"])
            self.assertEqual(sample["local_ns"], {"acquire_node": 100_000, "prepare_files": 2_900_000})
            self.assertEqual(sum(sample["local_ns"].values()), sample["stage_ns"]["local_prepare"])
            with self.assertRaisesRegex(ContractError, "PROFILE_STAGE_SEQUENCE"):
                self.decode(self.checks, phase=phase, response=self.response(phase=other))
        for bad in (
            self.response().replace("remote_node_reused=4100000", "remote_node_reused=5000000"),
            self.response().replace("capture_files=2300000", "capture_files=2000000"),
            self.response().replace("capture_preflight=2100000,", ""),
            self.response().replace("capture_encode=2600000", "capture_encode=3000000"),
        ):
            with self.subTest(bad=bad), self.assertRaises(ContractError):
                self.decode(self.checks, response=bad)

    def test_close_partitions_final_recheck_and_reader_retirement(self):
        _, sample = self.decode(self.checks)
        self.assertEqual(sample["close_ns"], {
            "dispatch": 200_000, "final_recheck": 100_000, "range_release": 100_000, "setup": 100_000,
            "postgres_connect": 50_000, "begin": 50_000, "retire": 50_000, "commit": 50_000,
            "disconnect": 50_000, "reply": 250_000,
        })
        self.assertEqual(sum(sample["close_ns"].values()), sample["stage_ns"]["broker_close"])
        self.assertEqual(sample["close_ns"]["final_recheck"], sample["recheck_ns"]["broker_close"])
        with self.assertRaisesRegex(ContractError, "PROFILE_CLOSE_OWNER"):
            self.decode(self.checks, closed_reader="other")
        events = self.retirement
        for bad in (
            events[:-1], events[::-1], events + events, [("cleanup_begin", 20_290_000), *events[1:]],
            [*events[:-1], ("cleanup_end", 21_000_000)],
        ):
            self.retirement = bad
            with self.subTest(bad=bad), self.assertRaisesRegex(ContractError, "PROFILE_CLOSE_"):
                self.decode(self.checks)

    def test_retirement_observer_does_not_swallow_failure_or_leak_into_the_next_query(self):
        backend = w.warm.ProfiledBackend(None, "r6_test", None)
        catalog = w.warm.ProfiledAttachedCatalog(backend, Mock(backend=backend))

        def retire(catalog, session, reader):
            with backend._transaction(backend.connect()):
                if reader == "bad":
                    raise ContractError("READER_FENCED")

        with patch.object(w.Backend, "connect"), patch.object(w.warm.AttachedCatalog, "close_broker_query", retire):
            with self.assertRaisesRegex(ContractError, "READER_FENCED"), catalog.collect() as failed:
                catalog.close_broker_query(None, "bad")
            self.assertNotIn("transaction_committed", [name for name, _ in failed.retirement])
            self.assertIsNone(w.warm._retirement.get())
            with catalog.collect() as trace:
                catalog.close_broker_query(None, "ok")
                backend.connect()
                self.assertEqual(trace.closed_reader, "ok")
                self.assertEqual([name for name, _ in trace.retirement], [
                    name for name, _ in w.warm.CLOSE_MARKERS[2:]
                ])
                self.assertFalse(trace.admission)
                self.assertFalse(trace.transactions)
            self.assertIsNone(w.warm._retirement.get())

    def test_profile_flags_only_select_requested_paired_queries(self):
        workload = object.__new__(w.Workload)
        for restart, repeat in ((False, False), (True, False), (False, True), (True, True)):
            workload.args = Mock(profile_restart=restart, profile_warm=repeat)
            workload.server = Mock()
            workload.server.attached.collect.side_effect = lambda: nullcontext("trace")
            workload.measure = Mock()
            for phase, enabled in (("nvme_restart", restart), ("same_process_repeat", repeat)):
                record = {phase: {}}
                workload.measure_cached("sql", "query", record, phase)
                kwargs = {"profile": (phase, "trace"), "record": record} if enabled else {}
                workload.measure.assert_called_once_with("sql", "query", record[phase], **kwargs)
                workload.measure.reset_mock()
            self.assertEqual(workload.server.attached.collect.call_count, restart + repeat)

    def test_tail_reports_the_observed_query_for_each_phase_and_breaks_ties_by_id(self):
        pairs = []
        for i in range(20):
            pair = {"query_id": i, "group": "filtered" if i % 2 else "unfiltered"}
            for phase, extra in (("nvme_restart", i), ("same_process_repeat", 19 - i)):
                end = self.end + min(extra, 18) * self.scale
                _, profile = self.decode(self.checks, phase=phase, end=end)
                pair[phase] = {"latency_ns": end, w.warm.PROFILE_KEYS[phase]: profile}
            pairs.append(pair)
        for phase, p95_id in (("nvme_restart", 18), ("same_process_repeat", 0)):
            summary = w.warm.summarize_profiles(pairs[::-1], phase)["all"]
            self.assertEqual(summary["tail"]["p95"], {
                "query_id": p95_id, "latency_ns": self.end + 18 * self.scale,
                "largest_stage": "client_receive", "largest_stage_ns": 19 * self.scale,
            })
            self.assertEqual(summary["tail"]["max"]["query_id"], p95_id + 1)
            self.assertEqual(summary["tail"]["p99"], summary["tail"]["max"])
            self.assertEqual(summary["close"]["final_recheck"]["mean_ms"], 0.1)
            self.assertEqual(summary["local"]["acquire_node"]["mean_ms"], 0.1)

    def test_rescore_sums_multiple_batches_and_crossing_transactions(self):
        response = self.response().replace(
            "remote_b_decode_10=11400000,remote_b_distance=11600000",
            "remote_b_decode_3=11400000,remote_b_distance=11450000,remote_b_next=11500000,"
            "remote_b_decode_7=11600000,remote_b_distance=11700000",
        )
        prefetch = ("reader", False, 11_440_000, 11_475_000)
        delivery = ("reader", False, 11_530_000, 11_560_000)
        checks = [*self.checks[:5], prefetch, delivery, *self.checks[5:]]
        _, sample = self.decode(checks, response=response)
        self.assertEqual(sample["base_rescore_batch_rows"], [3, 7])
        self.assertEqual(sample["base_rescore_ns"], {"read": 700_000, "decode": 150_000, "distance": 150_000})
        self.assertEqual(sample["base_rescore_recheck_count"], {"read": 4, "decode": 1, "distance": 0})
        self.assertEqual(sample["base_rescore_transaction_ns"], {
            "read": 321_000, "decode": 9_000, "distance": 24_000,
        })
        for bad in (
            [row for row in checks if row != delivery],
            [row for row in checks if row != self.checks[5]],
            [("reader", False, 11_540_000, 11_601_000) if row == delivery else row for row in checks],
        ):
            with self.subTest(bad=bad), self.assertRaisesRegex(ContractError, "PROFILE_MISSING_CHECK_RESCORE_READ"):
                self.decode(bad, response=response)
        _, single = self.decode(self.checks)
        pairs = [{"query_id": int(group == "filtered"), "group": group, "same_process_repeat": {"latency_ns": self.end, "warm_profile": trace}}
                 for group, trace in (("filtered", sample), ("unfiltered", single))]
        summary = w.warm.summarize_profiles(pairs, "same_process_repeat")["all"]
        self.assertEqual(summary["base_rescore_batches"], 3)
        self.assertEqual(summary["base_rescore"]["read"]["mean_ms"], 0.65)

    def test_rescore_rejects_missing_misordered_and_inconsistent_batches(self):
        trace = self.response()
        for bad in (
            trace.replace("remote_b_decode_10=", "remote_b_decode_0="),
            trace.replace("remote_b_decode_10=", "remote_b_decode_9="),
            trace.replace("remote_b_decode_10=", "remote_b_decode_010="),
            trace.replace("remote_b_next=11800000,", ""),
            trace.replace("remote_b_distance=", "remote_b_next="),
            trace.replace("remote_b_decode_10=11400000", "remote_b_decode_10=11600000"),
            trace.replace("remote_b_next=11800000", "remote_b_next=12000000"),
        ):
            with self.subTest(bad=bad), self.assertRaises(ContractError):
                self.decode(self.checks, response=bad)
        outside = trace.replace("remote_b_decode_10=11400000", "remote_b_decode_10=11150000")
        with self.assertRaisesRegex(ContractError, "PROFILE_MISSING_CHECK_RESCORE_READ"):
            self.decode(self.checks, response=outside)

    def test_ranked_take_matches_routes_and_splits_crossing_transactions(self):
        checks = [
            *self.checks[:-4], ("reader", False, 15_200_000, 15_360_000),
            ("reader", False, 15_400_000, 15_500_000), *self.checks[-3:],
        ]
        _, sample = self.decode(checks, fresh_hit=True)
        self.assertEqual(sample["ranked_take_offsets_ns"], [
            15_000_000, 15_100_000, 15_300_000, 15_400_000, 15_700_000, 15_900_000, 16_000_000,
        ])
        self.assertEqual(sample["ranked_take_recheck_count"], {
            "prepare": 0, "base_read": 1, "base_decode": 0, "fresh_read": 1, "fresh_decode": 0, "restore": 0,
        })
        self.assertEqual(sample["ranked_take_transaction_ns"]["base_decode"], 59_000)
        self.assertEqual(sample["ranked_take_transaction_ns"]["fresh_read"], 98_000)
        self.assertEqual(sum(sample["ranked_take_ns"].values()), sample["stage_ns"]["ranked_take"])
        self.assertEqual(sum(sample["ranked_take_transaction_ns"].values()), sample["transaction_ns"]["ranked_take"])
        _, base = self.decode(self.checks)
        self.assertNotIn("fresh_read", base["ranked_take_ns"])
        for bad in (
            self.response().replace("remote_take_b_read=", "remote_take_f_read="),
            self.response().replace("remote_take_b_decode=15300000,", ""),
            self.response().replace("remote_take_restore=15900000", "remote_take_restore=15300000"),
            self.response().replace("remote_take_restore=15900000", "remote_take_restore=16000001"),
            self.response(fresh_hit=True),
        ):
            with self.subTest(bad=bad), self.assertRaises(ContractError):
                self.decode(self.checks, response=bad)
        with self.assertRaisesRegex(ContractError, "PROFILE_MISSING_CHECK_FRESH_READ"):
            self.decode(self.checks, fresh_hit=True)

    def test_ranked_take_summary_counts_only_queries_with_each_route(self):
        _, base = self.decode(self.checks)
        checks = list(self.checks)
        checks[-4] = ("reader", False, 15_500_000, 15_600_000)
        _, fresh = self.decode(checks, base_hit=False, fresh_hit=True)
        pairs = [
            {"query_id": int(group == "filtered"), "group": group, "same_process_repeat": {"latency_ns": self.end, "warm_profile": profile}}
            for group, profile in (("filtered", base), ("unfiltered", fresh))
        ]
        result = w.warm.summarize_profiles(pairs, "same_process_repeat")
        self.assertNotIn("fresh_read", result["filtered"]["ranked_take"])
        self.assertNotIn("base_read", result["unfiltered"]["ranked_take"])
        self.assertEqual(result["all"]["ranked_take"]["prepare"]["queries"], 2)
        self.assertEqual(result["all"]["ranked_take"]["fresh_read"]["queries"], 1)
        self.assertEqual(result["all"]["ranked_take"]["fresh_read"]["mean_ms"], 0.3)

    def test_base_open_splits_transaction_but_counts_the_proof_once(self):
        _, sample = self.decode(self.checks)
        self.assertEqual(sample["base_open_offsets_ns"], [
            8_000_000, 8_100_000, 8_250_000, 8_400_000, 8_700_000, 8_900_000, 9_000_000,
        ])
        self.assertEqual(sum(sample["base_open_ns"].values()), sample["stage_ns"]["base_index_open"])
        self.assertEqual(sample["base_open_transaction_ns"]["source_open"], 49_000)
        self.assertEqual(sample["base_open_transaction_ns"]["bundle_manifest"], 49_000)
        self.assertEqual(sample["base_open_recheck_count"]["source_open"], 1)
        self.assertEqual(sample["base_open_recheck_count"]["bundle_manifest"], 0)

    def test_metadata_prefix_precedes_the_first_window(self):
        phase = "nvme_restart"
        prefix = "remote_meta_prefix=8410000,remote_meta_hash=8420000,remote_meta_write=8430000,"
        restart = self.response(phase=phase).replace("remote_meta_read=", prefix + "remote_meta_read=")
        _, sample = self.decode(self.checks, phase=phase, response=restart)
        self.assertEqual(sample["metadata_stages"], ["files", "prefix", "hash", "files", "read", "hash", "files"])
        self.assertEqual(sample["metadata_ns"], {"files": 130_000, "prefix": 10_000, "hash": 110_000, "read": 50_000})
        for invalid in (
            restart.replace("remote_meta_read=", "remote_meta_prefix="),
            restart.replace("remote_meta_hash=8420000,", ""),
            restart.replace("remote_meta_write=8430000,", ""),
        ):
            with self.subTest(response=invalid), self.assertRaisesRegex(ContractError, "PROFILE_METADATA_SEQUENCE"):
                self.decode(self.checks, phase=phase, response=invalid)

    def test_metadata_windows_and_files_partition_stage(self):
        phase = "nvme_restart"
        restart = self.response(phase=phase)
        extra = ("remote_meta_hash=8610000,remote_meta_write=8620000,remote_meta_read=8630000,"
                 "remote_meta_hash=8640000,remote_meta_write=8650000,")
        response = restart.replace("remote_store_open=", extra + "remote_store_open=")
        checks = [*self.checks[:2], ("reader", False, 8_450_000, 8_520_000), *self.checks[2:]]
        _, sample = self.decode(checks, phase=phase, response=response)
        self.assertEqual(sample["metadata_stages"].count("read"), 2)
        self.assertEqual(sample["metadata_ns"], {"files": 120_000, "read": 60_000, "hash": 120_000})
        self.assertEqual(sample["metadata_recheck_count"], {"files": 0, "read": 1, "hash": 0})
        self.assertEqual(sample["metadata_transaction_ns"], {"files": 0, "read": 49_000, "hash": 19_000})
        _, warm = self.decode(self.checks)
        self.assertEqual(warm["metadata_ns"], {"reuse": 300_000})
        for bad in (
            restart.replace("remote_metadata_stage=", "remote_metadata_reuse="),
            restart.replace("remote_meta_read=8450000,", ""),
            restart.replace("remote_meta_hash=", "remote_meta_write="),
            restart.replace("remote_meta_write=8600000,", ""),
            restart.replace("remote_meta_hash=8500000", "remote_meta_hash=8450000"),
            restart.replace("remote_meta_write=8600000", "remote_meta_write=8700000"),
        ):
            with self.subTest(response=bad), self.assertRaises(ContractError):
                self.decode(self.checks, phase=phase, response=bad)
        with self.assertRaisesRegex(ContractError, "PROFILE_METADATA_REUSE"):
            self.decode(self.checks, response=self.response().replace("remote_store_open=", extra + "remote_store_open="))

    def test_base_open_requires_exact_nested_timeline(self):
        good = self.response()
        for bad in (
            good.replace("remote_store_open=8700000,", ""),
            good.replace("remote_store_open=", "remote_source_open="),
            good.replace("remote_source_open=8100000", "remote_source_open=7999999"),
            good.replace("remote_store_open=8700000", "remote_store_open=8400000"),
            good.replace("remote_provider_open=8900000", "remote_provider_open=9000001"),
        ):
            with self.subTest(response=bad), self.assertRaises(ContractError):
                self.decode(self.checks, response=bad)

    def test_base_open_records_each_read_phase_at_its_left_boundary(self):
        reads = [
            ("reader", False, t, t + 40_000)
            for t in (8_100_000, 8_250_000, 8_400_000, 8_900_000)
        ]
        _, sample = self.decode([self.checks[0], *reads, *self.checks[2:]])
        self.assertEqual(sample["base_open_recheck_count"], {
            "prepare": 0, "source_open": 1, "bundle_manifest": 1, "metadata_stage": 1,
            "store_open": 0, "provider_open": 1,
        })
        self.assertEqual(sample["base_open_transaction_ns"]["store_open"], 0)
        self.assertEqual(sample["base_open_transaction_ns"]["provider_open"], 38_000)

    def test_stage_partition_and_nested_rechecks(self):
        payload, sample = self.decode(self.checks)
        self.assertEqual(payload, '{"hits":[]}')
        self.assertEqual(sum(sample["stage_ns"].values()), self.end)
        self.assertEqual(sample["stage_ns"]["local_prepare"], 3 * self.scale)
        self.assertEqual(sample["recheck_ns"]["spfresh_search"], 700_000)
        self.assertEqual(sample["recheck_ns"]["base_rescore"], 300_000)
        self.assertEqual(sample["recheck_count"]["base_rescore"], 3)
        self.assertEqual(sum(sample["recheck_count"].values()), 11)
        self.assertEqual(sum(sample["recheck_ns"].values()), 1_700_000)
        self.assertEqual(sample["boundary_offsets_ns"], [0, *self.stamps, self.end])

    def test_recheck_transaction_spans_crossing_stages(self):
        _, sample = self.decode(self.checks)
        self.assertEqual(sample["transaction_ns"]["spfresh_search"], 699_000)
        self.assertEqual(sample["transaction_ns"]["base_rescore"], 99_000 + 38_000 + 58_000 + 98_000)
        self.assertEqual(sum(sample["transaction_ns"].values()), 1_700_000 - 11 * 2_000)

    def test_each_recheck_must_enclose_one_complete_batch(self):
        frames = self.frames(self.checks)
        a, b = frames[0]
        for bad in (
            [], frames[1:], [*frames, frames[-1]], frames[::-1],
            [(a,), *frames[1:]], [(a, None), *frames[1:]],
            [(a, a), *frames[1:]], [(a - 2_000, b), *frames[1:]],
            [(a, b + 2_000), *frames[1:]], [*frames[:-1], (frames[-1][0], 21_100_000)],
        ):
            with self.subTest(bad=bad), self.assertRaisesRegex(ContractError, "PROFILE_TRANSACTION"):
                self.decode(self.checks, frames=bad)
        # The SQL batch fits in publish but client validation crosses into close.
        checks = self.checks.copy()
        checks[-2] = (*checks[-2][:3], 20_050_000)
        with self.assertRaisesRegex(ContractError, "PROFILE_CHECK_WINDOW_PUBLISH"):
            self.decode(checks, frames=frames)

    def test_broker_admission_partitions_nested_work_once(self):
        _, sample = self.decode(self.checks)
        self.assertEqual(sample["admission_offsets_ns"], [7_000_000, *(t for _, t in self.events), 8_000_000])
        self.assertEqual(sample["admission_ns"], {
            "dispatch": 150_000, "session": 150_000, "postgres_connect": 100_000,
            "capture": 100_000, "pin": 50_000, "ranges": 100_000, "initial_check": 50_000,
            "descriptor_reply": 300_000,
        })
        self.assertEqual(sum(sample["admission_ns"].values()), sample["stage_ns"]["broker_admission"])

    def test_bad_or_incomplete_admission_is_rejected(self):
        good = self.events
        for bad in (
            [], good[1:], good[:-1], [*good[:2], *good[3:]],
            [*good[:1], *good[1:3], *good[1:]], [*good[:1], good[2], good[1], *good[3:]],
            [("session_begin", 6_999_999), *good[1:]], [*good[:-1], ("ranges_end", 8_000_001)],
            [*good[:2], ("connect_end", good[1][1]), *good[3:]],
            [*good[:11], ("initial_begin", 7_600_001), *good[12:]],
        ):
            self.events = bad
            with self.subTest(bad=bad), self.assertRaises(ContractError) as failure:
                self.decode(self.checks)
            self.assertIn("check", w.failure_details("ram_query", failure.exception))
        self.events = good

    def test_missing_reordered_unknown_and_invalid_native_stages_fail(self):
        response = self.response()
        for bad in (
            '{}', response.replace("sql=", "capture="), response.replace("remote_ann=", "remote_an="),
            response.replace("sql=1000000", "sql=10000000"), response.replace("end=", "end=-"),
            response.replace("remote_open_f=5000000,", ""), response.replace("end=22000000", "end=24000000"),
        ):
            with self.subTest(bad=bad), self.assertRaises(ContractError):
                self.decode(self.checks, response=bad)

    def test_unowned_or_incomplete_postgres_accounting_fails(self):
        opened, first, *rest = self.checks
        for bad in (
            [], [opened], [opened, ("another", *first[1:]), *rest],
            [opened, ("reader", True, *first[2:]), *rest],
            [opened, first, first, *rest], [opened, *rest, first],
            [("reader", True, 1, 2), first, *rest], [opened, ("reader", False, 3, 4), *rest],
            [opened, ("reader", False, 8_500_000, 8_000_000), *rest],
            [opened, ("reader", False, 8_500_000, 8_500_000), *rest],
            [*self.checks[:-1], ("reader", False, 20_500_000, 21_500_000)],
        ):
            with self.subTest(bad=bad), self.assertRaises(ContractError):
                self.decode(bad)

    def test_each_mandatory_stage_needs_its_own_check(self):
        for i, check in enumerate(self.checks):
            with self.subTest(removed=check), self.assertRaises(ContractError):
                self.decode(self.checks[:i] + self.checks[i + 1:])
        # Keep admission and close but drop both delivery and publication.
        with self.assertRaisesRegex(ContractError, "PROFILE_DELIVERY_CHECK_COUNT"):
            self.decode([*self.checks[:-3], self.checks[-1]])

    def test_delivery_checks_must_be_wholly_inside_their_own_stage(self):
        for i, bad in (
            (-3, ("reader", False, 15_900_000, 16_200_000)),
            (-3, ("reader", False, 16_200_000, 17_200_000)),
            (-2, self.check(17)),
            (-2, ("reader", False, 19_300_000, 20_100_000)),
            (-1, ("reader", False, 19_900_000, 20_200_000)),
        ):
            checks = list(self.checks)
            checks[i] = bad
            with self.subTest(bad=bad), self.assertRaisesRegex(ContractError, "PROFILE_CHECK_WINDOW"):
                self.decode(checks)
        with self.assertRaisesRegex(ContractError, "PROFILE_DELIVERY_CHECK_COUNT"):
            self.decode([*self.checks[:-2], ("reader", False, 16_400_000, 16_500_000), *self.checks[-2:]])

    def test_predicate_and_inline_checks_follow_the_query_and_validated_hits(self):
        filtered = [*self.checks[:2], self.check(9), *self.checks[2:]]
        inline = [*filtered[:-2], self.check(18), *filtered[-2:]]
        self.decode(inline, filtered=True, inline_hit=True)
        for checks, predicate, hit in (
            (self.checks, True, False), (filtered, False, False), (filtered, True, True), (inline, True, False),
        ):
            with self.subTest(predicate=predicate, hit=hit), self.assertRaises(ContractError):
                self.decode(checks, filtered=predicate, inline_hit=hit)

    def test_profile_failures_keep_the_stage_code_in_partial_reports(self):
        missing_ann = self.checks[:2] + self.checks[3:]
        wrong_publish = [*self.checks[:-2], self.check(17), self.checks[-1]]
        for checks, expected in (
            (missing_ann, "PROFILE_MISSING_CHECK_SPFRESH_SEARCH"),
            (wrong_publish, "PROFILE_CHECK_WINDOW_PUBLISH"),
        ):
            with self.subTest(expected=expected):
                pair = {}
                with self.assertRaises(ContractError) as caught, w.recording(pair):
                    pair["stage"] = "ram_query"
                    self.decode(checks)
                self.assertEqual(pair["state"], "failed")
                self.assertEqual(pair["failure"]["stage"], "ram_query")
                self.assertEqual(pair["failure"]["check"], expected)
                self.assertEqual(w.failure_details("measurement", caught.exception)["check"], expected)

    def test_group_summary_weights_raw_time_and_counts_calls_once(self):
        pairs = []
        for i, group in enumerate(("filtered", "unfiltered")):
            elapsed = self.end + i * self.scale
            checks = [*self.checks[:2], self.check(9), *self.checks[2:]] if group == "filtered" else self.checks
            _, profile = self.decode(checks, filtered=group == "filtered", end=elapsed)
            pairs.append({"query_id": int(group == "filtered"), "group": group, "same_process_repeat": {"latency_ns": elapsed, "warm_profile": profile}})
        result = w.warm.summarize_profiles(pairs, "same_process_repeat")
        self.assertEqual(result["all"]["queries"], 2)
        self.assertEqual(result["filtered"]["queries"], 1)
        self.assertEqual(result["unfiltered"]["stages"]["client_receive"]["p95_ms"], 2)
        self.assertEqual(result["all"]["admission"]["postgres_connect"], {
            "mean_ms": 0.1, "p50_ms": 0.1, "p95_ms": 0.1, "share_pct": 10.0,
        })
        self.assertEqual(result["all"]["rechecks"], 23)
        self.assertEqual(result["all"]["mean_recheck_ms"], 1.75)
        self.assertEqual(result["all"]["mean_transaction_ms"], 1.727)
        self.assertEqual(result["all"]["mean_outside_transaction_ms"], 21.773)
        self.assertEqual(result["all"]["stages"]["base_rescore"]["mean_transaction_ms"], 0.293)
        self.assertEqual(result["all"]["base_open"]["source_open"], {
            "mean_ms": 0.15, "p95_ms": 0.15, "mean_transaction_ms": 0.049,
            "mean_outside_transaction_ms": 0.101, "rechecks": 2,
        })
        self.assertEqual(result["filtered"]["stages"]["base_predicate"]["mean_transaction_ms"], 0.098)
        self.assertEqual(result["all"]["recheck_share_pct"], round(350 / 47, 3))
        self.assertEqual(result["all"]["stages"]["client_receive"]["p50_ms"], 1)

    def test_transaction_observer_includes_close_but_excludes_admission_and_failed_checks(self):
        backend = w.warm.ProfiledBackend(None, "r6_test", None)
        catalog = w.warm.ProfiledAttachedCatalog(backend, Mock(backend=backend))
        connection = Mock()

        @contextmanager
        def ranges(catalog, session, reader):
            backend._range_transaction(connection)
            yield reader
            backend._range_transaction(connection)

        with patch.object(w.warm.AttachedCatalog, "open_ranges", ranges):
            with catalog.collect() as trace:
                with catalog.open_ranges(None, "reader"):
                    backend._range_transaction(connection)
                    with backend._transaction(connection):
                        pass
                backend._range_transaction(connection)
                self.assertEqual(len(trace.transactions), 2)
                self.assertTrue(all(a < b for a, b in trace.transactions))
            with self.assertRaisesRegex(ContractError, "READER_FENCED"), catalog.collect() as failed:
                with catalog.open_ranges(None, "reader"):
                    connection.execute.side_effect = ContractError("READER_FENCED")
                    backend._range_transaction(connection)
            connection.execute.side_effect = None
            backend._range_transaction(connection)
            self.assertFalse(failed.transactions)
            self.assertIsNone(w.warm._range_transactions.get())

    def test_connect_observer_ends_at_lease_entry_even_on_error(self):
        backend = w.warm.ProfiledBackend(None, "r6_test", None)
        catalog = w.warm.ProfiledAttachedCatalog(backend, Mock(backend=backend))
        released = []

        @contextmanager
        def ranges(catalog, session, reader):
            backend.connect()
            try:
                yield reader
            except ContractError:
                released.append(reader)
                raise
            finally:
                backend.connect()

        with patch.object(w.Backend, "connect"), patch.object(w.warm.AttachedCatalog, "open_ranges", ranges):
            with catalog.collect() as trace:
                backend.connect()
                with self.assertRaisesRegex(ContractError, "QUERY_FAILED"):
                    with catalog.open_ranges(None, "reader") as reader:
                        self.assertEqual(reader, "reader")
                        backend.connect()
                        raise ContractError("QUERY_FAILED")
                backend.connect()
            self.assertEqual(released, ["reader"])
            self.assertEqual([name for name, _ in trace.admission], [
                "ranges_begin", "connect_begin", "connect_end", "ranges_end",
            ])

    def test_observer_is_scoped_and_does_not_change_catalog_outcome(self):
        backend = Mock()
        catalog = w.warm.ProfiledAttachedCatalog(backend, Mock(backend=backend))
        expected = object()
        with patch.object(w.warm.AttachedCatalog, "_materialization_view", return_value=expected) as original:
            with catalog.collect() as trace:
                with self.assertRaisesRegex(ContractError, "PROFILE_ALREADY_ACTIVE"), catalog.collect():
                    self.fail("nested capture")
                self.assertIs(catalog._materialization_view(None, None, "reader", include_identity=False), expected)
            self.assertIs(catalog._materialization_view(None, None, "outside"), expected)
            self.assertEqual(len(trace.checks), 1)
            self.assertEqual(trace.checks[0][:2], ("reader", False))
            self.assertEqual(original.call_count, 2)
            original.side_effect = ContractError("READER_FENCED")
            with self.assertRaisesRegex(ContractError, "READER_FENCED"), catalog.collect() as failed:
                catalog._materialization_view(None, None, "reader")
            self.assertEqual(failed, w.warm.WarmTrace())
            with catalog.collect() as next_profile:
                self.assertEqual(next_profile, w.warm.WarmTrace())


class AttachedOffsetTests(unittest.TestCase):
    def setUp(self):
        table = {
            "metadata_schema": "native_meta",
            "metadata_identity": {
                "database_oid": 1, "namespace_oid": 2, "data_file_oid": 3, "cleanup_queue_oid": 4,
            },
            "schema_uuid": "180f3167-c0ce-4611-be32-eca4b868725d",
            "table_uuid": "a0816954-cb83-45fe-8bae-fc3dbfa3aca9",
            "table_id": 7, "field_ids": [2, 3, 8, 12],
        }
        base = {"id": 9, "uri": "/base.vortex", "rows": 65, "size": 65536, "begin_snapshot": 2}
        self.export = {"table": table, "snapshot_id": 3, "file": base, "deleted_offsets": [1]}
        # B is not first in the inventory. F has an unrelated deletion mask.
        self.view = {
            "source": source_identity(self.export, 16),
            "query": {
                "table": table, "snapshot_id": 5, "tail_rows": 0, "tail_sha": "a" * 64,
                "files": [
                    {"file": dict(base, id=7, uri="/fresh.vortex"), "deleted_offsets": [3]},
                    {"file": dict(base), "deleted_offsets": [0, 1, 21, 64]},
                ],
            },
        }

    def test_publication_identity_does_not_expand_native_offsets(self):
        for rows in (65, 100_000):
            identity = source_identity(dict(self.export, file=dict(self.export["file"], rows=rows)), 16)
            self.assertNotIn("row_ids", identity)
            self.assertEqual(pack_binding(identity)["source_rows"], rows)
            self.assertLess(len(json.dumps(identity)), 1024)
            with self.assertRaisesRegex(ContractError, "UNSUPPORTED_DUCKLAKE_SOURCE_LAYOUT"):
                pack_binding(dict(identity, row_ids=[0]))

    def test_only_the_pinned_base_mask_controls_visibility(self):
        for deleted in ([], [0, 1, 21, 64], list(range(65))):
            self.view["query"]["files"][1]["deleted_offsets"] = deleted
            original = copy.deepcopy(self.view)
            self.assertEqual(attached_offsets(self.view), [i for i in range(65) if i not in deleted])
            self.assertEqual(self.view, original)

    def test_reject_changed_base_and_malformed_delete_masks(self):
        query = self.view["query"]
        for deleted in ([2, 2], [4, 1], [-1], [65], [False]):
            query["files"][1]["deleted_offsets"] = deleted
            with self.subTest(deleted=deleted), self.assertRaisesRegex(ContractError, "BAD_DUCKLAKE_DELETIONS"):
                attached_offsets(self.view)
        query["files"][1]["deleted_offsets"] = []
        base = query["files"][1]["file"]
        for changed in ({"id": 10}, {"uri": "/other.vortex"}, {"rows": 66}, {"size": 65432}):
            query["files"][1]["file"] = dict(base, **changed)
            with self.subTest(changed=changed), self.assertRaisesRegex(ContractError, "DUCKLAKE_BASE_OUTSIDE_SNAPSHOT"):
                attached_offsets(self.view)
        query["files"][1]["file"] = base
        query["snapshot_id"] = 2
        with self.assertRaisesRegex(ContractError, "DUCKLAKE_BASE_OUTSIDE_SNAPSHOT"):
            attached_offsets(self.view)


class WorkloadTests(unittest.TestCase):
    def test_fvecs_requires_exact_size_sha_and_dimensions(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / w.BASE_FILE
            data = w.FVECS_ROW.pack(w.DIMENSION, *range(w.DIMENSION))
            path.write_bytes(data)
            with patch.dict(w.FILE_SHA256, {path.name: hashlib.sha256(data).hexdigest()}):
                self.assertEqual(w.read_fvecs(path, 1), [list(range(w.DIMENSION))])
                path.write_bytes(data + b"extra")
                with self.assertRaisesRegex(ContractError, "SIFT_INPUT_IDENTITY"):
                    w.read_fvecs(path, 1)
            invalid = w.FVECS_ROW.pack(w.DIMENSION - 1, *range(w.DIMENSION))
            path.write_bytes(invalid)
            with patch.dict(w.FILE_SHA256, {path.name: hashlib.sha256(invalid).hexdigest()}):
                with self.assertRaisesRegex(ContractError, "SIFT_VECTOR_FORMAT"):
                    w.read_fvecs(path, 1)

    def test_native_fingerprint_hashes_bytes_and_size(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "artifact"
            path.write_bytes(b"fixed fixture")
            self.assertEqual(w.file_fingerprint(path), {
                "sha256": hashlib.sha256(b"fixed fixture").hexdigest(), "bytes": 13,
            })
            path.write_bytes(b"other fixture")
            self.assertNotEqual(w.file_fingerprint(path)["sha256"], hashlib.sha256(b"fixed fixture").hexdigest())

    def test_layout_and_query_mix_are_fixed(self):
        vector = [0.0] * w.DIMENSION
        rows, routes, order = w.make_rows([vector] * w.BASE_ROWS)
        self.assertEqual(len(set(order)), w.BASE_ROWS)
        self.assertEqual([routes[row_id] for row_id in order].count("B"), w.B_ROWS)
        self.assertEqual([routes[row_id] for row_id in order][-w.T_ROWS:], ["T"] * w.T_ROWS)
        self.assertEqual(order, w.make_rows([vector] * w.BASE_ROWS)[2])
        self.assertEqual(set(row["category"] for row in rows.values()), {f"c{i}" for i in range(w.CATEGORIES)})
        queries = w.make_queries([vector] * w.QUERY_ROWS, 8)
        self.assertEqual([query.number for query in queries], list(range(8)))
        self.assertEqual([query.category for query in queries], [None, "c0", None, "c1", None, "c2", None, "c3"])

    def fixture(self):
        rows, routes = {}, {}
        for i in range(11):
            # Nine strictly nearer rows, with two tied at rank ten.
            value = float(min(i, 9))
            rows[i] = {"id": i, "embedding": [value] + [0.0] * (w.DIMENSION - 1), "category": "c0", "payload": str(i)}
            routes[i] = "F" if i == 1 else "T" if i == 2 else "B"
        query = w.Query(0, [0.0] * w.DIMENSION, "c0")
        oracle = w.oracle_for(query, rows, routes)
        identity = {"snapshot_id": 7, "index_revision": 1, "ducklake_table_id": 2, "ducklake_data_file_id": 3}
        hits = [dict(rows[i], distance=w.score(rows[i]["embedding"], query.point)) for i in (*range(9), 10)]
        result = {
            "hits": hits,
            "diagnostics": json.dumps({
                **identity,
                "routes": {
                    "b_eligible_rows": 9, "f_files": 1, "f_visible_rows": w.F_ROWS,
                    "f_eligible_rows": 1, "t_visible_rows": w.T_ROWS, "t_eligible_rows": 1,
                    "b_ranked_rows": 8, "f_ranked_rows": 1, "t_ranked_rows": 1,
                },
            }),
        }
        return rows, routes, query, oracle, identity, result

    def test_recall_accepts_a_cutoff_tie_but_checks_visible_data_and_routes(self):
        rows, routes, query, oracle, identity, result = self.fixture()
        quality = w.validate_result(result, query, oracle, rows, routes, identity)
        self.assertEqual(quality["recall_at_10"], 1.0)
        self.assertEqual(quality["cutoff_ties"], 2)
        wrong = copy.deepcopy(result)
        wrong["hits"][0]["payload"] = "wrong"
        with self.assertRaisesRegex(ContractError, "WORKLOAD_WRONG_VISIBLE_DATA"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)
        wrong = copy.deepcopy(result)
        # Smaller than the old absolute/relative tolerance but different
        # Float32 bits: this must not qualify.
        wrong["hits"][1]["distance"] += 0.000005
        with self.assertRaisesRegex(ContractError, "WORKLOAD_DISTANCE_MISMATCH"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)
        wrong = copy.deepcopy(result)
        wrong["hits"][1] = wrong["hits"][0]
        with self.assertRaisesRegex(ContractError, "WORKLOAD_INVALID_HIT"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)
        wrong = copy.deepcopy(result)
        diag = json.loads(wrong["diagnostics"])
        diag["routes"]["t_ranked_rows"] = 0
        wrong["diagnostics"] = json.dumps(diag)
        with self.assertRaisesRegex(ContractError, "WORKLOAD_ROUTE_MISMATCH"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)
        wrong = copy.deepcopy(result)
        diag = json.loads(wrong["diagnostics"])
        diag["snapshot_id"] += 1
        wrong["diagnostics"] = json.dumps(diag)
        with self.assertRaisesRegex(ContractError, "WORKLOAD_READVIEW_CHANGED"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)

    def test_exact_tail_omission_is_not_allowed_by_ann_recall_threshold(self):
        rows, routes, query, oracle, identity, result = self.fixture()
        for row_id, route in ((1, "f"), (2, "t")):
            with self.subTest(route=route):
                wrong = copy.deepcopy(result)
                wrong["hits"] = [hit for hit in wrong["hits"] if hit["id"] != row_id]
                wrong["hits"].append(dict(rows[9], distance=w.score(rows[9]["embedding"], query.point)))
                diag = json.loads(wrong["diagnostics"])
                diag["routes"][f"{route}_ranked_rows"] -= 1
                diag["routes"]["b_ranked_rows"] += 1
                wrong["diagnostics"] = json.dumps(diag)
                # This still has 0.9 global recall. F/T must have exact
                # coverage below the distance of the actual Kth hit.
                with self.assertRaisesRegex(ContractError, "WORKLOAD_EXACT_TAIL_MISSING"):
                    w.validate_result(wrong, query, oracle, rows, routes, identity)

    def test_exact_tail_may_be_omitted_only_at_or_above_actual_cutoff(self):
        rows, routes, query, _, identity, result = self.fixture()
        routes[9] = "F"  # A same-distance F row tied with the returned Kth hit.
        oracle = w.oracle_for(query, rows, routes)
        diag = json.loads(result["diagnostics"])
        diag["routes"]["b_eligible_rows"] -= 1
        diag["routes"]["f_eligible_rows"] += 1
        result["diagnostics"] = json.dumps(diag)
        self.assertEqual(w.validate_result(result, query, oracle, rows, routes, identity)["recall_at_10"], 1.0)

    def test_nearest_rank_and_serial_qps_use_raw_nanoseconds(self):
        self.assertEqual(w.nearest_rank(list(range(1, 101)), 99), 99)
        self.assertEqual(w.nearest_rank([1, 2, 3, 4], 95), 4)
        sample = lambda ns, gets, size: {"latency_ns": ns, **origin_sample(gets, size)}
        stats = w.summarize([sample(1_000_000, 2, 50), sample(3_000_000, 3, 100)])
        self.assertEqual(stats["p50_ms"], 1.0)
        self.assertEqual(stats["p95_ms"], 3.0)
        self.assertEqual(stats["p99_ms"], 3.0)
        self.assertEqual(stats["serial_service_qps"], 500.0)
        self.assertEqual(stats["s3_range_gets"], 5)
        self.assertEqual(stats["s3_bytes"], 150)

    def test_summary_counts_every_recall_and_physical_tier_failure(self):
        sample = {"latency_ns": 1_000_000, **origin_sample()}
        pairs = [
            {"group": "unfiltered", "quality": {"recall_at_10": 1.0},
             "tier_proof": {"passed": True}, **dict.fromkeys(w.PHASES, sample)},
            {"group": "filtered", "quality": {"recall_at_10": 0.7},
             "tier_proof": {"passed": False}, **dict.fromkeys(w.PHASES, sample)},
        ]
        summary = w.summarize_pairs(pairs)
        self.assertEqual(summary["all"]["quality"]["below_0_8"], 1)
        self.assertEqual(summary["all"]["physical_tier_proof"], {"passed": 1, "failed": 1})
        self.assertEqual(summary["all"]["phases"]["cold"]["queries"], 2)
        self.assertEqual(summary["filtered"]["quality"]["minimum_recall_at_10"], 0.7)

    def test_measurement_counts_only_this_query_and_exact_object_versions(self):
        workload = object.__new__(w.Workload)
        workload.deadline = 100
        workload.store = Mock(origin_lock=Lock())
        workload.store.origin_events = origin_events(("old", "v", 0, 99))
        workload.object_roles = {("source", "v1"): "source", ("index", "v2"): "index"}
        query = w.Query(0, [0.0] * w.DIMENSION, None)

        def sql(_, *, timeout):
            self.assertEqual(timeout, 90)
            workload.store.origin_events.extend(origin_events(("source", "v1", 0, 12), ("index", "v2", 4, 8)))
            return '{"hits":[],"diagnostics":"{}"}'

        sample = {}
        with patch.object(w, "monotonic", return_value=1), patch.object(w, "perf_counter_ns", side_effect=(10, 100)):
            workload.measure(sql, query, sample)
        self.assertEqual(sample["latency_ns"], 90)
        self.assertEqual(sample["s3_range_get_attempts"], 2)
        self.assertEqual(sample["s3_range_gets"], 2)
        self.assertEqual(sample["s3_bytes"], 20)
        self.assertEqual(sample["by_role"]["index"], {"requests": 1, "bytes": 8})

    def test_pair_gate_preserves_both_eviction_failures_and_other_observations(self):
        cold = {**origin_sample(2, 8192), "by_role": {"source": {"requests": 1}, "index": {"requests": 1}}}
        disk = {**origin_sample(), "resident_cache_file_pages_before_restart": 3}
        ram = origin_sample()
        proof_disk = {
            **origin_sample(1, 4096), "resident_cache_file_pages_before_restart": 7,
            "logical_device_read_calls": 2, "logical_device_read_bytes": 4096, "ambiguous_device_events": 0,
        }
        proof_ram = {**origin_sample(), "logical_device_read_calls": 1, "logical_device_read_bytes": 4096,
                     "ambiguous_device_events": 0}
        workers = {
            "cold": worker_for([cold]), "nvme_restart": worker_for([disk, ram]),
            "proof_nvme_restart": worker_for([proof_disk, proof_ram], traced=True),
        }
        self.assertEqual(w.pair_gate(cold, disk, ram, proof_disk, proof_ram, workers), {
            "passed": False,
            "failed_checks": [
                "nvme_restart_resident_pages", "proof_nvme_restart_resident_pages",
                "proof_nvme_restart_origin", "proof_ram_device",
            ],
        })
        self.assertEqual(disk["resident_cache_file_pages_before_restart"], 3)
        self.assertEqual(proof_disk["resident_cache_file_pages_before_restart"], 7)
        self.assertEqual(proof_ram["logical_device_read_bytes"], 4096)
        # A failed origin attempt cannot be mistaken for a zero-GET warm read.
        disk["s3_range_get_attempts"] = 1
        workers["nvme_restart"] = worker_for([disk, ram])
        self.assertIn("nvme_restart_failed_origin_attempt", w.pair_gate(cold, disk, ram, proof_disk, proof_ram, workers)["failed_checks"])
        proof_disk["ambiguous_device_events"] = 1
        self.assertIn("proof_query_trace_boundary", w.pair_gate(cold, disk, ram, proof_disk, proof_ram, workers)["failed_checks"])

    def test_trace_gate_preserves_cold_role_and_warm_failure_reasons(self):
        cold = {
            "samples": [
                {**origin_sample(1, 4096), "by_role": {"source": {"requests": 0}, "index": {"requests": 1}}},
                {**origin_sample(3, 12288), "by_role": {"source": {"requests": 2}, "index": {"requests": 1}}},
            ],
            "summary": {"s3_range_gets": 4},
        }
        disk = {
            "samples": [origin_sample(1, 4096)],
            "summary": {"s3_range_gets": 1}, "resident_cache_file_pages_before_restart": 5,
            "logical_device_read_calls": 2, "logical_device_read_bytes": 4096, "ambiguous_device_events": 0,
        }
        ram = {"samples": [origin_sample()], "summary": {"s3_range_gets": 0},
               "logical_device_read_calls": 1, "logical_device_read_bytes": 4096, "ambiguous_device_events": 0}
        workers = {"cold_start": worker_for(cold["samples"]), "nvme_start": worker_for(disk["samples"] + ram["samples"], traced=True)}
        self.assertEqual(
            w.trace_gate(cold, disk, ram, workers, traced=True),
            {"passed": False, "failed_checks": [
                "first_cold_origin_roles", "nvme_resident_pages", "nvme_origin", "ram_device",
            ]},
        )
        self.assertEqual(disk["resident_cache_file_pages_before_restart"], 5)
        self.assertEqual(ram["logical_device_read_bytes"], 4096)
        self.assertEqual(cold["summary"]["s3_range_gets"], 4)

    def test_worker_gate_counts_startup_and_offclock_origin_and_device_reads(self):
        query = origin_sample(2, 12)
        worker = worker_for([query], traced=True)
        self.assertEqual(w.worker_gate("proof", worker, [query], traced=True), [])
        worker["startup"].update(origin_sample(1, 8), logical_device_read_calls=1, logical_device_read_bytes=4096)
        worker["worker_total"] = origin_sample(3, 20)
        self.assertEqual(w.worker_gate("proof", worker, [query], traced=True), [
            "proof_startup_origin", "proof_offclock_origin", "proof_startup_device",
        ])
        # An origin read during close or between samples also fails, even if
        # startup was entirely clean.
        worker["startup"].update(origin_sample(), logical_device_read_calls=0, logical_device_read_bytes=0)
        self.assertEqual(w.worker_gate("proof", worker, [query], traced=True), ["proof_offclock_origin"])
        worker["worker_total"] = origin_sample(2, 12)
        worker["device_gaps"]["between_phases"].update(logical_device_read_calls=1, logical_device_read_bytes=4096)
        self.assertEqual(w.worker_gate("proof", worker, [query], traced=True), ["proof_between_phases_device"])

    def test_prepared_client_records_entire_worker_and_prequery_activity(self):
        workload = object.__new__(w.Workload)
        workload.store = Mock(origin_lock=Lock(), origin_events=[])
        workload.object_roles = {("source", "v"): "source"}
        workload.client = Mock(return_value=nullcontext(Mock()))
        trace = Mock()
        trace.mark.return_value = {}
        trace.between.return_value = {"logical_device_read_calls": 1, "logical_device_read_bytes": 4096}
        request = ("source", "v", 0, 8)

        def origin_read():
            workload.store.origin_events.extend(origin_events(request))

        workload.attach = Mock(side_effect=lambda _: origin_read())
        observation = {}
        with workload.prepared_client(Path("cache"), observation, w.DeviceTimeline(trace)):
            origin_read()
        self.assertEqual(observation["startup"]["s3_range_gets"], 1)
        self.assertEqual(observation["startup"]["logical_device_read_calls"], 1)
        self.assertEqual(observation["worker_total"]["s3_range_gets"], 2)
        self.assertEqual(trace.between.call_count, 2)  # startup and shutdown intervals


    def test_partial_pair_preserves_completed_sample_and_result_failure(self):
        rows, routes, query, _, identity, result = self.fixture()
        workload = object.__new__(w.Workload)
        workload.rows, workload.routes, workload.identity = rows, routes, identity
        wrong = copy.deepcopy(result)
        wrong["hits"][0]["payload"] = "wrong"

        def measure(_, __, sample):
            sample.update(latency_ns=17, **origin_sample(2, 8192))
            return wrong

        with TemporaryDirectory() as directory:
            workload.args = Mock(output_dir=Path(directory), profile_cold_ranges=False)
            workload.prepared_client = Mock(return_value=nullcontext(Mock()))
            workload.measure = measure
            record = {"query_id": query.number}
            with self.assertRaisesRegex(ContractError, "WORKLOAD_WRONG_VISIBLE_DATA"):
                workload.pair(query, record)
            self.assertEqual(record["state"], "failed")
            self.assertEqual(record["failure"], {
                "stage": "cold_validation", "type": "ContractError", "check": "WORKLOAD_WRONG_VISIBLE_DATA",
            })
            self.assertEqual(record["cold"]["latency_ns"], 17)
            self.assertEqual(record["cold"]["s3_range_gets"], 2)
            self.assertEqual(record["cold"]["observed_result"], wrong)
            # Device capacity admission still fails immediately, but retains
            # the observed size instead of silently losing the evidence.
            cache = Path(directory) / "too-large"
            cache.mkdir()
            size = w.CACHE_BYTES["disk"] + 4096
            with (cache / "blocks").open("wb") as device:
                device.truncate(size)
            eviction = {}
            with self.assertRaisesRegex(ContractError, "WORKLOAD_CACHE_DISK_BUDGET"):
                workload.evict(cache, eviction)
            self.assertEqual(eviction["cache_device_file_bytes"], size)

    def test_partial_trace_preserves_completed_and_mismatching_samples(self):
        workload = object.__new__(w.Workload)
        queries = [w.Query(i, [0.0] * w.DIMENSION, None) for i in range(2)]
        expected = {0: "first", 1: "second"}
        record = {"batch": {}}

        def measure(_, query, sample):
            sample.update(latency_ns=10 + query.number, **origin_sample(1, 4))
            return "wrong" if query.number else "first"

        workload.measure = measure
        trace = Mock()
        mark, end = {Path("trace.17"): 32}, {Path("trace.17"): 64}
        trace.mark.side_effect = (mark, end)
        trace.between.return_value = {"logical_device_read_calls": 3, "logical_device_read_bytes": 12288}
        timeline = w.DeviceTimeline(trace)
        with self.assertRaisesRegex(ContractError, "WORKLOAD_TRACE_RESULT_CHANGED"):
            with w.recording(record):
                workload.batch(Mock(), queries, expected, record, "batch", record["batch"], timeline=timeline)
        self.assertEqual(record["failure"]["stage"], "batch_validation")
        self.assertEqual(record["batch"]["device_trace_start_offsets"], {"trace.17": 32})
        self.assertEqual(record["batch"]["logical_device_read_calls"], 3)
        self.assertEqual(record["batch"]["logical_device_read_bytes"], 12288)
        self.assertEqual(record["batch"]["device_trace_end_offsets"], {"trace.17": 64})
        self.assertEqual(trace.between.call_args.args, (mark, end))
        self.assertIn("time_window", trace.between.call_args.kwargs)
        self.assertEqual(record["batch"]["completed_queries"], 2)
        self.assertEqual(record["batch"]["summary"]["s3_range_gets"], 2)
        self.assertEqual(record["batch"]["samples"][1]["observed_result"], "wrong")
        self.assertEqual(record["batch"]["samples"][1]["expected_result"], "second")

    def test_origin_success_racing_stop_clock_is_not_in_response_cursor(self):
        for fail in (False, True):
            with self.subTest(failed=fail):
                workload = object.__new__(w.Workload)
                workload.deadline = 100
                store = object.__new__(w.WorkloadObjects)
                store.origin_lock, store.origin_events = Lock(), []
                workload.store = store
                workload.object_roles = {("source", "v"): "source"}
                token, entry = object(), ("source", "v", 0, 4)
                go, attempting, done = Event(), Event(), Event()

                def late_success():
                    go.wait()
                    attempting.set()
                    store.record_origin("success", token, entry)
                    done.set()

                thread = Thread(target=late_success)
                thread.start()
                ticks = iter((10, 100))

                def clock():
                    stamp = next(ticks)
                    if stamp == 100:
                        # Called while the stop clock/cursor lock is owned;
                        # a broker completion is ready but cannot append yet.
                        go.set()
                        self.assertTrue(attempting.wait(1))
                        self.assertFalse(done.is_set())
                    return stamp

                def sql(*_, **__):
                    store.record_origin("attempt", token, entry)
                    if fail:
                        raise ContractError("WORKLOAD_PRIMARY")
                    return "{}"

                sample = {}
                try:
                    with patch.object(w, "monotonic", return_value=1), patch.object(w, "perf_counter_ns", side_effect=clock):
                        if fail:
                            with self.assertRaisesRegex(ContractError, "WORKLOAD_PRIMARY"):
                                workload.measure(sql, w.Query(0, [0.0] * w.DIMENSION, None), sample)
                        else:
                            workload.measure(sql, w.Query(0, [0.0] * w.DIMENSION, None), sample)
                finally:
                    go.set(); thread.join(timeout=2)
                self.assertFalse(thread.is_alive())
                self.assertTrue(done.is_set())
                self.assertEqual(sample["s3_range_get_attempts"], 1)
                self.assertEqual(sample["s3_range_gets"], 0)
                report = {"pairs": [{"cold": sample}]}
                workload.finish_origin_accounting(report, 0, sample["origin_event_end"], complete=False)
                self.assertEqual(sample["origin_after_broker_join"]["s3_range_gets"], 1)
                self.assertTrue(sample["origin_attribution_changed"])

    def test_failed_sql_attempt_retains_observed_origin_without_valid_latency(self):
        workload = object.__new__(w.Workload)
        workload.deadline = 100
        workload.store = Mock(origin_lock=Lock(), origin_events=[])
        workload.object_roles = {("source", "v"): "source"}
        query = w.Query(0, [0.0] * w.DIMENSION, None)
        request = ("source", "v", 0, 4)
        token = object()

        def sql(*_, **__):
            workload.store.origin_events.append(("attempt", token, request))
            raise AssertionError("SQL did not answer")

        sample = {}
        with patch.object(w, "monotonic", return_value=1), patch.object(w, "perf_counter_ns", side_effect=(10, 100)):
            with self.assertRaisesRegex(AssertionError, "SQL did not answer"):
                workload.measure(sql, query, sample)
        self.assertFalse(sample["response_complete"])
        self.assertEqual(sample["attempt_elapsed_ns"], 90)
        self.assertNotIn("latency_ns", sample)
        self.assertEqual(sample["s3_range_get_attempts"], 1)
        self.assertEqual(sample["s3_range_gets"], 0)
        worker = {"worker_total": {**origin_sample(0, 0, attempts=1), "origin_event_start": 0, "origin_event_end": 1}}
        # The HTTP read completes only after the aborted worker was sampled.
        workload.store.origin_events.append(("success", token, request))
        report = {"pairs": [{"cold": sample, "workers": {"cold": worker}}]}
        workload.finish_origin_accounting(report, 0, 1, complete=False)
        self.assertEqual(sample["s3_range_gets"], 0)  # original abort-time observation
        self.assertEqual(sample["origin_after_broker_join"]["s3_range_gets"], 1)
        self.assertEqual(worker["origin_after_broker_join"]["s3_bytes"], 4)
        self.assertEqual(report["origin_accounting"]["during_broker_shutdown"]["s3_range_get_attempts"], 0)
        self.assertEqual(report["origin_accounting"]["during_broker_shutdown"]["s3_range_gets"], 1)

    def test_broker_join_attributes_late_identical_ranges_to_each_returned_sample(self):
        workload = object.__new__(w.Workload)
        workload.object_roles = {("source", "v"): "source"}
        request = ("source", "v", 0, 4)
        first, second = object(), object()
        workload.store = Mock(origin_lock=Lock(), origin_events=[
            ("attempt", first, request), ("attempt", second, request),
            ("success", second, request), ("success", first, request),
        ])
        a, b = {}, {}
        workload.observe_ranges(0, a, 1)
        workload.observe_ranges(1, b, 3)
        # Both SQL calls returned; a later batch validation rejects the
        # first result. Same key/offset does not conflate distinct attempts.
        report = {"throughput": {"cold_start_trace": {"samples": [a, b]}}}
        workload.finish_origin_accounting(report, 0, 3, complete=False)
        self.assertEqual(a["s3_range_gets"], 0)
        self.assertEqual(b["s3_range_gets"], 1)
        self.assertEqual(a["origin_after_broker_join"]["s3_range_gets"], 1)
        self.assertEqual(b["origin_after_broker_join"]["s3_range_gets"], 1)
        self.assertEqual(a["origin_after_broker_join"]["s3_range_get_attempts"], 1)

    def test_soft_complete_gate_keeps_final_per_attempt_attribution(self):
        workload = object.__new__(w.Workload)
        workload.object_roles = {("source", "v"): "source"}
        request = ("source", "v", 0, 4)
        first, second = object(), object()
        workload.store = Mock(origin_lock=Lock(), origin_events=[
            ("attempt", first, request), ("attempt", second, request),
            ("success", second, request), ("success", first, request),
        ])
        a, b, total = {}, {}, {}
        workload.observe_ranges(0, a, 1)
        workload.observe_ranges(1, b, 3)
        workload.observe_ranges(0, total, 4)
        report = {"pairs": [], "throughput": {
            "cold_start_trace": {"samples": [a, b]}, "workers": {"cold": {"worker_total": total}},
        }, "throughput_tier_proof": {"workers": {}}}
        workload.finish_origin_accounting(report, 0, 4, complete=True)
        self.assertEqual(a["s3_range_gets"], 0)
        self.assertEqual(a["origin_after_broker_join"]["s3_range_gets"], 1)
        self.assertTrue(a["origin_attribution_changed"])
        self.assertEqual(report["origin_accounting"]["attempt_attribution_mismatches"], 1)
        self.assertFalse(report["origin_accounting"]["passed"])
        self.assertEqual(report["origin_accounting"]["unattributed"], origin_sample())

    def test_equal_size_crossed_success_tokens_are_not_equivalent_attribution(self):
        workload = object.__new__(w.Workload)
        workload.object_roles = {("source", "v"): "source", ("index", "v"): "index"}
        first, second = object(), object()
        a_range, b_range = ("source", "v", 0, 4), ("index", "v", 0, 4)
        workload.store = Mock(origin_lock=Lock(), origin_events=[
            ("attempt", first, a_range), ("attempt", second, b_range),
            ("success", first, a_range), ("success", second, b_range),
        ])
        a, b, total = {}, {}, {}
        workload.observe_ranges(0, a, 1)
        workload.observe_ranges(1, b, 3)
        workload.observe_ranges(0, total, 4)
        report = {"pairs": [], "throughput": {
            "cold_start_trace": {"samples": [a, b]}, "workers": {"cold": {"worker_total": total}},
        }, "throughput_tier_proof": {"workers": {}}}
        workload.finish_origin_accounting(report, 0, 4, complete=True)
        self.assertEqual(b["s3_range_gets"], b["origin_after_broker_join"]["s3_range_gets"])
        self.assertEqual(b["s3_bytes"], b["origin_after_broker_join"]["s3_bytes"])
        self.assertEqual(b["by_role"]["source"]["requests"], 1)
        self.assertEqual(b["origin_after_broker_join"]["by_role"]["index"]["requests"], 1)
        self.assertTrue(b["origin_attribution_changed"])
        self.assertEqual(b["origin_success_token_delta"], {
            "other_attempt_successes_observed": 1, "own_successes_not_yet_observed": 1,
        })
        self.assertEqual(report["origin_accounting"]["attempt_attribution_mismatches"], 2)
        self.assertFalse(report["origin_accounting"]["passed"])

    def test_broker_join_reconciles_every_origin_event_outside_workers(self):
        workload = object.__new__(w.Workload)
        workload.object_roles = {("source", "v"): "source"}
        workload.store = Mock(origin_lock=Lock(), origin_events=origin_events(("source", "v", 0, 4), ("source", "v", 4, 8)))
        report = {
            "pairs": [{"workers": {"cold": {"worker_total": origin_sample(1, 4)}}}],
            "throughput": {"workers": {}}, "throughput_tier_proof": {"workers": {}},
        }
        workload.finish_origin_accounting(report, 0, 4, complete=True)
        self.assertFalse(report["origin_accounting"]["passed"])
        self.assertEqual(report["origin_accounting"]["unattributed"], origin_sample(1, 8))

    def test_device_observation_preserves_primary_transport_error_if_trace_is_partial(self):
        trace = Mock()
        trace.mark.return_value = {Path("trace.7"): 111}
        trace.between.side_effect = AssertionError("incomplete device trace")
        sample = {}
        record = {"stage": "query"}
        with self.assertRaisesRegex(ContractError, "WORKLOAD_PRIMARY"):
            with w.device_observation(w.DeviceTimeline(trace), sample, record, "device"):
                raise ContractError("WORKLOAD_PRIMARY")
        self.assertEqual(record["stage"], "query")
        self.assertEqual(sample["device_trace_start_offsets"], {"trace.7": 111})
        self.assertEqual(sample["device_observation_failure"], {"stage": "device", "type": "AssertionError"})
        # With no primary error the same invalid trace is a hard failure.
        with self.assertRaisesRegex(AssertionError, "incomplete device trace"):
            with w.device_observation(w.DeviceTimeline(trace), {}, record, "device"):
                pass
        self.assertEqual(record["stage"], "device")

    def test_origin_observation_does_not_replace_primary_failure(self):
        workload = object.__new__(w.Workload)
        workload.observe_ranges = Mock(side_effect=ContractError("WORKLOAD_UNKNOWN_ORIGIN"))
        sample = {}
        with self.assertRaisesRegex(ContractError, "WORKLOAD_PRIMARY"):
            with workload.range_observation(0, sample):
                raise ContractError("WORKLOAD_PRIMARY")
        self.assertEqual(sample["range_observation_failure"], {
            "stage": "origin_observation", "type": "ContractError", "check": "WORKLOAD_UNKNOWN_ORIGIN",
        })

    def test_device_timeline_attributes_reads_between_queries_and_bounds_log_offsets(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.17"
            line = trace_line()
            timeline = w.DeviceTimeline(trace)
            startup, gap, query = {}, {}, {}
            with w.device_observation(timeline, startup):
                log.touch()
            with log.open("ab") as out:
                out.write(line)
            record = {"stage": "query"}
            with w.device_observation(timeline, query, record, "query_device", gap=gap):
                with log.open("ab") as out:
                    out.write(line * 2)
            self.assertEqual(startup["logical_device_read_calls"], 0)
            self.assertEqual(gap["logical_device_read_calls"], 1)
            self.assertEqual(query["logical_device_read_calls"], 2)
            self.assertEqual(gap["device_trace_end_offsets"], query["device_trace_start_offsets"])
            end = trace.mark()
            with log.open("ab") as out:
                out.write(line)
            self.assertEqual(trace.between({log: len(line)}, end)["logical_device_read_calls"], 2)
            self.assertEqual(trace.since(end)["logical_device_read_calls"], 1)

    def test_trace_gap_payload_is_not_decoded_before_sql_or_close_submission(self):
        trace = Mock()
        trace.mark.return_value = {}
        timeline = w.DeviceTimeline(trace)
        submitted = False

        def decode(*_, **__):
            self.assertTrue(submitted)
            return {"logical_device_read_calls": 0, "logical_device_read_bytes": 0}

        trace.between.side_effect = decode
        record = {"stage": "query"}
        with w.device_observation(timeline, {}, record, "query_device", gap={}):
            self.assertEqual(trace.between.call_count, 0)
            submitted = True
        self.assertEqual(trace.between.call_count, 2)
        submitted = False
        with w.device_gap_before_close(timeline, {}, record, "before_close"):
            self.assertEqual(trace.between.call_count, 2)
            submitted = True
        self.assertEqual(trace.between.call_count, 3)

    def test_non_atomic_tid_offsets_cannot_hide_pre_submission_device_read(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            a, b = root / "trace.1", root / "trace.2"
            a.touch(); b.touch()
            timeline = w.DeviceTimeline(trace)
            original = trace.mark
            injected = False

            def mark():
                nonlocal injected
                if not injected:
                    injected = True
                    first = a.stat().st_size
                    # TID A reads after its own stat but before TID B is
                    # sampled and before the actual SQL boundary.
                    with a.open("ab") as out:
                        out.write(trace_line())
                    return {a: first, b: b.stat().st_size}
                return original()

            gap, sample = {}, {}
            record = {"stage": "query"}
            with patch.object(trace, "mark", side_effect=mark):
                with w.device_observation(timeline, sample, record, "query_device", gap=gap) as (begin, freeze):
                    begin()
                    freeze()
            self.assertEqual(gap["logical_device_read_calls"], 0)
            self.assertEqual(sample["logical_device_read_calls"], 1)
            self.assertGreater(sample["ambiguous_device_events"], 0)

    def test_device_duration_places_returned_bytes_at_completion(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.1"
            at = 1_000_000_000
            log.write_bytes(trace_line(at=at + 20_000, duration=100_000))
            counts = trace.between({}, trace.mark(), time_window=(at, at + 100_000, 5_000))
            self.assertEqual(counts["logical_device_read_calls"], 1)
            self.assertEqual(counts["logical_device_read_bytes"], 4096)
            self.assertEqual(counts["ambiguous_device_events"], 1)  # completion outside response window

    def test_device_return_value_uses_trailing_delimiter_not_literal_path(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.1"
            log.write_bytes(
                b'1.000020000 pread64(5</tmp/run = 0 sample/blocks>, "x", 8192, 0) = 8192 <0.000001000>\n'
                b'1.000030000 pread64(5</tmp/run = 2 sample/blocks>, "x", 4096, 0) = 4096 <0.000001000>\n'
                b'1.000040000 pread64(5</tmp/run = 2 sample/blocks>, "x", 4096, 0) = -1 EIO (Input/output error) <0.000001000>\n'
            )
            counts = trace.between({}, trace.mark())
            self.assertEqual(counts, {"logical_device_read_calls": 3, "logical_device_read_bytes": 12288})

    def test_zero_and_failed_read_completion_cannot_cross_response_boundary(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.1"
            at = 1_000_000_000
            log.write_bytes(trace_line(at=at + 20_000, duration=100_000, result=0)
                            + trace_line(at=at + 30_000, duration=100_000, result=-1))
            counts = trace.between({}, trace.mark(), time_window=(at, at + 100_000, 5_000))
            self.assertEqual(counts["logical_device_read_calls"], 2)
            self.assertEqual(counts["logical_device_read_bytes"], 0)
            self.assertEqual(counts["ambiguous_device_events"], 2)

    def test_split_read_crossing_entire_ram_window_is_ambiguous(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.1"
            log.write_bytes(b'1.000020000 pread64(7, "x", 4096, 0 <unfinished ...>\n')
            mid = trace.mark()
            with log.open("ab") as out:
                out.write(b'1.000320000 <... pread64 resumed>) = 4096 <0.000300000>\n')
            first = trace.between({}, mid, time_window=(1_000_000_000, 1_000_100_000, 5_000))
            last = trace.between(mid, trace.mark(), time_window=(1_000_300_000, 1_000_400_000, 5_000))
            self.assertEqual(first["logical_device_read_calls"], 1)
            self.assertEqual(last["logical_device_read_bytes"], 4096)
            self.assertGreater(first["ambiguous_device_events"], 0)
            self.assertGreater(last["ambiguous_device_events"], 0)

    def test_complete_sql_error_is_recorded_as_complete_but_not_valid_latency(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / "error.py"
            driver.write_text(
                "import os, sys\n"
                "sys.stdin.readline()\n"
                "print('OK ' + os.path.join(os.environ['HOME'], '.duckdb', 'stored_secrets'), flush=True)\n"
                "sys.stdin.readline()\n"
                "print('OK 0', flush=True)\n"
                "for sql in sys.stdin:\n"
                "    print('ERROR fixture rejection', flush=True)\n"
            )
            workload = object.__new__(w.Workload)
            workload.deadline = time.monotonic() + 10
            workload.store = Mock(origin_lock=Lock(), origin_events=[])
            workload.object_roles = {}
            sample = {}
            with sql_client(Path(sys.executable), root / "socket", root / "cache", driver) as sql:
                with self.assertRaisesRegex(CompleteSQLResponseError, "fixture rejection") as caught:
                    workload.measure(sql, w.Query(0, [0.0] * w.DIMENSION, None), sample)
            self.assertTrue(sample["response_complete"])
            self.assertEqual(sample["response_status"], "ERROR")
            self.assertEqual(sample["response_error_code"], "SQL_ERROR_RESPONSE")
            self.assertNotIn("latency_ns", sample)
            self.assertEqual(w.failure_details("query", caught.exception), {
                "stage": "query", "type": "CompleteSQLResponseError", "check": "SQL_ERROR_RESPONSE", "response_status": "ERROR",
            })

    def test_spontaneous_worker_exit_retains_incomplete_response_and_true_exit_code(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / "spontaneous-exit.py"
            driver.write_text(
                "import os, sys\n"
                "sys.stdin.readline()\n"
                "print('OK ' + os.path.join(os.environ['HOME'], '.duckdb', 'stored_secrets'), flush=True)\n"
                "sys.stdin.readline()\n"
                "print('OK 0', flush=True)\n"
                "sys.stdin.readline()\n"
                "sys.exit(7)\n"
            )

            def after_exit(stream, pending, deadline):
                time.sleep(.05)  # The fixture has exited before poll/EOF classification.
                return read_sql_line(stream, pending, deadline)

            with self.assertRaisesRegex(AssertionError, "SQL worker closed stdout") as caught:
                with sql_client(Path(sys.executable), root / "socket", root / "cache", driver) as sql:
                    with patch("test_vane_vortex_remote_static_b_sql.read_sql_line", side_effect=after_exit):
                        sql("SELECT fixture")
            details = w.failure_details("query", caught.exception)
            self.assertEqual(details["check"], "SQL_INCOMPLETE_RESPONSE")
            self.assertEqual(details["worker_cleanup"], {
                "stage": "sql_worker_cleanup", "type": "SQLWorkerCleanupError",
                "check": "SQL_WORKER_EXIT_NONZERO", "exit_code": 7, "kill_requested": False,
            })

    def test_absolute_deadline_ends_graceful_eof_worker_wait(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / "stalled-eof.py"
            driver.write_text(
                "import os, sys, time\n"
                "sys.stdin.readline()\n"
                "print('OK ' + os.path.join(os.environ['HOME'], '.duckdb', 'stored_secrets'), flush=True)\n"
                "sys.stdin.readline()\n"
                "print('OK 0', flush=True)\n"
                "for sql in sys.stdin:\n"
                "    print('OK true', flush=True)\n"
                "time.sleep(60)\n"
            )
            started = time.monotonic()
            with self.assertRaisesRegex(SQLWorkerCleanupError, "SQL_WORKER_SESSION_DEADLINE") as caught:
                with sql_client(Path(sys.executable), root / "socket", root / "cache", driver,
                                query_timeout=90, absolute_deadline=started + 1) as sql:
                    self.assertEqual(sql(w.CLOSE_CACHE), "true")
            self.assertLess(time.monotonic() - started, 4)
            self.assertIsNotNone(caught.exception.exit_code)

    def test_worker_nonzero_eof_keeps_primary_sql_error(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / "error-exit.py"
            driver.write_text(
                "import os, sys\n"
                "sys.stdin.readline()\n"
                "print('OK ' + os.path.join(os.environ['HOME'], '.duckdb', 'stored_secrets'), flush=True)\n"
                "sys.stdin.readline()\n"
                "print('OK 0', flush=True)\n"
                "for sql in sys.stdin:\n"
                "    print('ERROR fixture rejection', flush=True)\n"
                "sys.exit(7)\n"
            )
            with self.assertRaisesRegex(CompleteSQLResponseError, "fixture rejection") as caught:
                with sql_client(Path(sys.executable), root / "socket", root / "cache", driver) as sql:
                    sql("SELECT fixture")
            details = w.failure_details("query", caught.exception)
            self.assertEqual(details["check"], "SQL_ERROR_RESPONSE")
            self.assertEqual(details["worker_cleanup"], {
                "stage": "sql_worker_cleanup", "type": "SQLWorkerCleanupError",
                "check": "SQL_WORKER_EXIT_NONZERO", "exit_code": 7,
            })

    def test_query_device_boundary_precedes_json_and_origin_validation(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.17"
            line = trace_line()
            timeline = w.DeviceTimeline(trace)
            workload = object.__new__(w.Workload)
            workload.deadline = time.monotonic() + 10
            workload.store = Mock(origin_lock=Lock(), origin_events=[])
            workload.object_roles = {}
            q = w.Query(0, [0.0] * w.DIMENSION, None)

            def sql(*_, **__):
                with log.open("ab") as out:
                    out.write(line)
                return "{}"

            def decode(_):
                with log.open("ab") as out:
                    out.write(line)
                return {}

            sample, before, after = {}, {}, {}
            record = {"stage": "query"}
            with patch.object(w.json, "loads", side_effect=decode):
                self.assertEqual(workload.measure(sql, q, sample, timeline=timeline, record=record,
                                                  device_stage="query_device", gap=before), {})
            timeline.collect(after)
            self.assertEqual(before["logical_device_read_calls"], 0)
            self.assertEqual(sample["logical_device_read_calls"], 1)
            self.assertEqual(after["logical_device_read_calls"], 1)
            self.assertEqual(sample["device_trace_end_offsets"], after["device_trace_start_offsets"])
            self.assertEqual(sample["latency_ns"], sample["device_trace_monotonic_end_ns"] - sample["device_trace_monotonic_start_ns"])

    def test_failed_query_freezes_trace_before_error_report_bookkeeping(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.17"
            timeline = w.DeviceTimeline(trace)
            workload = object.__new__(w.Workload)
            workload.deadline = time.monotonic() + 10
            workload.store = Mock(origin_lock=Lock(), origin_events=[])
            workload.object_roles = {}

            def sql(*_, **__):
                with log.open("ab") as out:
                    out.write(trace_line())
                raise ContractError("WORKLOAD_PRIMARY")

            class LateSample(dict):
                def update(self, *args, **kwargs):
                    super().update(*args, **kwargs)
                    if "response_complete" in kwargs:
                        with log.open("ab") as out:
                            out.write(trace_line())

            sample, gap, tail = LateSample(), {}, {}
            record = {"stage": "query"}
            with self.assertRaisesRegex(ContractError, "WORKLOAD_PRIMARY"):
                workload.measure(sql, w.Query(0, [0.0] * w.DIMENSION, None), sample,
                                 timeline=timeline, record=record, device_stage="query_device", gap=gap)
            timeline.collect(tail)
            self.assertEqual(record["stage"], "query")
            self.assertEqual(sample["logical_device_read_calls"], 1)
            self.assertEqual(tail["logical_device_read_calls"], 1)
            self.assertEqual(sample["device_trace_end_offsets"], tail["device_trace_start_offsets"])
            self.assertEqual(sample["attempt_elapsed_ns"], sample["device_trace_monotonic_end_ns"] - sample["device_trace_monotonic_start_ns"])

    def test_failed_batch_freezes_trace_at_wall_stop_before_report_updates(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.17"
            timeline = w.DeviceTimeline(trace)
            workload = object.__new__(w.Workload)

            def measure(*_):
                with log.open("ab") as out:
                    out.write(trace_line())
                raise ContractError("WORKLOAD_PRIMARY")

            class LateBatch(dict):
                def __setitem__(self, key, value):
                    super().__setitem__(key, value)
                    if key == "wall_ns":
                        with log.open("ab") as out:
                            out.write(trace_line())

            workload.measure = measure
            batch, gap, tail = LateBatch(), {}, {}
            record = {"stage": "batch"}
            with self.assertRaisesRegex(ContractError, "WORKLOAD_PRIMARY"):
                workload.batch(Mock(), [w.Query(0, [0.0] * w.DIMENSION, None)], {}, record,
                               "batch", batch, timeline=timeline, gap=gap)
            timeline.collect(tail)
            self.assertEqual(record["stage"], "batch")
            self.assertEqual(batch["completed_queries"], 0)
            self.assertEqual(batch["logical_device_read_calls"], 1)
            self.assertEqual(tail["logical_device_read_calls"], 1)
            self.assertEqual(batch["device_trace_end_offsets"], tail["device_trace_start_offsets"])
            self.assertEqual(batch["wall_ns"], batch["device_trace_monotonic_end_ns"] - batch["device_trace_monotonic_start_ns"])

    def test_batch_device_boundary_precedes_validation(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            trace = w.DeviceReadTrace(Path("/usr/bin/strace"), root / "blocks", root / "trace")
            log = root / "trace.17"
            line = trace_line()
            timeline = w.DeviceTimeline(trace)
            workload = object.__new__(w.Workload)
            queries = [w.Query(i, [0.0] * w.DIMENSION, None) for i in range(2)]

            def measure(_, query, sample):
                with log.open("ab") as out:
                    out.write(line)
                sample.update(latency_ns=10, **origin_sample())
                return query.number

            def validate(*_):
                with log.open("ab") as out:
                    out.write(line)

            workload.measure = measure
            batch, before, after = {}, {}, {}
            record = {"stage": "batch"}
            with patch.object(w, "compare_result", side_effect=validate):
                workload.batch(Mock(), queries, {0: 0, 1: 1}, record, "batch", batch, timeline=timeline, gap=before)
            timeline.collect(after)
            self.assertEqual(before["logical_device_read_calls"], 0)
            self.assertEqual(batch["logical_device_read_calls"], 2)
            self.assertEqual(after["logical_device_read_calls"], 2)
            self.assertEqual(batch["device_trace_end_offsets"], after["device_trace_start_offsets"])
            self.assertEqual(batch["wall_ns"], batch["device_trace_monotonic_end_ns"] - batch["device_trace_monotonic_start_ns"])

    def test_query_deadline_is_checked_after_return_and_bounds_timeout(self):
        workload = object.__new__(w.Workload)
        workload.deadline = 10
        workload.store = Mock(origin_lock=Lock())
        workload.store.origin_events = []
        workload.object_roles = {}
        query = w.Query(0, [0.0] * w.DIMENSION, None)
        sql = Mock(return_value='{"hits":[],"diagnostics":"{}"}')
        with patch.object(w, "monotonic", side_effect=(9.5, 10.1)), patch.object(w, "perf_counter_ns", side_effect=(1, 2)):
            with self.assertRaisesRegex(ContractError, "WORKLOAD_TIME_BUDGET"):
                workload.measure(sql, query, {})
        self.assertEqual(sql.call_args.kwargs["timeout"], 0.5)

    def test_pipe_reader_preserves_lines_and_times_out_incomplete_response(self):
        reader, writer = os.pipe()
        try:
            with os.fdopen(reader, "rb", buffering=0) as stream:
                os.write(writer, b"OK first\nOK second\n")
                pending = bytearray()
                self.assertEqual(read_sql_line(stream, pending, time.monotonic() + 2), "OK first")
                self.assertEqual(read_sql_line(stream, pending, time.monotonic() + 2), "OK second")
                os.write(writer, b"OK incomplete")
                with self.assertRaisesRegex(AssertionError, "SQL did not answer"):
                    read_sql_line(stream, pending, time.monotonic() + 0.02)
        finally:
            os.close(writer)

    def test_sql_session_deadline_applies_to_startup_attach_and_close(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / "driver.py"
            driver.write_text(
                "import os, sys\n"
                "for sql in sys.stdin:\n"
                "    if sql.strip() == \"SELECT current_setting('secret_directory')\":\n"
                "        value = os.path.join(os.environ['HOME'], '.duckdb', 'stored_secrets')\n"
                "    elif sql.strip() == 'SELECT count(*) FROM duckdb_secrets()':\n"
                "        value = '0'\n"
                "    else:\n"
                "        value = 'true'\n"
                "    print('OK ' + value, flush=True)\n"
            )
            deadline = time.monotonic() + 30
            with patch("test_vane_vortex_remote_static_b_sql.read_sql_line", wraps=read_sql_line) as read:
                with sql_client(
                    Path(sys.executable), root / "socket", root / "cache", driver,
                    query_timeout=90, absolute_deadline=deadline,
                ) as sql:
                    self.assertEqual(sql("ATTACH fixture"), "true")
                    self.assertEqual(read.call_count, 3)  # Two startup checks, then ATTACH.
                    self.assertTrue(all(call.args[2] == deadline for call in read.call_args_list))
                    self.assertEqual(sql("SELECT 1", timeout=2), "true")
                    self.assertLess(read.call_args.args[2], deadline)
                    with patch("test_vane_vortex_remote_static_b_sql.time.monotonic", return_value=deadline + 1):
                        with self.assertRaisesRegex(AssertionError, "SQL did not answer"):
                            sql(w.CLOSE_CACHE)
                    self.assertEqual(read.call_count, 4)  # Expired CLOSE was not dispatched.

    def test_large_sql_write_timeout_terminates_stalled_worker(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / "stalled.py"
            driver.write_text(
                "import os, sys, time\n"
                "sys.stdin.readline()\n"
                "print('OK ' + os.path.join(os.environ['HOME'], '.duckdb', 'stored_secrets'), flush=True)\n"
                "sys.stdin.readline()\n"
                "print('OK 0', flush=True)\n"
                "time.sleep(60)\n"
            )
            before = time.monotonic()
            with self.assertRaisesRegex(AssertionError, "SQL did not accept the statement") as caught:
                with sql_client(Path(sys.executable), root / "socket", root / "cache", driver) as sql:
                    sql("x" * (1024 * 1024), timeout=0.1)
            self.assertLess(time.monotonic() - before, 5)
            self.assertEqual(w.failure_details("query", caught.exception)["worker_cleanup"], {
                "stage": "sql_worker_cleanup", "type": "SQLWorkerCleanupError",
                "check": "SQL_WORKER_KILL_REQUESTED", "exit_code": -signal.SIGKILL, "kill_requested": True,
            })

    def test_metadata_timeouts_and_owned_pg_watchdog(self):
        dsn = conninfo_to_dict(w.bounded_metadata_dsn("host=/private/socket dbname=postgres user=r6"))
        self.assertEqual(dsn["connect_timeout"], str(w.PG_CONNECT_SECONDS))
        self.assertEqual(dsn["options"], f"-c statement_timeout={w.PG_STATEMENT_MS}")
        signalled = Event()
        pg = Mock()
        pg.poll.return_value = None
        pg.send_signal.side_effect = lambda _: signalled.set()
        report = {}
        with self.assertRaisesRegex(ContractError, "WORKLOAD_TIME_BUDGET"):
            with w.measurement_watchdog(pg, time.monotonic() - 1, report):
                self.assertTrue(signalled.wait(2))
        self.assertTrue(report["measurement_watchdog"]["fired"])
        pg.send_signal.assert_called_once_with(signal.SIGQUIT)
        pg.wait.assert_called_once_with(timeout=5)
        pg.reset_mock()
        with w.measurement_watchdog(pg, time.monotonic() + 10, report):
            pass
        self.assertFalse(report["measurement_watchdog"]["fired"])
        pg.send_signal.assert_not_called()

    def test_origin_deadline_shuts_down_duplicate_socket_and_rejects_new_requests(self):
        guard = w.OriginDeadline(time.monotonic() + 10)
        connected = Mock(family=socket.AF_INET, type=socket.SOCK_STREAM, proto=0)
        connected.fileno.return_value = 17
        interrupter = Mock()
        with patch.object(w.socket, "fromfd", return_value=interrupter) as duplicate:
            token = guard.register(connected)
            self.assertEqual(guard.expire(), 1)
            interrupter.shutdown.assert_called_once_with(socket.SHUT_RDWR)
            guard.release(token)
            duplicate.assert_called_once_with(17, socket.AF_INET, socket.SOCK_STREAM, 0)
            self.assertEqual(len(guard.sockets), 0)
            interrupter.close.assert_called_once_with()
            with self.assertRaisesRegex(ContractError, "WORKLOAD_TIME_BUDGET"):
                guard.register(connected)
            with self.assertRaisesRegex(ContractError, "WORKLOAD_TIME_BUDGET"):
                guard.remaining()

    def test_origin_socket_is_registered_before_tcp_connect_and_sdk_retention_is_bounded(self):
        guard = w.OriginDeadline(time.monotonic() + 10)
        guard.SDK_SOCKET_LIMIT = 1
        connection = Mock(family=socket.AF_INET, type=socket.SOCK_STREAM, proto=0)
        connection.fileno.return_value = 17
        first, second = Mock(), Mock()

        def connect(address):
            self.assertEqual(address, ("127.0.0.1", 1234))
            self.assertIn(first, guard.sockets)

        connection.connect.side_effect = connect
        with patch.object(w.socket, "socket", return_value=connection), patch.object(w.socket, "fromfd", side_effect=(first, second)):
            self.assertIs(guard.sdk_socket(("127.0.0.1", 1234), 5, None, ()), connection)
            with self.assertRaisesRegex(ContractError, "WORKLOAD_SDK_SOCKET_BUDGET"):
                guard.sdk_socket(("127.0.0.1", 1234), 5, None, ())
            second.close.assert_called_once()
        self.assertEqual(guard.sdk_peak, 1)
        guard.release_sdk_sockets()
        self.assertEqual(len(guard.sockets), 0)
        first.close.assert_called_once()

    def test_guarded_sdk_pool_is_private_to_the_broker_client(self):
        from vortex_remote_services import fixed_sdk_session, explicit_endpoint_config
        from vortex_remote_backend import s3_client_config
        credentials = {"aws_access_key_id": "fixture", "aws_secret_access_key": "fixture"}
        session = fixed_sdk_session("us-east-1", credentials)
        kwargs = dict(endpoint_url="https://127.0.0.1:1", config=explicit_endpoint_config(s3_client_config()))
        broker = session.client("s3", **kwargs)
        auditor = session.client("s3", **kwargs)
        original = broker._endpoint.http_session._pool_classes_by_scheme.copy()
        report = {}
        try:
            with w.guarded_sdk_client(broker, w.OriginDeadline(time.monotonic() + 10), report):
                self.assertNotEqual(broker._endpoint.http_session._pool_classes_by_scheme, original)
                self.assertEqual(auditor._endpoint.http_session._pool_classes_by_scheme, original)
            self.assertEqual(broker._endpoint.http_session._pool_classes_by_scheme, original)
            self.assertEqual(report["sdk_guard"]["retained_after_close"], 0)
        finally:
            broker.close()
            auditor.close()

    def test_service_startup_cleanup_keeps_original_startup_failure(self):
        from vortex_remote_services import LocalPostgres, Services
        with TemporaryDirectory() as directory:
            root = Path(directory)
            pg = LocalPostgres(root / "pg-fixture", root, private_socket=True)
            pg.start_pg = Mock(side_effect=ContractError("WORKLOAD_STARTUP"))
            pg.stop_processes = Mock(side_effect=OSError(5, "fixture stop error"))
            with patch("vortex_remote_services.subprocess.run"):
                with self.assertRaisesRegex(ContractError, "WORKLOAD_STARTUP") as caught:
                    pg.__enter__()
            details = w.failure_details("services", caught.exception)
            self.assertEqual(details["check"], "WORKLOAD_STARTUP")
            self.assertEqual(details["service_startup_cleanup"], {
                "stage": "service_startup_cleanup", "type": "OSError", "errno": 5,
            })
            svc = object.__new__(Services)
            svc.object_root = root / "objects"
            svc.owns_object_root = False
            svc.prepare_minio = Mock(side_effect=ContractError("WORKLOAD_MINIO_STARTUP"))
            svc.__exit__ = Mock(side_effect=OSError(39, "fixture remove error"))
            with patch.object(LocalPostgres, "__enter__", return_value=svc):
                with self.assertRaisesRegex(ContractError, "WORKLOAD_MINIO_STARTUP") as caught:
                    svc.__enter__()
            details = w.failure_details("services", caught.exception)
            self.assertEqual(details["check"], "WORKLOAD_MINIO_STARTUP")
            self.assertEqual(details["service_startup_cleanup"]["errno"], 39)

    def test_shared_owned_service_stop_records_early_and_forced_exit_codes(self):
        from vortex_remote_services import LocalPostgres
        local = object.__new__(LocalPostgres)
        clean, early, forced = Mock(pid=1), Mock(pid=2), Mock(pid=3)
        clean.poll.return_value = None
        clean.wait.return_value = 0
        early.poll.return_value = 7
        forced.poll.return_value = None
        forced.wait.side_effect = (subprocess.TimeoutExpired("fixture", 15), -signal.SIGKILL)
        local.processes = [clean, early, forced]
        local.logs, local.process_exit_observations = [], []
        local.stop_processes()
        by_pid = {item["pid"]: item for item in local.process_exit_observations}
        self.assertEqual(by_pid[1], {"pid": 1, "before_stop": None, "terminate_requested": True,
                                     "kill_requested": False, "exit_code": 0})
        self.assertEqual(by_pid[2], {"pid": 2, "before_stop": 7, "terminate_requested": False,
                                     "kill_requested": False, "exit_code": 7})
        self.assertEqual(by_pid[3], {"pid": 3, "before_stop": None, "terminate_requested": True,
                                     "kill_requested": True, "exit_code": -signal.SIGKILL})
        early.terminate.assert_not_called()
        forced.kill.assert_called_once()

    def test_benchmark_service_exit_gate_rejects_early_exit_and_unexpected_kill(self):
        records = [
            {"role": "postgres", "before_stop": None, "terminate_requested": True, "kill_requested": False, "exit_code": 0},
            {"role": "minio", "before_stop": None, "terminate_requested": True, "kill_requested": False, "exit_code": -signal.SIGTERM},
        ]
        w.require_orderly_service_exits(records)
        for change in ({"before_stop": 0, "terminate_requested": False}, {"exit_code": 7},
                       {"kill_requested": True, "exit_code": -signal.SIGKILL}):
            malformed = copy.deepcopy(records)
            malformed[0].update(change)
            with self.assertRaisesRegex(ContractError, "WORKLOAD_SERVICE_EXIT"):
                w.require_orderly_service_exits(malformed)

    def test_cache_and_private_home_cleanup_do_not_replace_query_failure(self):
        cache = Mock()
        cache.__enter__ = Mock(return_value="/private/cache")
        cache.__exit__ = Mock(side_effect=OSError(5, "fixture cleanup error"))
        record = {}
        with self.assertRaisesRegex(ContractError, "WORKLOAD_PRIMARY"):
            with w.recording(record):
                record["stage"] = "query"
                with w.preserved_exit(cache, record, "cache_cleanup", "cache_cleanup_failure"):
                    raise ContractError("WORKLOAD_PRIMARY")
        self.assertEqual(record["failure"]["check"], "WORKLOAD_PRIMARY")
        self.assertEqual(record["cache_cleanup_failure"], {"stage": "cache_cleanup", "type": "OSError", "errno": 5})
        home = Mock()
        home.__enter__ = Mock(return_value="/private/home")
        home.__exit__ = Mock(side_effect=OSError(39, "fixture home cleanup error"))
        with patch("test_vane_vortex_remote_static_b_sql.TemporaryDirectory", return_value=home):
            with self.assertRaisesRegex(ContractError, "WORKLOAD_PRIMARY") as caught:
                with private_sql_home():
                    raise ContractError("WORKLOAD_PRIMARY")
            details = w.failure_details("query", caught.exception)
            self.assertEqual(details["check"], "WORKLOAD_PRIMARY")
            self.assertEqual(details["home_cleanup"], {"stage": "sql_home_cleanup", "type": "OSError", "errno": 39})
            with self.assertRaises(OSError) as caught:
                with private_sql_home():
                    pass
            self.assertEqual(w.failure_details("worker", caught.exception)["check"], "SQL_HOME_CLEANUP")

    def test_nested_fixture_cleanup_preserves_primary_and_distinct_failures(self):
        outer, inner = Mock(), Mock()
        for context, code in ((outer, "WORKLOAD_SERVICE_CLOSE"), (inner, "WORKLOAD_BROKER_CLOSE")):
            context.__enter__ = Mock(return_value=context)
            context.__exit__ = Mock(side_effect=ContractError(code))
        report = {"stage": "snapshot"}
        with self.assertRaisesRegex(ContractError, "WORKLOAD_PRIMARY"):
            with w.preserved_exit(outer, report, "service_cleanup", "service_cleanup_failure"):
                with w.preserved_exit(inner, report, "broker_cleanup", "broker_cleanup_failure"):
                    raise ContractError("WORKLOAD_PRIMARY")
        self.assertEqual(report["primary_failure"]["check"], "WORKLOAD_PRIMARY")
        self.assertEqual(report["primary_failure"]["stage"], "snapshot")
        self.assertEqual(report["broker_cleanup_failure"]["check"], "WORKLOAD_BROKER_CLOSE")
        self.assertEqual(report["service_cleanup_failure"]["check"], "WORKLOAD_SERVICE_CLOSE")

    def test_audit_failure_keeps_primary_failure_and_exact_cleanup_state(self):
        audit = Mock(cleaned=None)
        audit.__enter__ = Mock(return_value=audit)
        audit.__exit__ = Mock(side_effect=ContractError("QUALIFICATION_CLEANUP_INCOMPLETE"))
        report = {"stage": "snapshot"}
        with self.assertRaisesRegex(ContractError, "WORKLOAD_PUBLISH_FAILED"):
            with w.recorded_audit(audit, report):
                raise ContractError("WORKLOAD_PUBLISH_FAILED")
        self.assertEqual(report["primary_failure"], {
            "stage": "snapshot", "type": "ContractError", "check": "WORKLOAD_PUBLISH_FAILED",
        })
        self.assertEqual(report["audit_cleanup_failure"], {
            "stage": "object_cleanup", "type": "ContractError", "check": "QUALIFICATION_CLEANUP_INCOMPLETE",
        })
        self.assertEqual(report["cleanup"], {"status": "not_verified"})
        report = {"stage": "object_inventory"}
        with self.assertRaisesRegex(ContractError, "QUALIFICATION_CLEANUP_INCOMPLETE"):
            with w.recorded_audit(audit, report):
                pass
        self.assertEqual(report["stage"], "object_cleanup")
        self.assertNotIn("primary_failure", report)
        audit.__enter__.side_effect = ContractError("QUALIFICATION_PREFIX_NOT_EMPTY")
        audit.__exit__.reset_mock()
        with self.assertRaisesRegex(ContractError, "QUALIFICATION_PREFIX_NOT_EMPTY"):
            with w.recorded_audit(audit, {"stage": "audit_enter"}):
                self.fail("Colliding prefix entered")
        audit.__exit__.assert_not_called()

    def test_literal_paths_reject_glob_before_creating_output(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(w.literal_output_path(root / "valid=0"), root / "valid=0")
            for name in ("a*", "a?", "a[0]", "a{1}", "a\\b", "run = 0 sample", "猫", 'a"b', "a#b", "a%b", "a<b", "a>b", "a`b", "a\x01b"):
                with self.assertRaisesRegex(ContractError, "WORKLOAD_LITERAL_OUTPUT_PATH"):
                    w.literal_output_path(root / name)
                self.assertFalse((root / name).exists())

    def test_environment_isolated_and_signature_forced_before_any_child(self):
        ambient = {
            "AWS_SESSION_TOKEN": "fixture", "PGSERVICE": "fixture", "SSLKEYLOGFILE": "fixture",
            "DUCKLAKE_VORTEX_TEST_ADMISSION_GATE": "/fixture/gate",
            "DUCKLAKE_VORTEX_TEST_HOLDER_ADMISSION_GATE": "/fixture/holder",
            "DUCKLAKE_VORTEX_TEST_INTERRUPT": "1",
            "DUCKLAKE_VORTEX_TEST_REQUIRE_SIGNED_POSTGRES": "0",
        }
        with patch.dict(os.environ, ambient):
            with w.workload_environment():
                self.assertFalse((set(ambient) - {"DUCKLAKE_VORTEX_TEST_REQUIRE_SIGNED_POSTGRES"}) & os.environ.keys())
                self.assertEqual(os.environ["DUCKLAKE_VORTEX_TEST_REQUIRE_SIGNED_POSTGRES"], "1")
                self.assertEqual(os.environ["GOMAXPROCS"], "2")
                result = subprocess.run(
                    [sys.executable, "-O", "-B", "-I", str(HERE / "test_vane_vortex_s3_cache_workload.py"), "--help"],
                    capture_output=True, text=True, timeout=15,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("WORKLOAD_REQUIRES_ASSERTIONS", result.stderr)
            self.assertTrue(all(os.environ[name] == value for name, value in ambient.items()))

    def test_packer_inherits_absolute_session_budget(self):
        from test_vane_vortex_postgres_attach_sql import stage_base
        with TemporaryDirectory() as directory:
            root = Path(directory)
            capture = {"file": {"uri": str(root / "source")}}
            module = "test_vane_vortex_postgres_attach_sql"
            with patch(module + ".source_identity", return_value={}), patch(module + ".pack_binding", return_value={}):
                with patch(module + ".time.monotonic", return_value=10), patch(module + ".subprocess.run", side_effect=subprocess.TimeoutExpired("pack", .25)) as run:
                    with self.assertRaises(subprocess.TimeoutExpired):
                        stage_base(Mock(), capture, root / "pack", root / "build", 0, absolute_deadline=10.25)
                    self.assertEqual(run.call_args.kwargs["timeout"], .25)
                with patch(module + ".time.monotonic", return_value=11), patch(module + ".subprocess.run") as run:
                    with self.assertRaisesRegex(ContractError, "WORKLOAD_TIME_BUDGET"):
                        stage_base(Mock(), capture, root / "pack", root / "build", 0, absolute_deadline=10)
                    run.assert_not_called()

    def test_invalid_minio_session_budget_is_rejected_before_client_creation(self):
        from test_vane_vortex_s3_qualification import minio_broker
        for seconds in (899, 3601, True):
            with self.assertRaisesRegex(ContractError, "BAD_MINIO_SESSION_DURATION"):
                minio_broker(Mock(), Mock(), duration_seconds=seconds)


if __name__ == "__main__":
    unittest.main()
