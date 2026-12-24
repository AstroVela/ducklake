#!/usr/bin/env python3
"""Offline contracts for the standalone range replay and its portable reports."""

from copy import deepcopy
import json
import os
from pathlib import Path
import socket
import struct
import sys
from tempfile import TemporaryDirectory
from time import time
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import vortex_minio_peer as peer
from vortex_remote_backend import ContractError
from vortex_remote_services import MINIO_MAX_BYTES


class PrivateInputs(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "session.json"
        self.session = dict(
            schema=1, address="192.0.2.2", port=9000, bucket="vortex-r6-" + "a" * 16,
            certificate="-----BEGIN CERTIFICATE-----", minio_sha256=peer.MINIO_SHA,
            objects={k: dict(version="a" * 36, etag='"' + "b" * 32 + '"') for k in peer.SIZES},
            expires=int(time()) + 900, access="reader", secret="fake", token="fixture",
        )
        self.write(self.session)

    def write(self, doc):
        self.path.write_text(json.dumps(doc))
        self.path.chmod(0o600)

    def test_only_private_ipv4_and_test_link(self):
        for addr in ("10.1.2.3", "172.16.0.1", "192.168.0.1", "192.0.2.2"):
            self.assertEqual(peer.endpoint(addr, 9000), f"https://{addr}:9000")
        for addr in ("127.0.0.1", "0.0.0.0", "172.32.0.1", "169.254.0.1", "example.org", "::1", 1):
            with self.subTest(addr=addr), self.assertRaises((ValueError, ContractError)):
                peer.endpoint(addr, 9000)
        for port in (True, 443, 65536):
            with self.assertRaises(ContractError):
                peer.endpoint("192.0.2.2", port)

    def test_session_must_be_private_regular_owned_file(self):
        self.assertEqual(peer.read_session(self.path), self.session)
        link = self.path.with_name("link")
        link.symlink_to(self.path)
        with self.assertRaises(OSError):
            peer.read_session(link)
        with patch.object(peer.os, "geteuid", return_value=-1), self.assertRaises(ContractError):
            peer.read_session(self.path)
        self.path.chmod(0o640)
        with self.assertRaisesRegex(ContractError, "PRIVATE_SESSION"):
            peer.read_session(self.path)

    def test_session_limits_and_identity(self):
        for key, bad in (
            ("schema", True), ("token", ""), ("expires", int(time()) - 1), ("expires", int(time()) + 86400),
            ("bucket", "other"), ("minio_sha256", "different"), ("objects", {}), ("secret", "x" * 65537),
            ("certificate", "empty"), ("address", "0.0.0.0"),
        ):
            self.write({**self.session, key: bad})
            with self.subTest(key=key), self.assertRaises(ContractError):
                peer.read_session(self.path)
        self.session["objects"]["index"]["version"] = "null"
        self.write(self.session)
        with self.assertRaisesRegex(ContractError, "OBJECT_IDENTITY"):
            peer.read_session(self.path)

    def test_no_sdk_client_before_validation(self):
        args = Mock(session_file=self.path, candidate_mss=peer.MAX_TCP_MSS + 1)
        with patch.object(peer, "fixed_sdk_session") as sdk, self.assertRaises(ContractError):
            peer.run(args, {})
        sdk.assert_not_called()

    def test_bad_binary_is_identified_and_cleaned_up_before_start(self):
        out = self.path.parent / "server"
        out.mkdir(mode=0o700)
        args = Mock(output_dir=out, minio=self.path, address="192.0.2.2", port=9000)
        report = {}
        with self.assertRaises(AssertionError) as error, peer.PeerServer(args, report):
            self.fail("unexpected server")
        self.assertEqual(report["stage"], "verify_minio")
        self.assertEqual(peer.peer_failure(report["stage"], error.exception)["check"], "PEER_MINIO_PIN_MISMATCH")
        self.assertEqual(list(out.iterdir()), [])

    def test_startup_failures_have_distinct_safe_codes(self):
        for message, code in (
            ("Owned test service exited before readiness", "PEER_MINIO_EARLY_EXIT"),
            ("Owned test service readiness deadline exceeded", "PEER_MINIO_READY_TIMEOUT"),
            ("a private detail", None),
        ):
            details = peer.peer_failure("start_minio", AssertionError(message))
            self.assertEqual(details.get("check"), code)
            self.assertNotIn(message, str(details))

    def test_reject_fifo_and_oversized_binary_without_copy(self):
        out = self.path.parent / "server"
        out.mkdir(mode=0o700)
        fifo = out / "pipe"
        os.mkfifo(fifo)
        large = out / "sparse"
        with large.open("wb") as f:
            f.truncate(MINIO_MAX_BYTES + 1)
        for source in (fifo, large):
            args = Mock(output_dir=out, minio=source, address="192.0.2.2", port=9000)
            with self.assertRaisesRegex(AssertionError, "bounded regular"), peer.PeerServer(args, {}):
                self.fail("unexpected server")
            self.assertEqual(set(out.iterdir()), {fifo, large})

    def test_stop_during_copy_prevents_process_launch(self):
        out = self.path.parent / "server"
        out.mkdir(mode=0o700)
        args = Mock(output_dir=out, minio=self.path, address="192.0.2.2", port=9000)
        server = peer.PeerServer(args, {})
        with patch.object(peer.Services, "prepare_minio", side_effect=lambda: setattr(server, "stopped", True)), \
                patch.object(peer.Services, "start_s3") as start, self.assertRaisesRegex(ContractError, "CANCELLED"), \
                server:
            self.fail("unexpected server")
        start.assert_not_called()
        self.assertEqual(list(out.iterdir()), [])

    def test_startup_timeout_releases_owned_paths(self):
        out = self.path.parent / "server"
        out.mkdir(mode=0o700)
        args = Mock(output_dir=out, minio=self.path, address="192.0.2.2", port=9000)
        with patch.object(peer.signal, "signal"), patch.object(peer.signal, "alarm") as alarm, \
                patch.object(peer.Services, "prepare_minio", side_effect=lambda: peer.cancel(peer.signal.SIGALRM, None)), \
                self.assertRaisesRegex(ContractError, "PEER_DEADLINE"):
            peer.serve(args, {})
        alarm.assert_any_call(55)
        alarm.assert_called_with(0)
        self.assertEqual(list(out.iterdir()), [])

    def test_alarm_during_process_creation_reaps_the_registered_child(self):
        out = self.path.parent / "server"
        out.mkdir(mode=0o700)
        args = Mock(output_dir=out, minio=self.path, address="192.0.2.2", port=9000)
        server = peer.PeerServer(args, {})
        child = Mock(pid=123)
        child.poll.return_value = None
        child.wait.return_value = 0

        def delayed_process(*args, **kwargs):
            peer.signal.raise_signal(peer.signal.SIGALRM)
            return child

        previous = peer.signal.signal(peer.signal.SIGALRM, peer.cancel)
        self.addCleanup(peer.signal.signal, peer.signal.SIGALRM, previous)
        with patch.object(peer.Services, "prepare_minio"), patch("subprocess.Popen", side_effect=delayed_process), \
                patch.object(server, "start_s3", side_effect=lambda: server.spawn(["minio"], "log")), \
                self.assertRaisesRegex(ContractError, "PEER_DEADLINE"), server:
            self.fail("unexpected server")
        self.assertIs(peer.signal.getsignal(peer.signal.SIGALRM), peer.cancel)
        child.terminate.assert_called_once()
        child.wait.assert_called_once()
        self.assertEqual(server.report["minio_exit_code"], 0)
        self.assertEqual(list(out.iterdir()), [])

    def test_failure_report_omits_exception_message_and_session(self):
        out = self.path.parent / "output"
        args = Mock(output_dir=out, session_file=self.path, mode="run", candidate_mss=1460, trace=None, groups=4,
                    profile_body=False)
        with patch.object(peer, "parse_args", return_value=args), patch.object(peer, "payloads", return_value={}), \
                patch.object(peer.os, "sched_getaffinity", return_value={0}), patch.object(peer.os, "umask"), \
                patch.object(peer.signal, "signal"), patch.object(peer.signal, "alarm"), \
                patch.object(peer, "fixed_sdk_session", side_effect=ValueError("ticket contains fake")), \
                self.assertRaises(SystemExit) as error:
            peer.main()
        raw = (out / "report.json").read_text()
        self.assertEqual(json.loads(raw)["status"], "failed")
        for text in ("fake", "token", "192.0.2.2", "CERTIFICATE", "reader"):
            self.assertNotIn(text, raw + str(error.exception))


class ReplayPlan(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "report.json"
        cold = dict(
            s3_range_get_attempts=2, s3_range_gets=2, s3_bytes=12, response_complete=True,
            by_role=dict(source=dict(requests=1, bytes=4), index=dict(requests=1, bytes=8)),
            cold_ranges=[
                dict(stage="base_rescore", role="source", offset=16, length=4, extra="ignored"),
                dict(stage="spfresh_search", role="index", offset=0, length=8),
            ],
        )
        self.report = dict(
            schema=1, status="passed", query_count=8, completed_pairs=8, origin_accounting={"passed": True},
            snapshot=dict(base_source_bytes=peer.SIZES["source"], index_bundle_bytes=peer.SIZES["index"]),
            pairs=[dict(query_id=i, state="complete", cold=deepcopy(cold)) for i in range(8)],
        )

    def read(self):
        self.path.write_text(json.dumps(self.report))
        return peer.trace_groups(self.path)

    def test_trace_extracts_only_extents_in_order(self):
        self.assertEqual(self.read(), [[("base_rescore", "source", 16, 4), ("spfresh_search", "index", 0, 8)]] * 8)

    def test_partial_ambiguous_or_inconsistent_trace_rejected(self):
        pair = self.report["pairs"][0]
        cold = pair["cold"]
        for row, key, bad in (
            (self.report, "status", "failed"), (self.report, "completed_pairs", 7),
            (self.report["snapshot"], "base_source_bytes", 42), (self.report["origin_accounting"], "passed", False),
            (pair, "query_id", 1), (pair, "query_id", False), (pair, "state", "partial"),
            (cold, "response_complete", False), (cold, "s3_range_get_attempts", 3), (cold, "s3_range_gets", 2.0),
            (cold, "s3_bytes", 14), (cold["by_role"]["source"], "bytes", 5),
        ):
            old, row[key] = row[key], bad
            with self.subTest(key=key), self.assertRaises(ContractError):
                self.read()
            row[key] = old

    def test_range_bounds_and_allowlist(self):
        row = self.report["pairs"][0]["cold"]["cold_ranges"][0]
        for key, bad in (
            ("offset", True), ("offset", -1), ("offset", peer.SIZES["source"] - 2),
            ("length", 0), ("length", peer.MAX_RANGE_BYTES + 1), ("role", "other"), ("stage", "unknown"),
        ):
            old, row[key] = row[key], bad
            with self.subTest(key=key), self.assertRaisesRegex(ContractError, "TRACE_RANGE"):
                self.read()
            row[key] = old

    def test_both_group_and_arm_order_reverse(self):
        for n in (4, 8, 16, 32, 64, 100):
            groups = list(range(n))
            forward = list(peer.plan(groups, False))
            self.assertEqual(list(peer.plan(groups, True)), forward[::-1])
            self.assertEqual(sorted(forward), [(i, arm, i) for i in groups for arm in "AB"])
            for parity in (0, 1):
                starts = [arm for i, arm, _ in forward[::2] if i % 2 == parity]
                self.assertEqual(starts.count("A"), starts.count("B"))


class RangeMeasurement(unittest.TestCase):
    def setUp(self):
        self.store = Mock(range_mss_bytes=1460)
        self.transport = self.store.range_connection.return_value
        self.sock = self.transport._connection.sock
        info = bytearray(88)
        for offset, value in ((60, 1500), (68, 17), (84, 1448)):
            struct.pack_into("=I", info, offset, value)
        self.sock.getsockopt.side_effect = lambda _, field, *args: info if field == socket.TCP_INFO else 1412
        self.store.read_range_once.return_value = b"ok"
        self.group = [("ranked_take", "source", 1, 2)] * 2
        self.position = {}

    def measure(self):
        return peer.measure(self.store, {"source": dict(version="v", etag="e")}, {"source": b".ok"}, self.group,
                            False, self.position)

    def test_plain_run_preserves_version_and_socket_without_instrumentation(self):
        with patch.object(peer.cold, "observe") as observe:
            row = self.measure()
        observe.assert_not_called()
        self.store.read_range_once.assert_called_with(
            peer.PREFIX + "source", "v", "e", peer.SIZES["source"], 1, 2, connection=self.transport,
        )
        self.assertEqual(len(row["reads"]), 2)
        self.assertNotIn("body_ns", row["reads"][0])
        self.assertEqual(row["tcp"], dict(path_mtu=1500, rtt_us=17, advertised_mss=1448, send_mss=1412))
        self.transport.close.assert_called_once()

    def test_wrong_bytes_abort_first_get(self):
        self.store.read_range_once.return_value = b"no"
        with self.assertRaisesRegex(ContractError, "BODY_CHANGED"):
            self.measure()
        self.assertEqual(self.position, {"read": 0})
        self.store.read_range_once.assert_called_once()
        self.transport.close.assert_called_once()

    def test_closed_connection_fails(self):
        self.transport._connection = None
        with self.assertRaisesRegex(ContractError, "CONNECTION_CLOSED"):
            self.measure()

    def test_reconnect_fails(self):
        def read(*args, **kwargs):
            self.transport._connection.sock = Mock()
            return b"ok"

        self.store.read_range_once.side_effect = read
        with self.assertRaisesRegex(ContractError, "RECONNECT"):
            self.measure()
        self.assertEqual(self.position, {"read": 1})

    def test_mss_not_applied(self):
        self.store.range_mss_bytes = 1200
        with self.assertRaisesRegex(ContractError, "MSS_NOT_APPLIED"):
            self.measure()

    def test_rates_use_total_bytes_and_total_group_cost_only_in_plain_mode(self):
        samples = [dict(
            reads=[dict(length=n * peer.MIB, get_ns=peer.SLOW_NS + n - 2, body_ns=n)],
            cpu_ns=10_000_000, wall_ns=1_000_000_000,
            tcp=dict(advertised_mss=1448, send_mss=1448, path_mtu=1500, rtt_us=10),
        ) for n in (1, 3)]
        plain = peer.summarize(samples, False)
        self.assertEqual(plain["mib_per_s"], 2)
        self.assertEqual(plain["cpu_ms_per_mib"], 5)
        self.assertEqual(plain["get"]["waits_200ms"], 1)
        self.assertNotIn("body", plain)
        diag = peer.summarize(samples, True)
        self.assertEqual(diag["body"]["p99_ns"], 3)
        self.assertNotIn("mib_per_s", diag)
        self.assertNotIn("cpu_ms_per_mib", diag)


if __name__ == "__main__":
    unittest.main()
