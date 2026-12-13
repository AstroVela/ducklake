#!/usr/bin/env python3
"""Offline guards for the S3 qualification fixture, not an AWS emulator."""

import argparse
from contextlib import closing, redirect_stderr
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import ssl
import stat
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, call, patch
from urllib.parse import parse_qs, urlsplit

import boto3
from botocore.awsrequest import AWSResponse
from botocore.exceptions import ClientError
from botocore.loaders import Loader
from botocore.stub import Stubber
from psycopg.conninfo import conninfo_to_dict

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_qualification as q
from test_vane_vortex_remote_static_b_sql import sql_environment
from vortex_bound_catalog import PinnedObject, RangeReadView
from vortex_remote_backend import (
    MAX_TCP_MSS, MIN_TCP_MSS, ContractError, RangeConnection, S3Objects, add_range_mss_argument, http_request_guard,
    s3_client_config,
)
import vortex_static_b_broker as production_broker
import vortex_remote_services as local_services
from vortex_remote_services import client as local_service_client


BUCKET = "vortex-r6-qualification-fixture"
ACCOUNT = "123456789012"
PREFIXES = q.RunPrefixes("0123456789abcdef" * 2)

FIXTURE_CREDENTIALS = {
    "aws_access_key_id": "ASIAFIXTUREEXAMPLE",
    "aws_secret_access_key": "fixture-secret",
    "aws_session_token": "fixture-session-token",
}


def aws_args(**kwargs):
    values = dict(
        bucket=BUCKET, expected_account=ACCOUNT, region="us-east-1",
        confirm_dedicated_bucket=True, broker_profile="broker", audit_profile="auditor",
        broker_role_name="fixture-broker", audit_role_name="fixture-auditor",
        credentials_file=Path("/unused-fixture-credentials"),
    )
    values.update(kwargs)
    return argparse.Namespace(**values)


def session_text(name, values):
    return f"[{name}]\n" + "".join(f"{key} = {value}\n" for key, value in values.items())


class RawBody(io.BytesIO):
    def stream(self, amt=None, decode_content=False):
        while data := self.read(amt or 8192):
            yield data


class AuditClient:
    def __init__(self):
        self.pages = {
            prefix: {"IsTruncated": False, "Versions": [], "DeleteMarkers": []}
            for prefix in (PREFIXES.broker, PREFIXES.control)
        }
        self.calls = []
        self.deletes = []

    def list_object_versions(self, **kwargs):
        self.calls.append(("list", kwargs))
        return copy.deepcopy(self.pages[kwargs["Prefix"]])

    def delete_object(self, **kwargs):
        self.calls.append(("delete", kwargs))
        self.deletes.append(kwargs)
        for page in self.pages.values():
            for field in ("Versions", "DeleteMarkers"):
                page[field] = [
                    item for item in page[field]
                    if (item["Key"], item["VersionId"]) != (kwargs["Key"], kwargs["VersionId"])
                ]
        return {}


def entry(key, version, latest=True):
    return {"Key": key, "VersionId": version, "IsLatest": latest}


class RangeTransportTests(unittest.TestCase):
    """Exercise the real HTTP/1.1 request and response state machine on in-memory sockets."""

    def setUp(self):
        self.guard = Mock()
        self.guard.remaining.return_value = 5
        self.guard.raw_socket.side_effect = self.connect
        self.sockets = []
        self.peers = []
        self.replies = []
        self.authorize = Mock()
        self.store = S3Objects.__new__(S3Objects)
        self.store.prefix, self.store.bucket = "fixture/", BUCKET
        self.store.client = Mock()
        self.store.client.meta.config.connect_timeout = 10
        self.store.client.meta.config.read_timeout = 10
        self.origin = "http://127.0.0.1"
        sign = self.store.client.generate_presigned_url
        sign.side_effect = lambda *a, **kw: f"{self.origin}/{sign.call_count}?versionId=v&X-Amz-SignedHeaders=host%3Brange"
        self.obj = PinnedObject("fixture/postings", "posting", "v", '"e"', 4, "sha", "hashes")
        self.view = self.new_view()

    def new_view(self, mss_bytes=None):
        self.store.range_mss_bytes = mss_bytes
        view = RangeReadView(
            {self.obj.key: self.obj}, {"snapshot_id": 1, "identity": {}}, "catalog",
            self.authorize, self.store, self.store.range_connection(),
        )
        self.addCleanup(view._finish, False)
        return view

    def connect(self, address, timeout, source, registered, options):
        local, peer = socket.socketpair()
        self.addCleanup(local.close)
        self.addCleanup(peer.close)
        self.peers.append(peer)
        sock = Mock()
        for option in options:
            sock.setsockopt(*option)
        sock.fileno.return_value = local.fileno()
        sock.close.side_effect = local.close
        sock.makefile.side_effect = lambda mode: io.BytesIO(self.replies.pop(0))
        registered.callback(self.guard.release, sock)
        self.sockets.append(sock)
        return sock

    @staticmethod
    def reply(offset=0, extra="", body=b"ok"):
        return (
            f'HTTP/1.1 206 Partial Content\r\nx-amz-version-id: v\r\nETag: "e"\r\n'
            f'Content-Range: bytes {offset}-{offset + 1}/4\r\nContent-Length: 2\r\n{extra}\r\n'
        ).encode() + body

    def test_reuse_rechecks_budgets_signatures_and_authorization(self):
        self.replies = [self.reply(), self.reply(2), self.reply()]
        with http_request_guard(self.guard):
            self.assertEqual(self.view.read(self.obj.key, 0, 2), b"ok")
            self.guard.release.assert_not_called()
            self.guard.remaining.return_value = 1
            self.assertEqual(self.view.read(self.obj.key, 2, 2), b"ok")
            self.assertEqual(self.authorize.call_count, 4)
            self.assertEqual(self.store.client.generate_presigned_url.call_count, 2)
            sock, = self.sockets
            sock.settimeout.assert_called_with(1)
            self.assertEqual(self.guard.raw_socket.call_args.args[-1], ())
            first, second = sock.sendall.call_args_list
            self.assertIn(b"GET /1?", first.args[0])
            self.assertIn(b"Range: bytes=0-1", first.args[0])
            self.assertIn(b"GET /2?", second.args[0])
            self.assertIn(b"Range: bytes=2-3", second.args[0])
            self.authorize.side_effect = ContractError("REVOKED")
            with self.assertRaisesRegex(ContractError, "REVOKED"):
                self.view._finish(True)
            sock.close.assert_called_once()
            self.guard.release.assert_called_once_with(sock)
            with self.assertRaisesRegex(ContractError, "RANGE_VIEW_RELEASED"):
                self.view.read(self.obj.key, 0, 2)
            self.authorize.side_effect = None
            self.new_view().read(self.obj.key, 0, 2)
            self.assertEqual(len(self.sockets), 2)

    def test_range_mss_bounds(self):
        parser = argparse.ArgumentParser()
        add_range_mss_argument(parser)
        self.assertIsNone(parser.parse_args([]).s3_range_mss_bytes)
        for n in (MIN_TCP_MSS, MAX_TCP_MSS):
            args = parser.parse_args(["--s3-range-mss-bytes", str(n)])
            self.assertEqual(args.s3_range_mss_bytes, n)
        for n in (True, 0, -1, 1.5, MIN_TCP_MSS - 1, MAX_TCP_MSS + 1):
            with self.subTest(n=n), self.assertRaisesRegex(ContractError, "BAD_RANGE_TCP_MSS"):
                RangeConnection(mss_bytes=n)
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                parser.parse_args(["--s3-range-mss-bytes", str(n)])

    def test_mss_on_each_fresh_tls_socket_and_never_on_reuse(self):
        self.origin = "https://127.0.0.1"
        self.replies = [self.reply(), self.reply(2, "Connection: close\r\n"), self.reply()]
        context = Mock(minimum_version=ssl.TLSVersion.TLSv1_2)
        opt = (socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1460)

        def wrap(sock, **kwargs):
            sock.setsockopt.assert_any_call(*opt)
            sock.pending.return_value = 0
            return sock

        context.wrap_socket.side_effect = wrap
        view = self.new_view(1460)
        with patch("vortex_remote_backend.ssl.create_default_context", return_value=context), http_request_guard(self.guard):
            for offset in (0, 2, 0):
                self.assertEqual(view.read(self.obj.key, offset, 2), b"ok")
        self.assertEqual(self.guard.raw_socket.call_count, 2)
        self.assertEqual([s.sendall.call_count for s in self.sockets], [2, 1])
        for sock in self.sockets:
            self.assertEqual(sock.setsockopt.call_args_list.count(call(*opt)), 1)

    def test_production_mss_before_tcp_connect_and_no_request_on_option_error(self):
        opt = (socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1460)
        target = ("127.0.0.1", 80)
        answers = [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", target)]
        for fail in (False, True):
            view = self.new_view(1460)
            sock = Mock()
            sock.makefile.return_value = io.BytesIO(self.reply())
            if fail:
                sock.setsockopt.side_effect = OSError("MSS rejected")
            with (
                self.subTest(fail=fail),
                patch("socket.getaddrinfo", return_value=answers),
                patch("socket.socket", return_value=sock) as make,
            ):
                if fail:
                    with self.assertRaisesRegex(OSError, "MSS rejected"):
                        view.read(self.obj.key, 0, 2)
                    sock.connect.assert_not_called()
                    sock.sendall.assert_not_called()
                    sock.close.assert_called_once()
                else:
                    self.assertEqual(view.read(self.obj.key, 0, 2), b"ok")
                    self.assertLess(sock.method_calls.index(call.setsockopt(*opt)),
                                    sock.method_calls.index(call.connect(target)))
                    sock.sendall.assert_called_once()
                make.assert_called_once()
                sock.setsockopt.assert_any_call(*opt)

    def test_mss_on_every_resolved_address_with_one_http_attempt(self):
        self.origin = "https://fixture.invalid"
        opt = (socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1460)
        answers = [
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, 80))
            for ip in ("127.0.0.2", "127.0.0.1")
        ]
        failed, connected = Mock(), Mock()
        failed.setsockopt.side_effect = OSError("first address rejected MSS")
        connected.makefile.return_value = io.BytesIO(self.reply())
        context = Mock(minimum_version=ssl.TLSVersion.TLSv1_2)
        context.wrap_socket.side_effect = lambda sock, **kw: sock
        view = self.new_view(1460)
        with (
            patch("vortex_remote_backend.ssl.create_default_context", return_value=context),
            patch("socket.getaddrinfo", return_value=answers),
            patch("socket.socket", side_effect=[failed, connected]),
        ):
            self.assertEqual(view.read(self.obj.key, 0, 2), b"ok")
        failed.setsockopt.assert_called_once_with(*opt)
        failed.connect.assert_not_called()
        failed.sendall.assert_not_called()
        failed.close.assert_called_once()
        connected.setsockopt.assert_any_call(*opt)
        connected.connect.assert_called_once_with(answers[1][-1])
        connected.sendall.assert_called_once()
        self.store.client.generate_presigned_url.assert_called_once()

    def test_bad_mss_releases_registered_socket_before_connect(self):
        from time import monotonic
        from test_vane_vortex_s3_cache_workload import OriginDeadline

        guard = OriginDeadline(monotonic() + 10)
        sock = Mock()
        sock.setsockopt.side_effect = OSError("MSS rejected")
        interrupted = Mock()
        with (
            patch("socket.socket", return_value=sock),
            patch("socket.fromfd", return_value=interrupted),
            http_request_guard(guard),
            self.assertRaisesRegex(OSError, "MSS rejected"),
        ):
            self.new_view(1460).read(self.obj.key, 0, 2)
        self.assertFalse(guard.sockets)
        sock.setsockopt.assert_called_once_with(socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1460)
        sock.connect.assert_not_called()
        sock.close.assert_called_once()
        interrupted.close.assert_called_once()

    def test_server_close_retires_socket_before_next_range(self):
        for i, extra in enumerate(("Connection: close\r\n", "Connection: Foo\r\nConnection: ClOsE\r\n"), 1):
            self.replies = [self.reply(extra=extra), self.reply(2)]
            view = self.new_view()
            with self.subTest(extra=extra), http_request_guard(self.guard):
                view.read(self.obj.key, 0, 2)
                self.guard.release.assert_called_with(self.sockets[-1])
                view.read(self.obj.key, 2, 2)
                self.assertEqual(len(self.sockets), 2 * i)
                view._finish(False)
                self.assertEqual(self.guard.release.call_count, 2 * i)

    def test_idle_eof_before_send_opens_fresh_socket_without_replay(self):
        self.replies = [self.reply(), self.reply(2)]
        with http_request_guard(self.guard):
            self.view.read(self.obj.key, 0, 2)
            self.peers[0].close()
            self.assertEqual(self.view.read(self.obj.key, 2, 2), b"ok")
        self.assertEqual(len(self.sockets), 2)
        self.guard.release.assert_called_once_with(self.sockets[0])
        for sock in self.sockets:
            sock.sendall.assert_called_once()

    def test_buffered_tls_bytes_prevent_reuse_even_when_fd_is_idle(self):
        self.origin = "https://127.0.0.1"
        self.replies = [self.reply(), self.reply(2)]
        context = Mock(minimum_version=ssl.TLSVersion.TLSv1_2)
        context.wrap_socket.side_effect = lambda sock, **kw: sock
        with patch("vortex_remote_backend.ssl.create_default_context", return_value=context), http_request_guard(self.guard):
            self.view.read(self.obj.key, 0, 2)
            self.sockets[0].pending.return_value = 1
            self.assertEqual(self.view.read(self.obj.key, 2, 2), b"ok")
        self.guard.release.assert_called_once_with(self.sockets[0])
        self.assertEqual(len(self.sockets), 2)
        for sock in self.sockets:
            sock.sendall.assert_called_once()

    def test_second_get_remains_cancellable_after_the_first_guard_scope(self):
        from time import monotonic
        from test_vane_vortex_s3_cache_workload import OriginDeadline

        guard = OriginDeadline(monotonic() + 10)
        local, peer = socket.socketpair()
        with local, peer:
            sock = Mock(wraps=local)
            sock.setsockopt = Mock()  # No TCP options on a Unix socket pair.
            guard.open_socket = Mock(return_value=(sock, guard.register(local)))
            peer.sendall(self.reply())
            with http_request_guard(guard):
                self.assertEqual(self.view.read(self.obj.key, 0, 2), b"ok")

            def cancel_after_send(data):
                local.sendall(data)
                self.assertEqual(guard.expire(), 1)

            sock.sendall.side_effect = cancel_after_send
            with http_request_guard(guard), self.assertRaises(ConnectionError):
                self.view.read(self.obj.key, 2, 2)
            guard.open_socket.assert_called_once()
            self.assertEqual(sock.sendall.call_count, 2)
            self.assertFalse(guard.sockets)
            sock.close.assert_called_once()

    def test_content_length_allows_decimal_padding_and_whitespace(self):
        self.replies = [self.reply().replace(b"Length: 2", b"Length: 02 \t"), self.reply(2)]
        with http_request_guard(self.guard):
            self.assertEqual(self.view.read(self.obj.key, 0, 2), b"ok")
            self.assertEqual(self.view.read(self.obj.key, 2, 2), b"ok")
        self.assertEqual(len(self.sockets), 1)

    def test_stale_connection_and_bad_response_never_replay(self):
        cases = (
            (b"", ConnectionError),
            (self.reply(2, body=b"x"), ContractError),
            (self.reply(), ContractError),
            (self.reply(2, "Content-Length: 2\r\n"), ContractError),
            (self.reply(2, "Bad Header: x\r\nContent-Length: 9\r\nConnection: close\r\n"), ContractError),
            (self.reply(2, "X-Test: 1\r\r\nContent-Length: 9\r\nConnection: close\r\n"), ContractError),
            (self.reply(2, "Transfer-Encoding: identity\r\n"), ContractError),
            (self.reply(2).replace(b"Length: 2", b"Length: +2"), ContractError),
            (self.reply(2).replace(b"206", b"200"), ContractError),
            (self.reply(2).replace(b"id: v", b"id: w"), ContractError),
            (self.reply(2).replace(b'"e"', b'"f"'), ContractError),
        )
        with http_request_guard(self.guard):
            for i, (reply, error) in enumerate(cases, 1):
                with self.subTest(reply=reply):
                    self.replies = [self.reply(), reply]
                    view = self.new_view()
                    view.read(self.obj.key, 0, 2)
                    with self.assertRaises(error):
                        view.read(self.obj.key, 2, 2)
                    self.assertEqual(len(self.sockets), i)
                    self.assertEqual(self.sockets[-1].sendall.call_count, 2)
                    self.sockets[-1].close.assert_called_once()
                    self.assertEqual(self.guard.release.call_count, i)

    def test_expiry_or_changed_scope_blocks_request_before_send(self):
        for cause in ("deadline", "origin", "guard"):
            with self.subTest(cause=cause):
                self.replies = [self.reply()]
                self.guard.remaining.side_effect = None
                self.origin = "http://127.0.0.1"
                view = self.new_view()
                with http_request_guard(self.guard):
                    view.read(self.obj.key, 0, 2)
                if cause == "origin":
                    self.origin += ":8080"
                if cause == "deadline":
                    self.guard.remaining.side_effect = ContractError("DEADLINE")
                with http_request_guard(None if cause == "guard" else self.guard):
                    with self.assertRaisesRegex(ContractError, "DEADLINE|RANGE_CONNECTION_SCOPE_CHANGED"):
                        view.read(self.obj.key, 2, 2)
                self.sockets[-1].sendall.assert_called_once()
                self.sockets[-1].close.assert_called_once()


class QualificationGuards(unittest.TestCase):
    def test_scope_collision_never_cleans_existing_versions(self):
        client = AuditClient()
        client.pages[PREFIXES.broker]["Versions"] = [entry(PREFIXES.broker + "old", "v1")]
        with self.assertRaisesRegex(ContractError, "^QUALIFICATION_PREFIX_NOT_EMPTY$"):
            with q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT):
                self.fail("Existing run prefix was adopted")
        self.assertFalse(client.deletes)

    def test_cleanup_is_exact_and_noncurrent_first(self):
        client = AuditClient()
        audit = q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT)
        with audit:
            key = PREFIXES.broker + "object"
            client.pages[PREFIXES.broker]["Versions"] = [
                entry(key, "current"), entry(key, "older", False),
            ]
            client.pages[PREFIXES.control]["DeleteMarkers"] = [
                entry(PREFIXES.control + "marker", "marker-version"),
            ]
        self.assertEqual(audit.cleaned, 3)
        self.assertEqual(client.deletes[0]["VersionId"], "older")
        self.assertEqual(
            {(args["Key"], args["VersionId"]) for args in client.deletes},
            {
                (PREFIXES.broker + "object", "current"),
                (PREFIXES.broker + "object", "older"),
                (PREFIXES.control + "marker", "marker-version"),
            },
        )
        for _, args in client.calls:
            self.assertEqual(args["Bucket"], BUCKET)
            self.assertEqual(args["ExpectedBucketOwner"], ACCOUNT)

    def test_bad_inventory_aborts_before_any_deletion(self):
        cases = (
            ("QUALIFICATION_CLEANUP_BUDGET", {"IsTruncated": True}),
            ("QUALIFICATION_CLEANUP_BUDGET", {"IsTruncated": None}),
            ("QUALIFICATION_SCOPE_MISMATCH", {"Versions": [entry("other-run/key", "v1")]}),
            ("QUALIFICATION_VERSION_REQUIRED", {"Versions": [entry(PREFIXES.control + "key", "null")]}),
            ("QUALIFICATION_DUPLICATE_VERSION", {
                "Versions": [entry(PREFIXES.control + "key", "v1")] * 2,
            }),
        )
        for code, page in cases:
            with self.subTest(code=code, page=page):
                client = AuditClient()
                with self.assertRaisesRegex(ContractError, "^" + code + "$"):
                    with q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT):
                        client.pages[PREFIXES.broker]["Versions"] = [
                            entry(PREFIXES.broker + "valid", "v1"),
                        ]
                        client.pages[PREFIXES.control].update(page)
                self.assertFalse(client.deletes)

    def test_combined_budget_cannot_partially_clean(self):
        client = AuditClient()
        with self.assertRaisesRegex(ContractError, "^QUALIFICATION_CLEANUP_BUDGET$"):
            with q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT):
                for prefix, count in ((PREFIXES.broker, 129), (PREFIXES.control, 128)):
                    client.pages[prefix]["Versions"] = [
                        entry(prefix + str(i), "v1") for i in range(count)
                    ]
        self.assertFalse(client.deletes)

    def test_qualification_does_not_inherit_libpq_or_cloud_environment(self):
        ambient = {
            "PGHOSTADDR": "fixture-other-host", "PGSERVICE": "fixture-other-service",
            "PGOPTIONS": "fixture-options", "AWS_SESSION_TOKEN": "fixture-token",
            "AWS_PROFILE": "fixture-profile", "MINIO_ROOT_PASSWORD": "fixture-secret",
            "SSLKEYLOGFILE": "/unused-fixture-key-log", "SSL_CERT_FILE": "/unused-fixture-ca",
            "DUCKLAKE_VORTEX_PG_DSN": "fixture-other-dsn", "BOTO_CONFIG": "/unused-fixture-config",
        }
        with patch.dict(os.environ, ambient):
            with q.qualification_environment():
                self.assertFalse(set(ambient) & os.environ.keys())
            self.assertTrue(all(os.environ[name] == value for name, value in ambient.items()))

    def test_minio_child_disables_updates_and_uses_only_its_own_root_credentials(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "minio"
            binary.write_bytes(b"fixture-minio")
            digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            with patch.object(local_services, "MINIO_SHA", digest), patch.object(
                local_services, "port", side_effect=(12345, 12346),
            ), patch.dict(os.environ, {
                "MINIO_UPDATE": "on", "MINIO_ROOT_USER": "ambient", "MINIO_ROOT_PASSWORD": "ambient",
                "MINIO_SITE_REGION": "ambient", "AWS_SESSION_TOKEN": "ambient",
            }):
                cwd = Path.cwd()
                try:
                    os.chdir(root)
                    services = local_services.Services(
                        root / "services", root / "pg-bin", Path("minio"), root / "objects", private_socket=True,
                    )
                finally:
                    os.chdir(cwd)
            self.assertEqual(services.minio_source, binary.resolve())
            self.assertEqual(services.minio, services.root / "minio-bin")
            self.assertEqual(services.env["MINIO_UPDATE"], "off")
            self.assertEqual(services.env["MINIO_ROOT_USER"], "r6-admin")
            self.assertEqual(services.env["MINIO_ROOT_PASSWORD"], services.secret)
            self.assertNotIn("MINIO_SITE_REGION", services.env)
            self.assertNotIn("AWS_SESSION_TOKEN", services.env)
            services.root.mkdir(mode=0o700)
            with patch.object(local_services, "MINIO_SHA", digest):
                services.prepare_minio()
                binary.write_bytes(b"replacement-in-shared-cache")
                self.assertEqual(services.minio.read_bytes(), b"fixture-minio")
                self.assertEqual(services.minio_sha256, digest)
                self.assertEqual(stat.S_IMODE(services.minio.stat().st_mode), 0o500)
            services.__exit__(None, None, None)
            self.assertFalse(services.minio.exists())

    def test_minio_rejects_storage_endpoint_expansion_before_startup(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(local_services, "port") as port:
                with self.assertRaisesRegex(AssertionError, "literal object directory"):
                    local_services.Services(
                        root / "services", root / "pg-bin", root / "unused",
                        root / "disk{1...4}", private_socket=True,
                    )
                port.assert_not_called()
            self.assertFalse((root / "disk1").exists())
            self.assertFalse((root / "services").exists())

    def test_private_postgres_dsn_is_a_socket_not_a_tcp_endpoint(self):
        with TemporaryDirectory() as directory:
            root = Path(directory) / "private pg"
            services = q.LocalPostgres(root, Path("/unused"), private_socket=True)
            dsn = conninfo_to_dict(services.dsn)
            self.assertEqual(dsn["host"], str(root / "pg-socket"))
            self.assertEqual(dsn["port"], "5432")
            self.assertNotIn("hostaddr", dsn)
            # A Unix socket needs no separate PostgreSQL TLS mode.
            with self.assertRaisesRegex(AssertionError, "only Unix sockets"):
                q.LocalPostgres(root, Path("/unused"), private_socket=True, postgres_tls=True)
            with self.assertRaisesRegex(AssertionError, "single literal socket directory"):
                q.LocalPostgres(root / "comma,dir", Path("/unused"), private_socket=True)

    def test_aws_scope_and_profiles_are_explicit(self):
        with self.assertRaisesRegex(ContractError, "^DEDICATED_AWS_BUCKET_REQUIRED$"):
            q.aws_policies("production-bucket")
        with self.assertRaisesRegex(ContractError, "^BAD_QUALIFICATION_RUN$"):
            q.RunPrefixes("../another-run")
        args = aws_args(confirm_dedicated_bucket=False)
        with patch.object(q, "load_session_profiles") as profiles, patch.object(q, "fixed_sdk_session") as session:
            with self.assertRaisesRegex(ContractError, "^DEDICATED_AWS_BUCKET_CONFIRMATION_REQUIRED$"):
                q.aws_clients(args)
            args.confirm_dedicated_bucket = True
            args.audit_profile = args.broker_profile
            with self.assertRaisesRegex(ContractError, "^DISTINCT_AWS_ROLES_REQUIRED$"):
                q.aws_clients(args)
            args.audit_profile = "auditor"
            args.audit_role_name = args.broker_role_name
            with self.assertRaisesRegex(ContractError, "^DISTINCT_AWS_ROLES_REQUIRED$"):
                q.aws_clients(args)
            args.audit_role_name = "../other"
            with self.assertRaisesRegex(ContractError, "^BAD_AWS_ROLE_NAME$"):
                q.aws_clients(args)
            profiles.assert_not_called()
            session.assert_not_called()

    def test_explicit_credential_file_has_no_provider_or_default_fallback(self):
        broker = FIXTURE_CREDENTIALS
        auditor = dict(broker, aws_access_key_id="ASIAFIXTUREAUDITOR", aws_session_token="fixture-audit-token")
        good = session_text("broker", broker) + session_text("auditor", auditor)
        with TemporaryDirectory() as directory:
            path = Path(directory) / "credentials"
            path.write_text(good)
            path.chmod(0o600)
            self.assertEqual(q.load_session_profiles(path, ("broker", "auditor")), [broker, auditor])
            with self.assertRaisesRegex(ContractError, "^AWS_PROFILE_REQUIRED$"):
                q.load_session_profiles(path, ("default", "auditor"))
            with self.assertRaisesRegex(ContractError, "^AWS_PROFILE_REQUIRED$"):
                q.load_session_profiles(path, ("broker", "other"))
            path.chmod(0o644)
            with self.assertRaisesRegex(ContractError, "^AWS_CREDENTIALS_FILE_NOT_PRIVATE$"):
                q.load_session_profiles(path, ("broker", "auditor"))
            path.chmod(0o600)
            for text, code in (
                (session_text("DEFAULT", broker) + good, "AWS_CREDENTIAL_DEFAULTS_UNSUPPORTED"),
                (good.replace("aws_session_token", "source_profile", 1), "AWS_EXPLICIT_SESSION_FIELDS_REQUIRED"),
                (good.replace(broker["aws_session_token"], "", 1), "AWS_TEMPORARY_CREDENTIALS_REQUIRED"),
                ("not-an-ini-file fixture-secret", "AWS_CREDENTIALS_FILE_INVALID"),
            ):
                with self.subTest(code=code):
                    path.write_text(text)
                    with self.assertRaisesRegex(ContractError, "^" + code + "$"):
                        q.load_session_profiles(path, ("broker", "auditor"))

    def test_aws_static_session_ignores_ambient_profiles_and_endpoints(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "config"
            path.write_text("[profile ambient]\nrole_arn = arn:aws:iam::000000000000:role/other\n"
                            "credential_source = Ec2InstanceMetadata\nendpoint_url = https://other.invalid\n")
            with patch.dict(os.environ, {
                "AWS_PROFILE": "ambient",
                "AWS_DEFAULT_PROFILE": "ambient",
                "AWS_CONFIG_FILE": str(path),
                "AWS_SHARED_CREDENTIALS_FILE": str(path),
                "AWS_ENDPOINT_URL": "https://other.invalid",
                "AWS_SESSION_TOKEN": "other-token",
                "AWS_USE_FIPS_ENDPOINT": "true",
                "AWS_USE_DUALSTACK_ENDPOINT": "true",
                "AWS_CSM_ENABLED": "true",
                "AWS_CSM_HOST": "127.0.0.1",
                "AWS_CSM_PORT": "12345",
                "AWS_DATA_PATH": str(path.parent),
                "BOTOCORE_EXPERIMENTAL__PLUGINS": "fixture=unwanted_fixture_plugin",
            }), patch("botocore.monitoring.SocketPublisher") as monitoring, patch(
                "botocore.session.load_client_plugins",
            ) as plugins:
                session = q.fixed_sdk_session("us-east-1", FIXTURE_CREDENTIALS)
                models = session._session.get_component("data_loader").search_paths
                self.assertIn(Loader.BUILTIN_DATA_PATH, models)
                self.assertNotIn(Loader.CUSTOMER_DATA_PATH, models)
                self.assertNotIn(str(path.parent), models)
                self.assertIn("us-east-1", session.get_available_regions("s3", partition_name="aws"))
                credentials = session.get_credentials().get_frozen_credentials()
                self.assertEqual(credentials.access_key, FIXTURE_CREDENTIALS["aws_access_key_id"])
                self.assertEqual(credentials.secret_key, FIXTURE_CREDENTIALS["aws_secret_access_key"])
                self.assertEqual(credentials.token, FIXTURE_CREDENTIALS["aws_session_token"])
                for name, config in (("s3", s3_client_config()), ("sts", q.sts_config())):
                    endpoint = f"https://{name}.us-east-1.amazonaws.com"
                    with closing(session.client(name, endpoint_url=endpoint, verify=True, config=q.explicit_endpoint_config(config))) as client:
                        self.assertEqual(client.meta.endpoint_url, endpoint)
                # The same isolated session constructor is used by the MinIO
                # root/admin clients and its STS broker sessions.
                with closing(local_service_client("http://127.0.0.1:1", "fixture", "fixture-secret")) as local:
                    self.assertEqual(local.meta.endpoint_url, "http://127.0.0.1:1")
                self.assertIsNone(session._session._get_internal_component("monitor"))
                monitoring.assert_not_called()
                plugins.assert_not_called()

    def test_aws_preflight_verifies_both_named_roles_before_bucket_access(self):
        credentials = [FIXTURE_CREDENTIALS, dict(FIXTURE_CREDENTIALS, aws_access_key_id="ASIAFIXTUREAUDITOR")]
        sessions = [Mock(), Mock()]
        sts = [Mock(), Mock()]
        s3 = [Mock(), Mock()]
        args = aws_args()
        for session, identity, objects, role in zip(
            sessions, sts, s3, (args.broker_role_name, args.audit_role_name),
        ):
            session.get_available_regions.return_value = ["us-east-1"]
            session.client.side_effect = lambda name, identity=identity, objects=objects, **_: (
                identity if name == "sts" else objects
            )
            identity.get_caller_identity.return_value = {
                "Account": ACCOUNT, "Arn": f"arn:aws:sts::{ACCOUNT}:assumed-role/{role}/test-session",
            }
        s3[1].head_bucket.return_value = {"ResponseMetadata": {"HTTPHeaders": {"x-amz-bucket-region": "us-east-1"}}}
        s3[1].get_bucket_policy.return_value = {"Policy": json.dumps(q.aws_policies(BUCKET)["bucket_tls"])}
        s3[1].get_bucket_encryption.return_value = {
            "ServerSideEncryptionConfiguration": {"Rules": [
                {"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}},
            ]},
        }
        s3[1].get_object_lock_configuration.side_effect = ClientError(
            {"Error": {"Code": "ObjectLockConfigurationNotFoundError"}}, "GetObjectLockConfiguration",
        )
        with patch.object(q, "load_session_profiles", return_value=credentials) as load, patch.object(
            q, "fixed_sdk_session", side_effect=sessions,
        ) as session, patch.object(q, "pin_s3_region", side_effect=lambda client: client) as pin:
            self.assertEqual(q.aws_clients(args), tuple(s3))
            load.assert_called_once_with(args.credentials_file, ("broker", "auditor"))
            self.assertEqual([call.args for call in session.call_args_list], [("us-east-1", c) for c in credentials])
            self.assertEqual([call.args[0] for call in pin.call_args_list], s3)
        s3[1].get_object_lock_configuration.assert_called_once_with(Bucket=BUCKET, ExpectedBucketOwner=ACCOUNT)
        s3[1].get_bucket_encryption.assert_called_once_with(Bucket=BUCKET, ExpectedBucketOwner=ACCOUNT)
        for session in sessions:
            self.assertEqual([call.args[0] for call in session.client.call_args_list], ["sts", "s3"])
            self.assertTrue(all(call.kwargs["verify"] is True for call in session.client.call_args_list))
        for session in sessions:
            session.client.reset_mock()
        sts[1].get_caller_identity.return_value["Arn"] = f"arn:aws:sts::{ACCOUNT}:assumed-role/other/test-session"
        with patch.object(q, "load_session_profiles", return_value=credentials), patch.object(
            q, "fixed_sdk_session", side_effect=sessions,
        ):
            with self.assertRaisesRegex(ContractError, "^AWS_ROLE_MISMATCH$"):
                q.aws_clients(args)
        for session in sessions:
            self.assertEqual([call.args[0] for call in session.client.call_args_list], ["sts"])

    def test_aws_object_lock_fails_closed(self):
        client = Mock()
        client.get_object_lock_configuration.return_value = {"ObjectLockConfiguration": {"ObjectLockEnabled": "Enabled"}}
        with self.assertRaisesRegex(ContractError, "^AWS_OBJECT_LOCK_UNSUPPORTED$"):
            q.require_unlocked_bucket(client, BUCKET, ACCOUNT)
        client.get_object_lock_configuration.assert_called_once_with(Bucket=BUCKET, ExpectedBucketOwner=ACCOUNT)
        client.get_object_lock_configuration.side_effect = ClientError({"Error": {"Code": "AccessDenied"}}, "GetObjectLockConfiguration")
        with self.assertRaises(ClientError):
            q.require_unlocked_bucket(client, BUCKET, ACCOUNT)

    def test_aws_sse_s3_bucket_is_explicitly_verified(self):
        client = Mock()
        for algorithm in ("AES256", "aws:kms", "aws:kms:dsse"):
            client.get_bucket_encryption.return_value = {
                "ServerSideEncryptionConfiguration": {"Rules": [
                    {"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": algorithm}},
                ]},
            }
            if algorithm == "AES256":
                q.require_sse_s3_bucket(client, BUCKET, ACCOUNT)
            else:
                with self.assertRaisesRegex(ContractError, "^AWS_SSE_S3_REQUIRED$"):
                    q.require_sse_s3_bucket(client, BUCKET, ACCOUNT)
        self.assertEqual(client.get_bucket_encryption.call_count, 3)
        self.assertTrue(all(
            call.kwargs == {"Bucket": BUCKET, "ExpectedBucketOwner": ACCOUNT}
            for call in client.get_bucket_encryption.call_args_list
        ))
        client.get_bucket_encryption.return_value = {}
        with self.assertRaisesRegex(ContractError, "^AWS_SSE_S3_REQUIRED$"):
            q.require_sse_s3_bucket(client, BUCKET, ACCOUNT)

    def test_auditor_has_only_required_bucket_and_object_permissions(self):
        statements = q.aws_policies(BUCKET)["auditor"]["Statement"]
        actions = {action for statement in statements for action in statement["Action"]}
        self.assertEqual(actions, {
            "s3:ListBucket", "s3:GetBucketPolicy", "s3:GetBucketObjectLockConfiguration",
            "s3:GetEncryptionConfiguration", "s3:ListBucketVersions",
            "s3:DeleteObjectVersion", "s3:PutObject",
        })
        for statement in statements:
            if "s3:DeleteObjectVersion" in statement["Action"]:
                self.assertEqual(statement["Condition"], q.explicit_version_condition())
                self.assertEqual(
                    set(statement["Resource"]),
                    {"arn:aws:s3:::" + BUCKET + "/" + q.ROOT + root + "/*" for root in ("broker", "control")},
                )
            if "s3:PutObject" in statement["Action"]:
                self.assertEqual(statement["Resource"], ["arn:aws:s3:::" + BUCKET + "/" + q.ROOT + "control/*"])

    def test_expected_s3_error_rejects_unrelated_or_unbounded_responses(self):
        ticket = q.Ticket("PUT", "fixture", "https://fixture.invalid/?X-Amz-Security-Token=fixture", ())
        cases = (
            (400, b"<Error><Code>BadDigest</Code></Error>", None),
            (400, b"<Error><Code>RequestTimeout</Code></Error>", "QUALIFICATION_S3_ERROR_CODE"),
            (403, b"<Error><Code>BadDigest</Code></Error>", "QUALIFICATION_S3_ERROR_STATUS"),
            (400, b"not XML", "QUALIFICATION_S3_ERROR_XML"),
            (400, b"x" * (q.MAX_ERROR_BYTES + 1), "QUALIFICATION_S3_ERROR_BUDGET"),
        )
        for status, data, error in cases:
            with self.subTest(error=error):
                response = io.BytesIO(data)
                response.status = status
                with patch.object(q, "_send_once", return_value=response) as send:
                    if error is None:
                        q.expect_s3_error(ticket, b"fixture", 400, "BadDigest")
                    else:
                        with self.assertRaisesRegex(ContractError, "^" + error + "$"):
                            q.expect_s3_error(ticket, b"fixture", 400, "BadDigest")
                    send.assert_called_once_with(ticket, b"fixture")

    def test_production_broker_uses_explicit_nondefault_signing_region(self):
        endpoint = "https://s3.us-west-2.amazonaws.com"
        argv = ["broker", "--socket", "/unused", "--pg-schema", "fixture", "--bucket", BUCKET,
                "--prefix", PREFIXES.broker, "--s3-endpoint", endpoint, "--s3-region", "us-west-2"]
        with TemporaryDirectory() as directory:
            config_path = Path(directory) / "config"
            config_path.write_text(
                "[profile fixture]\nregion = us-east-1\ns3 =\n"
                "    use_accelerate_endpoint = true\n    addressing_style = virtual\n"
                "    payload_signing_enabled = false\n"
            )
            credentials_path = Path(directory) / "credentials"
            credentials_path.write_text(session_text("fixture", FIXTURE_CREDENTIALS))
            credentials_path.chmod(0o600)
            with patch.object(sys, "argv", argv), patch.dict(os.environ, {
                "AWS_PROFILE": "fixture", "AWS_DEFAULT_PROFILE": "fixture",
                "AWS_CONFIG_FILE": str(config_path), "AWS_SHARED_CREDENTIALS_FILE": str(credentials_path),
                "AWS_DEFAULT_REGION": "us-east-1", "AWS_CSM_ENABLED": "true",
                "AWS_DEFAULTS_MODE": "auto", "AWS_EXECUTION_ENV": "",
                "AWS_USE_FIPS_ENDPOINT": "true", "AWS_USE_DUALSTACK_ENDPOINT": "true",
                "AWS_ACCESS_KEY_ID": FIXTURE_CREDENTIALS["aws_access_key_id"],
                "AWS_SECRET_ACCESS_KEY": FIXTURE_CREDENTIALS["aws_secret_access_key"],
                "AWS_SESSION_TOKEN": FIXTURE_CREDENTIALS["aws_session_token"],
                "AWS_EC2_METADATA_DISABLED": "true",
            }):
                with patch.object(boto3, "Session") as create:
                    create.return_value.client.side_effect = ContractError("FIXTURE_STOP")
                    with self.assertRaisesRegex(ContractError, "^FIXTURE_STOP$"):
                        production_broker.main()
                core = create.call_args.kwargs["botocore_session"]
                self.assertIs(core.get_config_variable("csm_enabled"), False)
                self.assertIs(core.get_config_variable("ignore_configured_endpoint_urls"), True)
                call = create.return_value.client.call_args
                self.assertEqual(call.args, ("s3",))
                self.assertEqual(call.kwargs["region_name"], "us-west-2")
                self.assertEqual(call.kwargs["endpoint_url"], endpoint)
                self.assertEqual(call.kwargs["config"].defaults_mode, "standard")
                # Construct the actual production SDK core with the selected
                # credential profile, not the isolated qualification session.
                session = boto3.Session(botocore_session=core)
                with patch("botocore.utils.IMDSRegionProvider.provide") as region_probe, closing(
                    session.client(*call.args, **call.kwargs),
                ) as client:
                    region_probe.assert_not_called()
                    self.assertIs(client.meta.config.s3["use_accelerate_endpoint"], False)
                    self.assertIs(client.meta.config.s3["payload_signing_enabled"], True)
                    self.assertEqual(client.meta.config.s3["addressing_style"], "path")
                    store = S3Objects(client, BUCKET, PREFIXES.broker)
                    key = PREFIXES.broker + "object"
                    ticket = store.ticket(key, version="fixture-version")
                    url = urlsplit(ticket.url)
                    query = parse_qs(url.query)
                    self.assertIn("/us-west-2/s3/aws4_request", query["X-Amz-Credential"][0])
                    self.assertEqual(url.netloc, "s3.us-west-2.amazonaws.com")
                    self.assertEqual(url.path, "/" + BUCKET + "/" + key)
                    signed_payloads = []

                    def reply(request, **unused):
                        signed_payloads.append(request.headers["X-Amz-Content-SHA256"])
                        return AWSResponse(
                            request.url, 404, {}, RawBody(b"<Error><Code>NoSuchKey</Code></Error>"),
                        )

                    client.meta.events.register("before-send.s3.GetObject", reply)
                    self.assertIsNone(store.read(key))
                    self.assertEqual(signed_payloads, [hashlib.sha256(b"").hexdigest().encode()])

    def test_tls_floor_preserves_stricter_default_context(self):
        for floor, expected in (
            (ssl.TLSVersion.MINIMUM_SUPPORTED, ssl.TLSVersion.TLSv1_2),
            (ssl.TLSVersion.TLSv1_3, ssl.TLSVersion.TLSv1_3),
        ):
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.minimum_version = floor
            connection = Mock()
            connection.getresponse.return_value.status = 200
            with patch("vortex_remote_backend.ssl.create_default_context", return_value=context), patch(
                "vortex_remote_backend.http.client.HTTPSConnection", return_value=connection,
            ) as connect:
                with q._send_once(q.Ticket("GET", "fixture", "https://fixture.invalid/", ())) as response:
                    self.assertEqual(response.status, 200)
                self.assertIs(connect.call_args.kwargs["context"], context)
            self.assertEqual(context.minimum_version, expected)

    def test_region_errors_cannot_trigger_sdk_resend_probe_or_resign(self):
        cases = (
            ("head_bucket", 301, {"x-amz-bucket-region": "us-west-2"}, b"", {}),
            ("put_object", 307, {}, b"<Error><Code>TemporaryRedirect</Code></Error>",
             {"Key": PREFIXES.broker + "object", "Body": b"fixture"}),
            ("put_object", 400, {}, b"<Error><Code>AuthorizationHeaderMalformed</Code><Region>us-west-2</Region></Error>",
             {"Key": PREFIXES.broker + "object", "Body": b"fixture"}),
        )
        for operation, status, headers, body, kwargs in cases:
            with self.subTest(operation=operation, status=status):
                session = q.fixed_sdk_session("us-east-1", FIXTURE_CREDENTIALS)
                with closing(session.client(
                    "s3", endpoint_url="https://s3.us-east-1.amazonaws.com", verify=True,
                    config=q.explicit_endpoint_config(s3_client_config()),
                )) as client:
                    q.pin_s3_region(client)
                    store = S3Objects(client, BUCKET, PREFIXES.broker)
                    calls = []

                    def reply(request, **unused):
                        calls.append((request.method, urlsplit(request.url).netloc))
                        # Do not permit network even if the SDK wrongly tries
                        # an implicit HeadBucket or a second write.
                        if len(calls) > 1:
                            return AWSResponse(request.url, 200, {"x-amz-bucket-region": "us-west-2"}, RawBody(b""))
                        return AWSResponse(request.url, status, headers, RawBody(body))

                    client.meta.events.register("before-send.s3", reply)
                    with self.assertRaises(ClientError) as error:
                        getattr(client, operation)(Bucket=BUCKET, **kwargs)
                    self.assertEqual(error.exception.response["ResponseMetadata"]["HTTPStatusCode"], status)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(calls[0][1], "s3.us-east-1.amazonaws.com")
                    ticket = store.ticket(PREFIXES.broker + "object", version="fixture-version")
                    query = parse_qs(urlsplit(ticket.url).query)
                    self.assertIn("/us-east-1/s3/aws4_request", query["X-Amz-Credential"][0])
                    self.assertEqual(urlsplit(ticket.url).netloc, "s3.us-east-1.amazonaws.com")

    def test_region_pinning_fails_closed_if_sdk_registration_differs(self):
        session = q.fixed_sdk_session("us-east-1", FIXTURE_CREDENTIALS)
        with closing(session.client(
            "s3", endpoint_url="https://s3.us-east-1.amazonaws.com", verify=True,
            config=q.explicit_endpoint_config(s3_client_config()),
        )) as client:
            # Only a local SDK event registry is modified; no request is sent.
            events = client.meta.events
            event = "before-endpoint-resolution.s3"
            handlers = events._emitter._handlers.prefix_search(event)
            handler, = (callback for callback in handlers if getattr(callback, "__name__", "") == "redirect_from_cache")
            events.unregister(event, handler=handler)
            with self.assertRaisesRegex(ContractError, "^S3_REGION_REDIRECTOR_UNEXPECTED$"):
                q.pin_s3_region(client)

    def test_aws_broker_version_listing_denied_in_both_wire_forms(self):
        session = q.fixed_sdk_session("us-east-1", FIXTURE_CREDENTIALS)
        with closing(session.client(
            "s3", endpoint_url="https://s3.us-east-1.amazonaws.com", verify=True,
            config=q.explicit_endpoint_config(s3_client_config()),
        )) as client, Stubber(client) as stub:
            store = S3Objects(client, BUCKET, PREFIXES.broker)
            stub.add_client_error("list_object_versions", "AccessDenied", http_status_code=403, expected_params={
                "Bucket": BUCKET, "Prefix": PREFIXES.broker, "MaxKeys": 1,
            })
            with patch.object(q, "expect_s3_error") as rejected:
                self.assertEqual(q.check_broker_version_listing(
                    store, "aws", PREFIXES.broker + "object", "fixture-version",
                ), "denied")
            rejected.assert_called_once()
            ticket, body, status, code = rejected.call_args.args
            self.assertEqual((ticket.method, ticket.key, ticket.headers), ("GET", PREFIXES.broker, ()))
            self.assertEqual((body, status, code), (None, 403, "AccessDenied"))
            q.check_ticket(ticket)
            params = parse_qs(urlsplit(ticket.url).query, keep_blank_values=True)
            self.assertIn("versions", params)
            self.assertEqual(params["prefix"], [PREFIXES.broker])
            self.assertEqual(params["max-keys"], ["1"])
            stub.assert_no_pending_responses()

    def test_aws_auditor_payload_negative_controls_bind_owned_version_and_account(self):
        session = q.fixed_sdk_session("us-east-1", FIXTURE_CREDENTIALS)
        key, version = PREFIXES.broker + "object", "fixture-version"
        with closing(session.client(
            "s3", endpoint_url="https://s3.us-east-1.amazonaws.com", verify=True,
            config=q.explicit_endpoint_config(s3_client_config()),
        )) as client, Stubber(client) as stub:
            audit = q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT)
            for exact in (None, version):
                params = {"Bucket": BUCKET, "Key": key, "ExpectedBucketOwner": ACCOUNT}
                if exact is not None:
                    params["VersionId"] = exact
                stub.add_client_error("get_object", "AccessDenied", http_status_code=403, expected_params=params)
            with patch.object(q, "expect_s3_error") as rejected:
                q.check_auditor_payload_denied(audit, key, version)
            self.assertEqual(rejected.call_count, 2)
            for call, exact in zip(rejected.call_args_list, (None, version)):
                ticket, body, status, code = call.args
                q.check_ticket(ticket)
                self.assertEqual(ticket.method, "GET")
                self.assertEqual(ticket.key, key)
                self.assertEqual(dict(ticket.headers), {"x-amz-expected-bucket-owner": ACCOUNT})
                self.assertEqual((body, status, code), (None, 403, "AccessDenied"))
                params = parse_qs(urlsplit(ticket.url).query)
                self.assertEqual(params.get("versionId"), [exact] if exact else None)
                self.assertIn("x-amz-expected-bucket-owner", params["X-Amz-SignedHeaders"][0])
            stub.assert_no_pending_responses()

    def test_role_identity_and_tls_policy(self):
        arn = f"arn:aws:sts::{ACCOUNT}:assumed-role/broker/test-session"
        self.assertEqual(q.role_principal({"Account": ACCOUNT, "Arn": arn}, ACCOUNT), arn.rsplit("/", 1)[0])
        with self.assertRaisesRegex(ContractError, "^AWS_ACCOUNT_MISMATCH$"):
            q.role_principal({"Account": "000000000000", "Arn": arn}, ACCOUNT)
        with self.assertRaisesRegex(ContractError, "^AWS_ASSUMED_ROLE_REQUIRED$"):
            q.role_principal({"Account": ACCOUNT, "Arn": f"arn:aws:iam::{ACCOUNT}:user/broker"}, ACCOUNT)
        docs = q.aws_policies(BUCKET)
        q.require_tls_bucket_policy(docs["bucket_tls"], BUCKET)
        wrong = copy.deepcopy(docs["bucket_tls"])
        wrong["Statement"][0]["Condition"]["Bool"]["aws:SecureTransport"] = "true"
        with self.assertRaisesRegex(ContractError, "^AWS_TLS_BUCKET_POLICY_REQUIRED$"):
            q.require_tls_bucket_policy(wrong, BUCKET)

    def test_provider_specific_delete_policy(self):
        aws = q.broker_policy(BUCKET, PREFIXES.broker, minio=False)
        minio = q.broker_policy(BUCKET, PREFIXES.broker, minio=True)
        self.assertEqual(aws["Statement"][-1]["Action"], ["s3:DeleteObjectVersion"])
        self.assertEqual(minio["Statement"][-1]["Action"], ["s3:DeleteObjectVersion", "s3:DeleteObject"])
        for doc in (aws, minio):
            self.assertEqual(doc["Statement"][-1]["Condition"], q.explicit_version_condition())
            self.assertEqual(doc["Statement"][-1]["Resource"], ["arn:aws:s3:::" + BUCKET + "/" + PREFIXES.broker + "*"])

    def test_signed_aws_wire_profile_without_network(self):
        # Synthetic credentials only; this proves local URL/header construction,
        # not any Amazon service result.
        session = q.fixed_sdk_session("us-east-1", FIXTURE_CREDENTIALS)
        client = session.client(
            "s3", endpoint_url="https://s3.us-east-1.amazonaws.com", verify=True,
            config=q.explicit_endpoint_config(s3_client_config()),
        )
        store = S3Objects(client, BUCKET, PREFIXES.broker)
        key = PREFIXES.broker + "object"
        put = store.ticket(key, data=b"test", condition="*")
        q.check_ticket(put)
        parsed = urlsplit(put.url)
        self.assertEqual(parsed.netloc, "s3.us-east-1.amazonaws.com")
        self.assertEqual(parsed.path, "/" + BUCKET + "/" + key)
        query = parse_qs(parsed.query)
        self.assertEqual(
            set(query["X-Amz-SignedHeaders"][0].split(";")),
            {"host", "content-length", "if-none-match", "x-amz-checksum-sha256"},
        )
        deleted = store.ticket(key, version="fixture-version")
        self.assertEqual(parse_qs(urlsplit(deleted.url).query)["versionId"], ["fixture-version"])
        signed = "host%3Bcontent-length%3Bif-none-match%3Bx-amz-checksum-sha256"
        for headers, error in (
            ("host", "REQUIRED_HEADERS_NOT_SIGNED"),
            (signed + "%3Bx-unexpected", "UNSUPPORTED_SIGNED_HEADER"),
        ):
            with patch.object(client, "generate_presigned_url", return_value="https://example.invalid/?X-Amz-SignedHeaders=" + headers):
                with self.assertRaisesRegex(ContractError, "^" + error + "$"):
                    store.ticket(key, data=b"test", condition="*")
        with Stubber(client) as stub:
            stub.add_response(
                "get_bucket_versioning", {"Status": "Enabled", "MFADelete": "Enabled"},
                {"Bucket": BUCKET},
            )
            with self.assertRaisesRegex(ContractError, "^MFA_DELETE_UNSUPPORTED$"):
                store.profile()

    def test_worker_environment_does_not_inherit_cloud_credentials(self):
        injected = {
            "AWS_ACCESS_KEY_ID": "fixture-key", "AWS_SECRET_ACCESS_KEY": "fixture-secret",
            "AWS_SESSION_TOKEN": "fixture-token", "AWS_PROFILE": "fixture-profile",
            "MINIO_ROOT_PASSWORD": "fixture-password", "BOTO_CONFIG": "fixture-config",
        }
        with patch.dict(os.environ, dict(injected, HOME="/unused-ambient-home", XDG_CONFIG_HOME="/unused-ambient-config")):
            env = sql_environment("/tmp/fixture.sock", "/tmp/fixture-cache", "/tmp/private-fixture-home")
        self.assertFalse(set(injected) & env.keys())
        self.assertEqual(env["HOME"], "/tmp/private-fixture-home")
        self.assertEqual(env["XDG_CONFIG_HOME"], "/tmp/private-fixture-home/.config")
        self.assertEqual(env["XDG_DATA_HOME"], "/tmp/private-fixture-home/.local/share")
        self.assertEqual(env["XDG_CACHE_HOME"], "/tmp/private-fixture-home/.cache")
        self.assertEqual(env["AWS_SHARED_CREDENTIALS_FILE"], os.devnull)
        self.assertEqual(env["AWS_CONFIG_FILE"], os.devnull)
        self.assertEqual(env["AWS_EC2_METADATA_DISABLED"], "true")


if __name__ == "__main__":
    unittest.main()
