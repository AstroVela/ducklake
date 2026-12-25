#!/usr/bin/env python3
"""Paired SIFT-Small latency and serial trace throughput on real MinIO and the R6 cache."""

import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass
import errno
import hashlib
import json
import math
import os
import platform
from pathlib import Path
import shutil
import signal
import socket
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread
from time import monotonic, monotonic_ns, perf_counter_ns, time_ns
from unittest.mock import patch
from uuid import uuid4

from psycopg.conninfo import make_conninfo

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from test_vane_vortex_postgres_attach_sql import attach, describe, stage_base
from test_vane_vortex_postgres_cache_restart_sql import (
    CLOSE_CACHE,
    DeviceReadTrace,
    evict_cache_file_pages,
    origins,
)
from test_vane_vortex_remote_static_b_sql import (
    AuditedObjects, CompleteSQLResponseError, SQLWorkerCleanupError, literal, require_no_pins, sql_client,
)
from test_vane_vortex_s3_qualification import (
    AuditRun,
    RunPrefixes,
    check_minio_tls,
    minio_broker,
    qualification_environment,
)
from vortex_bound_catalog import BoundCatalog
from vortex_postgres_metadata import TypedMetadata
from vortex_remote_backend import Backend, ContractError, add_range_mss_argument, http_request_guard, require
from vortex_remote_services import Services
from vortex_static_b_broker import RemoteSearchServer
import vortex_cold_profile as cold_profile
import vortex_warm_profile as warm


DIMENSION = 128
TOP_K = 10
BASE_ROWS = 10_000
QUERY_ROWS = 100
B_ROWS = 9_800
F_ROWS = 192
T_ROWS = 8
CATEGORIES = 8
MINIMUM_RECALL = 0.8
HOT_QUERIES = 4
HOT_REPEATS = 5
SESSION_SECONDS = 3600
MEASUREMENT_SECONDS = 2700
PG_CONNECT_SECONDS = 5
PG_STATEMENT_MS = 10_000
MIB = 1024 * 1024
CACHE_BYTES = {"ram": 16 * MIB, "disk": 64 * MIB}
FVECS_ROW = struct.Struct(f"<I{DIMENSION}f")
F32 = struct.Struct("<f")
BASE_FILE = "siftsmall_base.fvecs"
QUERY_FILE = "siftsmall_query.fvecs"
FILE_SHA256 = {
    BASE_FILE: "1e90414a3254361aba48a0d58e461f7661fb135dabb3da985290e94de8f60fe0",
    QUERY_FILE: "095af38bda2741be721447ba97e9286fa918ece946be92a9ae133276eddc1a10",
}
BUSINESS = ("id", "embedding", "category", "payload")
ROUTES = ("B", "F", "T")
PHASES = ("cold", "nvme_restart", "same_process_repeat")


def read_fvecs(path, expected_rows):
    size = expected_rows * FVECS_ROW.size
    with path.open("rb") as source:
        data = source.read(size + 1)
    require(len(data) == size and hashlib.sha256(data).hexdigest() == FILE_SHA256[path.name], "SIFT_INPUT_IDENTITY")
    vectors = []
    for dimension, *values in FVECS_ROW.iter_unpack(data):
        require(dimension == DIMENSION and all(math.isfinite(v) for v in values), "SIFT_VECTOR_FORMAT")
        vectors.append(values)
    return vectors


def row_digest(label, row_id):
    return hashlib.sha256(label + row_id.to_bytes(4, "little")).digest()


def make_rows(vectors):
    order = sorted(range(len(vectors)), key=lambda row_id: row_digest(b"r6-cache-layout:", row_id))
    rows, routes = {}, {}
    for ordinal, row_id in enumerate(order):
        category = int.from_bytes(row_digest(b"r6-cache-category:", row_id)[:4], "little") % CATEGORIES
        rows[row_id] = {
            "id": row_id, "embedding": vectors[row_id], "category": f"c{category}",
            "payload": row_digest(b"r6-cache-payload:", row_id).hex(),
        }
        routes[row_id] = "B" if ordinal < B_ROWS else "F" if ordinal < B_ROWS + F_ROWS else "T"
    require(Counter(routes.values()) == {"B": B_ROWS, "F": F_ROWS, "T": T_ROWS}, "WORKLOAD_ROW_LAYOUT")
    return rows, routes, order


@dataclass(frozen=True)
class Query:
    number: int
    point: list
    category: str | None
    table: str = "items"

    @property
    def group(self):
        return "unfiltered" if self.category is None else "filtered"

    def statement(self):
        vector = json.dumps(self.point, separators=(",", ":"), allow_nan=False)
        category = "" if self.category is None else ", category:=" + literal(self.category)
        return (
            "SELECT to_json(r) FROM ducklake_vortex_search_diagnostics("
            f"'lake','main',{literal(self.table)},'knn',{vector}::FLOAT[],{TOP_K}{category}) r"
        )


def make_queries(points, count):
    require(len(points) == QUERY_ROWS and 1 <= count <= QUERY_ROWS, "WORKLOAD_QUERY_COUNT")
    # Original independent query IDs, never selected based on observed hits or speed.
    return [
        Query(i, points[i], None if i % 2 == 0 else f"c{(i // 2) % CATEGORIES}")
        for i in range(count)
    ]


def score(vector, point):
    return F32.unpack(F32.pack(math.fsum((a - b) ** 2 for a, b in zip(vector, point))))[0]


@dataclass(frozen=True)
class Oracle:
    cutoff: float
    nearer: frozenset
    tied: frozenset
    eligible: dict
    exact_tail: tuple


def oracle_for(query, rows, routes):
    ranked = []
    eligible = dict.fromkeys(ROUTES, 0)
    for row_id, row in rows.items():
        if query.category is None or row["category"] == query.category:
            distance = score(row["embedding"], query.point)
            ranked.append((distance, row_id))
            eligible[routes[row_id]] += 1
    require(len(ranked) >= TOP_K, "WORKLOAD_HAS_TOO_FEW_ELIGIBLE_ROWS")
    ranked.sort()
    cutoff = ranked[TOP_K - 1][0]
    return Oracle(
        cutoff,
        frozenset(row_id for distance, row_id in ranked if distance < cutoff),
        frozenset(row_id for distance, row_id in ranked if distance == cutoff),
        eligible,
        tuple((distance, row_id) for distance, row_id in ranked if routes[row_id] in ("F", "T")),
    )


def validate_result(result, query, oracle, rows, routes, identity):
    diag = json.loads(result["diagnostics"])
    require(all(diag[key] == value for key, value in identity.items()), "WORKLOAD_READVIEW_CHANGED")
    hits = result["hits"]
    require(len(hits) == TOP_K, "WORKLOAD_TOP_K_COUNT")
    seen, ranked_routes, distances = set(), dict.fromkeys(ROUTES, 0), []
    for hit in hits:
        row_id = hit["id"]
        require(type(row_id) is int and row_id in rows and row_id not in seen, "WORKLOAD_INVALID_HIT")
        row = rows[row_id]
        require(all(hit[key] == row[key] for key in BUSINESS), "WORKLOAD_WRONG_VISIBLE_DATA")
        require(query.category is None or row["category"] == query.category, "WORKLOAD_FILTER_MISMATCH")
        distance = hit["distance"]
        expected_distance = score(row["embedding"], query.point)
        # JSON may spell a Float32 with a shorter decimal representation;
        # compare the actual returned Float32 bits to the independent score.
        require(
            type(distance) in (int, float) and math.isfinite(distance) and distance >= 0
            and F32.unpack(F32.pack(distance))[0] == expected_distance,
            "WORKLOAD_DISTANCE_MISMATCH",
        )
        distances.append(expected_distance)
        seen.add(row_id)
        ranked_routes[routes[row_id]] += 1
    require(distances == sorted(distances), "WORKLOAD_RANK_ORDER")
    # B is approximate, but eligible F/T rows are scanned exactly. A tail
    # row strictly closer than the actual returned Kth score cannot be
    # absent even when the overall ANN recall threshold would permit it.
    require(
        all(row_id in seen for distance, row_id in oracle.exact_tail if distance < distances[-1]),
        "WORKLOAD_EXACT_TAIL_MISSING",
    )
    expected_routes = {
        "b_eligible_rows": oracle.eligible["B"],
        "f_files": 1,
        "f_visible_rows": F_ROWS,
        "f_eligible_rows": oracle.eligible["F"],
        "t_visible_rows": T_ROWS,
        "t_eligible_rows": oracle.eligible["T"],
        **{f"{route.lower()}_ranked_rows": ranked_routes[route] for route in ROUTES},
    }
    require(all(diag["routes"][key] == value for key, value in expected_routes.items()), "WORKLOAD_ROUTE_MISMATCH")
    recall = (len(seen & oracle.nearer) + min(len(seen & oracle.tied), TOP_K - len(oracle.nearer))) / TOP_K
    return {
        "recall_at_10": recall,
        "cutoff_distance": oracle.cutoff,
        "cutoff_ties": len(oracle.tied),
        "routes": diag["routes"],
        "hit_ids": [hit["id"] for hit in hits],
    }


def nearest_rank(values, percent):
    require(bool(values) and 1 <= percent <= 100, "WORKLOAD_QUANTILE")
    return sorted(values)[(len(values) * percent + 99) // 100 - 1]


def summarize(samples):
    require(bool(samples), "WORKLOAD_EMPTY_SAMPLES")
    ns = [sample["latency_ns"] for sample in samples]
    require(all(value > 0 for value in ns), "WORKLOAD_BAD_LATENCY")
    return {
        "queries": len(samples),
        **{f"p{percent}_ms": round(nearest_rank(ns, percent) / 1e6, 3) for percent in (50, 95, 99)},
        "mean_ms": round(sum(ns) / len(ns) / 1e6, 3),
        "serial_service_qps": round(len(ns) * 1e9 / sum(ns), 4),
        "s3_range_get_attempts": sum(sample["s3_range_get_attempts"] for sample in samples),
        "s3_range_gets": sum(sample["s3_range_gets"] for sample in samples),
        "s3_bytes": sum(sample["s3_bytes"] for sample in samples),
    }


def nvme_device(path):
    dev = path.stat().st_dev
    number = f"{os.major(dev)}:{os.minor(dev)}"
    resolved = (Path("/sys/dev/block") / number).resolve(strict=True)
    require("nvme" in resolved.parts and resolved.name.startswith("nvme"), "WORKLOAD_CACHE_NOT_DIRECT_NVME")
    filesystem = subprocess.check_output(
        ["findmnt", "-T", str(path), "-no", "FSTYPE"], text=True, timeout=5,
    ).strip()
    require(bool(filesystem), "WORKLOAD_CACHE_FILESYSTEM")
    return {"major_minor": number, "block_device": resolved.name, "filesystem": filesystem}


def file_fingerprint(path):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as source:
        while chunk := source.read(MIB):
            digest.update(chunk)
            size += len(chunk)
    return {"sha256": digest.hexdigest(), "bytes": size}


def native_fingerprints(args):
    return {
        name: file_fingerprint(getattr(args, name))
        for name in ("driver", "pack", "postgres_extension")
    }


def failure_details(stage, error):
    # Contract codes and fixed transport messages are safe to retain. Do not
    # copy arbitrary driver/SDK exception text (which may contain a ticket).
    details = {"stage": stage, "type": type(error).__name__}
    if isinstance(error, ContractError):
        code = str(error)
        if len(code) <= 128 and code and all(ch in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for ch in code):
            details["check"] = code
    if isinstance(error, CompleteSQLResponseError):
        details["check"] = error.code
        details["response_status"] = error.status
    elif isinstance(error, SQLWorkerCleanupError):
        details["check"] = error.code
        if error.exit_code is not None:
            details["exit_code"] = error.exit_code
        if error.kill_requested is not None:
            details["kill_requested"] = error.kill_requested
    elif isinstance(error, AssertionError) and error.args:
        codes = {
            "SQL did not answer": "SQL_RESPONSE_DEADLINE",
            "SQL did not accept the statement": "SQL_REQUEST_DEADLINE",
            "SQL worker closed stdout before a complete response": "SQL_INCOMPLETE_RESPONSE",
            "SQL left a reader session or pin behind": "SQL_PINS_REMAIN",
        }
        if isinstance(error.args[0], str) and error.args[0] in codes:
            details["check"] = codes[error.args[0]]
    if isinstance(error, OSError) and error.errno is not None:
        details["errno"] = error.errno
    if isinstance(error, json.JSONDecodeError):
        details["json_error_position"] = error.pos
    cleanup = getattr(error, "sql_worker_cleanup", None)
    if cleanup is not None:
        details["worker_cleanup"] = failure_details("sql_worker_cleanup", cleanup)
    kill_failure = getattr(error, "sql_worker_kill_failure", None)
    if kill_failure is not None:
        details["worker_kill_failure"] = failure_details("sql_worker_kill", kill_failure)
    home_cleanup = getattr(error, "sql_home_cleanup", None)
    if home_cleanup is not None:
        details["home_cleanup"] = failure_details("sql_home_cleanup", home_cleanup)
    if getattr(error, "sql_home_cleanup_only", False):
        details["check"] = "SQL_HOME_CLEANUP"
    startup_cleanup = getattr(error, "service_startup_cleanup", None)
    if startup_cleanup is not None:
        details["service_startup_cleanup"] = failure_details("service_startup_cleanup", startup_cleanup)
    return details


@contextmanager
def recording(record):
    """Publish completed stages to a record that remains reachable on failure."""
    record.update(state="running", stage="prepare")
    try:
        yield
    except BaseException as error:
        record["state"] = "failed"
        record["failure"] = failure_details(record["stage"], error)
        raise
    else:
        record["state"] = "complete"
    finally:
        record.pop("stage", None)


@dataclass(frozen=True)
class TraceBoundary:
    wall_ns: int
    monotonic_ns: int
    uncertainty_ns: int


def trace_boundary():
    before = monotonic_ns()
    wall = time_ns()
    after = monotonic_ns()
    return TraceBoundary(wall, (before + after) // 2, after - before)


@dataclass
class DeviceInterval:
    mark: dict
    end: dict
    sample: dict
    begin: TraceBoundary
    finish: TraceBoundary


class DeviceTimeline:
    """Contiguous offsets plus common wall-time validation across all TIDs."""

    def __init__(self, trace):
        self.trace = trace
        self.cursor = trace.mark()
        self.clock = trace_boundary()

    def reserve(self, sample, end=None, boundary=None):
        # At submission only snapshot offsets, never parse payloads. Wall
        # timestamps later reject events in a non-atomic cross-TID edge.
        begin, start = self.clock, self.cursor
        if boundary is None:
            boundary = trace_boundary()
        if end is None:
            end = self.trace.mark()
        self.cursor, self.clock = end, boundary
        return DeviceInterval(start, end, sample, begin, boundary)

    def decode(self, interval):
        mark, end, sample = interval.mark, interval.end, interval.sample
        begin, finish = interval.begin, interval.finish
        sample["device_trace_start_offsets"] = {path.name: offset for path, offset in mark.items()}
        sample["device_trace_end_offsets"] = {path.name: offset for path, offset in end.items()}
        sample["device_trace_wall_start_ns"] = begin.wall_ns
        sample["device_trace_wall_end_ns"] = finish.wall_ns
        sample["device_trace_monotonic_start_ns"] = begin.monotonic_ns
        sample["device_trace_monotonic_end_ns"] = finish.monotonic_ns
        elapsed = finish.monotonic_ns - begin.monotonic_ns
        wall_elapsed = finish.wall_ns - begin.wall_ns
        drift = abs(wall_elapsed - elapsed)
        uncertainty = begin.uncertainty_ns + finish.uncertainty_ns
        require(elapsed >= 0 and wall_elapsed >= 0 and drift <= max(100_000, elapsed // 500 + uncertainty),
                "WORKLOAD_TRACE_CLOCK_CHANGED")
        # Both syscall timestamps and Python boundaries use CLOCK_REALTIME.
        # Conservatively reject near-edge events (clock sampling uncertainty,
        # measured wall/monotonic drift, and a fixed 5us boundary margin).
        margin = 5_000 + uncertainty + drift
        sample["device_trace_boundary_margin_ns"] = margin
        sample.update(self.trace.between(mark, end, time_window=(begin.wall_ns, finish.wall_ns, margin)))

    def collect(self, sample, end=None):
        self.decode(self.reserve(sample, end))


def decode_device_intervals(timeline, intervals, record, *, primary_failed):
    failure = None
    for interval, label in intervals:
        try:
            timeline.decode(interval)
        except BaseException as error:
            interval.sample["device_observation_failure"] = failure_details(label, error)
            if failure is None:
                failure = (label, error)
    if failure is not None and not primary_failed:
        label, error = failure
        if record is not None:
            record["stage"] = label
        raise error


@contextmanager
def device_observation(timeline, sample, record=None, stage="device_observation", *, gap=None):
    if timeline is None:
        yield (lambda *_: None, lambda *_: None)
        return
    frozen_end = frozen_clock = None
    intervals = []
    gap_interval = None

    def begin(boundary=None):
        # Actual Python submission boundary, after the per-TID stat sweep.
        clock = trace_boundary() if boundary is None else boundary
        if gap_interval is not None:
            gap_interval.finish = clock
        timeline.clock = clock
        return clock

    def freeze(boundary=None):
        nonlocal frozen_end, frozen_clock
        if record is not None:
            record["stage"] = stage
        frozen_clock = trace_boundary() if boundary is None else boundary
        frozen_end = timeline.trace.mark()

    if gap is not None:
        previous = record["stage"]
        record["stage"] = stage + "_pre_gap"
        gap_interval = timeline.reserve(gap)
        intervals.append((gap_interval, stage + "_pre_gap"))
        record["stage"] = previous

    def finish(*, primary_failed):
        try:
            intervals.append((timeline.reserve(sample, frozen_end, frozen_clock), stage))
        except BaseException as error:
            sample["device_observation_failure"] = failure_details(stage, error)
            decode_device_intervals(timeline, intervals, record, primary_failed=True)
            if not primary_failed:
                raise
            return
        decode_device_intervals(timeline, intervals, record, primary_failed=primary_failed)

    try:
        yield begin, freeze
    except BaseException:
        finish(primary_failed=True)
        raise
    else:
        if record is not None:
            record["stage"] = stage
        finish(primary_failed=False)


@contextmanager
def device_gap_before_close(timeline, sample, record, stage):
    record["stage"] = stage
    interval = timeline.reserve(sample)

    def begin_close():
        clock = trace_boundary()
        interval.finish = timeline.clock = clock

    try:
        yield begin_close
    except BaseException:
        decode_device_intervals(timeline, [(interval, stage)], record, primary_failed=True)
        raise
    else:
        decode_device_intervals(timeline, [(interval, stage)], record, primary_failed=False)


def compare_result(actual, expected, sample, code):
    if actual != expected:
        # Both are query results from the disposable, fixed data set.
        sample["observed_result"] = actual
        sample["expected_result"] = expected
        require(False, code)


def bounded_metadata_dsn(dsn):
    return make_conninfo(
        dsn, connect_timeout=PG_CONNECT_SECONDS,
        options=f"-c statement_timeout={PG_STATEMENT_MS}",
    )


class OriginDeadline:
    """One session-owned interrupter for raw and SDK local S3 sockets."""

    SDK_SOCKET_LIMIT = 64

    def __init__(self, deadline):
        self.deadline = deadline
        self.lock = Lock()
        self.sockets = set()
        self.sdk_sockets = set()
        self.sdk_peak = 0
        self.expired = False

    def remaining(self):
        with self.lock:
            remaining = self.deadline - monotonic()
            require(not self.expired and remaining > 0, "WORKLOAD_TIME_BUDGET")
            return remaining

    def register(self, sock, *, sdk=False):
        # Raw duplicate survives TLS wrapping and HTTP Connection: close,
        # including an SDK StreamingBody whose pool connection was detached.
        interrupter = socket.fromfd(sock.fileno(), sock.family, sock.type, sock.proto)
        try:
            with self.lock:
                require(not self.expired and monotonic() < self.deadline, "WORKLOAD_TIME_BUDGET")
                if sdk:
                    require(len(self.sdk_sockets) < self.SDK_SOCKET_LIMIT, "WORKLOAD_SDK_SOCKET_BUDGET")
                    self.sdk_sockets.add(interrupter)
                    self.sdk_peak = max(self.sdk_peak, len(self.sdk_sockets))
                self.sockets.add(interrupter)
            return interrupter
        except BaseException:
            interrupter.close()
            raise

    def release(self, interrupter):
        with self.lock:
            self.sockets.discard(interrupter)
            self.sdk_sockets.discard(interrupter)
        interrupter.close()

    def open_socket(self, address, timeout, source_address, options=(), *, sdk=False):
        # This provider is deliberately local: no DNS or alternate endpoint.
        # Install a cancellable raw socket before TCP connect/TLS handshake.
        require(address[0] == "127.0.0.1", "WORKLOAD_ORIGIN_NOT_LOOPBACK")
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        interrupter = None
        try:
            interrupter = self.register(sock, sdk=sdk)
            for option in options or ():
                sock.setsockopt(*option)
            if source_address is not None:
                require(source_address[0] in ("", "127.0.0.1"), "WORKLOAD_ORIGIN_SOURCE_NOT_LOOPBACK")
                sock.bind(source_address)
            remaining = self.remaining()
            sock.settimeout(remaining if timeout is None else min(timeout, remaining))
            sock.connect(address)
            remaining = self.remaining()
            sock.settimeout(remaining if timeout is None else min(timeout, remaining))
            return sock, interrupter
        except BaseException:
            sock.close()
            if interrupter is not None:
                self.release(interrupter)
            raise

    def raw_socket(self, address, timeout, source_address, lifetime, options):
        sock, interrupter = self.open_socket(address, timeout, source_address, options)
        lifetime.callback(self.release, interrupter)
        return sock

    def sdk_socket(self, address, timeout, source_address, options):
        # Retain the bounded duplicate until the *owned* SDK client closes;
        # an HTTP pool's Connection: close can precede StreamingBody.read().
        sock, _ = self.open_socket(address, timeout, source_address, options, sdk=True)
        return sock

    def release_sdk_sockets(self):
        with self.lock:
            owned = tuple(self.sdk_sockets)
        for interrupter in owned:
            self.release(interrupter)

    def expire(self):
        with self.lock:
            self.expired = True
            failure = None
            for interrupter in self.sockets:
                try:
                    interrupter.shutdown(socket.SHUT_RDWR)
                except OSError as error:
                    # A disconnected/closed peer is already awake. Other
                    # errors are evidence of a failed cancellation, not a
                    # successful interruption; still try every active socket.
                    if error.errno not in (errno.ENOTCONN, errno.EBADF) and failure is None:
                        failure = error
            if failure is not None:
                raise failure
            return len(self.sockets)


@contextmanager
def guarded_sdk_client(client, guard, report):
    """Install a private connection pool on the locked benchmark SDK client."""
    from botocore.awsrequest import (
        AWSHTTPConnection, AWSHTTPConnectionPool, AWSHTTPSConnection, AWSHTTPSConnectionPool,
    )
    from botocore.httpsession import URLLib3Session

    session = client._endpoint.http_session
    require(type(session) is URLLib3Session, "WORKLOAD_SDK_TRANSPORT_UNEXPECTED")
    require(session._proxy_config.proxy_url_for(client.meta.endpoint_url) is None, "WORKLOAD_SDK_PROXY_UNSUPPORTED")
    expected = {"http": AWSHTTPConnectionPool, "https": AWSHTTPSConnectionPool}
    require(session._pool_classes_by_scheme == expected, "WORKLOAD_SDK_POOL_UNEXPECTED")
    # Discard any prior connections before installing the owned pool. Do not
    # mutate a shared botocore/urllib3 class or the independent audit client.
    session.close()

    def guarded_connection(base):
        class Guarded(base):
            def _new_conn(self):
                return guard.sdk_socket(
                    (self._dns_host, self.port), self.timeout, self.source_address, self.socket_options,
                )

            def request(self, *args, **kwargs):
                guard.remaining()  # Includes pooled socket reuse.
                return super().request(*args, **kwargs)

        return Guarded

    pools = {
        "http": type("WorkloadHTTPPool", (AWSHTTPConnectionPool,), {"ConnectionCls": guarded_connection(AWSHTTPConnection)}),
        "https": type("WorkloadHTTPSPool", (AWSHTTPSConnectionPool,), {"ConnectionCls": guarded_connection(AWSHTTPSConnection)}),
    }
    session._pool_classes_by_scheme = pools
    session._manager.pool_classes_by_scheme = pools

    def cleanup():
        try:
            session.close()
        finally:
            session._pool_classes_by_scheme = expected
            session._manager.pool_classes_by_scheme = expected
            guard.release_sdk_sockets()
            report["sdk_guard"] = {
                "retained_socket_limit": guard.SDK_SOCKET_LIMIT,
                "retained_socket_peak": guard.sdk_peak,
                "retained_after_close": len(guard.sdk_sockets),
            }

    try:
        yield
    except BaseException:
        try:
            cleanup()
        except BaseException as error:
            report["sdk_cleanup_failure"] = failure_details("sdk_cleanup", error)
        raise
    else:
        cleanup()


@contextmanager
def measurement_watchdog(pg, deadline, report, origin_guard=None):
    # The direct psycopg calls (including pin checks and broker handlers)
    # are not subprocess SQL calls. Per-connection/statement limits bound
    # ordinary waits; a single deadline watchdog interrupts the scoped raw
    # S3 sockets and stops the *owned* PostgreSQL. MinIO and the independent
    # audit client stay alive so exact-version cleanup can still run.
    stop = Event()
    state = {"fired": False}
    report["measurement_watchdog"] = state

    def watch():
        if stop.wait(max(0, deadline - monotonic())):
            return
        state["fired"] = True
        if origin_guard is not None:
            try:
                state["origin_sockets_interrupted"] = origin_guard.expire()
            except BaseException as error:
                state["origin_interrupt_failure"] = failure_details("origin_watchdog", error)
        try:
            if pg.poll() is None:
                pg.send_signal(signal.SIGQUIT)  # PostgreSQL immediate shutdown.
                try:
                    pg.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pg.kill()
                    pg.wait(timeout=5)
        except BaseException as error:
            state["stop_failure"] = failure_details("postgres_watchdog", error)

    thread = Thread(target=watch, name="r6-workload-deadline")
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
    require(not state["fired"] and monotonic() <= deadline, "WORKLOAD_TIME_BUDGET")


@contextmanager
def preserved_exit(context, report, cleanup_stage, cleanup_failure_key):
    """Owned fixture cleanup never replaces an already observed failure."""
    value = context.__enter__()
    try:
        yield value
    except BaseException as primary:
        report.setdefault("primary_failure", failure_details(report.get("stage", "measurement"), primary))
        try:
            context.__exit__(type(primary), primary, primary.__traceback__)
        except BaseException as cleanup:
            report[cleanup_failure_key] = failure_details(cleanup_stage, cleanup)
        raise
    else:
        previous = report.get("stage")
        report["stage"] = cleanup_stage
        try:
            context.__exit__(None, None, None)
        except BaseException as cleanup:
            report[cleanup_failure_key] = failure_details(cleanup_stage, cleanup)
            raise
        else:
            report["stage"] = previous


def require_orderly_service_exits(observations):
    require(len(observations) == 2 and {item["role"] for item in observations} == {"postgres", "minio"},
            "WORKLOAD_SERVICE_EXIT_INVENTORY")
    require(all(
        item.get("before_stop") is None and item["terminate_requested"] and not item["kill_requested"]
        and item.get("exit_code") in (0, -signal.SIGTERM) and "stop_error_type" not in item
        for item in observations
    ), "WORKLOAD_SERVICE_EXIT")


@contextmanager
def observed_services(context, report):
    try:
        with preserved_exit(context, report, "service_cleanup", "service_cleanup_failure") as services:
            yield services
    finally:
        roles = {}
        for role, name in (("postgres", "pg"), ("minio", "s3")):
            process = getattr(context, name, None)
            if process is not None:
                roles[process.pid] = role
        observations = [
            {**item, "role": roles.get(item["pid"], "unknown")}
            for item in context.process_exit_observations
        ]
        report["service_exit_observations"] = observations
    report["stage"] = "service_exit"
    require_orderly_service_exits(observations)


@contextmanager
def recorded_audit(audit, report):
    """Preserve the primary failure before independent exact cleanup."""
    try:
        with preserved_exit(audit, report, "object_cleanup", "audit_cleanup_failure"):
            yield
    finally:
        if audit.cleaned is not None:
            report["cleanup"] = {"exact_versions_deleted": audit.cleaned, "remaining_versions": 0}
        else:
            report["cleanup"] = {"status": "not_verified"}


def write_rows(path, rows, order, routes, route):
    with path.open("w") as output:
        for ordinal, row_id in enumerate(order):
            if routes[row_id] == route:
                output.write(json.dumps({"ordinal": ordinal, **rows[row_id]}, separators=(",", ":")) + "\n")


def insert_rows(sql, table, path):
    sql(
        f"INSERT INTO lake.{table} SELECT id,embedding,category,payload FROM read_json({literal(path)},"
        "columns={ordinal:'BIGINT',id:'BIGINT',embedding:'FLOAT[]',category:'VARCHAR',payload:'VARCHAR'}) "
        "ORDER BY ordinal"
    )


def build_table(writer, table, root, pack, server, rows, routes, order, deadline):
    require(table.isascii() and table.isidentifier(), "WORKLOAD_TABLE_NAME")
    root.mkdir(mode=0o700, exist_ok=True)
    files = {route: root / f"rows-{route.lower()}.jsonl" for route in ROUTES}
    for route, path in files.items():
        write_rows(path, rows, order, routes, route)
    writer(f"CREATE TABLE lake.{table}(id BIGINT,embedding FLOAT[],category VARCHAR,payload VARCHAR)")
    writer(f"CALL ducklake_set_option('lake','experimental_data_file_format','vortex',table_name=>{literal(table)})")
    insert_rows(writer, table, files["B"])
    capture = describe(writer, table=table)
    require(capture["file"]["rows"] == B_ROWS, "WORKLOAD_WRONG_BASE_ROWS")
    request, _, bundle = stage_base(
        server.attached, capture, pack, root / "build", 0,
        dimension=DIMENSION, absolute_deadline=deadline,
    )
    revision = server.attached.publish(*request, 1)["revision"]
    require(revision == 1, "WORKLOAD_WRONG_REVISION")
    bundle_bytes = len(bundle)
    del bundle
    insert_rows(writer, table, files["F"])
    writer(f"CALL ducklake_set_option('lake','data_inlining_row_limit',16,table_name=>{literal(table)})")
    insert_rows(writer, table, files["T"])
    visible = json.loads(writer(
        f"SELECT to_json(list(t)) FROM (SELECT id,embedding,category,payload FROM lake.{table} ORDER BY id)t"
    ))
    require(len(visible) == BASE_ROWS and {row["id"]: row for row in visible} == rows, "WORKLOAD_SNAPSHOT_DATA")
    return {
        "rows": dict(Counter(routes.values())),
        "base_source_bytes": Path(capture["file"]["uri"]).stat().st_size,
        "index_bundle_bytes": bundle_bytes,
        "identity": {
            "index_revision": revision,
            "ducklake_table_id": capture["table"]["table_id"],
            "ducklake_data_file_id": capture["file"]["id"],
        },
    }


def build_snapshot(args, metadata_dsn, server, tables, routes, order, deadline):
    root = args.output_dir
    data_path = root / "native-data"
    snapshots, object_tables = {}, {}
    with sql_client(
        args.driver, server.path, root / "writer-cache", args.postgres_extension,
        absolute_deadline=deadline,
    ) as writer:
        attach(writer, metadata_dsn, "lake", data_path, "native_meta")
        for table, rows in tables.items():
            snapshots[table] = build_table(
                writer, table, root / table, args.pack, server, rows, routes, order, deadline,
            )
            sealed = origins(server.bound.backend)
            added = sealed.keys() - object_tables.keys()
            require(
                object_tables.keys() <= sealed.keys()
                and Counter(sealed[obj] for obj in added) == {"source": 1, "manifest": 1, "index": 1},
                "WORKLOAD_TABLE_OBJECTS",
            )
            object_tables.update(dict.fromkeys(added, table))
        snapshot = int(writer("SELECT id FROM ducklake_current_snapshot('lake')"))
        for info in snapshots.values():
            info["identity"]["snapshot_id"] = snapshot
    require_no_pins(server.bound.backend)
    return data_path, snapshots, object_tables


class WorkloadObjects(AuditedObjects):
    cold_timings = None

    @contextmanager
    def capture_cold_ranges(self):
        with self.origin_lock:
            require(self.cold_timings is None, "COLD_PROFILE_ACTIVE")
            self.cold_timings = timings = {}
        try:
            yield timings
        finally:
            with self.origin_lock:
                self.cold_timings = None

    def __init__(self, *args, origin_guard, range_mss_bytes=None):
        super().__init__(*args, range_mss_bytes=range_mss_bytes)
        self.origin_guard = origin_guard
        self.origin_events = []
        self.origin_lock = Lock()

    def record_origin(self, kind, token, entry):
        # Only append under the same short lock as query clock/cursor
        # sampling. Never hold it across network or trace I/O.
        with self.origin_lock:
            self.origin_events.append((kind, token, entry))
            if kind == "attempt" and self.cold_timings is not None:
                self.cold_timings[token] = timing = {}
                return timing

    def read_range_once(self, key, version, etag, size, offset, length, *, connection=None):
        # A single append-only event stream gives one cursor for attempts
        # and validated 206 successes, including a response that finishes
        # after the native SQL worker has already been cancelled.
        entry = (key, version, offset, length)
        token = object()
        timing = self.record_origin("attempt", token, entry)
        # Handler threads do not inherit the main thread's ContextVar; bind
        # the same session guard around the actual shared range adapter.
        probe = cold_profile.observe(connection, timing) if timing is not None else nullcontext()
        with http_request_guard(self.origin_guard), probe:
            data = super().read_range_once(key, version, etag, size, offset, length, connection=connection)
        self.record_origin("success", token, entry)
        return data


def profile_phases(args):
    return tuple(phase for phase, enabled in (
        ("nvme_restart", args.profile_restart), ("same_process_repeat", args.profile_warm),
    ) if enabled)


class Workload:
    failed_cold = None
    summary_key = "paired_summary"
    requires_strace = True

    @staticmethod
    def configure(report, args):
        report["hot_repeats"] = HOT_REPEATS

    @staticmethod
    def gates(report):
        summary = report["paired_summary"]["all"]
        return {
            "recall": summary["quality"]["below_0_8"] == 0,
            "physical_tier": (
                summary["physical_tier_proof"]["failed"] == 0
                and report["throughput"]["tier_gate"]["passed"]
                and report["throughput_tier_proof"]["tier_gate"]["passed"]
                and report["origin_accounting"]["passed"]
            ),
        }

    def execute(self, queries, report):
        report["stage"] = "paired_queries"
        report["pairs"] = []
        references = {}
        for query in queries:
            pair = {"query_id": query.number, "group": query.group, "category": query.category}
            report["pairs"].append(pair)
            result = self.pair(query, pair)
            if query.number < HOT_QUERIES:
                references[query.number] = result
            if len(report["pairs"]) % 10 == 0 or len(report["pairs"]) == len(queries):
                print(f"Paired queries: {len(report['pairs'])}/{len(queries)}", flush=True)
        report["paired_summary"] = summarize_pairs(report["pairs"])
        if self.args.profile_cold_ranges:
            report["cold_range_profile"]["first_get_summary"] = summarize_first_get(report["pairs"])
        for phase in profile_phases(self.args):
            report[warm.PROFILE_KEYS[phase]]["summary"] = warm.summarize_profiles(report["pairs"], phase)
        hot = queries[:HOT_QUERIES]
        report["stage"] = "throughput"
        report["throughput"] = {}
        self.trace_workload(hot, references, report["throughput"])
        report["stage"] = "throughput_tier_proof"
        report["throughput_tier_proof"] = {}
        self.trace_workload(hot, references, report["throughput_tier_proof"], traced=True)

    @staticmethod
    def table_rows(rows):
        return {"items": rows}

    def __init__(self, args, metadata_dsn, server, store, data_path, snapshots, tables, routes, deadline):
        self.args, self.metadata_dsn, self.server, self.store = args, metadata_dsn, server, store
        self.data_path, self.snapshots, self.tables, self.routes = data_path, snapshots, tables, routes
        self.identity, self.rows = snapshots["items"]["identity"], tables["items"]
        self.deadline = deadline
        self.object_roles = origins(server.bound.backend)

    def client(self, cache, trace=None):
        return sql_client(
            self.args.driver, self.server.path, cache, self.args.postgres_extension,
            command_prefix=() if trace is None else trace.command(),
            query_timeout=90, absolute_deadline=self.deadline,
        )

    def attach(self, sql):
        attach(sql, self.metadata_dsn, "lake", self.data_path, "native_meta", self.identity["snapshot_id"])

    def range_mark(self):
        with self.store.origin_lock:
            return len(self.store.origin_events)

    def query_boundary(self, timeline):
        # One linearized clock + origin cursor sample. A late GET cannot
        # append success between the SQL stop clock and the event cursor.
        with self.store.origin_lock:
            clock = trace_boundary() if timeline is not None else None
            stamp = clock.monotonic_ns if clock is not None else perf_counter_ns()
            return stamp, clock, len(self.store.origin_events)

    def populate_origin_counts(self, attempts, ranges, sample):
        sample["s3_range_get_attempts"] = attempts
        sample["s3_range_gets"] = len(ranges)
        sample["s3_bytes"] = sum(length for _, _, _, length in ranges)
        counts = {role: {"requests": 0, "bytes": 0} for role in ("source", "index")}
        sample["by_role"] = counts
        for key, version, _, length in ranges:
            require((key, version) in self.object_roles, "WORKLOAD_UNKNOWN_ORIGIN")
            role = self.object_roles[key, version]
            counts[role]["requests"] += 1
            counts[role]["bytes"] += length

    def observe_ranges(self, mark, sample, end=None):
        with self.store.origin_lock:
            if end is None:
                end = len(self.store.origin_events)
            events = self.store.origin_events[mark:end]
        sample.update(origin_event_start=mark, origin_event_end=end)
        self.populate_origin_counts(
            sum(kind == "attempt" for kind, _, _ in events),
            [entry for kind, _, entry in events if kind == "success"], sample,
        )

    @contextmanager
    def range_observation(self, mark, sample):
        try:
            yield
        except BaseException:
            try:
                self.observe_ranges(mark, sample)
            except BaseException as error:
                sample["range_observation_failure"] = failure_details("origin_observation", error)
            raise
        else:
            self.observe_ranges(mark, sample)

    @contextmanager
    def prepared_client(self, cache, observation, timeline=None):
        # ATTACH/startup stay outside SQL latency, but cannot hide origin
        # or device prewarming. Also reconcile the entire worker lifetime
        # against measured query ranges (including off-clock close/gaps).
        mark = self.range_mark()
        total = observation["worker_total"] = {}
        shutdown_device = observation.setdefault("shutdown_device", {}) if timeline else {}
        with self.range_observation(mark, total), device_observation(timeline, shutdown_device, stage="shutdown_device"):
            with ExitStack() as stack:
                startup = observation["startup"] = {}
                with self.range_observation(mark, startup), device_observation(timeline, startup, stage="startup_device"):
                    sql = stack.enter_context(self.client(cache, timeline.trace if timeline else None))
                    self.attach(sql)
                yield sql

    def measure(
        self, sql, query, sample, *, timeline=None, record=None, device_stage=None, gap=None,
        profile=None, cold_trace=None,
    ):
        statement = query.statement()
        if profile is not None or cold_trace is not None:
            statement = "PROFILE VORTEX " + statement
        remaining = self.deadline - monotonic()
        require(remaining > 0, "WORKLOAD_TIME_BUDGET")
        mark = end = None
        latency = None
        response_returned = False
        query_stage = record["stage"] if record is not None else None
        try:
            with device_observation(timeline, sample, record, device_stage, gap=gap) as (begin, freeze):
                start, begin_clock, mark = self.query_boundary(timeline)
                begin(begin_clock)
                try:
                    response = sql(statement, timeout=min(90, remaining))
                except BaseException as error:
                    stop, error_clock, end = self.query_boundary(timeline)
                    elapsed = stop - start
                    # The failed response/transport boundary is just as
                    # important as the successful one. Freeze before any
                    # error-report bookkeeping, without masking the error.
                    try:
                        freeze(error_clock)
                    except BaseException as trace_error:
                        sample["device_boundary_failure"] = failure_details(device_stage or "query_device", trace_error)
                    if record is not None:
                        record["stage"] = query_stage
                    complete = isinstance(error, CompleteSQLResponseError)
                    sample.update(response_complete=complete, attempt_elapsed_ns=elapsed)
                    if complete:
                        sample.update(response_status=error.status, response_error_code=error.code)
                    raise
                stop, response_clock, end = self.query_boundary(timeline)
                latency = stop - start
                response_returned = True
                freeze(response_clock)
            if record is not None:
                record["stage"] = query_stage
            sample.update(response_complete=True, latency_ns=latency, latency_ms=round(latency / 1e6, 3))
            self.observe_ranges(mark, sample, end)
            require(monotonic() <= self.deadline, "WORKLOAD_TIME_BUDGET")
            if cold_trace is not None:
                timings, trace = cold_trace
                with self.store.origin_lock:
                    events = self.store.origin_events[mark:end]
                response, ranges, native = cold_profile.decode(response, start, stop, events, timings, self.object_roles)
                first_get = cold_profile.first_get(start, native, ranges, trace)
                # Publish together. An invalid opening timeline must still
                # take the failed-query path after the broker has joined.
                sample.update(cold_ranges=ranges, first_get=first_get)
            elif profile is not None:
                # Use the validated cold result to require the exact B/F/T
                # business routes on the same-process repeat.
                routes = record["quality"]["routes"]
                require(type(routes["b_candidates"]) is int
                        and routes["b_ranked_rows"] <= routes["b_candidates"] <= TOP_K,
                        "PROFILE_RESCORE_CANDIDATES")
                phase, trace = profile
                response, sample[warm.PROFILE_KEYS[phase]] = warm.decode_profile(
                    response, start, stop, trace, phase=phase, filtered=query.category is not None,
                    b_candidates=routes["b_candidates"],
                    base_hit=routes["b_ranked_rows"] > 0, fresh_hit=routes["f_ranked_rows"] > 0,
                    inline_hit=routes["t_ranked_rows"] > 0,
                )
            try:
                return json.loads(response)
            except json.JSONDecodeError:
                sample["response_bytes"] = len(response.encode("utf-8"))
                raise
        except BaseException:
            if response_returned:
                sample.update(response_complete=True, latency_ns=latency, latency_ms=round(latency / 1e6, 3))
            if mark is not None:
                if cold_trace is not None and "cold_ranges" not in sample:
                    # A failed query aborts the workload. Its broker may
                    # still be updating the current request until join.
                    self.failed_cold = sample, start, mark, end, cold_trace[0]
                try:
                    self.observe_ranges(mark, sample, end)
                except BaseException as error:
                    sample["range_observation_failure"] = failure_details("origin_observation", error)
            raise

    @staticmethod
    def workers(report):
        workers = [worker for pair in report["pairs"] for worker in pair["workers"].values()]
        workers.extend(
            worker for trace in (report["throughput"], report["throughput_tier_proof"])
            for worker in trace["workers"].values()
        )
        return workers

    @staticmethod
    def origin_observations(report):
        for pair in report.get("pairs", []):
            for phase in PHASES:
                if phase in pair:
                    yield pair[phase], pair[phase]
            proof = pair.get("tier_proof", {})
            for phase in ("nvme_restart", "same_process_repeat"):
                if phase in proof:
                    yield proof[phase], proof[phase]
            for worker in pair.get("workers", {}).values():
                if "worker_total" in worker:
                    yield worker["worker_total"], worker
        for name in ("throughput", "throughput_tier_proof"):
            trace = report.get(name, {})
            for phase in ("cold_start_trace", "nvme_start_replay", "ram_steady_replay"):
                for sample in trace.get(phase, {}).get("samples", []):
                    yield sample, sample
            for worker in trace.get("workers", {}).values():
                if "worker_total" in worker:
                    yield worker["worker_total"], worker

    def finish_origin_accounting(self, report, initial_mark, shutdown_mark, *, complete):
        # RemoteSearchServer.__exit__ has shut down peers and joined all
        # handler threads. No later range completion can change this final
        # event cursor. Retain the original abort-time observations too.
        end = self.range_mark()
        accounting = report["origin_accounting"] = {}

        def retain(start, target, stop):
            try:
                self.observe_ranges(start, target, stop)
            except BaseException as error:
                target["range_observation_failure"] = failure_details("broker_join_origin", error)
                if complete:
                    raise

        for name, start, stop in (
            ("after_broker_join", initial_mark, end),
            ("before_broker_shutdown", initial_mark, shutdown_mark),
            ("during_broker_shutdown", shutdown_mark, end),
        ):
            retain(start, accounting.setdefault(name, {}), stop)
        # A response can finish after its caller has returned. Link each
        # final success to its attempt token even if all queries returned and
        # only a soft tier gate failed. Preserve the response-time counters.
        successes = {token: entry for kind, token, entry in self.store.origin_events[:end] if kind == "success"}
        if self.failed_cold is not None:
            sample, clock, mark, cursor, timings = self.failed_cold
            try:
                sample["failed_cold_ranges_after_join"] = cold_profile.failed_rows(
                    clock, self.store.origin_events[mark:cursor], timings, self.object_roles, successes,
                )
            except BaseException as error:
                sample["cold_profile_failure"] = failure_details("broker_join_cold_profile", error)
        fields = ("s3_range_get_attempts", "s3_range_gets", "s3_bytes")
        attribution_mismatches = 0
        for interval, observation in self.origin_observations(report):
            if "origin_event_start" not in interval or "origin_event_end" not in interval:
                continue
            start, stop = interval["origin_event_start"], interval["origin_event_end"]
            events = self.store.origin_events[start:stop]
            tokens = [token for kind, token, _ in events if kind == "attempt"]
            observed_tokens = {token for kind, token, _ in events if kind == "success"}
            final_tokens = {token for token in tokens if token in successes}
            final = observation["origin_after_broker_join"] = {}
            try:
                self.populate_origin_counts(len(tokens), [successes[token] for token in tokens if token in final_tokens], final)
                if observed_tokens != final_tokens or any(final[key] != interval[key] for key in fields):
                    observation["origin_attribution_changed"] = True
                    observation["origin_success_token_delta"] = {
                        "other_attempt_successes_observed": len(observed_tokens - final_tokens),
                        "own_successes_not_yet_observed": len(final_tokens - observed_tokens),
                    }
                    attribution_mismatches += 1
            except BaseException as error:
                final["range_observation_failure"] = failure_details("broker_join_origin", error)
                attribution_mismatches += 1
        accounting["attempt_attribution_mismatches"] = attribution_mismatches
        if not complete:
            return
        workers = self.workers(report)
        fields = ("s3_range_get_attempts", "s3_range_gets", "s3_bytes")
        totals = accounting["worker_totals"] = {key: sum(w["worker_total"][key] for w in workers) for key in fields}
        final = accounting["after_broker_join"]
        accounting["unattributed"] = {key: final[key] - totals[key] for key in fields}
        accounting["passed"] = attribution_mismatches == 0 and all(value == 0 for value in accounting["unattributed"].values())

    def evict(self, cache, sample):
        device = cache / "blocks"
        info = device.stat()
        sample["cache_device_major_minor"] = f"{os.major(info.st_dev)}:{os.minor(info.st_dev)}"
        sample["cache_device_file_bytes"] = info.st_size
        require(info.st_dev == self.args.output_dir.stat().st_dev, "WORKLOAD_CACHE_DEVICE_CHANGED")
        require(0 < info.st_size <= CACHE_BYTES["disk"], "WORKLOAD_CACHE_DISK_BUDGET")
        sample["resident_cache_file_pages_before_restart"] = evict_cache_file_pages(device)

    def measure_cached(self, sql, query, record, phase):
        sample = record[phase]
        if phase not in profile_phases(self.args):
            return self.measure(sql, query, sample)
        with self.server.attached.collect() as trace:
            return self.measure(sql, query, sample, record=record, profile=(phase, trace))

    def pair(self, query, record):
        with recording(record):
            record["stage"] = "oracle"
            oracle = oracle_for(query, self.rows, self.routes)
            # At most one private cache device alive at once; logs and samples survive.
            record["stage"] = "cold_cache"
            workers = record["workers"] = {}
            cache_context = TemporaryDirectory(prefix="query-cache-", dir=self.args.output_dir)
            with preserved_exit(cache_context, record, "cache_cleanup", "cache_cleanup_failure") as directory:
                cache = Path(directory) / "cache"
                require(not cache.exists(), "WORKLOAD_CACHE_NOT_FRESH")
                record["stage"] = "cold_attach"
                with self.prepared_client(cache, workers.setdefault("cold", {})) as first:
                    record["stage"] = "cold_query"
                    cold = record["cold"] = {}
                    if self.args.profile_cold_ranges:
                        with self.store.capture_cold_ranges() as timings, self.server.attached.collect() as trace:
                            initial = self.measure(first, query, cold, cold_trace=(timings, trace))
                    else:
                        initial = self.measure(first, query, cold)
                    record["stage"] = "cold_validation"
                    try:
                        record["quality"] = validate_result(initial, query, oracle, self.rows, self.routes, self.identity)
                    except BaseException:
                        cold["observed_result"] = initial
                        raise
                    record["stage"] = "cold_close"
                    require(first(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
                record["stage"] = "nvme_eviction"
                disk = record["nvme_restart"] = {}
                self.evict(cache, disk)
                record["stage"] = "nvme_attach"
                with self.prepared_client(cache, workers.setdefault("nvme_restart", {})) as restarted:
                    record["stage"] = "nvme_query"
                    again = self.measure_cached(restarted, query, record, "nvme_restart")
                    record["stage"] = "nvme_validation"
                    compare_result(again, initial, disk, "WORKLOAD_NVME_RESULT_CHANGED")
                    record["stage"] = "ram_query"
                    ram = record["same_process_repeat"] = {}
                    again = self.measure_cached(restarted, query, record, "same_process_repeat")
                    record["stage"] = "ram_validation"
                    compare_result(again, initial, ram, "WORKLOAD_RAM_RESULT_CHANGED")
                    record["stage"] = "ram_close"
                    require(restarted(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")

                # Independently prove the physical tier for *each* latency
                # pair, on the same cache after its second orderly close.
                # Ptrace timings never enter the uninstrumented summary.
                record["stage"] = "proof_eviction"
                proof = record["tier_proof"] = {}
                proof_disk = proof["nvme_restart"] = {}
                self.evict(cache, proof_disk)
                trace = DeviceReadTrace(
                    self.args.strace, cache / "blocks", self.args.output_dir / f"trace-query-{query.number}",
                )
                record["stage"] = "proof_attach"
                timeline = DeviceTimeline(trace)
                worker = workers["proof_nvme_restart"] = {}
                gaps = worker["device_gaps"] = {}
                with self.prepared_client(cache, worker, timeline) as proved:
                    record["stage"] = "proof_nvme_query"
                    again = self.measure(
                        proved, query, proof_disk, timeline=timeline, record=record,
                        device_stage="proof_nvme_device", gap=gaps.setdefault("before_first", {}),
                    )
                    record["stage"] = "proof_nvme_validation"
                    compare_result(again, initial, proof_disk, "WORKLOAD_NVME_PROOF_RESULT_CHANGED")
                    record["stage"] = "proof_ram_query"
                    proof_ram = proof["same_process_repeat"] = {}
                    again = self.measure(
                        proved, query, proof_ram, timeline=timeline, record=record,
                        device_stage="proof_ram_device", gap=gaps.setdefault("between_phases", {}),
                    )
                    record["stage"] = "proof_ram_validation"
                    compare_result(again, initial, proof_ram, "WORKLOAD_RAM_PROOF_RESULT_CHANGED")
                    with device_gap_before_close(timeline, gaps.setdefault("before_close", {}), record, "proof_before_close_device") as begin_close:
                        record["stage"] = "proof_close"
                        begin_close()
                        require(proved(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
            record["stage"] = "pin_check"
            require_no_pins(self.server.bound.backend)
            record["stage"] = "tier_gate"
            proof.update(pair_gate(cold, disk, ram, proof_disk, proof_ram, workers))
            return initial

    def batch(self, sql, queries, references, record, stage, observation, *, timeline=None, gap=None):
        record["stage"] = stage
        samples = observation["samples"] = []
        observation["query_ids"] = [query.number for query in queries]
        results = []
        with device_observation(timeline, observation, record, stage + "_device", gap=gap) as (begin, freeze):
            begin_clock = begin()
            start = begin_clock.monotonic_ns if begin_clock is not None else perf_counter_ns()
            primary_failed = False
            try:
                for query in queries:
                    sample = {"query_id": query.number}
                    samples.append(sample)
                    results.append(self.measure(sql, query, sample))
            except BaseException:
                primary_failed = True
                raise
            finally:
                end_clock = trace_boundary() if timeline is not None else None
                stop = end_clock.monotonic_ns if end_clock is not None else perf_counter_ns()
                wall = stop - start
                try:
                    freeze(end_clock)
                except BaseException as trace_error:
                    if not primary_failed:
                        raise
                    observation["device_boundary_failure"] = failure_details(stage + "_device", trace_error)
                finally:
                    observation["wall_ns"] = wall
                    observation["completed_queries"] = len(results)
                    if primary_failed:
                        record["stage"] = stage
        wall = observation["wall_ns"]
        record["stage"] = stage + "_summary"
        observation.update(closed_loop_qps=round(len(queries) * 1e9 / wall, 4), summary=summarize(samples))
        record["stage"] = stage + "_validation"
        for query, result, sample in zip(queries, results, samples):
            compare_result(result, references[query.number], sample, "WORKLOAD_TRACE_RESULT_CHANGED")

    def trace_workload(self, hot, references, record, *, traced=False):
        with recording(record):
            record["stage"] = "cold_start_cache"
            workers = record["workers"] = {}
            cache_context = TemporaryDirectory(prefix="trace-cache-", dir=self.args.output_dir)
            with preserved_exit(cache_context, record, "cache_cleanup", "cache_cleanup_failure") as directory:
                cache = Path(directory) / "cache"
                record["stage"] = "cold_start_attach"
                with self.prepared_client(cache, workers.setdefault("cold_start", {})) as first:
                    cold = record["cold_start_trace"] = {}
                    self.batch(first, hot, references, record, "cold_start_trace", cold)
                    record["stage"] = "cold_start_close"
                    require(first(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
                record["stage"] = "nvme_start_eviction"
                disk = record["nvme_start_replay"] = {}
                self.evict(cache, disk)
                trace = DeviceReadTrace(
                    self.args.strace, cache / "blocks", self.args.output_dir / "trace-hot-device",
                ) if traced else None
                record["stage"] = "nvme_start_attach"
                timeline = DeviceTimeline(trace) if trace else None
                worker = workers["nvme_start"] = {}
                gaps = worker.setdefault("device_gaps", {}) if timeline else {}
                with self.prepared_client(cache, worker, timeline) as restarted:
                    self.batch(
                        restarted, hot, references, record, "nvme_start_replay", disk,
                        timeline=timeline, gap=gaps.setdefault("before_first", {}),
                    )
                    ram = record["ram_steady_replay"] = {}
                    self.batch(
                        restarted, hot * HOT_REPEATS, references, record, "ram_steady_replay", ram,
                        timeline=timeline, gap=gaps.setdefault("between_phases", {}),
                    )
                    if timeline:
                        with device_gap_before_close(timeline, gaps.setdefault("before_close", {}), record, "trace_before_close_device") as begin_close:
                            record["stage"] = "trace_close"
                            begin_close()
                            require(restarted(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
                    else:
                        record["stage"] = "trace_close"
                        require(restarted(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
            record["stage"] = "pin_check"
            require_no_pins(self.server.bound.backend)
            record["stage"] = "tier_gate"
            record["tier_gate"] = trace_gate(cold, disk, ram, workers, traced=traced)

def worker_gate(name, worker, samples, *, traced=False):
    failed = []
    startup, total = worker["startup"], worker["worker_total"]
    origin_fields = ("s3_range_get_attempts", "s3_range_gets", "s3_bytes")
    if any(startup[key] != 0 for key in origin_fields):
        failed.append(name + "_startup_origin")
    if any(total[key] != sum(sample[key] for sample in samples) for key in origin_fields):
        failed.append(name + "_offclock_origin")
    if traced:
        if startup["logical_device_read_calls"] != 0 or startup["logical_device_read_bytes"] != 0:
            failed.append(name + "_startup_device")
        for gap in ("before_first", "between_phases", "before_close"):
            observed = worker["device_gaps"][gap]
            if observed["logical_device_read_calls"] != 0 or observed["logical_device_read_bytes"] != 0:
                failed.append(name + "_" + gap + "_device")
        if any(obs["ambiguous_device_events"] for obs in (startup, *worker["device_gaps"].values(), worker["shutdown_device"])):
            failed.append(name + "_trace_boundary")
    return failed


def pair_gate(cold, disk, ram, proof_disk, proof_ram, workers):
    failed = []
    failed.extend(worker_gate("cold", workers["cold"], [cold]))
    failed.extend(worker_gate("nvme_restart", workers["nvme_restart"], [disk, ram]))
    failed.extend(worker_gate("proof_nvme_restart", workers["proof_nvme_restart"], [proof_disk, proof_ram], traced=True))
    if not all(cold["by_role"][role]["requests"] > 0 for role in ("source", "index")):
        failed.append("cold_origin_roles")
    for phase, sample in (
        ("cold", cold), ("nvme_restart", disk), ("same_process_repeat", ram),
        ("proof_nvme_restart", proof_disk), ("proof_same_process_repeat", proof_ram),
    ):
        if sample["s3_range_get_attempts"] != sample["s3_range_gets"]:
            failed.append(phase + "_failed_origin_attempt")
    for phase, sample in (("nvme_restart", disk), ("proof_nvme_restart", proof_disk)):
        if sample["resident_cache_file_pages_before_restart"] != 0:
            failed.append(phase + "_resident_pages")
    for phase, sample in (
        ("nvme_restart", disk), ("same_process_repeat", ram),
        ("proof_nvme_restart", proof_disk), ("proof_same_process_repeat", proof_ram),
    ):
        if sample["s3_range_gets"] != 0:
            failed.append(phase + "_origin")
    if proof_disk["logical_device_read_calls"] <= 0 or proof_disk["logical_device_read_bytes"] <= 0:
        failed.append("proof_nvme_device")
    if proof_ram["logical_device_read_calls"] != 0 or proof_ram["logical_device_read_bytes"] != 0:
        failed.append("proof_ram_device")
    if proof_disk["ambiguous_device_events"] or proof_ram["ambiguous_device_events"]:
        failed.append("proof_query_trace_boundary")
    return {"passed": not failed, "failed_checks": failed}


def trace_gate(cold, disk, ram, workers, *, traced):
    # Preserve the observed samples and explicit failure reasons rather than
    # throwing before the caller can store an otherwise valid trace result.
    failed = []
    failed.extend(worker_gate("cold_start", workers["cold_start"], cold["samples"]))
    failed.extend(worker_gate("nvme_start", workers["nvme_start"], disk["samples"] + ram["samples"], traced=traced))
    if not all(cold["samples"][0]["by_role"][role]["requests"] > 0 for role in ("source", "index")):
        failed.append("first_cold_origin_roles")
    for phase, batch in (("cold_start", cold), ("nvme_start", disk), ("ram_steady", ram)):
        if any(sample["s3_range_get_attempts"] != sample["s3_range_gets"] for sample in batch["samples"]):
            failed.append(phase + "_failed_origin_attempt")
    if disk["resident_cache_file_pages_before_restart"] != 0:
        failed.append("nvme_resident_pages")
    if disk["summary"]["s3_range_gets"] != 0:
        failed.append("nvme_origin")
    if ram["summary"]["s3_range_gets"] != 0:
        failed.append("ram_origin")
    if traced:
        if disk["logical_device_read_calls"] <= 0 or disk["logical_device_read_bytes"] <= 0:
            failed.append("nvme_device")
        if ram["logical_device_read_calls"] != 0 or ram["logical_device_read_bytes"] != 0:
            failed.append("ram_device")
        if disk["ambiguous_device_events"] or ram["ambiguous_device_events"]:
            failed.append("trace_query_boundary")
    return {"passed": not failed, "failed_checks": failed}


def summarize_pairs(pairs):
    groups = {"all": pairs}
    for name in ("unfiltered", "filtered"):
        groups[name] = [item for item in pairs if item["group"] == name]
    return {
        name: {
            "quality": {
                "minimum_recall_at_10": min(item["quality"]["recall_at_10"] for item in group),
                "mean_recall_at_10": sum(item["quality"]["recall_at_10"] for item in group) / len(group),
                "below_0_8": sum(item["quality"]["recall_at_10"] < MINIMUM_RECALL for item in group),
            },
            "physical_tier_proof": {
                "passed": sum(item["tier_proof"]["passed"] for item in group),
                "failed": sum(not item["tier_proof"]["passed"] for item in group),
            },
            "phases": {phase: summarize([item[phase] for item in group]) for phase in PHASES},
        }
        for name, group in groups.items()
    }


def summarize_first_get(pairs):
    # Select tail queries by time to the adapter, independent of the full
    # SQL latency or the marginal percentile of any one component.
    def summary(group):
        profiles = [pair["cold"]["first_get"] for pair in group]

        def metrics(values):
            return {
                "mean_ms": round(sum(values) / len(values) / 1e6, 3),
                **{f"p{p}_ms": round(nearest_rank(values, p) / 1e6, 3) for p in (50, 95, 99)},
                "max_ms": round(max(values) / 1e6, 3),
            }

        ordered = sorted(group, key=lambda pair: (pair["cold"]["first_get"]["elapsed_ns"], pair["query_id"]))
        result = {"queries": len(group), **metrics([p["elapsed_ns"] for p in profiles])}
        for name in ("stage", "capture", "local", "admission"):
            field = name + "_ns"
            result[name] = {key: metrics([p[field][key] for p in profiles]) for key in profiles[0][field]}
        result["tail"] = {}
        for name, percent in (("p95", 95), ("p99", 99), ("max", 100)):
            pair = ordered[(len(group) * percent - 1) // 100]
            profile = pair["cold"]["first_get"]
            result["tail"][name] = {"query_id": pair["query_id"], "elapsed_ns": profile["elapsed_ns"],
                                    "stage_ns": profile["stage_ns"]}
        return result

    return {"all": summary(pairs), **{
        name: summary([p for p in pairs if p["group"] == name]) for name in ("filtered", "unfiltered")
    }}


def exercise(args, metadata_dsn, store, rows, routes, order, queries, report, deadline, workload_type=Workload):
    report["stage"] = "metadata_initialize"
    phases = profile_phases(args)
    profile_broker = args.profile_cold_ranges or phases
    backend_type = warm.ProfiledBackend if profile_broker else Backend
    backend = backend_type(metadata_dsn, "r6_cache_workload", store)
    backend.initialize(str(uuid4()), str(uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    workload = None
    initial_mark = shutdown_mark = None
    try:
        broker_context = RemoteSearchServer(args.output_dir / "workload.sock", BoundCatalog(backend, metadata))
        with preserved_exit(broker_context, report, "broker_cleanup", "broker_cleanup_failure") as server:
            if profile_broker:
                server.attached = warm.ProfiledAttachedCatalog(backend, metadata)
            thread = Thread(target=server.serve_forever)
            thread.start()
            primary_failed = False
            try:
                report["stage"] = "snapshot"
                tables = workload_type.table_rows(rows)
                data_path, snapshots, object_tables = build_snapshot(
                    args, metadata_dsn, server, tables, routes, order, deadline,
                )
                report["snapshot"] = snapshots["items"] if len(tables) == 1 else {"tables": snapshots}
                store.query_only = True
                workload = workload_type(args, metadata_dsn, server, store, data_path, snapshots, tables, routes, deadline)
                require(workload.object_roles.keys() == object_tables.keys(), "WORKLOAD_CHANGED_OBJECTS")
                workload.object_tables = object_tables
                initial_mark = workload.range_mark()
                workload.execute(queries, report)
                report["stage"] = "final_pin_check"
                require_no_pins(backend)
                require(monotonic() <= deadline, "WORKLOAD_TIME_BUDGET")
                sealed = set(workload.object_roles)
                require(len(sealed) == 3 * len(tables), "WORKLOAD_OBJECT_COUNT")
            except BaseException as primary:
                primary_failed = True
                report.setdefault("primary_failure", failure_details(report.get("stage", "measurement"), primary))
                raise
            finally:
                if initial_mark is not None:
                    shutdown_mark = workload.range_mark()
                try:
                    server.shutdown()
                    thread.join()
                except BaseException as cleanup:
                    report["broker_thread_cleanup_failure"] = failure_details("broker_thread_cleanup", cleanup)
                    if not primary_failed:
                        report["stage"] = "broker_thread_cleanup"
                        raise
    except BaseException:
        if shutdown_mark is not None:
            try:
                if "broker_cleanup_failure" in report or "broker_thread_cleanup_failure" in report:
                    # Do not claim the final token inventory is sealed if
                    # broker teardown itself did not confirm handler join.
                    accounting = report["origin_accounting"] = {"status": "broker_join_not_verified"}
                    workload.observe_ranges(initial_mark, accounting.setdefault("before_broker_shutdown", {}), shutdown_mark)
                else:
                    workload.finish_origin_accounting(report, initial_mark, shutdown_mark, complete=False)
            except BaseException as error:
                report["origin_accounting_failure"] = failure_details("broker_join_origin", error)
        raise
    report["stage"] = "origin_accounting"
    workload.finish_origin_accounting(report, initial_mark, shutdown_mark, complete=True)
    return sealed


def add_service_arguments(parser):
    for name in ("driver", "pack", "pg-bin", "minio", "postgres-extension", "data-dir", "output-dir", "object-data-dir"):
        parser.add_argument("--" + name, type=Path, required=True)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    add_service_arguments(parser)
    parser.add_argument("--strace", type=Path, default=shutil.which("strace"))
    add_range_mss_argument(parser)
    parser.add_argument("--profile-cold-ranges", action="store_true",
                        help="Trace startup through the first GET and HTTP reads in paired cold SQL")
    parser.add_argument("--profile-restart", action="store_true", help="Profile the first paired query after restart")
    parser.add_argument("--profile-warm", action="store_true", help="Profile each paired same-process RAM repeat")
    parser.add_argument("--query-count", type=int, choices=(8, 16, 32, 64, 100), default=100)
    return parser.parse_args()


def literal_output_path(path):
    resolved = path.resolve()
    value = str(resolved)
    # Native LocalWritePath requires unescaped local ASCII; the JSON
    # reader additionally treats brackets as glob metacharacters.
    require("://" not in value and all(
        0x20 < ord(ch) < 0x7f and ch not in '*?[]"#%<>`{}\\' for ch in value
    ), "WORKLOAD_LITERAL_OUTPUT_PATH")
    return resolved


def run(args, workload_type=Workload):
    run_start_ns = monotonic_ns()
    cpus = sorted(os.sched_getaffinity(0))
    require(len(cpus) == 2, "WORKLOAD_REQUIRES_TWO_CPUS")
    if workload_type.requires_strace:
        require(args.strace is not None and os.access(args.strace, os.X_OK), "WORKLOAD_STRACE_REQUIRED")
        args.strace = args.strace.resolve(strict=True)
        require(args.strace.is_file(), "WORKLOAD_EXECUTABLE_INPUT")
    for name in ("driver", "pack", "pg_bin", "minio", "postgres_extension", "data_dir"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    require(
        all(path.is_file() and os.access(path, os.X_OK) for path in (
            args.driver, args.pack, args.minio, args.pg_bin / "postgres", args.pg_bin / "initdb",
        )) and args.postgres_extension.is_file() and args.data_dir.is_dir(),
        "WORKLOAD_EXECUTABLE_INPUT",
    )
    args.output_dir = literal_output_path(args.output_dir)
    args.output_dir.mkdir(mode=0o700)
    require(shutil.disk_usage(args.output_dir).free >= 1024 * MIB, "WORKLOAD_FREE_DISK_BUDGET")
    started = monotonic()
    report = {
        "schema": 1, "status": "running", "dataset": FILE_SHA256, "dimension": DIMENSION,
        "top_k": TOP_K, "query_count": args.query_count, "cache_budget_bytes": CACHE_BYTES,
        "hot_query_ids": list(range(HOT_QUERIES)),
        "minimum_recall_at_10": MINIMUM_RECALL,
        "provider": "minio-https-sts", "client_model": "serial-closed-loop",
        "signed_postgres_required": True, "s3_range_mss_bytes": args.s3_range_mss_bytes,
        "session_seconds": SESSION_SECONDS, "measurement_budget_seconds": MEASUREMENT_SECONDS,
        "metadata_timeouts": {"connect_seconds": PG_CONNECT_SECONDS, "statement_ms": PG_STATEMENT_MS},
    }
    try:
        report["stage"] = "environment"
        report["cache_nvme"] = nvme_device(args.output_dir)
        report["native_artifacts"] = native_fingerprints(args)
        report["environment"] = {
            "kernel": platform.release(), "machine": platform.machine(), "python": platform.python_version(),
            "postgres": subprocess.check_output([args.pg_bin / "postgres", "--version"], text=True, timeout=5).strip(),
        }
        if workload_type.requires_strace:
            report["environment"]["strace"] = subprocess.check_output(
                [args.strace, "--version"], text=True, timeout=5,
            ).splitlines()[0]
        workload_type.configure(report, args)
        report["runner_sha256"] = file_fingerprint(Path(__file__).resolve())["sha256"]
        if args.profile_cold_ranges:
            report["cold_range_profile"] = {
                "clock": "CLOCK_MONOTONIC", "cpu_clock": "thread_time_ns",
                "boundaries": cold_profile.BOUNDARIES, "helper": file_fingerprint(Path(cold_profile.__file__)),
                "opening": cold_profile.OPENING, "capture_markers": warm.CAPTURE_MARKERS,
                "local_markers": cold_profile.LOCAL_MARKERS, "admission_markers": warm.ADMISSION_MARKERS,
                "broker_helper": file_fingerprint(Path(warm.__file__)),
            }
        phases = profile_phases(args)
        for phase in phases:
            report[warm.PROFILE_KEYS[phase]] = {
                "phase": phase, "clock": "CLOCK_MONOTONIC",
                "capture_markers": warm.CAPTURE_MARKERS, "node_marker": warm.NODE_MARKERS[phase],
                "close_markers": warm.CLOSE_MARKERS,
                "markers": warm.MARKERS, "admission_markers": warm.ADMISSION_MARKERS,
                "base_open_markers": warm.base_open_markers(phase),
                "metadata_markers": warm.METADATA_MARKERS,
                "base_rescore_markers": warm.RESCORE_MARKERS,
                "ranked_take_markers": warm.RANKED_TAKE_MARKERS,
                "helper": file_fingerprint(Path(warm.__file__)),
                "rechecks": "live view checks including the SQL batch and result validation, excluding admission",
                "transaction_markers": ["batch_submit", "batch_return"],
            }
        report["stage"] = "dataset"
        rows, routes, order = make_rows(read_fvecs(args.data_dir / BASE_FILE, BASE_ROWS))
        queries = make_queries(read_fvecs(args.data_dir / QUERY_FILE, QUERY_ROWS), args.query_count)
        report["stage"] = "services"
        service_context = Services(
            args.output_dir / "services", args.pg_bin, args.minio, args.object_data_dir,
            s3_tls=True, private_socket=True,
        )
        with observed_services(service_context, report) as services:
            report["tls_negative_controls"] = check_minio_tls(services)
            report["metadata_transport"] = services.assert_private_transport()
            object_dev = services.object_root.stat().st_dev
            report["minio_object_device"] = f"{os.major(object_dev)}:{os.minor(object_dev)}"
            report["minio_and_cache_share_device"] = object_dev == args.output_dir.stat().st_dev
            prefixes = RunPrefixes.fresh()
            broker = minio_broker(services, prefixes, duration_seconds=SESSION_SECONDS)
            audit = AuditRun(services.root_client, services.bucket, prefixes)
            report["stage"] = "audit_enter"
            with patch.dict(os.environ, {"SSL_CERT_FILE": str(services.s3_ca)}), recorded_audit(audit, report):
                metadata_dsn = bounded_metadata_dsn(services.dsn)
                deadline = monotonic() + MEASUREMENT_SECONDS
                origin_guard = OriginDeadline(deadline)
                store = WorkloadObjects(
                    broker, services.bucket, prefixes.broker, origin_guard=origin_guard,
                    range_mss_bytes=args.s3_range_mss_bytes,
                )
                report["stage"] = "measurement_session"
                with (
                    measurement_watchdog(services.pg, deadline, report, origin_guard),
                    guarded_sdk_client(broker, origin_guard, report),
                    http_request_guard(origin_guard),
                ):
                    sealed = exercise(args, metadata_dsn, store, rows, routes, order, queries, report, deadline, workload_type)
                report["stage"] = "object_inventory"
                inventory = audit.inventory()
                require(
                    {(v.key, v.version) for v in inventory} == sealed
                    and all(v.latest and not v.marker for v in inventory),
                    "WORKLOAD_OBJECT_INVENTORY",
                )
            report["stage"] = "service_cleanup"
            report["minio_sha256"] = services.minio_sha256
            report["cpu_affinity"] = {
                "fixture": cpus, "postgres": sorted(os.sched_getaffinity(services.pg.pid)),
                "minio": sorted(os.sched_getaffinity(services.s3.pid)),
            }
            require(all(value == cpus for value in report["cpu_affinity"].values()), "WORKLOAD_CPU_AFFINITY")
        report["stage"] = "artifact_identity"
        require(native_fingerprints(args) == report["native_artifacts"], "WORKLOAD_NATIVE_ARTIFACT_CHANGED")
        require(file_fingerprint(Path(__file__).resolve())["sha256"] == report["runner_sha256"], "WORKLOAD_RUNNER_CHANGED")
        if args.profile_cold_ranges:
            require(file_fingerprint(Path(cold_profile.__file__)) == report["cold_range_profile"]["helper"],
                    "WORKLOAD_COLD_PROFILE_CHANGED")
            require(file_fingerprint(Path(warm.__file__)) == report["cold_range_profile"]["broker_helper"],
                    "PROFILE_HELPER_CHANGED")
        for phase in phases:
            require(file_fingerprint(Path(warm.__file__)) == report[warm.PROFILE_KEYS[phase]]["helper"],
                    "PROFILE_HELPER_CHANGED")
        report["gates"] = workload_type.gates(report)
        if not report["gates"]["recall"]:
            report["status"] = "recall-gate-failed"
        elif not all(report["gates"].values()):
            report["status"] = "tier-gate-failed"
        else:
            report["status"] = "passed"
    except BaseException as error:
        report["status"] = "failed"
        observed = failure_details(report.get("stage", "prepare"), error)
        report["failure"] = report.get("primary_failure", observed)
        if report["failure"] != observed:
            report["outer_failure"] = observed
        raise
    finally:
        report.pop("stage", None)
        if "pairs" in report:
            report["completed_pairs"] = sum(pair.get("state") == "complete" for pair in report["pairs"])
        report["elapsed_seconds"] = round(monotonic() - started, 3)
        # Include fixture setup, service startup and teardown when checking
        # for competing measurements. SQL timings have their own boundaries.
        report["run_start_ns"] = run_start_ns
        report["run_end_ns"] = monotonic_ns()
        (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    output = {"status": report["status"], workload_type.summary_key: report[workload_type.summary_key]}
    if args.profile_cold_ranges:
        output["cold_range_profile"] = report["cold_range_profile"]
    for phase in phases:
        key = warm.PROFILE_KEYS[phase]
        output[key] = report[key]
    print(json.dumps(output))
    require(report["status"] == "passed", "WORKLOAD_QUALIFICATION_GATE")


@contextmanager
def workload_environment():
    # The benchmark must not inherit the parent's credentials or the
    # native integration driver's deliberate fault/admission gates.
    with qualification_environment():
        for name in tuple(os.environ):
            if name.startswith("DUCKLAKE_VORTEX_TEST_"):
                os.environ.pop(name)
        os.environ.update(
            RAYON_NUM_THREADS="2", OMP_NUM_THREADS="1", OMP_THREAD_LIMIT="1",
            GOMAXPROCS="2", MALLOC_ARENA_MAX="2",
            DUCKLAKE_VORTEX_TEST_REQUIRE_SIGNED_POSTGRES="1",
        )
        yield


def main():
    # This fixture relies on parent integration guards implemented with
    # assertions, including private secrets, no full GET and trace parsing.
    require(__debug__, "WORKLOAD_REQUIRES_ASSERTIONS")
    args = parse_args()
    with workload_environment():
        run(args)


if __name__ == "__main__":
    main()
