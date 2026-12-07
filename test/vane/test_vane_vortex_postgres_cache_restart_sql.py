#!/usr/bin/env python3
"""Measure cold, RAM-hot and restarted disk-cache reads through native DuckLake SQL."""

import argparse
import ctypes
import json
import mmap
import os
import re
import shutil
import sys
from pathlib import Path
from statistics import median
from threading import Thread
from time import monotonic, perf_counter_ns, sleep
from uuid import uuid4

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from test_vane_vortex_postgres_attach_sql import (
    attach,
    create_table,
    describe,
    native_oracle,
    native_search,
    stage_base,
)
from test_vane_vortex_remote_static_b_sql import (
    PROJECTION,
    AuditedObjects,
    require_no_pins,
    row,
    sql_client,
)
from vortex_bound_catalog import BoundCatalog
from vortex_postgres_metadata import TypedMetadata
from vortex_remote_backend import Backend
from vortex_remote_services import Services
from vortex_static_b_broker import RemoteSearchServer

ROWS = 10_240
CLOSE_CACHE = "SELECT closed FROM ducklake_vortex_close_remote_cache()"
DEVICE_SYSCALLS = ("read", "readv", "pread64", "preadv", "preadv2")
READ_START = tuple((name + "(").encode() for name in DEVICE_SYSCALLS)
READ_RESUME = tuple(("<... " + name + " resumed>").encode() for name in DEVICE_SYSCALLS)
READ_RESULT = re.compile(rb"(-?[0-9]+)(?: [A-Z][A-Z0-9_]+(?: \([^\n]*\))?)?")
TRACE_TIMESTAMP = re.compile(rb"^([0-9]+)\.([0-9]{1,9})\s+")
TRACE_DURATION = re.compile(rb" <([0-9]+)\.([0-9]{1,9})>$")


def trace_ns(seconds, fraction):
    return int(seconds) * 1_000_000_000 + int(fraction.ljust(9, b"0"))


class DeviceReadTrace:
    """Count logical read calls on exactly the Foyer device, including page-cache hits."""

    def __init__(self, executable, device, prefix):
        self.executable, self.device, self.prefix = executable, device, prefix

    def command(self):
        # Follow every worker thread. Separate output per TID avoids
        # interleaved records; -P restricts tracing to this private device.
        return (
            self.executable, "--kill-on-exit", "-ff", "-qq", "-s", "1", "-y",
            "--absolute-timestamps=unix,ns", "--syscall-times=ns",
            "-e", "trace=" + ",".join(DEVICE_SYSCALLS),
            "-P", self.device, "-o", self.prefix,
        )

    def logs(self):
        return self.prefix.parent.glob(self.prefix.name + ".*")

    def mark(self):
        return {path: path.stat().st_size for path in self.logs()}

    def since(self, mark):
        return self.between(mark, self.mark())

    def between(self, mark, end, *, time_window=None):
        """Count a bounded trace interval and optionally reject wall-time edge ambiguity."""
        calls = size = ambiguous = 0
        assert set(mark) <= set(end), "Device trace log disappeared"

        def check_timestamp(event_ns):
            nonlocal ambiguous
            if time_window is not None:
                begin, finish, margin = time_window
                if not begin + margin <= event_ns <= finish - margin:
                    ambiguous += 1

        for path, stop in end.items():
            start = mark.get(path, 0)
            assert stop >= start, "Device trace log shrank"
            with path.open("rb") as log:
                log.seek(start)
                payload = log.read(stop - start)
            assert len(payload) == stop - start, "Device trace log shrank"
            assert not payload or payload.endswith(b"\n"), "Incomplete device trace record"
            for line in payload.splitlines():
                timestamp = TRACE_TIMESTAMP.match(line)
                assert timestamp is not None, "Device trace lacks a common wall timestamp"
                event_ns = trace_ns(*timestamp.groups())
                body = line[timestamp.end():].rstrip()
                if body.startswith((b"---", b"+++")):
                    continue
                started = body.startswith(READ_START)
                if started:
                    calls += 1
                    check_timestamp(event_ns)
                    if body.endswith(b"<unfinished ...>"):
                        # An unfinished read may span an entire later SQL
                        # interval. Qualification rejects split records
                        # rather than using an unpaired entry as evidence.
                        if time_window is not None:
                            ambiguous += 1
                        continue
                else:
                    assert body.startswith(READ_RESUME), body
                    if time_window is not None:
                        ambiguous += 1
                duration = TRACE_DURATION.search(body)
                assert duration is not None, "Device read lacks syscall duration"
                # -y includes the literal device path before the return
                # value. Parse the actual trailing delimiter, never the
                # first ` = n ` fragment in a path or decoded argument.
                _, delimiter, result_text = body[:duration.start()].rpartition(b") = ")
                result = READ_RESULT.fullmatch(result_text) if delimiter else None
                assert result is not None, body
                size += max(0, int(result.group(1)))
                # Check every completed syscall, even a zero-byte or failed
                # read: it still must not cross a query/gap boundary.
                if started:
                    event_ns += trace_ns(*duration.groups())
                check_timestamp(event_ns)
        counts = {"logical_device_read_calls": calls, "logical_device_read_bytes": size}
        if time_window is not None:
            counts["ambiguous_device_events"] = ambiguous
        return counts


def evict_cache_file_pages(path):
    """Flush and advise eviction of this private device; return actual mincore residency."""
    mincore = ctypes.CDLL(None, use_errno=True).mincore
    mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
    mincore.restype = ctypes.c_int
    with path.open("rb") as device:
        size = path.stat().st_size
        pages = (size + mmap.PAGESIZE - 1) // mmap.PAGESIZE
        residency = (ctypes.c_ubyte * pages)()
        os.fsync(device.fileno())
        os.posix_fadvise(device.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        with mmap.mmap(device.fileno(), size, access=mmap.ACCESS_COPY) as mapping:
            start = ctypes.c_char.from_buffer(mapping)
            try:
                if mincore(ctypes.addressof(start), size, residency) != 0:
                    error = ctypes.get_errno()
                    raise OSError(error, os.strerror(error))
            finally:
                del start
        return sum(bool(page & 1) for page in residency)


def origins(backend):
    with backend.connect() as c:
        rows = c.execute("SELECT key,version,role FROM objects WHERE sealed").fetchall()
    return {(file["key"], file["version"]): file["role"] for file in rows}


def measure(sql, store, roles):
    mark = len(store.ranges)
    start = perf_counter_ns()
    response = sql(native_search())
    elapsed = perf_counter_ns() - start
    ranges = store.ranges[mark:]
    counts = {role: {"requests": 0, "bytes": 0} for role in ("source", "index")}
    for key, version, _, length in ranges:
        role = roles[key, version]
        counts[role]["requests"] += 1
        counts[role]["bytes"] += length
    return json.loads(response), {
        "latency_ms": round(elapsed / 1_000_000, 3),
        "s3_range_gets": len(ranges),
        "s3_bytes": sum(item["bytes"] for item in counts.values()),
        "by_role": counts,
    }


def verify_initial(result, oracle, capture, revision):
    assert result["hits"] == oracle
    diagnostics = json.loads(result["diagnostics"])
    assert diagnostics["snapshot_id"] == capture["snapshot_id"]
    assert diagnostics["index_revision"] == revision
    assert diagnostics["ducklake_table_id"] == capture["table"]["table_id"]
    assert diagnostics["ducklake_data_file_id"] == capture["file"]["id"]


def trial(args, services, server, store, data_path, capture, revision, oracle, roles, cache, trace_prefix=None):
    assert not cache.exists()
    with sql_client(args.driver, server.path, cache, args.postgres_extension) as first:
        attach(first, services.dsn, "lake", data_path, "native_meta", capture["snapshot_id"])
        initial, cold = measure(first, store, roles)
        verify_initial(initial, oracle, capture, revision)
        assert all(counts["requests"] > 0 for counts in cold["by_role"].values()), cold
    # The driver drains the asynchronous Foyer writes on orderly EOF.
    device = cache / "blocks"
    resident = evict_cache_file_pages(device)
    assert resident == 0, f"{resident} cache device pages were resident before restart"
    trace = None if trace_prefix is None else DeviceReadTrace(args.strace, device, trace_prefix)
    with sql_client(
        args.driver, server.path, cache, args.postgres_extension,
        command_prefix=() if trace is None else trace.command(),
    ) as restarted:
        attach(restarted, services.dsn, "lake", data_path, "native_meta", capture["snapshot_id"])
        mark = None if trace is None else trace.mark()
        repeat, disk = measure(restarted, store, roles)
        assert repeat == initial and disk["s3_range_gets"] == 0, disk
        if trace is not None:
            disk.update(trace.since(mark))
            assert disk["logical_device_read_calls"] > 0 and disk["logical_device_read_bytes"] > 0, disk
            mark = trace.mark()
        repeat, ram = measure(restarted, store, roles)
        assert repeat == initial and ram["s3_range_gets"] == 0, ram
        if trace is not None:
            ram.update(trace.since(mark))
            assert ram["logical_device_read_calls"] == 0 and ram["logical_device_read_bytes"] == 0, ram
            assert restarted(CLOSE_CACHE) == "true"
    disk["resident_cache_file_pages_before_restart"] = resident
    require_no_pins(server.bound.backend)
    return {"cold": cold, "ram_hot": ram, "disk_hot_after_restart": disk}


def check_shutdown_busy(args, services, server, store, data_path, capture, revision, oracle):
    # A process-local second SQL connection cannot close the shared cache
    # while another query owns an admitted ReadView.
    gate = args.output_dir / "close-gate"
    gate.mkdir(mode=0o700)
    with sql_client(
        args.driver, server.path, args.output_dir / "close-cache", args.postgres_extension,
        interrupt_pid=[],
        extra_env={"DUCKLAKE_VORTEX_TEST_HOLDER_ADMISSION_GATE": str(gate)},
    ) as worker:
        attach(worker, services.dsn, "lake", data_path, "native_meta", capture["snapshot_id"])
        assert worker(CLOSE_CACHE) == "true"  # not initialized yet
        worker("START HOLDER " + native_search())
        try:
            deadline = monotonic() + 30
            while not (gate / "admitted").is_file():
                assert monotonic() < deadline, "Holder did not reach admission"
                sleep(0.01)
            worker(CLOSE_CACHE, "DUCKLAKE_CACHE_IN_USE")
        finally:
            (gate / "release").touch()
        initial = json.loads(worker("JOIN HOLDER"))
        verify_initial(initial, oracle, capture, revision)
        assert worker(CLOSE_CACHE) == "true"
        assert worker(CLOSE_CACHE) == "true"
        mark = len(store.ranges)
        assert json.loads(worker(native_search())) == initial
        assert len(store.ranges) == mark, "A clean close lost persistent cache blocks"
    require_no_pins(server.bound.backend)


def measure_restart(args, services, server, store, data_path, capture, revision, oracle):
    roles = origins(server.bound.backend)
    check_shutdown_busy(args, services, server, store, data_path, capture, revision, oracle)
    samples = {"cold": [], "ram_hot": [], "disk_hot_after_restart": []}
    for number in range(args.trials):
        measured = trial(
            args, services, server, store, data_path, capture, revision, oracle, roles,
            args.output_dir / f"worker-cache-{number}",
        )
        for phase, sample in measured.items():
            samples[phase].append(sample)

    # A separate instrumented trial proves the physical tier, without
    # including ptrace overhead in the latency sample medians.
    tier_proof = trial(
        args, services, server, store, data_path, capture, revision, oracle, roles,
        args.output_dir / "tier-proof-cache", args.output_dir / "tier-proof-trace",
    )
    return {
        "status": "passed",
        "source_rows": capture["file"]["rows"],
        "snapshot_id": capture["snapshot_id"],
        "index_revision": revision,
        "orderly_shutdown_and_busy_gate": "passed",
        "tier_proof_instrumented": tier_proof,
        "samples": samples,
        "median_ms": {
            phase: round(median(sample["latency_ms"] for sample in runs), 3)
            for phase, runs in samples.items()
        },
    }


def exercise(args, services):
    store = AuditedObjects(services.root_client, services.bucket, "cache-restart/")
    backend = Backend(services.dsn, "r6_cache_restart", store)
    backend.initialize(str(uuid4()), str(uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    root = args.output_dir
    data_path = root / "native-data"
    seed = root / "rows.jsonl"
    with seed.open("w") as out:
        for i in range(ROWS):
            item = row(i)
            out.write(json.dumps({key: item[key] for key in PROJECTION}) + "\n")
    with RemoteSearchServer(
        root / "cache.sock", BoundCatalog(backend, metadata)
    ) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            with sql_client(
                args.driver, server.path, root / "writer-cache", args.postgres_extension
            ) as writer:
                attach(writer, services.dsn, "lake", data_path, "native_meta")
                create_table(writer, "lake", seed, ROWS)
                capture = describe(writer)
                assert capture["file"]["rows"] == ROWS
                request, _, _ = stage_base(
                    server.attached, capture, args.pack, root / "build", 0
                )
                revision = server.attached.publish(*request, 1)["revision"]
                assert revision == 1
                oracle = native_oracle(writer, "lake")
            store.query_only = True
            return measure_restart(
                args, services, server, store, data_path, capture, revision, oracle
            )
        finally:
            server.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("driver", "pack", "pg-bin", "minio", "object-data-dir", "output-dir"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--postgres-extension", type=Path)
    parser.add_argument("--strace", type=Path, default=shutil.which("strace"))
    parser.add_argument("--trials", type=int, choices=range(1, 6), default=3)
    args = parser.parse_args()
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) != 2:
        parser.error("Run the restart proof with taskset on exactly two allowed CPUs")
    if args.strace is None:
        parser.error("strace is required for logical cache-device read verification")
    args.strace = args.strace.resolve()
    if not os.access(args.strace, os.X_OK):
        parser.error("strace is not executable")
    args.output_dir = args.output_dir.resolve()
    args.output_dir.mkdir(mode=0o700)
    with Services(
        args.output_dir / "services", args.pg_bin, args.minio, args.object_data_dir
    ) as services:
        report = exercise(args, services)
        report["cpu_affinity"] = {
            "fixture": cpus,
            "postgres": sorted(os.sched_getaffinity(services.pg.pid)),
            "minio": sorted(os.sched_getaffinity(services.s3.pid)),
        }
        assert all(affinity == cpus for affinity in report["cpu_affinity"].values())
    (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
