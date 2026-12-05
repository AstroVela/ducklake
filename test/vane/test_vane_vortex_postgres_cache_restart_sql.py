#!/usr/bin/env python3
"""Measure cold, RAM-hot and restarted disk-cache reads through native DuckLake SQL."""

import argparse
import ctypes
import json
import mmap
import os
import sys
from pathlib import Path
from statistics import median
from threading import Thread
from time import perf_counter_ns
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


def evict_cache_file_pages(path):
    """Flush and evict only this test's closed Foyer device, then check it with mincore."""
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
        resident = sum(bool(page & 1) for page in residency)
        assert resident == 0, (
            f"{resident} cache device pages were resident before restart"
        )
        return resident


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


def measure_restart(args, services, server, store, data_path, capture, oracle):
    roles = origins(server.bound.backend)
    samples = {"cold": [], "ram_hot": [], "disk_hot_after_restart": []}
    for trial in range(args.trials):
        cache = args.output_dir / f"worker-cache-{trial}"
        assert not cache.exists()
        with sql_client(
            args.driver, server.path, cache, args.postgres_extension
        ) as first:
            attach(
                first,
                services.dsn,
                "lake",
                data_path,
                "native_meta",
                capture["snapshot_id"],
            )
            initial, cold = measure(first, store, roles)
            assert initial["hits"] == oracle
            assert all(counts["requests"] > 0 for counts in cold["by_role"].values()), (
                cold
            )
        resident = evict_cache_file_pages(cache / "blocks")
        with sql_client(
            args.driver, server.path, cache, args.postgres_extension
        ) as restarted:
            attach(
                restarted,
                services.dsn,
                "lake",
                data_path,
                "native_meta",
                capture["snapshot_id"],
            )
            repeat, disk = measure(restarted, store, roles)
            assert repeat == initial and disk["s3_range_gets"] == 0, disk
            repeat, ram = measure(restarted, store, roles)
            assert repeat == initial and ram["s3_range_gets"] == 0, ram
        disk["resident_cache_file_pages_before_restart"] = resident
        samples["cold"].append(cold)
        samples["ram_hot"].append(ram)
        samples["disk_hot_after_restart"].append(disk)
        require_no_pins(server.bound.backend)

    diagnostics = json.loads(initial["diagnostics"])
    assert diagnostics["snapshot_id"] == capture["snapshot_id"]
    assert diagnostics["index_revision"] == 1
    return {
        "status": "passed",
        "source_rows": capture["file"]["rows"],
        "snapshot_id": diagnostics["snapshot_id"],
        "index_revision": diagnostics["index_revision"],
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
                assert server.attached.publish(*request, 1)["revision"] == 1
                oracle = native_oracle(writer, "lake")
            store.query_only = True
            return measure_restart(
                args, services, server, store, data_path, capture, oracle
            )
        finally:
            server.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("driver", "pack", "pg-bin", "minio", "object-data-dir", "output-dir"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--postgres-extension", type=Path)
    parser.add_argument("--trials", type=int, choices=range(1, 6), default=3)
    args = parser.parse_args()
    args.output_dir = args.output_dir.resolve()
    args.output_dir.mkdir(mode=0o700)
    with Services(
        args.output_dir / "services", args.pg_bin, args.minio, args.object_data_dir
    ) as services:
        report = exercise(args, services)
    (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
