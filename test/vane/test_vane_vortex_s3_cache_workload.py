#!/usr/bin/env python3
"""Paired SIFT-Small latency and serial trace throughput on real MinIO and the R6 cache."""

import argparse
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import math
import os
import platform
from pathlib import Path
import shutil
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from time import monotonic, perf_counter_ns
from unittest.mock import patch
from uuid import uuid4

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from test_vane_vortex_postgres_attach_sql import attach, describe, stage_base
from test_vane_vortex_postgres_cache_restart_sql import (
    CLOSE_CACHE,
    DeviceReadTrace,
    evict_cache_file_pages,
    origins,
)
from test_vane_vortex_remote_static_b_sql import AuditedObjects, literal, require_no_pins, sql_client
from test_vane_vortex_s3_qualification import (
    AuditRun,
    RunPrefixes,
    check_minio_tls,
    minio_broker,
    qualification_environment,
)
from vortex_bound_catalog import BoundCatalog
from vortex_postgres_metadata import TypedMetadata
from vortex_remote_backend import Backend, require
from vortex_remote_services import Services
from vortex_static_b_broker import RemoteSearchServer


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

    @property
    def group(self):
        return "unfiltered" if self.category is None else "filtered"

    def statement(self):
        vector = json.dumps(self.point, separators=(",", ":"), allow_nan=False)
        category = "" if self.category is None else ", category:=" + literal(self.category)
        return (
            "SELECT to_json(r) FROM ducklake_vortex_search_diagnostics("
            f"'lake','main','items','knn',{vector}::FLOAT[],{TOP_K}{category}) r"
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


def write_rows(path, rows, order, routes, route):
    with path.open("w") as output:
        for ordinal, row_id in enumerate(order):
            if routes[row_id] == route:
                output.write(json.dumps({"ordinal": ordinal, **rows[row_id]}, separators=(",", ":")) + "\n")


def insert_rows(sql, path):
    sql(
        f"INSERT INTO lake.items SELECT id,embedding,category,payload FROM read_json({literal(path)},"
        "columns={ordinal:'BIGINT',id:'BIGINT',embedding:'FLOAT[]',category:'VARCHAR',payload:'VARCHAR'}) "
        "ORDER BY ordinal"
    )


def build_snapshot(args, services, server, store, rows, routes, order, deadline):
    root = args.output_dir
    data_path = root / "native-data"
    files = {route: root / f"rows-{route.lower()}.jsonl" for route in ROUTES}
    for route, path in files.items():
        write_rows(path, rows, order, routes, route)
    with sql_client(
        args.driver, server.path, root / "writer-cache", args.postgres_extension,
        absolute_deadline=deadline,
    ) as writer:
        attach(writer, services.dsn, "lake", data_path, "native_meta")
        writer("CREATE TABLE lake.items(id BIGINT,embedding FLOAT[],category VARCHAR,payload VARCHAR)")
        writer("CALL ducklake_set_option('lake','experimental_data_file_format','vortex',table_name=>'items')")
        insert_rows(writer, files["B"])
        capture = describe(writer)
        require(capture["file"]["rows"] == B_ROWS, "WORKLOAD_WRONG_BASE_ROWS")
        request, _, bundle = stage_base(server.attached, capture, args.pack, root / "build", 0, dimension=DIMENSION)
        revision = server.attached.publish(*request, 1)["revision"]
        require(revision == 1, "WORKLOAD_WRONG_REVISION")
        bundle_bytes = len(bundle)
        del bundle
        insert_rows(writer, files["F"])
        writer("CALL ducklake_set_option('lake','data_inlining_row_limit',16,table_name=>'items')")
        insert_rows(writer, files["T"])
        snapshot = int(writer("SELECT id FROM ducklake_current_snapshot('lake')"))
        visible = json.loads(writer(
            "SELECT to_json(list(t)) FROM (SELECT id,embedding,category,payload FROM lake.items ORDER BY id)t"
        ))
        require(len(visible) == BASE_ROWS and {row["id"]: row for row in visible} == rows, "WORKLOAD_SNAPSHOT_DATA")
    require_no_pins(server.bound.backend)
    identity = {
        "snapshot_id": snapshot,
        "index_revision": revision,
        "ducklake_table_id": capture["table"]["table_id"],
        "ducklake_data_file_id": capture["file"]["id"],
    }
    return data_path, identity, {
        "rows": dict(Counter(routes.values())),
        "base_source_bytes": Path(capture["file"]["uri"]).stat().st_size,
        "index_bundle_bytes": bundle_bytes,
        "identity": identity,
    }


class Workload:
    def __init__(self, args, services, server, store, data_path, identity, rows, routes, deadline):
        self.args, self.services, self.server, self.store = args, services, server, store
        self.data_path, self.identity, self.rows, self.routes = data_path, identity, rows, routes
        self.deadline = deadline
        self.object_roles = origins(server.bound.backend)

    def client(self, cache, trace=None):
        return sql_client(
            self.args.driver, self.server.path, cache, self.args.postgres_extension,
            command_prefix=() if trace is None else trace.command(),
            query_timeout=90, absolute_deadline=self.deadline,
        )

    def attach(self, sql):
        attach(sql, self.services.dsn, "lake", self.data_path, "native_meta", self.identity["snapshot_id"])

    def measure(self, sql, query):
        statement = query.statement()
        remaining = self.deadline - monotonic()
        require(remaining > 0, "WORKLOAD_TIME_BUDGET")
        mark = len(self.store.ranges)
        start = perf_counter_ns()
        response = sql(statement, timeout=min(90, remaining))
        latency = perf_counter_ns() - start
        require(monotonic() <= self.deadline, "WORKLOAD_TIME_BUDGET")
        ranges = self.store.ranges[mark:]
        counts = {role: {"requests": 0, "bytes": 0} for role in ("source", "index")}
        for key, version, _, length in ranges:
            role = self.object_roles[key, version]
            counts[role]["requests"] += 1
            counts[role]["bytes"] += length
        return json.loads(response), {
            "latency_ns": latency, "latency_ms": round(latency / 1e6, 3),
            "s3_range_gets": len(ranges),
            "s3_bytes": sum(item["bytes"] for item in counts.values()),
            "by_role": counts,
        }

    def evict(self, cache):
        device = cache / "blocks"
        info = device.stat()
        require(info.st_dev == self.args.output_dir.stat().st_dev, "WORKLOAD_CACHE_DEVICE_CHANGED")
        require(0 < info.st_size <= CACHE_BYTES["disk"], "WORKLOAD_CACHE_DISK_BUDGET")
        return {
            "resident_cache_file_pages_before_restart": evict_cache_file_pages(device),
            "cache_device_file_bytes": info.st_size,
        }

    def pair(self, query, oracle):
        # At most one private cache device alive at once; logs and samples survive.
        with TemporaryDirectory(prefix="query-cache-", dir=self.args.output_dir) as directory:
            cache = Path(directory) / "cache"
            require(not cache.exists(), "WORKLOAD_CACHE_NOT_FRESH")
            with self.client(cache) as first:
                self.attach(first)
                initial, cold = self.measure(first, query)
                quality = validate_result(initial, query, oracle, self.rows, self.routes, self.identity)
                require(first(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
            resident = self.evict(cache)
            with self.client(cache) as restarted:
                self.attach(restarted)
                again, disk = self.measure(restarted, query)
                require(again == initial, "WORKLOAD_NVME_RESULT_CHANGED")
                again, ram = self.measure(restarted, query)
                require(again == initial, "WORKLOAD_RAM_RESULT_CHANGED")
                require(restarted(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
            disk.update(resident)

            # Independently prove the physical tier for *each* latency pair,
            # on the same private cache after its second orderly close.
            # Ptrace timings never enter the primary uninstrumented summary.
            proof_resident = self.evict(cache)
            trace = DeviceReadTrace(
                self.args.strace, cache / "blocks", self.args.output_dir / f"trace-query-{query.number}",
            )
            with self.client(cache, trace) as proved:
                self.attach(proved)
                mark = trace.mark()
                again, proof_disk = self.measure(proved, query)
                require(again == initial, "WORKLOAD_NVME_PROOF_RESULT_CHANGED")
                proof_disk.update(trace.since(mark))
                mark = trace.mark()
                again, proof_ram = self.measure(proved, query)
                require(again == initial, "WORKLOAD_RAM_PROOF_RESULT_CHANGED")
                proof_ram.update(trace.since(mark))
                require(proved(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
            proof_disk.update(proof_resident)
        require_no_pins(self.server.bound.backend)
        return initial, {
            "query_id": query.number, "group": query.group, "category": query.category,
            "quality": quality, "cold": cold, "nvme_restart": disk, "same_process_repeat": ram,
            "tier_proof": {
                **pair_gate(cold, disk, ram, proof_disk, proof_ram),
                "nvme_restart": proof_disk, "same_process_repeat": proof_ram,
            },
        }

    def batch(self, sql, queries, references):
        start = perf_counter_ns()
        results = [self.measure(sql, query) for query in queries]
        wall = perf_counter_ns() - start
        for query, (result, _) in zip(queries, results):
            require(result == references[query.number], "WORKLOAD_TRACE_RESULT_CHANGED")
        samples = [sample for _, sample in results]
        return {
            "wall_ns": wall, "closed_loop_qps": round(len(queries) * 1e9 / wall, 4),
            "query_ids": [query.number for query in queries],
            "summary": summarize(samples), "samples": samples,
        }

    def trace_workload(self, hot, references, *, traced=False):
        with TemporaryDirectory(prefix="trace-cache-", dir=self.args.output_dir) as directory:
            cache = Path(directory) / "cache"
            with self.client(cache) as first:
                self.attach(first)
                cold = self.batch(first, hot, references)
                require(first(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
            resident = self.evict(cache)
            trace = DeviceReadTrace(
                self.args.strace, cache / "blocks", self.args.output_dir / "trace-hot-device",
            ) if traced else None
            with self.client(cache, trace) as restarted:
                self.attach(restarted)
                mark = trace.mark() if trace else None
                disk = self.batch(restarted, hot, references)
                if trace:
                    disk.update(trace.since(mark))
                    mark = trace.mark()
                ram = self.batch(restarted, hot * HOT_REPEATS, references)
                if trace:
                    ram.update(trace.since(mark))
                require(restarted(CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")
            disk.update(resident)
        require_no_pins(self.server.bound.backend)
        return {
            "cold_start_trace": cold, "nvme_start_replay": disk, "ram_steady_replay": ram,
            "tier_gate": trace_gate(cold, disk, ram, traced=traced),
        }


def pair_gate(cold, disk, ram, proof_disk, proof_ram):
    failed = []
    if not all(cold["by_role"][role]["requests"] > 0 for role in ("source", "index")):
        failed.append("cold_origin_roles")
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
    return {"passed": not failed, "failed_checks": failed}


def trace_gate(cold, disk, ram, *, traced):
    # Preserve the observed samples and explicit failure reasons rather than
    # throwing before the caller can store an otherwise valid trace result.
    failed = []
    if not all(cold["samples"][0]["by_role"][role]["requests"] > 0 for role in ("source", "index")):
        failed.append("first_cold_origin_roles")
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


def exercise(args, services, store, rows, routes, order, queries, report, deadline):
    backend = Backend(services.dsn, "r6_cache_workload", store)
    backend.initialize(str(uuid4()), str(uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    with RemoteSearchServer(args.output_dir / "workload.sock", BoundCatalog(backend, metadata)) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            data_path, identity, report["snapshot"] = build_snapshot(
                args, services, server, store, rows, routes, order, deadline,
            )
            store.query_only = True
            workload = Workload(args, services, server, store, data_path, identity, rows, routes, deadline)
            report["pairs"] = []
            references = {}
            for query in queries:
                oracle = oracle_for(query, rows, routes)
                result, pair = workload.pair(query, oracle)
                report["pairs"].append(pair)
                if query.number < HOT_QUERIES:
                    references[query.number] = result
                if len(report["pairs"]) % 10 == 0 or len(report["pairs"]) == len(queries):
                    print(f"Paired queries: {len(report['pairs'])}/{len(queries)}", flush=True)
            report["paired_summary"] = summarize_pairs(report["pairs"])
            hot = queries[:HOT_QUERIES]
            report["throughput"] = workload.trace_workload(hot, references)
            report["throughput_tier_proof"] = workload.trace_workload(hot, references, traced=True)
            require_no_pins(backend)
            # Include the final SQL cache close and worker shutdown; service
            # and object cleanup still run even when the budget is exhausted.
            require(monotonic() <= deadline, "WORKLOAD_TIME_BUDGET")
            return set(workload.object_roles)
        finally:
            server.shutdown()
            thread.join()


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("driver", "pack", "pg-bin", "minio", "postgres-extension", "data-dir", "output-dir", "object-data-dir"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--strace", type=Path, default=shutil.which("strace"))
    parser.add_argument("--query-count", type=int, choices=(8, 16, 32, 64, 100), default=100)
    return parser.parse_args()


def literal_output_path(path):
    resolved = path.resolve()
    require(not any(ch in str(resolved) for ch in "*?[]{}\\"), "WORKLOAD_LITERAL_OUTPUT_PATH")
    return resolved


def run(args):
    cpus = sorted(os.sched_getaffinity(0))
    require(len(cpus) == 2, "WORKLOAD_REQUIRES_TWO_CPUS")
    require(args.strace is not None and os.access(args.strace, os.X_OK), "WORKLOAD_STRACE_REQUIRED")
    args.strace = args.strace.resolve(strict=True)
    for name in ("driver", "pack", "pg_bin", "minio", "postgres_extension", "data_dir"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    require(
        all(path.is_file() and os.access(path, os.X_OK) for path in (
            args.driver, args.pack, args.minio, args.strace, args.pg_bin / "postgres", args.pg_bin / "initdb",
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
        "cache_nvme": nvme_device(args.output_dir),
        "hot_query_ids": list(range(HOT_QUERIES)), "hot_repeats": HOT_REPEATS,
        "minimum_recall_at_10": MINIMUM_RECALL,
        "provider": "minio-https-sts", "client_model": "serial-closed-loop",
        "signed_postgres_required": True,
        "session_seconds": SESSION_SECONDS, "measurement_budget_seconds": MEASUREMENT_SECONDS,
        "native_artifacts": native_fingerprints(args),
        "environment": {
            "kernel": platform.release(), "machine": platform.machine(), "python": platform.python_version(),
            "postgres": subprocess.check_output([args.pg_bin / "postgres", "--version"], text=True, timeout=5).strip(),
            "strace": subprocess.check_output([args.strace, "--version"], text=True, timeout=5).splitlines()[0],
        },
        "runner_sha256": file_fingerprint(Path(__file__).resolve())["sha256"],
    }
    try:
        rows, routes, order = make_rows(read_fvecs(args.data_dir / BASE_FILE, BASE_ROWS))
        queries = make_queries(read_fvecs(args.data_dir / QUERY_FILE, QUERY_ROWS), args.query_count)
        with Services(
            args.output_dir / "services", args.pg_bin, args.minio, args.object_data_dir,
            s3_tls=True, private_socket=True,
        ) as services:
            report["tls_negative_controls"] = check_minio_tls(services)
            report["metadata_transport"] = services.assert_private_transport()
            object_dev = services.object_root.stat().st_dev
            report["minio_object_device"] = f"{os.major(object_dev)}:{os.minor(object_dev)}"
            report["minio_and_cache_share_device"] = object_dev == args.output_dir.stat().st_dev
            prefixes = RunPrefixes.fresh()
            broker = minio_broker(services, prefixes, duration_seconds=SESSION_SECONDS)
            audit = AuditRun(services.root_client, services.bucket, prefixes)
            with patch.dict(os.environ, {"SSL_CERT_FILE": str(services.s3_ca)}), audit:
                store = AuditedObjects(broker, services.bucket, prefixes.broker)
                sealed = exercise(
                    args, services, store, rows, routes, order, queries, report,
                    monotonic() + MEASUREMENT_SECONDS,
                )
                inventory = audit.inventory()
                require(
                    len(sealed) == 3 and {(v.key, v.version) for v in inventory} == sealed
                    and all(v.latest and not v.marker for v in inventory),
                    "WORKLOAD_OBJECT_INVENTORY",
                )
            report["cleanup"] = {"exact_versions_deleted": audit.cleaned, "remaining_versions": 0}
            report["minio_sha256"] = services.minio_sha256
            report["cpu_affinity"] = {
                "fixture": cpus, "postgres": sorted(os.sched_getaffinity(services.pg.pid)),
                "minio": sorted(os.sched_getaffinity(services.s3.pid)),
            }
            require(all(value == cpus for value in report["cpu_affinity"].values()), "WORKLOAD_CPU_AFFINITY")
        require(native_fingerprints(args) == report["native_artifacts"], "WORKLOAD_NATIVE_ARTIFACT_CHANGED")
        require(file_fingerprint(Path(__file__).resolve())["sha256"] == report["runner_sha256"], "WORKLOAD_RUNNER_CHANGED")
        summary = report["paired_summary"]["all"]
        report["gates"] = {
            "recall": summary["quality"]["below_0_8"] == 0,
            "physical_tier": (
                summary["physical_tier_proof"]["failed"] == 0
                and report["throughput"]["tier_gate"]["passed"]
                and report["throughput_tier_proof"]["tier_gate"]["passed"]
            ),
        }
        if not report["gates"]["recall"]:
            report["status"] = "recall-gate-failed"
        elif not report["gates"]["physical_tier"]:
            report["status"] = "tier-gate-failed"
        else:
            report["status"] = "passed"
    except BaseException:
        report["status"] = "failed"
        raise
    finally:
        report["elapsed_seconds"] = round(monotonic() - started, 3)
        (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"status": report["status"], "paired_summary": report["paired_summary"]}))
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
    # assertions, including private secrets, no full GET and mincore.
    require(__debug__, "WORKLOAD_REQUIRES_ASSERTIONS")
    args = parse_args()
    with workload_environment():
        run(args)


if __name__ == "__main__":
    main()
