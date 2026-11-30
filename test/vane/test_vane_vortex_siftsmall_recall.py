#!/usr/bin/env python3
"""Measure installed static SPFresh recall before and after publishing a SIFT-Small tail."""

import argparse
from collections import Counter
import hashlib
import importlib.metadata
import importlib.util
import json
import math
import os
from pathlib import Path
import struct
import sysconfig

SPEC = importlib.util.spec_from_file_location(
    "recall_baseline", Path(__file__).with_name("test_vane_vortex_recall_baseline.py")
)
R5 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(R5)
BASE, KEYED, MATRIX, PIN = R5.BASE, R5.KEYED, R5.MATRIX, R5.PIN
query, require = R5.query, R5.require

BASE_VECTORS = 10_000
QUERY_VECTORS = 100
SEGMENT_ROWS = 4_900
RARE_COUNT = 350
FVECS_ROW = struct.Struct(f"<I{R5.DIMENSION}f")
BASE_FILE = "siftsmall_base.fvecs"
QUERY_FILE = "siftsmall_query.fvecs"
FILE_SHA256 = {
    BASE_FILE: "1e90414a3254361aba48a0d58e461f7661fb135dabb3da985290e94de8f60fe0",
    QUERY_FILE: "095af38bda2741be721447ba97e9286fa918ece946be92a9ae133276eddc1a10",
}
GROUPS = (("unfiltered", None), ("rare", R5.RARE_CATEGORY))
LAYOUTS = ("source-order", "hashed-order")


def read_fvecs(path, count):
    size = count * FVECS_ROW.size
    with path.open("rb") as file:
        data = file.read(size + 1)
    require(len(data) == size, f"Wrong SIFT-Small record count in {path.name}")
    require(hashlib.sha256(data).hexdigest() == FILE_SHA256[path.name], f"Wrong SIFT-Small SHA-256 for {path.name}")
    vectors = []
    for dimension, *values in FVECS_ROW.iter_unpack(data):
        require(dimension == R5.DIMENSION and all(math.isfinite(v) for v in values), f"Invalid vector in {path.name}")
        vectors.append(values)
    return vectors


def missing_neighbors(hits, visible, point, category, indexed):
    seen = {hit["id"] for hit in hits}
    ordered = sorted(
        (MATRIX.score(value["row"], point), row_id)
        for row_id, value in visible.items()
        if category is None or value["row"]["category"] == category
    )
    cutoff = ordered[R5.TOP_K - 1][0]
    nearer = [(distance, row_id) for distance, row_id in ordered if distance < cutoff]
    tied = [row_id for distance, row_id in ordered if distance == cutoff]
    remaining = max(0, R5.TOP_K - len(nearer) - sum(row_id in seen for row_id in tied))
    return {
        "cutoff_distance": cutoff,
        "missed_nearer_rows": [
            {"id": row_id, "distance": distance, "source": R5.hit_source(visible[row_id], indexed)}
            for distance, row_id in nearer if row_id not in seen
        ],
        "unfilled_cutoff_slots": remaining,
        "omitted_cutoff_rows": [
            {"id": row_id, "source": R5.hit_source(visible[row_id], indexed)}
            for row_id in tied if row_id not in seen
        ] if remaining else [],
    }


def compare_phase(connection, name, model, points, head, report, scratch, expected_sources, *, dimension, groups):
    segments = head["reference"]["segments"]
    generations = [s["reference"]["generation"]["generation"] for s in segments]
    indexed = {
        file["id"]: f"B{number}"
        for number, segment in enumerate(segments, 1)
        for file in segment["reference"]["snapshot"]["files"]
    }
    phase = {
        "phase": name,
        "index_revision": head["revision"],
        "generations": generations,
        "queries": [],
        "groups": {},
    }
    report["phases"].append(phase)
    visible = None
    for group, category in groups:
        group_samples = []
        for query_id, point in enumerate(points):
            [diagnostic] = MATRIX.search(connection, point, R5.TOP_K, category, diagnostics=True)
            details = json.loads(diagnostic["diagnostics"])
            capture = details["native_capture"]
            snapshot = capture["snapshot_id"]
            context = f"{name} snapshot {snapshot} {group} query {query_id}"
            require(
                details["snapshot_id"] == snapshot and capture["visible_rows"] == len(model)
                and details["index_revision"] == head["revision"] and details["generations"] == generations,
                f"{context} captured the wrong ReadView or B generations",
            )
            if visible is None:
                visible, file_ids = R5.snapshot_rows(connection, snapshot, model, dimension)
                require(indexed.keys() <= file_ids, "Indexed files are outside the captured ReadView")
                scan_files = file_ids - indexed.keys()
                sources = dict(Counter(R5.hit_source(value, indexed) for value in visible.values()))
                require(sources == expected_sources, f"Unexpected visible rows by source: {sources}")
                phase.update(
                    snapshot_id=snapshot, rows_by_source=sources, scan_files=sorted(scan_files),
                    source_bytes=capture["source_bytes"], artifact_bytes=details["cost"]["artifact_bytes"],
                )
            routes = details["routes"]
            require(
                snapshot == phase["snapshot_id"] and routes["ann_calls"] == len(segments)
                and set(routes["indexed_files"]) == indexed.keys() and set(routes["scan_files"]) == scan_files
                and routes["inline_rows"] == 0 and bool(routes["scan_eligible_rows"]) == bool(scan_files),
                f"{context} used the wrong search routes",
            )
            hits = diagnostic["hits"]
            require(MATRIX.search(connection, point, R5.TOP_K, category) == hits, f"{context} ordinary/diagnostic mismatch")
            try:
                result = R5.check_hits(hits, visible, point, category)
            except AssertionError as error:
                raise AssertionError(f"{context} {error}") from error
            sample = {
                "query_id": query_id, "group": group, **result, "routes": routes,
                "hits": [
                    {"id": hit["id"], "distance": hit["distance"],
                     "source": R5.hit_source(visible[hit["id"]], indexed)}
                    for hit in hits
                ],
            }
            if result["recall"] < R5.MINIMUM_RECALL:
                sample.update(missing_neighbors(hits, visible, point, category, indexed))
            phase["queries"].append(sample)
            group_samples.append(result["recall"])
            MATRIX.SCRATCH.assert_released(scratch)
        minimum = min(group_samples)
        below = sum(recall < R5.MINIMUM_RECALL for recall in group_samples)
        phase["groups"][group] = {
            "minimum_recall": minimum, "mean_recall": sum(group_samples) / len(group_samples), "below_gate": below,
        }
        print(f"{name} snapshot {phase['snapshot_id']} {group} minimum {minimum:.1f} below gate {below}", flush=True)
    return phase


def exercise(data_dir, root, scratch, report, layout):
    import vane

    site = Path(sysconfig.get_path("purelib")).resolve()
    require(Path(vane.__file__).resolve().is_relative_to(site), "Expected an installed Vane wheel")
    report["vane_version"] = importlib.metadata.version("vane-ai")
    vectors = read_fvecs(data_dir / BASE_FILE, BASE_VECTORS)
    points = read_fvecs(data_dir / QUERY_FILE, QUERY_VECTORS)
    rare_order = sorted(range(BASE_VECTORS), key=lambda row_id: hashlib.sha256(row_id.to_bytes(4, "little")).digest())
    rare = set(rare_order[:RARE_COUNT])
    rows = [
        {"id": row_id, "embedding": vector, "category": R5.RARE_CATEGORY if row_id in rare else "common", "payload": None}
        for row_id, vector in enumerate(vectors)
    ]
    if layout == "hashed-order":
        rows.sort(key=lambda row: hashlib.sha256(b"segment:" + row["id"].to_bytes(4, "little")).digest())
    model = {row["id"]: row for row in rows}
    connection = MATRIX.bootstrap(root, R5.DIMENSION)

    def stage(start, stop, request):
        for first in range(start, stop, 500):
            KEYED.mutate(connection, f"{request}-{first}", rows[first:min(first + 500, stop)])
        connection.execute("CALL ducklake_flush_inlined_data('lake',table_name=>'items')")

    def publish(name):
        previous = BASE.head(connection)
        try:
            MATRIX.append_segment(connection, root, name, R5.DIMENSION)
        except Exception:
            current = BASE.head(connection)
            [visible] = query(connection, "SELECT count(*) AS rows FROM lake.items")
            report["rejected_publication"] = {
                "segment": name,
                "visible_rows": visible["rows"],
                "previous_revision": previous["revision"],
                "current_revision": current["revision"],
                "segments": len(current["reference"]["segments"]),
            }
            require(current == previous, "Build rejection changed the published head")
            raise

    try:
        [settings] = query(
            connection,
            "SELECT current_setting('threads') AS threads,"
            "current_setting('allow_unsigned_extensions') AS unsigned",
        )
        require(settings == {"threads": 2, "unsigned": False}, "Installed runtime signature or thread setting changed")
        report["settings"] = settings
        [engine] = query(connection, "SELECT library_version, source_id FROM pragma_version()")
        report["engine"] = engine
        [provider] = query(connection, "SELECT extension_version FROM duckdb_extensions() WHERE extension_name='ducklake'")
        report["extension_version"] = provider["extension_version"]

        stage(0, SEGMENT_ROWS, "sift-b1")
        print("Building B1", flush=True)
        publish("first")
        [first] = BASE.head(connection)["reference"]["segments"]
        frozen = BASE.signature(first)
        stage(SEGMENT_ROWS, 2 * SEGMENT_ROWS, "sift-b2")
        print("Building B2", flush=True)
        publish("second")
        head = BASE.head(connection)
        segments = head["reference"]["segments"]
        require(len(segments) == 2 and segments[0] == first and BASE.signature(first) == frozen,
                "Publishing B2 changed B1")
        signatures = [BASE.signature(segment) for segment in segments]
        stage(2 * SEGMENT_ROWS, BASE_VECTORS, "sift-f")
        print("Comparing the flushed tail", flush=True)
        tail = BASE_VECTORS - 2 * SEGMENT_ROWS
        before = compare_phase(
            connection, "before-tail-publication", model, points, head, report, scratch,
            {"B1": SEGMENT_ROWS, "B2": SEGMENT_ROWS, "F": tail},
            dimension=R5.DIMENSION, groups=GROUPS,
        )

        print("Building B3", flush=True)
        publish("third")
        published = BASE.head(connection)
        published_segments = published["reference"]["segments"]
        require(
            published["revision"] == head["revision"] + 1 and len(published_segments) == 3
            and published_segments[:2] == segments and [BASE.signature(s) for s in segments] == signatures,
            "Publishing the SIFT-Small tail changed the sealed B1 or B2",
        )
        published_files = published_segments[2]["reference"]["snapshot"]["files"]
        require({file["id"] for file in published_files} == set(before["scan_files"]), "B3 replaced the wrong F files")
        after = compare_phase(
            connection, "after-tail-publication", model, points, published, report, scratch,
            {"B1": SEGMENT_ROWS, "B2": SEGMENT_ROWS, "B3": tail},
            dimension=R5.DIMENSION, groups=GROUPS,
        )
        require(
            after["snapshot_id"] == before["snapshot_id"] and after["source_bytes"] == before["source_bytes"],
            "Publishing the SIFT-Small tail changed the business ReadView",
        )
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--layout", required=True, choices=LAYOUTS)
    parser.add_argument("--cpus", required=True, type=PIN.parse_cpus)
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()
    require(os.environ.get("VANE_RUNNER") == "local", "Set VANE_RUNNER=local explicitly")
    require(not os.environ.get("LD_LIBRARY_PATH"), "Use a clean library search path")
    root = args.output_dir.resolve()
    root.mkdir(mode=0o700)
    scratch = root / "private"
    scratch.mkdir(mode=0o700)
    os.environ["TMPDIR"] = str(scratch)
    threads = PIN.thread_environment()
    report = {
        "status": "running", "layout": args.layout, "inputs": FILE_SHA256,
        "dimension": R5.DIMENSION, "base_vectors": BASE_VECTORS,
        "queries_per_group": QUERY_VECTORS, "rare_rows": RARE_COUNT, "minimum_recall": R5.MINIMUM_RECALL,
        "k": R5.TOP_K, "affinity": args.cpus, "thread_environment": threads, "phases": [],
    }
    try:
        with PIN.pinned_affinity(args.cpus):
            exercise(args.data_dir, root, scratch, report, args.layout)
        require(PIN.thread_environment() == threads, "Thread environment changed")
        below = sum(group["below_gate"] for phase in report["phases"] for group in phase["groups"].values())
        report["below_gate"] = below
        report["status"] = "below_recall_gate" if below else "passed"
        return int(bool(below))
    except Exception as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    raise SystemExit(main())
