#!/usr/bin/env python3
"""Verify static SPFresh admission and recall on 384-dimensional Qdrant documentation embeddings."""

import argparse
from collections import Counter
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import shutil

SPEC = importlib.util.spec_from_file_location(
    "siftsmall_recall", Path(__file__).with_name("test_vane_vortex_siftsmall_recall.py")
)
SIFT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SIFT)
BASE, KEYED, MATRIX, PIN, R5 = SIFT.BASE, SIFT.KEYED, SIFT.MATRIX, SIFT.PIN, SIFT.R5
query, require = SIFT.query, SIFT.require

DATASET_REVISION = "0cd7d650b2b0eefe83e3eec87f18d402fd08e73a"
DATASET_BYTES = 10_557_880
DATASET_SHA256 = "d95e62c65728ffee93ea3cad3e8126356b12a187525b7e31e10abcfaa066ed74"
DIMENSION = 384
QUERY_ROWS = 100
SEGMENT_ROWS = 1_714
TAIL_ROWS = 65
BASE_ROWS = 2 * SEGMENT_ROWS + TAIL_ROWS
GROUPS = (("unfiltered", None), ("article", "article"))
SMALL_BUILD_ERROR = "requires 65..=100000 physical rows"


def read_dataset(path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    with path.open("rb") as file:
        data = file.read(DATASET_BYTES + 1)
    require(len(data) == DATASET_BYTES, "Wrong Qdrant documentation file size")
    require(hashlib.sha256(data).hexdigest() == DATASET_SHA256, "Wrong Qdrant documentation SHA-256")
    table = pq.read_table(pa.BufferReader(data), columns=["id", "content_type", "vector"], use_threads=False)
    require(table.schema.field("vector").type.value_type == pa.float32(), "Expected Float32 embeddings")
    records = sorted(table.to_pylist(), key=lambda row: row["id"])
    require(len(records) == len({row["id"] for row in records}) == BASE_ROWS + QUERY_ROWS, "Wrong dataset IDs")
    for row in records:
        vector = row["vector"]
        require(len(vector) == DIMENSION and all(math.isfinite(value) for value in vector), "Invalid embedding")
        require(row["content_type"] in {"article", "course", "documentation"}, "Unknown content type")

    held_out = sorted(
        records, key=lambda row: hashlib.sha256(b"query:" + row["id"].encode("ascii")).digest()
    )[:QUERY_ROWS]
    query_ids = {row["id"] for row in held_out}
    rows = [
        {"id": row_id, "embedding": row["vector"], "category": row["content_type"], "payload": row["id"]}
        for row_id, row in enumerate(records)
        if row["id"] not in query_ids
    ]
    return rows, [row["vector"] for row in held_out], [row["id"] for row in held_out]


def observe_flushed_tail(connection, point):
    [result] = MATRIX.search(connection, point, R5.TOP_K, diagnostics=True)
    detail = json.loads(result["diagnostics"])
    capture, routes = detail["native_capture"], detail["routes"]
    return {
        "snapshot_id": capture["snapshot_id"],
        "index_revision": detail["index_revision"],
        "generations": detail["generations"],
        "visible_rows": capture["visible_rows"],
        "ann_calls": routes["ann_calls"],
        "scanned_rows": routes["scanned_rows"],
        "scan_files": routes["scan_files"],
    }, result["hits"]


def save_checkpoint(connection, root, phase):
    connection.execute("CHECKPOINT __ducklake_metadata_lake")
    wal = root / "metadata.ducklake.wal"
    require(not wal.exists() or wal.stat().st_size == 0, "Catalog checkpoint has pending WAL")
    directory = root / "checkpoints"
    directory.mkdir(mode=0o700, exist_ok=True)
    shutil.copy2(root / "metadata.ducklake", directory / f"{phase}.ducklake")


def exercise(path, root, scratch, report, *, save_checkpoints=False):
    rows, points, report["query_ids"] = read_dataset(path)
    model = {row["id"]: row for row in rows}
    report["categories"] = dict(Counter(row["category"] for row in rows))
    connection = MATRIX.bootstrap(root, DIMENSION)

    def stage(start, stop):
        for first in range(start, stop, 256):
            KEYED.mutate(connection, f"qdrant-docs-{first}", rows[first:min(first + 256, stop)])
        connection.execute("CALL ducklake_flush_inlined_data('lake',table_name=>'items')")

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
        report["providers"] = query(
            connection,
            "SELECT extension_name, extension_version FROM duckdb_extensions() "
            "WHERE loaded AND extension_name IN ('ducklake','vortex') ORDER BY extension_name",
        )

        stage(0, SEGMENT_ROWS)
        MATRIX.append_segment(connection, root, "first", DIMENSION)
        [first] = BASE.head(connection)["reference"]["segments"]
        first_signature = BASE.signature(first)
        stage(SEGMENT_ROWS, 2 * SEGMENT_ROWS)
        MATRIX.append_segment(connection, root, "second", DIMENSION)
        head = BASE.head(connection)
        segments = head["reference"]["segments"]
        require(
            len(segments) == 2 and segments[0] == first and BASE.signature(first) == first_signature,
            "Publishing B2 changed B1",
        )
        signatures = [BASE.signature(segment) for segment in segments]
        print("Published B1 and B2", flush=True)

        stage(2 * SEGMENT_ROWS, BASE_ROWS - 1)
        rejected_view, hits = observe_flushed_tail(connection, points[0])
        require(
            rejected_view["visible_rows"] == BASE_ROWS - 1 and rejected_view["scanned_rows"] == TAIL_ROWS - 1
            and rejected_view["ann_calls"] == 2,
            "Expected B1, B2 and the 64-row F tail",
        )
        MATRIX.WRITE.rejected(lambda: MATRIX.append_segment(connection, root, "too-small", DIMENSION), SMALL_BUILD_ERROR)
        require(
            BASE.head(connection) == head and not (root / "indexes/too-small.json").exists(),
            "Rejected publication changed the index head or exposed its reference",
        )
        require(
            observe_flushed_tail(connection, points[0]) == (rejected_view, hits),
            "Rejected publication changed the queried ReadView",
        )
        require([BASE.signature(segment) for segment in segments] == signatures, "Rejected publication changed sealed files")
        MATRIX.SCRATCH.assert_released(scratch)
        report["admission"] = {"rejected_rows": TAIL_ROWS - 1, "error": SMALL_BUILD_ERROR, "read_view": rejected_view}
        print("64-row publication rejected and F remains visible", flush=True)

        stage(BASE_ROWS - 1, BASE_ROWS)
        before = SIFT.compare_phase(
            connection, "before-tail-publication", model, points, head, report, scratch,
            {"B1": SEGMENT_ROWS, "B2": SEGMENT_ROWS, "F": TAIL_ROWS},
            dimension=DIMENSION, groups=GROUPS,
        )
        if save_checkpoints:
            save_checkpoint(connection, root, before["phase"])
        MATRIX.append_segment(connection, root, "third", DIMENSION)
        published = BASE.head(connection)
        new_segments = published["reference"]["segments"]
        require(
            published["revision"] == head["revision"] + 1 and len(new_segments) == 3
            and new_segments[:2] == segments and [BASE.signature(segment) for segment in segments] == signatures,
            "Publishing B3 changed B1 or B2",
        )
        files = new_segments[2]["reference"]["snapshot"]["files"]
        require({file["id"] for file in files} == set(before["scan_files"]), "B3 replaced the wrong F files")
        report["admission"]["published_rows"] = sum(file["row_count"] for file in files)
        require(report["admission"]["published_rows"] == TAIL_ROWS, "B3 did not publish all 65 rows")
        print("Published the 65-row B3", flush=True)
        after = SIFT.compare_phase(
            connection, "after-tail-publication", model, points, published, report, scratch,
            {"B1": SEGMENT_ROWS, "B2": SEGMENT_ROWS, "B3": TAIL_ROWS},
            dimension=DIMENSION, groups=GROUPS,
        )
        if save_checkpoints:
            save_checkpoint(connection, root, after["phase"])
        require(
            after["snapshot_id"] == before["snapshot_id"] and after["source_bytes"] == before["source_bytes"],
            "Publishing B3 changed the business ReadView",
        )
        for phase in (before, after):
            phase["vector_bytes"] = BASE_ROWS * DIMENSION * 4
            require(
                all(0 < phase[key] <= R5.BUDGET for key in ("source_bytes", "artifact_bytes", "vector_bytes")),
                "The ReadView exceeded an existing byte budget",
            )
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--cpus", required=True, type=PIN.parse_cpus)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--save-checkpoints", action="store_true", help="Save both catalog revisions for signed SQL replay")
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
        "status": "running", "dataset_revision": DATASET_REVISION, "dataset_sha256": DATASET_SHA256,
        "dimension": DIMENSION, "base_vectors": BASE_ROWS, "queries_per_group": QUERY_ROWS, "k": R5.TOP_K,
        "minimum_recall": R5.MINIMUM_RECALL, "affinity": args.cpus, "thread_environment": threads, "phases": [],
    }
    try:
        with PIN.pinned_affinity(args.cpus):
            exercise(args.dataset, root, scratch, report, save_checkpoints=args.save_checkpoints)
        require(PIN.thread_environment() == threads, "Thread environment changed")
        below = sum(group["below_gate"] for phase in report["phases"] for group in phase["groups"].values())
        report.update(status="below_recall_gate" if below else "passed", below_gate=below)
        return int(bool(below))
    except Exception as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    raise SystemExit(main())
