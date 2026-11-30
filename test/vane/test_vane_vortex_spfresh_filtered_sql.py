#!/usr/bin/env python3
"""Replay sealed Qdrant ReadViews through the updated signed DuckLake SQL entry points."""

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "qdrant_docs_recall", Path(__file__).with_name("test_vane_vortex_qdrant_docs_recall.py")
)
FIXTURE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(FIXTURE)
BASE, KEYED, MATRIX, PIN, R5, SIFT = (
    FIXTURE.BASE, FIXTURE.KEYED, FIXTURE.MATRIX, FIXTURE.PIN, FIXTURE.R5, FIXTURE.SIFT
)
query, require = FIXTURE.query, FIXTURE.require
DIMENSION = FIXTURE.DIMENSION
PHASES = ("before-tail-publication", "after-tail-publication")
VIEW_FIELDS = ("snapshot_id", "index_revision", "generations", "rows_by_source",
               "scan_files", "source_bytes", "artifact_bytes")


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def check_runtime(connection, control, expected_extension):
    [settings] = query(
        connection, "SELECT current_setting('threads') AS threads,"
        "current_setting('allow_unsigned_extensions') AS unsigned"
    )
    require(settings == control["settings"] == {"threads": 2, "unsigned": False}, "Runtime settings changed")
    [engine] = query(connection, "SELECT library_version, source_id FROM pragma_version()")
    require(engine == control["engine"], "Paired SQL runs used different engines")
    providers = query(
        connection,
        "SELECT extension_name, extension_version FROM duckdb_extensions() "
        "WHERE loaded AND extension_name IN ('ducklake','vortex') ORDER BY extension_name",
    )
    versions = {p["extension_name"]: p["extension_version"] for p in providers}
    previous = {p["extension_name"]: p["extension_version"] for p in control["providers"]}
    require(versions == {**previous, "ducklake": expected_extension} and versions["ducklake"] != previous["ducklake"],
            "Expected the updated DuckLake extension and the same Vortex file provider")
    return settings, engine, providers


def compare_sql(control, candidate):
    for key in VIEW_FIELDS:
        require(candidate[key] == control[key], f"Captured ReadView changed {key}")
    recovered = []
    unrestricted = 0
    for a, b in zip(control["queries"], candidate["queries"], strict=True):
        require((a["group"], a["query_id"]) == (b["group"], b["query_id"]), "Paired query changed")
        require(b["recall"] >= R5.MINIMUM_RECALL, f"SQL recall below the gate for {b['group']} {b['query_id']}")
        if a["group"] == "unfiltered":
            require(a["hits"] == b["hits"] and a["routes"]["ann_candidates"] == b["routes"]["ann_candidates"],
                    "Fully visible unrestricted result or candidate count changed")
            unrestricted += 1
        elif a["recall"] < R5.MINIMUM_RECALL:
            recovered.append(a["query_id"])
    require(candidate["groups"]["article"]["minimum_recall"] >= 0.9, "SQL did not reproduce native filtered recall")
    require(len(recovered) == control["groups"]["article"]["below_gate"],
            "SQL did not recover every previous filtered miss")
    return {"compared": len(candidate["queries"]), "unrestricted_equal": unrestricted, "recovered": recovered}


def search(connection, point, category):
    [result] = MATRIX.search(connection, point, R5.TOP_K, category, diagnostics=True)
    require(result["hits"] == MATRIX.search(connection, point, R5.TOP_K, category), "Ordinary SQL changed ranked hits")
    return result["hits"], json.loads(result["diagnostics"])


def visibility(connection, model, point, stable, scratch):
    head = BASE.head(connection)
    segments = head["reference"]["segments"]
    indexed = {
        file["id"]: f"B{i}" for i, segment in enumerate(segments, 1)
        for file in segment["reference"]["snapshot"]["files"]
    }
    old_hits, old_details = search(connection, point, "article")
    old_snapshot = old_details["native_capture"]["snapshot_id"]
    require(old_snapshot == stable["snapshot_id"], "Visibility starting snapshot changed")
    old, _ = R5.snapshot_rows(connection, old_snapshot, model, DIMENSION)
    old_versions = [old[hit["id"]] for hit in old_hits if R5.hit_source(old[hit["id"]], indexed) in {"B1", "B2"}]
    require(len(old_versions) >= 3, "Need three published article versions")
    deleted, flushed, inline = old_versions[:3]
    deleted_id = deleted["row"]["id"]
    flushed_row = dict(flushed["row"], embedding=point, category="recall-flushed", payload="replacement in F")
    inline_row = dict(inline["row"], embedding=point, category="recall-inline", payload="replacement in T")
    replaced_ids = {flushed_row["id"], inline_row["id"]}

    KEYED.mutate(connection, "r5-filter-flushed", [flushed_row], deletes=(deleted_id,))
    connection.execute("CALL ducklake_flush_inlined_data('lake',table_name=>'items')")
    KEYED.mutate(connection, "r5-filter-inline", [inline_row])

    current_model = {key: row for key, row in model.items() if key != deleted_id}
    current_model.update((row["id"], row) for row in (flushed_row, inline_row))
    ordinary, details = search(connection, point, None)
    snapshot = details["native_capture"]["snapshot_id"]
    current, files = R5.snapshot_rows(connection, snapshot, current_model, DIMENSION)
    require(snapshot > old_snapshot and details["generations"] == stable["generations"]
            and details["index_revision"] == stable["index_revision"], "Write advanced the published B generation")
    require(deleted_id not in current and all(current[old_id]["row_ref"] != old[old_id]["row_ref"]
                                                for old_id in replaced_ids), "Old physical versions are still visible")
    require(R5.hit_source(current[flushed_row["id"]], indexed) == "F"
            and R5.hit_source(current[inline_row["id"]], indexed) == "T",
            "Replacements did not land on distinct F/T routes")
    require({row["id"] for row in ordinary[:2]} == replaced_ids and len(ordinary) == R5.TOP_K,
            "Exact replacements did not win top-k together with B results")

    checks = []
    for category in (None, "article", flushed_row["category"], inline_row["category"], "recall-absent"):
        hits, detail = (ordinary, details) if category is None else search(connection, point, category)
        require(detail["native_capture"]["snapshot_id"] == snapshot
                and detail["generations"] == stable["generations"], "SQL used different versions of the mixed ReadView")
        routes = detail["routes"]
        require(routes["ann_calls"] == len(segments) and set(routes["indexed_files"]) == indexed.keys()
                and set(routes["scan_files"]) == files - indexed.keys() and routes["inline_rows"] == 1,
                "SQL lost a B, F, or T route after replacement")
        result = R5.check_hits(hits, current, point, category)
        ids = {hit["id"] for hit in hits}
        require(deleted_id not in ids, "Deleted native row escaped visibility filtering")
        if category == "article":
            require(ids.isdisjoint(replaced_ids), "Pre-replacement article row escaped visibility filtering")
        if category in (flushed_row["category"], inline_row["category"]):
            expected = flushed_row if category == flushed_row["category"] else inline_row
            require(ids == {expected["id"]} and routes["ann_candidates"] == 0, "Replacement used a stale ANN row")
        if category is None:
            require(routes["ann_candidates"] > 0, "Mixed query skipped ANN with visibility exclusions")
        if category == "recall-absent":
            require(not hits and routes["ann_candidates"] == 0, "Empty eligibility admitted an ANN candidate")
        checks.append({"category": category, **result, "ids": [hit["id"] for hit in hits], "routes": routes})
        MATRIX.SCRATCH.assert_released(scratch)
    return {"old_snapshot": old_snapshot, "snapshot": snapshot, "deleted": deleted_id,
            "flushed": flushed_row["id"], "inline": inline_row["id"], "checks": checks}


def exercise(args, scratch, report):
    root = args.proof_dir.resolve()
    control = json.loads((root / "report.json").read_text())
    rows, points, query_ids = FIXTURE.read_dataset(args.dataset)
    require(control["dataset_sha256"] == FIXTURE.DATASET_SHA256 and control["query_ids"] == query_ids,
            "Paired SQL runs used different corpus or query input")
    require(control["thread_environment"] == report["thread_environment"], "Paired SQL threads changed")
    [baseline] = [phase for phase in control["phases"] if phase["phase"] == args.phase]
    checkpoint = root / "checkpoints" / f"{args.phase}.ducklake"
    catalog_hash = digest(root / "metadata.ducklake")
    require(catalog_hash == digest(checkpoint), "Restore the corresponding catalog checkpoint before replay")
    report.update(catalog_sha256=catalog_hash, phase=args.phase, query_ids=query_ids)
    model = {row["id"]: row for row in rows}
    connection = BASE.connect(root, root / "extensions")
    try:
        settings, engine, providers = check_runtime(connection, control, args.ducklake_revision)
        report.update(settings=settings, engine=engine, providers=providers)
        candidate = SIFT.compare_phase(
            connection, args.phase, model, points, BASE.head(connection), report, scratch,
            baseline["rows_by_source"], dimension=DIMENSION, groups=FIXTURE.GROUPS,
        )
        report["paired"] = compare_sql(baseline, candidate)
        if args.visibility:
            require(args.phase == PHASES[1], "Use the B3 checkpoint for visibility mutations")
            report["visibility"] = visibility(connection, model, points[1], candidate, scratch)
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--proof-dir", required=True, type=Path)
    parser.add_argument("--phase", required=True, choices=PHASES)
    parser.add_argument("--ducklake-revision", required=True)
    parser.add_argument("--cpus", required=True, type=PIN.parse_cpus)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--visibility", action="store_true", help="Apply replacements to this disposable B3 fixture")
    args = parser.parse_args()
    require(os.environ.get("VANE_RUNNER") == "local" and not os.environ.get("LD_LIBRARY_PATH"),
            "Expected the clean local signed runtime")
    root = args.output_dir.resolve()
    root.mkdir(mode=0o700)
    scratch = root / "private"
    scratch.mkdir(mode=0o700)
    os.environ["TMPDIR"] = str(scratch)
    threads = PIN.thread_environment()
    report = {"status": "running", "affinity": args.cpus, "thread_environment": threads, "phases": []}
    try:
        with PIN.pinned_affinity(args.cpus):
            exercise(args, scratch, report)
        require(PIN.thread_environment() == threads, "Thread environment changed")
        report["status"] = "passed"
    except Exception as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
