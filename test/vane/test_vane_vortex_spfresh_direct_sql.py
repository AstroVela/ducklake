#!/usr/bin/env python3
"""Verify signed DuckLake SQL on a reopened sparse-filter control generation."""

import argparse
import importlib.util
import json
import os
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "sparse_cap", Path(__file__).with_name("test_vane_vortex_spfresh_sparse_cap.py")
)
CAP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CAP)
BASE, PIN, R5, SIFT = CAP.BASE, CAP.PIN, CAP.R5, CAP.SIFT
query, require = CAP.query, CAP.require

VIEW_FIELDS = ("snapshot_id", "index_revision", "generations", "rows_by_source",
               "scan_files", "source_bytes", "artifact_bytes")


def compare_sql(control, candidate):
    for field in VIEW_FIELDS:
        require(candidate[field] == control[field], f"Captured ReadView changed {field}")
    for before, after in zip(control["queries"], candidate["queries"], strict=True):
        group, query_id = before["group"], before["query_id"]
        require((group, query_id) == (after["group"], after["query_id"]), "Paired query changed")
        require(after["recall"] == 1.0, f"{group} query {query_id} did not return the exact top-k")
        if group == "unfiltered":
            require(after["hits"] == before["hits"] and after["routes"] == before["routes"],
                    "Unfiltered ranked hits or route counters changed")
        else:
            require(before["checked_leaves"] == CAP.MAX_CHECK and before["eligible_rows"] == CAP.POSITIVES,
                    "Control did not use the sparse-filter budget boundary")
            require(after["eligible_rows"] == CAP.POSITIVES and after["routes"]["ann_candidates"] == R5.TOP_K,
                    "Candidate did not search the same sparse population inside the sealed B")


def exercise(args, scratch, report):
    root = args.proof_dir.resolve()
    control = json.loads((root / "report.json").read_text())
    require(control["status"] == "below_recall_gate", "Expected the signed sparse-cap control")
    require(control["affinity"] == report["affinity"] and control["thread_environment"] == report["thread_environment"],
            "Paired affinity or thread environment changed")
    [baseline] = control["phases"]
    rows, points, _ = CAP.fixture(args.data_dir)
    model = {row["id"]: row for row in rows}
    with BASE.connect(root, args.output_dir.resolve() / "extensions") as connection:
        [settings] = query(connection, "SELECT current_setting('threads') AS threads,"
                           "current_setting('allow_unsigned_extensions') AS unsigned")
        require(settings == control["settings"] == {"threads": 2, "unsigned": False}, "Runtime settings changed")
        providers = query(connection, "SELECT extension_name,extension_version FROM duckdb_extensions() "
                          "WHERE loaded AND extension_name IN ('ducklake','vortex') ORDER BY extension_name")
        versions = {p["extension_name"]: p["extension_version"] for p in providers}
        previous = {p["extension_name"]: p["extension_version"] for p in control["providers"]}
        require(versions == {**previous, "ducklake": args.ducklake_revision} and versions["ducklake"] != previous["ducklake"],
                "Expected the updated signed DuckLake extension and the same file provider")
        head = BASE.head(connection)
        [segment] = head["reference"]["segments"]
        signature = BASE.signature(segment)
        report.update(settings=settings, providers=providers, signature=signature)
        candidate = SIFT.compare_phase(
            connection, baseline["phase"], model, points, head, report, scratch, {"B1": CAP.ROWS},
            dimension=CAP.DIMENSION, groups=CAP.GROUPS,
        )
        compare_sql(baseline, candidate)
        require(BASE.head(connection) == head and BASE.signature(segment) == signature,
                "The sealed generation changed")
        report.update(control_groups=baseline["groups"], compared=len(candidate["queries"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--proof-dir", required=True, type=Path, help="Disposable copy of the #114 control checkpoint")
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--ducklake-revision", required=True)
    parser.add_argument("--cpus", required=True, type=PIN.parse_cpus)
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
        require(threads == PIN.thread_environment(), "Thread environment changed")
        report["status"] = "passed"
    except Exception as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
