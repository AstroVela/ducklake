#!/usr/bin/env python3
"""Measure static SPFresh recall on both sides of the preferred-owner limit."""

import argparse
from collections import Counter
import ctypes as ct
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys

SPEC = importlib.util.spec_from_file_location(
    "sparse_cap", Path(__file__).with_name("test_vane_vortex_spfresh_sparse_cap.py")
)
CAP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CAP)
BASE, MATRIX, PIN, R5, SIFT = CAP.BASE, CAP.MATRIX, CAP.PIN, CAP.R5, CAP.SIFT
require, query = CAP.require, CAP.query
OWNER_COUNTS = (64, 65, 128)


class ProbeStats(ct.Structure):
    _fields_ = [("direct_heads", ct.c_int32), ("checked_leaves", ct.c_uint32), ("posting_pages", ct.c_uint32)]


def posting_page_counts(artifact):
    with (artifact / "native" / "postings.bin").open("rb") as file:
        file.seek(16)
        directory = file.read(CAP.HEADS * CAP.POSTING_HEADER.size)
    stride = 4 + 4 * CAP.DIMENSION
    return [(offset + count * stride + 4095) // 4096
            for _, offset, count, _ in CAP.POSTING_HEADER.iter_unpack(directory)]


def first_distinct_owners(order, preferred):
    by_owner = {}
    for ordinal in order:
        by_owner.setdefault(preferred[ordinal], ordinal)
        if len(by_owner) == max(OWNER_COUNTS):
            return list(by_owner.values())
    raise ValueError("Not enough distinct owners")


def make_cases(visible, row_ids, memberships, pages, anchor):
    preferred = [min(owners, key=lambda head: (pages[head], head)) for owners in memberships]
    distances = [MATRIX.score(visible[row]["row"], anchor) for row in row_ids]
    clustered = first_distinct_owners(sorted(range(CAP.ROWS), key=lambda i: (distances[i], row_ids[i])), preferred)
    cluster_rows = set(clustered)
    dispersed = first_distinct_owners(sorted(
        (i for i in range(CAP.ROWS) if i not in cluster_rows),
        key=lambda i: (hashlib.sha256(b"sift-owner-boundary:" + row_ids[i].to_bytes(4, "little")).digest(), row_ids[i]),
    ), preferred)
    cases = {}
    for shape, ordinals in (("clustered", clustered), ("dispersed", dispersed)):
        for count in OWNER_COUNTS:
            allowed = ordinals[:count]
            owners = {preferred[i] for i in allowed}
            require(len(owners) == count, "Wrong preferred-owner count")
            cases[f"{shape}-{count}"] = {
                "allowed": allowed,
                "preferred": sorted(owners),
                "eligible": sorted({head for i in allowed for head in memberships[i]}),
                "mean_anchor_distance": sum(distances[i] for i in allowed) / count,
            }
    return cases


def native_worker(plan_path, output):
    plan = json.loads(plan_path.read_text())
    require(sorted(os.sched_getaffinity(0)) == plan["affinity"], "Native replay affinity changed")
    u32, void, charp = ct.c_uint32, ct.c_void_p, ct.c_char_p
    bp, fp, ip = ct.POINTER(ct.c_uint8), ct.POINTER(ct.c_float), ct.POINTER(ct.c_int32)
    library = ct.CDLL(plan["library"])
    library.vortex_spfresh_open.argtypes = [charp, u32, u32, u32, ct.POINTER(void), charp]
    library.vortex_spfresh_close.argtypes = [void]
    library.vortex_spfresh_close.restype = None
    library.vortex_spfresh_owner_boundary_search.argtypes = [
        void, fp, u32, u32, bp, u32, bp, u32, bp, ip, ip, ip, fp, ct.POINTER(ProbeStats), charp,
    ]
    error, handle = ct.create_string_buffer(1024), void()
    require(library.vortex_spfresh_open(os.fsencode(plan["root"]), CAP.DIMENSION, CAP.ROWS, CAP.PAGES,
                                      ct.byref(handle), error) == 0, error.value.decode())
    groups = {}
    try:
        for name, case in plan["cases"].items():
            allowed = CAP.bitmap(CAP.ROWS, case["allowed"])
            eligible = CAP.bitmap(CAP.HEADS, case["eligible"])
            row_bits = (ct.c_uint8 * len(allowed)).from_buffer_copy(allowed)
            head_bits = (ct.c_uint8 * len(eligible)).from_buffer_copy(eligible)
            samples = []
            for point in plan["points"]:
                evaluated = (ct.c_uint8 * len(eligible))()
                shortlist, posting_ids = (ct.c_int32 * CAP.PROBES)(), (ct.c_int32 * CAP.PROBES)()
                ids, distances, stats = (ct.c_int32 * R5.TOP_K)(), (ct.c_float * R5.TOP_K)(), ProbeStats()
                status = library.vortex_spfresh_owner_boundary_search(
                    handle, (ct.c_float * CAP.DIMENSION)(*point), CAP.DIMENSION, R5.TOP_K,
                    row_bits, len(allowed), head_bits, CAP.HEADS, evaluated, shortlist, posting_ids,
                    ids, distances, ct.byref(stats), error,
                )
                require(status == 0, error.value.decode())
                require(all(-1 <= i < CAP.ROWS for i in ids), "Native search returned an invalid row ordinal")
                require(all(-1 <= i < CAP.HEADS for i in list(shortlist) + list(posting_ids)),
                        "Native search returned an invalid head ordinal")
                samples.append({
                    "direct_heads": stats.direct_heads,
                    "checked_leaves": stats.checked_leaves,
                    "posting_pages": stats.posting_pages,
                    "posting_ids": [i for i in posting_ids if i >= 0],
                    "shortlist": [i for i in shortlist if i >= 0],
                    "evaluated": bytes(evaluated).hex(),
                    "hits": [[i, d] for i, d in zip(ids, distances, strict=True) if i >= 0],
                })
            groups[name] = samples
    finally:
        library.vortex_spfresh_close(handle)
    output.write_text(json.dumps(groups) + "\n")


def evaluate_case(case, raw, points, visible, row_ids, memberships, pages, nonempty):
    allowed = set(case["allowed"])
    eligible, preferred = set(case["eligible"]), case["preferred"]
    picked = {row_ids[i]: visible[row_ids[i]] for i in allowed}
    ordinals = {row_ids[i]: i for i in allowed}
    indexed = {entry["row_ref"]["file_id"]: "B1" for entry in picked.values()}
    direct = len(preferred) <= CAP.PROBES
    outcomes = []
    for qid, (point, sample) in enumerate(zip(points, raw, strict=True)):
        require(sample["direct_heads"] == (len(preferred) if direct else -1), "Wrong native routing at owner limit")
        checked = sample["checked_leaves"]
        require(checked == 0 if direct else 0 < checked <= CAP.MAX_CHECK, "Wrong BKT checked-leaf budget")
        shortlist = preferred if direct else sample["shortlist"]
        evaluated = set(preferred)
        if not direct:
            bits = bytes.fromhex(sample["evaluated"])
            evaluated = {i for i in eligible if bits[i // 8] & (1 << (i % 8))}
        require(len(set(shortlist)) == len(shortlist) <= CAP.PROBES and set(shortlist) <= evaluated,
                "Head shortlist differs from eligibility trace")
        postings = [i for i in shortlist if i in nonempty]
        require(postings == sample["posting_ids"], "Replayed head shortlist differs from actual ordered postings")
        require(sample["posting_pages"] == sum(pages[i] for i in postings), "Native posting page count differs")

        hits = []
        seen = set()
        for ordinal, distance in sample["hits"]:
            require(ordinal in allowed and ordinal not in seen, "Native search returned a filtered or duplicate row")
            row = row_ids[ordinal]
            require(distance == MATRIX.score(picked[row]["row"], point), "Native distance differs from visible Float32 row")
            hits.append({"id": row, "distance": distance})
            seen.add(ordinal)
        require(sample["hits"] == sorted(sample["hits"], key=lambda hit: (hit[1], hit[0])), "Native hits out of order")
        missing = SIFT.missing_neighbors(hits, picked, point, None, indexed)
        for row in missing["missed_nearer_rows"] + missing["omitted_cutoff_rows"]:
            owners = memberships[ordinals[row["id"]]]
            if owners.isdisjoint(evaluated):
                row["routing_stage"] = "eligibility_not_evaluated"
            elif owners.isdisjoint(shortlist):
                row["routing_stage"] = "not_shortlisted"
            else:
                row["routing_stage"] = "posting_refinement"
        deficit = len(missing["missed_nearer_rows"]) + missing["unfilled_cutoff_slots"]
        recall = (R5.TOP_K - deficit) / R5.TOP_K
        require(not direct or recall == 1.0, "64 preferred owners failed the direct-route positive control")
        outcomes.append({
            "query_id": qid, "recall": recall, "hits": hits, "checked_leaves": checked,
            "evaluated_eligible_heads": 0 if direct else len(evaluated), "shortlisted_heads": len(shortlist),
            "postings": len(postings), "posting_pages": sample["posting_pages"], **missing,
        })
    return outcomes


def summarize(samples):
    below = [sample for sample in samples if sample["recall"] < R5.MINIMUM_RECALL]
    return {
        "queries": len(samples), "min_recall": min(s["recall"] for s in samples),
        "mean_recall": sum(s["recall"] for s in samples) / len(samples),
        "below_gate": len(below), "at_cap": sum(s["checked_leaves"] == CAP.MAX_CHECK for s in samples),
        "filled_posting_budget": sum(s["postings"] == CAP.PROBES for s in samples),
        "below_gate_at_cap": sum(s["checked_leaves"] == CAP.MAX_CHECK for s in below),
        "below_gate_full_postings": sum(s["postings"] == CAP.PROBES for s in below),
        "ranges": {key: [min(s[key] for s in samples), max(s[key] for s in samples)]
                   for key in ("checked_leaves", "evaluated_eligible_heads", "shortlisted_heads", "postings", "posting_pages")},
        "below_gate_missing_nearer_by_stage": dict(Counter(
            row["routing_stage"] for s in below for row in s["missed_nearer_rows"]
        )),
        "below_gate_cutoff_deficit": sum(s["unfilled_cutoff_slots"] for s in below),
        "below_gate_omitted_cutoff_by_stage": dict(Counter(
            row["routing_stage"] for s in below for row in s["omitted_cutoff_rows"]
        )),
    }


def exercise(args, report):
    root = args.proof_dir.resolve()
    output = args.output_dir.resolve()
    control = json.loads((root / "report.json").read_text())
    require(control["affinity"] == args.cpus and control["thread_environment"] == PIN.thread_environment(),
            "Control changed CPU affinity or thread environment")
    [phase] = control["phases"]
    rows, points, _ = CAP.fixture(args.data_dir)
    with BASE.connect(root, output / "extensions") as con:
        [settings] = query(con, "SELECT current_setting('threads') AS threads,"
                               "current_setting('allow_unsigned_extensions') AS unsigned")
        require(settings == control["settings"] == {"threads": 2, "unsigned": False}, "Signed runtime settings changed")
        versions = dict(con.execute(
            "SELECT extension_name,extension_version FROM duckdb_extensions() "
            "WHERE loaded AND extension_name IN ('ducklake','vortex')"
        ).fetchall())
        previous = {p["extension_name"]: p["extension_version"] for p in control["providers"]}
        require(versions == {**previous, "ducklake": args.ducklake_revision}, "Wrong installed providers")
        head = BASE.head(con)
        [segment] = head["reference"]["segments"]
        generation = segment["reference"]["generation"]["generation"]
        signature = BASE.signature(segment)
        [diagnostic] = MATRIX.search(con, points[0], R5.TOP_K, diagnostics=True)
        details = json.loads(diagnostic["diagnostics"])
        capture = details["native_capture"]
        snapshot = capture["snapshot_id"]
        require(snapshot == details["snapshot_id"] == phase["snapshot_id"] and capture["visible_rows"] == CAP.ROWS
                and [generation] == details["generations"] == phase["generations"]
                and head["revision"] == details["index_revision"] == phase["index_revision"],
                "Expected the original sealed ReadView")
        visible, _ = R5.snapshot_rows(con, snapshot, {row["id"]: row for row in rows}, CAP.DIMENSION)
        artifact = Path(segment["root"]) / generation / "artifacts/spfresh"
        row_ids, owners, nonempty, max_pages = CAP.membership(artifact, visible)
        pages = posting_page_counts(artifact)
        require(len(pages) == CAP.HEADS and max(pages) == max_pages == CAP.PAGES, "Wrong sealed posting page limit")
        cases = make_cases(visible, row_ids, owners, pages, points[0])
        plan = output / "native-plan.json"
        plan.write_text(json.dumps({
            "library": str(args.library.resolve()), "root": str(artifact / "native"), "affinity": args.cpus,
            "points": points, "cases": cases,
        }) + "\n")
        worker = [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "--native-worker", str(plan)]
        native, repeat = output / "native-report.json", output / "native-repeat.json"
        for path in (native, repeat):
            subprocess.run(worker + [str(path)], check=True)
        require(native.read_bytes() == repeat.read_bytes(), "Reopening the same native generation changed the trace")
        require(BASE.head(con) == head and BASE.signature(segment) == signature, "The sealed generation changed")

    raw = json.loads(native.read_text())
    report.update(snapshot_id=snapshot, index_revision=head["revision"], generation=generation, signed_providers=versions,
                  settings=settings, signature=signature, native_sha256=hashlib.sha256(native.read_bytes()).hexdigest())
    report["groups"] = {}
    for name, case in cases.items():
        samples = evaluate_case(case, raw[name], points, visible, row_ids, owners, pages, nonempty)
        report["groups"][name] = {
            "allowed_rows": [row_ids[i] for i in case["allowed"]], "preferred_heads": case["preferred"],
            "eligible_heads": len(case["eligible"]), "mean_anchor_distance": case["mean_anchor_distance"],
            **summarize(samples), "samples": samples,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("data-dir", "proof-dir", "output-dir", "library"):
        parser.add_argument("--" + flag, required=True, type=Path)
    parser.add_argument("--ducklake-revision", required=True)
    parser.add_argument("--cpus", required=True, type=PIN.parse_cpus)
    args = parser.parse_args()
    require(os.environ.get("VANE_RUNNER") == "local" and not os.environ.get("LD_LIBRARY_PATH"),
            "Expected the clean local signed runtime")
    output = args.output_dir.resolve()
    output.mkdir(mode=0o700)
    scratch = output / "private"
    scratch.mkdir(mode=0o700)
    os.environ["TMPDIR"] = str(scratch)
    report = {"status": "running", "affinity": args.cpus, "thread_environment": PIN.thread_environment()}
    try:
        with PIN.pinned_affinity(args.cpus):
            exercise(args, report)
        require(PIN.thread_environment() == report["thread_environment"], "Thread environment changed")
        below = sum(group["below_gate"] for group in report["groups"].values())
        report.update(status="below_recall_gate" if below else "passed", below_gate=below)
        return int(bool(below))
    except Exception as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--native-worker":
        native_worker(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        raise SystemExit(main())
