#!/usr/bin/env python3
"""Qualify sparse static SPFresh searches that spend the existing BKT budget."""

import argparse
import ctypes as ct
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import struct
import subprocess
import sys

import numpy as np

SPEC = importlib.util.spec_from_file_location(
    "siftsmall_recall", Path(__file__).with_name("test_vane_vortex_siftsmall_recall.py")
)
SIFT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SIFT)
BASE, KEYED, MATRIX, PIN, R5 = SIFT.BASE, SIFT.KEYED, SIFT.MATRIX, SIFT.PIN, SIFT.R5
require, query = SIFT.require, SIFT.query

DIMENSION = 128
ROWS = 30_000
QUERIES = 24
POSITIVES = 16
HEADS = 5040
MAX_CHECK = 4096
PROBES = 64
PAGES = 12
GROUPS = (("unfiltered", None), ("clustered", "clustered"), ("dispersed", "dispersed"))
TRAIN_SHA = "3908d02b0285ccc7fa708a928572eabf4b30780851237266439a0d6ee9e60302"
QUERY_SHA = "95d4c3f52d4e4792254f9e0ad0cd51768f1f7f7f723f2d6c44b3262893271f3b"
POSTING_HEADER = struct.Struct("<iHiH")


def read_input(path, count, expected_sha):
    size = count * DIMENSION * 4
    with path.open("rb") as stream:
        data = stream.read(size + 1)
    require(len(data) == size and hashlib.sha256(data).hexdigest() == expected_sha, f"Wrong input {path.name}")
    values = np.frombuffer(data, dtype="<f4").reshape(count, DIMENSION)
    require(np.isfinite(values).all() and (values >= 0).all() and (values <= 255).all()
            and (values == np.floor(values)).all(), f"Invalid SIFT descriptors in {path.name}")
    return values


def fixture(data):
    base = read_input(data / "train-30000.raw", ROWS, TRAIN_SHA)
    points = read_input(data / "test-24.raw", QUERIES, QUERY_SHA)
    # All squared sums are exact Float32 integers at this dimension and value range.
    delta = base.astype(np.int32) - points[0].astype(np.int32)
    distance = np.sum(delta * delta, axis=1, dtype=np.int32)
    clustered = {int(i) for i in np.argsort(distance, kind="stable")[:POSITIVES]}
    dispersed = set(sorted(
        (i for i in range(ROWS) if i not in clustered),
        key=lambda i: hashlib.sha256(b"sift-sparse-cap:" + i.to_bytes(4, "little")).digest(),
    )[:POSITIVES])
    labels = {**dict.fromkeys(clustered, "clustered"), **dict.fromkeys(dispersed, "dispersed")}
    rows = [{"id": i, "embedding": vector, "category": labels.get(i, "other"), "payload": f"sift-{i}"}
            for i, vector in enumerate(base.tolist())]
    return rows, points.tolist(), {"clustered": sorted(clustered), "dispersed": sorted(dispersed)}


def bitmap(count, indices):
    bits = bytearray((count + 7) // 8)
    for i in indices:
        bits[i // 8] |= 1 << (i % 8)
    return bytes(bits)


def membership(artifact, visible):
    mapping = (artifact / "rows.bin").read_bytes()
    require(struct.unpack_from("<8sQ", mapping) == (b"VXSFROW1", ROWS)
            and len(mapping) == 16 + ROWS * 16, "Wrong sealed row map")
    by_address = {}
    for row_id, entry in visible.items():
        ref = entry["row_ref"]
        require(ref["kind"] == "file", "Expected file rows in the sealed B")
        by_address[(ref["file_id"], ref["row_offset"])] = row_id
    row_ids = [by_address[address] for address in struct.iter_unpack("<QQ", mapping[16:])]
    require(len(set(row_ids)) == len(visible) == ROWS, "The native row map differs from the ReadView")

    native = artifact / "native"
    heads = [head for (head,) in struct.iter_unpack("<Q", (native / "head_ids.bin").read_bytes())]
    require(len(heads) == len(set(heads)) == HEADS and max(heads) < ROWS, "Wrong native head count or IDs")
    data = (native / "postings.bin").read_bytes()
    nheads, nrows, dim, header_pages = struct.unpack_from("<4i", data)
    require((nheads, nrows, dim) == (HEADS, ROWS, DIMENSION), "Wrong sealed posting shape")
    require(16 + HEADS * POSTING_HEADER.size <= header_pages * 4096 <= len(data), "Wrong posting header length")
    stride = 4 + 4 * DIMENSION
    owners = [set() for _ in row_ids]
    nonempty = set()
    posting_pages = []
    for i, head_id in enumerate(heads):
        page, offset, count, pages = POSTING_HEADER.unpack_from(data, 16 + i * POSTING_HEADER.size)
        begin = (header_pages + page) * 4096
        require(page >= 0 and offset < 4096 and count >= 0 and pages <= PAGES
                and offset + count * stride <= pages * 4096 and begin + pages * 4096 <= len(data),
                "Invalid sealed posting extent")
        posting_pages.append(pages)
        if count:
            nonempty.add(i)
        owners[head_id].add(i)
        for j in range(count):
            [member] = struct.unpack_from("<i", data, begin + offset + j * stride)
            require(0 <= member < ROWS, "Invalid posting row ID")
            owners[member].add(i)
    require(all(owners), "Sealed generation has unmapped native IDs")
    return row_ids, owners, nonempty, max(posting_pages)


def native_worker(plan_path):
    plan = json.loads(plan_path.read_text())
    require(sorted(os.sched_getaffinity(0)) == plan["affinity"], "Native replay affinity changed")
    u32, void, charp = ct.c_uint32, ct.c_void_p, ct.c_char_p
    bp, fp, ip = ct.POINTER(ct.c_uint8), ct.POINTER(ct.c_float), ct.POINTER(ct.c_int32)
    library = ct.CDLL(plan["library"])
    library.vortex_spfresh_open.argtypes = [charp, u32, u32, u32, ct.POINTER(void), charp]
    library.vortex_spfresh_close.argtypes = [void]
    library.vortex_spfresh_close.restype = None
    library.vortex_spfresh_sparse_cap_search.argtypes = [
        void, fp, u32, u32, bp, u32, bp, u32, bp, ip, ip, fp, ct.POINTER(u32), ct.POINTER(u32), charp,
    ]
    error = ct.create_string_buffer(1024)
    handle = void()
    require(library.vortex_spfresh_open(os.fsencode(plan["root"]), DIMENSION, ROWS, PAGES, ct.byref(handle), error) == 0,
            error.value.decode())
    results = {}
    try:
        for group, bitmaps in plan["masks"].items():
            row_mask, head_mask = [None if value is None else bytes.fromhex(value) for value in bitmaps]
            allowed = None if row_mask is None else (ct.c_uint8 * len(row_mask)).from_buffer_copy(row_mask)
            eligible = None if head_mask is None else (ct.c_uint8 * len(head_mask)).from_buffer_copy(head_mask)
            queries = []
            for point in plan["points"]:
                evaluated = (ct.c_uint8 * ((HEADS + 7) // 8))()
                shortlist = (ct.c_int32 * PROBES)()
                ids = (ct.c_int32 * R5.TOP_K)()
                distances = (ct.c_float * R5.TOP_K)()
                checked, postings = u32(), u32()
                status = library.vortex_spfresh_sparse_cap_search(
                    handle, (ct.c_float * DIMENSION)(*point), DIMENSION, R5.TOP_K,
                    allowed, len(row_mask) if row_mask is not None else 0, eligible, HEADS,
                    evaluated, shortlist, ids, distances, ct.byref(checked), ct.byref(postings), error,
                )
                require(status == 0, error.value.decode())
                require(all(-1 <= i < ROWS for i in ids), "Native search returned an invalid ID")
                queries.append({
                    "checked_leaves": checked.value, "postings": postings.value,
                    "evaluated": bytes(evaluated).hex(), "shortlist": [i for i in shortlist if i >= 0],
                    "hits": [[i, d] for i, d in zip(ids, distances, strict=True) if i >= 0],
                })
            results[group] = queries
    finally:
        library.vortex_spfresh_close(handle)
    plan_path.with_name("native-report.json").write_text(json.dumps(results) + "\n")


def replay(args, report, phase, artifact, visible, points, groups):
    ids, owners, nonempty, largest_posting = membership(artifact, visible)
    ordinals = {row_id: i for i, row_id in enumerate(ids)}
    indexed = {entry["row_ref"]["file_id"]: "B1" for entry in visible.values()}
    masks = {}
    eligible_heads = {}
    for group, category in GROUPS:
        if category is None:
            masks[group] = (None, None)
            continue
        allowed = {ordinals[i] for i in groups[group]}
        eligible_heads[group] = {head for i in allowed for head in owners[i]}
        masks[group] = bitmap(ROWS, allowed).hex(), bitmap(HEADS, eligible_heads[group]).hex()

    directory = args.output_dir.resolve()
    plan = directory / "native-plan.json"
    plan.write_text(json.dumps({
        "library": str(args.library.resolve()), "root": str(artifact / "native"),
        "affinity": args.cpus, "points": points, "masks": masks,
    }) + "\n")
    subprocess.run([sys.executable, "-I", "-B", str(Path(__file__).resolve()), "--native-worker", str(plan)], check=True)
    native = json.loads(plan.with_name("native-report.json").read_text())
    outcomes = {name: [] for name, _ in GROUPS}

    for sample in phase["queries"]:
        group, qid = sample["group"], sample["query_id"]
        traced = native[group][qid]
        expected = [(hit["id"], hit["distance"]) for hit in sample["hits"]]
        actual = [(ids[ordinal], distance) for ordinal, distance in traced["hits"]]
        require(len(actual) == len(set(actual)) == sample["routes"]["ann_candidates"]
                and sorted(actual) == sorted(expected), "Native replay did not reproduce the SQL candidate rows and distances")
        require(traced["postings"] <= PROBES, "Native replay exceeded the posting limit")
        checked = traced["checked_leaves"]
        sample.update(checked_leaves=checked, selected_postings=traced["postings"])
        if group != "unfiltered":
            require(sample["eligible_rows"] == POSITIVES and 0 < checked <= MAX_CHECK, "Wrong sparse input or check budget")
            shortlist = set(traced["shortlist"])
            require(shortlist <= eligible_heads[group] and len(shortlist & nonempty) == traced["postings"],
                    "Replayed shortlist did not match native posting selection")
            evaluated_bits = bytes.fromhex(traced["evaluated"])
            evaluated = {i for i in eligible_heads[group] if evaluated_bits[i // 8] & (1 << (i % 8))}
            require(shortlist <= evaluated, "Shortlisted heads were not tested for eligibility")
            if sample["recall"] < 1:
                miss = SIFT.missing_neighbors(sample["hits"], visible, points[qid], group, indexed)
                for row in miss["missed_nearer_rows"] + miss["omitted_cutoff_rows"]:
                    memberships = owners[ordinals[row["id"]]]
                    if memberships.isdisjoint(evaluated):
                        row["routing_stage"] = "eligibility_not_evaluated"
                    elif memberships.isdisjoint(shortlist):
                        row["routing_stage"] = "not_shortlisted"
                    else:
                        row["routing_stage"] = "posting_refinement"
                sample.update(miss)
        outcomes[group].append(sample)

    report["native"] = {"heads": HEADS, "largest_posting_pages": largest_posting,
                        "eligible_heads": {key: len(value) for key, value in eligible_heads.items()}, "groups": {}}
    for name, category in GROUPS:
        samples = outcomes[name]
        capped = [sample for sample in samples if sample["checked_leaves"] == MAX_CHECK]
        require(category is None or capped, f"{name} did not exercise the check boundary")
        recalls = [sample["recall"] for sample in capped]
        report["native"]["groups"][name] = {
            "min_checked": min(sample["checked_leaves"] for sample in samples),
            "max_checked": max(sample["checked_leaves"] for sample in samples),
            "max_postings": max(sample["selected_postings"] for sample in samples),
            "at_cap": len(capped), "at_cap_with_hits": sum(bool(sample["hits"]) for sample in capped),
            "minimum_at_cap": min(recalls, default=None), "mean_at_cap": sum(recalls) / len(recalls) if capped else None,
        }
    require(any(report["native"]["groups"][name]["at_cap_with_hits"] for name in groups),
            "No capped sparse query returned a real match")


def exercise(args, report, scratch):
    rows, points, groups = fixture(args.data_dir)
    report["positive_ids"] = groups
    model = {r["id"]: r for r in rows}
    root = args.output_dir.resolve()
    connection = MATRIX.bootstrap(root, DIMENSION)
    try:
        [settings] = query(connection, "SELECT current_setting('threads') AS threads,"
                         "current_setting('allow_unsigned_extensions') AS unsigned")
        require(settings == {"threads": 2, "unsigned": False}, "Expected two SQL threads and signed extensions")
        providers = query(connection, "SELECT extension_name,extension_version FROM duckdb_extensions() "
                          "WHERE loaded AND extension_name IN ('ducklake','vortex') ORDER BY extension_name")
        versions = {p["extension_name"]: p["extension_version"] for p in providers}
        require(set(versions) == {"ducklake", "vortex"} and versions["ducklake"] == args.ducklake_revision,
                "Wrong signed DuckLake/Vortex build")
        report.update(settings=settings, providers=providers)
        for start in range(0, ROWS, 4000):
            end = min(start + 4000, ROWS)
            for first in range(start, end, 256):
                KEYED.mutate(connection, f"sift-cap-{first}", rows[first:min(first + 256, end)])
            connection.execute("CALL ducklake_flush_inlined_data('lake',table_name=>'items')")
        MATRIX.append_segment(connection, root, "sift-cap", DIMENSION)
        head = BASE.head(connection)
        [segment] = head["reference"]["segments"]
        artifact = Path(segment["root"]) / segment["reference"]["generation"]["generation"] / "artifacts/spfresh"
        signature = BASE.signature(segment)
        print(f"Published {ROWS} rows on one sealed B", flush=True)
        phase = SIFT.compare_phase(
            connection, "sealed-sift", model, points, head, report, scratch, {"B1": ROWS},
            dimension=DIMENSION, groups=GROUPS,
        )
        visible, _ = R5.snapshot_rows(connection, phase["snapshot_id"], model, DIMENSION)
        phase["vector_bytes"] = ROWS * DIMENSION * 4
        require(all(0 < phase[k] <= R5.BUDGET for k in ("source_bytes", "artifact_bytes", "vector_bytes")),
                "The sealed ReadView exceeded an existing byte limit")
        require(BASE.head(connection) == head and BASE.signature(segment) == signature, "The sealed generation changed")
    finally:
        connection.close()
    replay(args, report, phase, artifact, visible, points, groups)
    require(BASE.signature(segment) == signature, "The native replay changed the sealed generation")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--library", required=True, type=Path)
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
    report = {"status": "running", "affinity": args.cpus, "thread_environment": threads,
              "min_recall": R5.MINIMUM_RECALL, "input_sha256": [TRAIN_SHA, QUERY_SHA], "phases": []}
    try:
        with PIN.pinned_affinity(args.cpus):
            exercise(args, report, scratch)
        require(PIN.thread_environment() == threads, "Thread environment changed")
        below = sum(group["below_gate"] for group in report["phases"][0]["groups"].values())
        report.update(status="below_recall_gate" if below else "passed", below_gate=below)
        return int(bool(below))
    except Exception as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--native-worker":
        native_worker(Path(sys.argv[2]))
    else:
        raise SystemExit(main())
