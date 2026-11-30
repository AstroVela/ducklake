#!/usr/bin/env python3
"""Replay two static SPFresh head selection policies on the fixed Qdrant ReadView."""

import argparse
from contextlib import ExitStack
import ctypes
import importlib.util
import json
import math
import os
from pathlib import Path
import struct

SPEC = importlib.util.spec_from_file_location(
    "qdrant_docs", Path(__file__).with_name("test_vane_vortex_qdrant_docs_recall.py")
)
FIXTURE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(FIXTURE)
BASE, MATRIX, PIN, R5, require = FIXTURE.BASE, FIXTURE.MATRIX, FIXTURE.PIN, FIXTURE.R5, FIXTURE.require

DIMENSION = FIXTURE.DIMENSION
MAX_CHECK = 4096
HEADS = 64
PAGES = 12
PAGE_BYTES = 4096
STRIDE = 4 + DIMENSION * 4
PREFIX = struct.Struct("<4i")
POSTING = struct.Struct("<iHiH")


def library(path):
    lib = ctypes.CDLL(str(path.resolve()))
    u32, opaque, text = ctypes.c_uint32, ctypes.c_void_p, ctypes.c_char_p
    bit_pointer = ctypes.POINTER(ctypes.c_uint8)
    float_pointer = ctypes.POINTER(ctypes.c_float)
    lib.vortex_spfresh_open.argtypes = [text, u32, u32, u32, ctypes.POINTER(opaque), text]
    lib.vortex_spfresh_close.argtypes = [opaque]
    lib.vortex_spfresh_close.restype = None
    lib.vortex_spfresh_replay_search.argtypes = [
        opaque, float_pointer, u32, u32, u32, u32, u32,
        bit_pointer, u32, bit_pointer, u32, u32,
        ctypes.POINTER(ctypes.c_int32), float_pointer, ctypes.POINTER(u32), ctypes.POINTER(u32), text,
    ]
    return lib


def bitmap(count, ids):
    bits = (ctypes.c_uint8 * ((count + 7) // 8))()
    for i in ids:
        bits[i // 8] |= 1 << (i % 8)
    return bits


class Segment:
    def __init__(self, proof, name, physical, lib, cleanup):
        indexes = proof / "indexes"
        ref = json.loads((indexes / f"{name}.json").read_text())
        root = indexes / ref["generation"]["generation"] / "artifacts/spfresh"
        native = root / "native"
        mapping = (root / "rows.bin").read_bytes()
        magic, count = struct.unpack_from("<8sQ", mapping)
        require(magic == b"VXSFROW1" and len(mapping) == 16 + count * 16, "Wrong row map")
        self.ids = [physical[address] for address in struct.iter_unpack("<QQ", mapping[16:])]
        require(len({row["id"] for row in self.ids}) == count, "Duplicate mapped row")
        allowed = {i for i, row in enumerate(self.ids) if row["category"] == "article"}
        self.row_mask = bitmap(count, allowed)

        blob = (native / "postings.bin").read_bytes()
        heads, rows, dimension, header_pages = PREFIX.unpack_from(blob)
        require(0 < heads <= MAX_CHECK and rows == count and dimension == DIMENSION, "Wrong posting shape")
        require(
            PREFIX.size + heads * POSTING.size <= header_pages * PAGE_BYTES <= len(blob),
            "Wrong posting header pages",
        )
        head_ids = [row[0] for row in struct.iter_unpack("<Q", (native / "head_ids.bin").read_bytes())]
        require(len(head_ids) == len(set(head_ids)) == heads and all(i < rows for i in head_ids), "Wrong head IDs")
        covered = set(head_ids)
        eligible_heads = set()
        for i, head in enumerate(head_ids):
            page, offset, length, pages = POSTING.unpack_from(blob, PREFIX.size + i * POSTING.size)
            page_start = (header_pages + page) * PAGE_BYTES
            require(
                page >= 0 and 0 <= offset < PAGE_BYTES and 0 <= length and pages <= PAGES
                and offset + length * STRIDE <= pages * PAGE_BYTES and page_start + pages * PAGE_BYTES <= len(blob),
                "Wrong posting page budget",
            )
            start = page_start + offset
            members = {struct.unpack_from("<i", blob, start + j * STRIDE)[0] for j in range(length)}
            require(all(0 <= member < count for member in members), "Wrong posting row")
            covered.update(members)
            if head in allowed or not members.isdisjoint(allowed):
                eligible_heads.add(i)
        require(len(covered) == count, "Incomplete native coverage")
        self.heads = heads
        self.eligible_heads = len(eligible_heads)
        self.eligible = bitmap(heads, eligible_heads)
        self.all_heads = bitmap(heads, range(heads))
        self.lib = lib
        self.handle = ctypes.c_void_p()
        error = ctypes.create_string_buffer(1024)
        status = lib.vortex_spfresh_open(os.fsencode(native), DIMENSION, count, PAGES, ctypes.byref(self.handle), error)
        require(status == 0, error.value.decode())
        cleanup.callback(lib.vortex_spfresh_close, self.handle)

    def search(self, point, category, prefilter_heads):
        row_mask = self.row_mask if category else None
        head_mask = None
        if prefilter_heads:
            head_mask = self.eligible if category else self.all_heads
        ids = (ctypes.c_int32 * R5.TOP_K)()
        distances = (ctypes.c_float * R5.TOP_K)()
        checked, postings = ctypes.c_uint32(), ctypes.c_uint32()
        error = ctypes.create_string_buffer(1024)
        status = self.lib.vortex_spfresh_replay_search(
            self.handle, point, DIMENSION, R5.TOP_K, MAX_CHECK, HEADS, PAGES,
            row_mask, 0 if row_mask is None else len(row_mask),
            head_mask, 0 if head_mask is None else len(head_mask), self.heads,
            ids, distances, ctypes.byref(checked), ctypes.byref(postings), error,
        )
        require(status == 0, error.value.decode())
        require(checked.value <= MAX_CHECK and postings.value <= HEADS, "Replay exceeded the query caps")
        hits = []
        for i, distance in zip(ids, distances, strict=True):
            require(-1 <= i < len(self.ids), "Invalid hit ID")
            if i >= 0:
                row = self.ids[i]
                require(category is None or row["category"] == category, "Hit outside the article mask")
                require(math.isfinite(distance) and distance >= 0, "Invalid native distance")
                hits.append(row["id"])
        require(len(hits) == len(set(hits)), "Duplicate native hit")
        return hits, checked.value, postings.value


def exact_topk(ids, point, visible):
    ranked = [(MATRIX.score(visible[i]["row"], point), MATRIX.MIXED.key(visible[i]["row_ref"]), i) for i in ids]
    ranked.sort()
    return [(i, distance) for distance, _, i in ranked[:R5.TOP_K]]


def exercise(args):
    corpus = json.loads((args.proof_dir / "report.json").read_text())
    require(corpus["dataset_sha256"] == FIXTURE.DATASET_SHA256, "Wrong Qdrant corpus report")
    rows, points, ids = FIXTURE.read_dataset(args.dataset)
    require(ids == corpus["query_ids"], "Wrong Qdrant query IDs")
    before, after = corpus["phases"]
    require(before["snapshot_id"] == after["snapshot_id"], "Expected one shared business snapshot")
    with BASE.connect(args.proof_dir, args.proof_dir / "extensions") as connection:
        visible, _ = R5.snapshot_rows(connection, after["snapshot_id"], {r["id"]: r for r in rows}, DIMENSION)
    physical = {}
    for entry in visible.values():
        ref = entry["row_ref"]
        require(ref["kind"] == "file", "Expected flushed physical rows")
        physical[(ref["file_id"], ref["row_offset"])] = entry["row"]

    results = {"snapshot_id": before["snapshot_id"], "affinity": args.cpus, "phases": []}
    lib = library(args.library)
    with ExitStack() as cleanup:
        segments = [Segment(args.proof_dir, name, physical, lib, cleanup) for name in ("first", "second", "third")]
        require({row["id"] for segment in segments for row in segment.ids} == visible.keys()
                and sum(len(segment.ids) for segment in segments) == len(visible), "Wrong sealed segment coverage")
        tail = segments[-1].ids
        tail_files = {visible[row["id"]]["row_ref"]["file_id"] for row in tail}
        require(tail_files == set(before["scan_files"]) and not after["scan_files"], "Wrong F to B3 placement")
        results["segments"] = [{"heads": s.heads, "article_heads": s.eligible_heads} for s in segments]

        for phase, published in ((before, False), (after, True)):
            current = segments if published else segments[:2]
            results["phases"].append(compare(phase, points, visible, current, [] if published else tail))
    before_groups, after_groups = (phase["groups"] for phase in results["phases"])
    results["matching_phase_rankings"] = {
        group: sum(a["filtered_route_ranks"] == b["filtered_route_ranks"]
                   for a, b in zip(before_groups[group]["queries"], after_groups[group]["queries"], strict=True))
        for group, _ in FIXTURE.GROUPS
    }
    return results


def compare(phase, points, visible, segments, tail):
    observed = {(q["group"], q["query_id"]): q for q in phase["queries"]}
    output = {"phase": phase["phase"], "groups": {}}
    for group, category in FIXTURE.GROUPS:
        comparisons = []
        f_ids = {row["id"] for row in tail if category is None or row["category"] == category}
        for i, point in enumerate(points):
            native = (ctypes.c_float * DIMENSION)(*point)
            control = observed[group, i]
            arms = []
            for prefilter in (False, True):
                hits, checked, postings = zip(*(s.search(native, category, prefilter) for s in segments), strict=True)
                candidates = {row_id for batch in hits for row_id in batch}
                ranks = exact_topk(candidates | f_ids, point, visible)
                arms.append((ranks, len(candidates), max(checked), max(postings)))

            baseline, candidate = arms
            require(baseline[1] == control["routes"]["ann_candidates"], "Baseline changed the native candidate count")
            sql_ranks = [(r["id"], r["distance"]) for r in control["hits"]]
            require([i for i, _ in baseline[0]] == [i for i, _ in sql_ranks], "Baseline changed SQL rank order")
            require(all(math.isclose(a, b, rel_tol=1e-5, abs_tol=1e-4)
                        for (_, a), (_, b) in zip(baseline[0], sql_ranks, strict=True)), "Baseline changed SQL distances")
            if category is None:
                require(candidate[0] == baseline[0] and candidate[1] == baseline[1], "All-head control changed ranking")
            ranked = [dict(visible[row_id]["row"], distance=distance) for row_id, distance in candidate[0]]
            metric = R5.check_hits(ranked, visible, point, category)
            comparisons.append({
                "query_id": i, "current_recall": control["recall"], "filtered_route_recall": metric["recall"],
                "filtered_route_ranks": candidate[0],
                "current_candidates": baseline[1], "filtered_route_candidates": candidate[1],
                "current_max_checked_leaves": baseline[2], "filtered_route_max_checked_leaves": candidate[2],
                "current_max_posting_reads": baseline[3], "filtered_route_max_posting_reads": candidate[3],
            })

        recalls = [q["filtered_route_recall"] for q in comparisons]
        output["groups"][group] = {
            "minimum_recall": min(recalls), "mean_recall": sum(recalls) / len(recalls),
            "below_gate": sum(recall < R5.MINIMUM_RECALL for recall in recalls), "queries": comparisons,
        }
        print(phase["phase"], group, "minimum", min(recalls), flush=True)
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proof-dir", required=True, type=Path)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--library", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--cpus", required=True, type=PIN.parse_cpus)
    args = parser.parse_args()
    require(os.environ.get("VANE_RUNNER") == "local", "Set VANE_RUNNER=local explicitly")
    require(not os.environ.get("LD_LIBRARY_PATH"), "Use a clean library search path")
    args.output_dir.mkdir(mode=0o700)
    threads = PIN.thread_environment()
    with PIN.pinned_affinity(args.cpus):
        report = exercise(args)
    require(threads == PIN.thread_environment(), "Thread environment changed")
    below = sum(group["below_gate"] for phase in report["phases"] for group in phase["groups"].values())
    report.update(status="below_recall_gate" if below else "passed", below_gate=below)
    (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return int(bool(below))


if __name__ == "__main__":
    raise SystemExit(main())
