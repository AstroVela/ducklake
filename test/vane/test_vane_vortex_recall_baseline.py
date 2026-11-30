#!/usr/bin/env python3
"""Check installed static SPFresh recall on a fixed, mixed ReadView."""

import argparse
from collections import Counter
import hashlib
import importlib.metadata
import importlib.util
import json
import math
import os
from pathlib import Path
import random
import sysconfig

SPEC = importlib.util.spec_from_file_location(
    "functional_matrix", Path(__file__).with_name("test_vane_vortex_functional_matrix.py")
)
MATRIX = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MATRIX)
BASE, KEYED, PIN = MATRIX.BASE, MATRIX.KEYED, MATRIX.PIN
ORACLE = MATRIX.load("physical_snapshot_oracle", "vortex_spfresh_update_oracle.py")
query, require = MATRIX.query, MATRIX.require

SEED = 20261130
DIMENSION = 128
SEGMENT_ROWS = 2000
FLUSHED_ROWS = 64
INLINE_ROWS = 32
ROW_COUNT = 2 * SEGMENT_ROWS + FLUSHED_ROWS + INLINE_ROWS
BUDGET = 64 * 1024 * 1024
TOP_K = 10
MINIMUM_RECALL = 0.8
RARE_CATEGORY = "稀有"
REPLACED = (32, 2016, 4032, 4064)
DELETED = (33, 2017, 4033, 4065)
ANCHORS = (31, 2015, 4030, 4092)
TIE_QUERY = [8.0] + [0.0] * (DIMENSION - 1)
NEARER_ID = 62
TIED_IDS = (93, 124, 155, 186, 2046, 2077, 2108, 2139, 4019, 4050, 4072, 4080)


def make_fixture():
    rng = random.Random(SEED)
    midpoints = [[rng.randint(-32, 32) / 16 for _ in range(DIMENSION)] for _ in range(16)]
    centers = [
        [component + sign * 3 / 16 if column % 16 == pair else component
         for column, component in enumerate(midpoint)]
        for pair, midpoint in enumerate(midpoints)
        for sign in (-1, 1)
    ]
    rare_ids = set(REPLACED + DELETED + TIED_IDS)
    rows = []
    for row_id in range(ROW_COUNT):
        embedding = [value + rng.randint(-16, 16) / 32 for value in centers[row_id % len(centers)]]
        if row_id == NEARER_ID:
            embedding = TIE_QUERY.copy()
        if row_id in TIED_IDS:
            embedding = [8.25, *TIE_QUERY[1:]]
        rows.append({
            "id": row_id,
            "embedding": embedding,
            "category": RARE_CATEGORY if row_id % 31 == 0 or row_id in rare_ids else "common",
            "payload": f"initial-{row_id}",
        })

    points = {"cutoff-ties": TIE_QUERY}
    for pair in (0, 5, 10, 15):
        points[f"cluster-{pair}"] = centers[2 * pair]
        points[f"boundary-{pair}"] = midpoints[pair]
    for row_id in (*ANCHORS, *REPLACED, *DELETED):
        points[f"row-{row_id}"] = rows[row_id]["embedding"]
    return rows, points


def check_hits(hits, visible, point, category, k=TOP_K):
    eligible = {
        row_id: entry
        for row_id, entry in visible.items()
        if category is None or entry["row"]["category"] == category
    }
    scores = {row_id: MATRIX.score(entry["row"], point) for row_id, entry in eligible.items()}
    target = min(k, len(scores))
    require(len(hits) <= target, "Too many ranked hits")
    seen, order = set(), []
    for hit in hits:
        row_id = hit["id"]
        require(row_id in eligible and row_id not in seen, f"Invisible, filtered or duplicate hit {row_id}")
        entry = eligible[row_id]
        require(ORACLE.bits(hit) == ORACLE.bits(entry["row"]), f"Hit {row_id} has the wrong visible version")
        distance = hit["distance"]
        require(
            math.isfinite(distance) and distance >= 0
            and math.isclose(distance, scores[row_id], rel_tol=1e-5, abs_tol=1e-4),
            f"Hit {row_id} has an incorrect squared-L2 distance",
        )
        order.append((distance, MATRIX.MIXED.key(entry["row_ref"])))
        seen.add(row_id)
    require(order == sorted(order), "Hits are out of rank order")
    if target == 0:
        return {"recall": 1.0, "eligible_rows": 0, "cutoff_ties": 0}

    cutoff = sorted(scores.values())[target - 1]
    closer = {row_id for row_id, distance in scores.items() if distance < cutoff}
    tied = {row_id for row_id, distance in scores.items() if distance == cutoff}
    recall = (len(seen & closer) + min(len(seen & tied), target - len(closer))) / target
    return {"recall": recall, "eligible_rows": len(scores), "cutoff_ties": len(tied)}


def snapshot_rows(connection, snapshot, model, dimension):
    [capture] = query(
        connection,
        f"SELECT * FROM ducklake_vortex_read_view('lake','main','items',{dimension},{BUDGET},100000)",
    )
    require(capture["snapshot_id"] == snapshot, "Oracle capture does not match the query ReadView")
    files = json.loads(capture["admission"])["capture"]["file_capture"]
    require(files["snapshot_id"] == snapshot, "Physical rows came from a different snapshot")
    rows = ORACLE.capture(connection, {"file_capture": files, "rows": json.loads(capture["rows"])})
    by_id = {entry["row"]["id"]: entry for entry in rows}
    require(len(by_id) == len(rows), "Historical SQL returned duplicate visible IDs")
    require({row_id: entry["row"] for row_id, entry in by_id.items()} == model, "Snapshot differs from committed fixture")
    return by_id, {file["id"] for file in files["files"]}


def hit_source(entry, indexed):
    ref = entry["row_ref"]
    return "T" if ref["kind"] == "inline" else indexed.get(ref["file_id"], "F")


def qualify_phase(connection, name, model, points, head, report, scratch, *, expected_sources):
    segments = head["reference"]["segments"]
    generation_ids = [s["reference"]["generation"]["generation"] for s in segments]
    indexed = {
        file["id"]: f"B{number}"
        for number, segment in enumerate(segments, 1)
        for file in segment["reference"]["snapshot"]["files"]
    }
    phase = {"phase": name, "rows": len(model), "index_revision": head["revision"], "queries": []}
    report["phases"].append(phase)
    visible = None
    for group, category in (("unfiltered", None), ("rare", RARE_CATEGORY)):
        covered_sources = set()
        for probe, point in points.items():
            [diagnostic] = MATRIX.search(connection, point, TOP_K, category, diagnostics=True)
            details = json.loads(diagnostic["diagnostics"])
            captured = details["native_capture"]
            snapshot = captured["snapshot_id"]
            require(details["snapshot_id"] == snapshot and captured["visible_rows"] == len(model), "Query capture changed")
            require(
                details["index_revision"] == head["revision"] and details["generations"] == generation_ids,
                "Query did not bind the intended B generations",
            )
            if visible is None:
                visible, file_ids = snapshot_rows(connection, snapshot, model, DIMENSION)
                require(indexed.keys() <= file_ids, "Indexed file is outside the fixture's snapshot")
                scan_files = file_ids - indexed.keys()
                sources = dict(Counter(hit_source(entry, indexed) for entry in visible.values()))
                require(sources == expected_sources, f"{name} has unexpected visible rows by source: {sources}")
                phase.update(
                    snapshot_id=snapshot,
                    generations=generation_ids,
                    source_bytes=captured["source_bytes"],
                    artifact_bytes=details["cost"]["artifact_bytes"],
                    rows_by_source=sources,
                    scan_files=sorted(scan_files),
                    changed_row_sources={
                        str(row_id): hit_source(visible[row_id], indexed)
                        for row_id in REPLACED + DELETED
                        if row_id in visible
                    },
                )
            require(phase["snapshot_id"] == snapshot, "A phase used multiple query snapshots")
            routes = details["routes"]
            require(
                routes["ann_calls"] == len(segments) and set(routes["indexed_files"]) == indexed.keys()
                and set(routes["scan_files"]) == scan_files
                and routes["inline_rows"] == expected_sources.get("T", 0)
                and bool(routes["scan_eligible_rows"]) == ("F" in expected_sources)
                and bool(routes["inline_eligible_rows"]) == ("T" in expected_sources),
                "Query did not use the expected B/F/T routes",
            )
            hits = diagnostic["hits"]
            require(MATRIX.search(connection, point, TOP_K, category) == hits, "Ordinary and diagnostic SQL disagree")
            context = f"{name} snapshot {snapshot} {group} {probe}"
            try:
                result = check_hits(hits, visible, point, category)
            except AssertionError as error:
                raise AssertionError(f"{context} {error}") from error
            sources = [hit_source(visible[hit["id"]], indexed) for hit in hits]
            phase["queries"].append({
                "group": group, "probe": probe, "snapshot_id": snapshot, **result,
                "hits": [{"id": hit["id"], "distance": hit["distance"], "source": source}
                         for hit, source in zip(hits, sources)],
            })
            covered_sources.update(sources)
            require(
                result["recall"] >= MINIMUM_RECALL,
                f"{context} recall {result['recall']:.3f} is below {MINIMUM_RECALL}",
            )
            if probe == "cutoff-ties":
                require(result["cutoff_ties"] == len(TIED_IDS), "Fixture did not exercise a tie across the top-k cutoff")
            MATRIX.SCRATCH.assert_released(scratch)
        require(covered_sources == expected_sources.keys(), f"{name} {group} did not return hits from every route")
    print(f"{name} snapshot {phase['snapshot_id']} qualified", flush=True)
    return phase


def exercise(root, report, scratch):
    import vane

    site = Path(sysconfig.get_path("purelib")).resolve()
    require(Path(vane.__file__).resolve().is_relative_to(site), "Expected an installed Vane wheel")
    report["vane_version"] = importlib.metadata.version("vane-ai")
    rows, points = make_fixture()
    report["input_sha256"] = hashlib.sha256(json.dumps([rows, points], ensure_ascii=False).encode()).hexdigest()
    connection = MATRIX.bootstrap(root, DIMENSION)

    def stage(name, start, stop):
        for first in range(start, stop, 500):
            KEYED.mutate(connection, f"{name}-{first}", rows[first:min(first + 500, stop)])

    def flush():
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
        [provider] = query(connection, "SELECT extension_version FROM duckdb_extensions() WHERE extension_name='ducklake'")
        report["extension_version"] = provider["extension_version"]

        stage("B1", 0, SEGMENT_ROWS)
        flush()
        MATRIX.append_segment(connection, root, "first", DIMENSION)
        [first] = BASE.head(connection)["reference"]["segments"]
        frozen = BASE.signature(first)

        stage("B2", SEGMENT_ROWS, 2 * SEGMENT_ROWS)
        flush()
        MATRIX.append_segment(connection, root, "second", DIMENSION)
        head = BASE.head(connection)
        segments = head["reference"]["segments"]
        require(
            len(segments) == 2 and segments[0] == first and frozen and BASE.signature(first) == frozen,
            "Appending B2 changed the seeded B1",
        )
        for segment in segments:
            require(
                sum(f["row_count"] for f in segment["reference"]["snapshot"]["files"]) == SEGMENT_ROWS,
                "B segment does not contain the intended rows",
            )
        signatures = [BASE.signature(s) for s in segments]

        stage("F", 2 * SEGMENT_ROWS, ROW_COUNT - INLINE_ROWS)
        flush()
        stage("T", ROW_COUNT - INLINE_ROWS, ROW_COUNT)
        model = {row["id"]: row for row in rows}
        mixed = qualify_phase(
            connection, "mixed", model, points, head, report, scratch,
            expected_sources={"B1": SEGMENT_ROWS, "B2": SEGMENT_ROWS, "F": FLUSHED_ROWS, "T": INLINE_ROWS},
        )
        source_names = ("B1", "B2", "F", "T")
        require(
            mixed["changed_row_sources"]
            == {str(row_id): source for keys in (REPLACED, DELETED) for row_id, source in zip(keys, source_names)},
            "Replacements and deletes must each touch B1, B2, F and T",
        )
        replacements = [
            dict(rows[row_id], embedding=[x + 1 / 64 for x in rows[row_id]["embedding"]], payload=f"replacement-{row_id}")
            for row_id in REPLACED
        ]
        KEYED.mutate(connection, "replace-delete", replacements, DELETED)
        for row_id in DELETED:
            del model[row_id]
        model.update((row["id"], row) for row in replacements)
        retained_b = {"B1": SEGMENT_ROWS - 2, "B2": SEGMENT_ROWS - 2}
        changed = qualify_phase(
            connection, "after-replace-delete", model, points, head, report, scratch,
            expected_sources={**retained_b, "F": FLUSHED_ROWS - 2, "T": INLINE_ROWS + 2},
        )
        require(
            changed["snapshot_id"] > mixed["snapshot_id"]
            and changed["changed_row_sources"] == {str(row_id): "T" for row_id in REPLACED},
            "The later snapshot did not contain the new inline versions",
        )
        require(
            BASE.head(connection) == head and [BASE.signature(s) for s in segments] == signatures,
            "Committed replacements or deletes rebuilt an indexed segment",
        )

        flush()
        tail_rows = FLUSHED_ROWS + INLINE_ROWS
        before = qualify_phase(
            connection, "before-third-publication", model, points, head, report, scratch,
            expected_sources={**retained_b, "F": tail_rows},
        )
        require(before["snapshot_id"] > changed["snapshot_id"], "Flushing T did not advance the source snapshot")

        MATRIX.append_segment(connection, root, "third", DIMENSION)
        published = BASE.head(connection)
        published_segments = published["reference"]["segments"]
        require(
            published["revision"] == head["revision"] + 1
            and len(published_segments) == 3 and published_segments[:2] == segments
            and [BASE.signature(s) for s in segments] == signatures,
            "Publishing B3 changed B1 or B2",
        )
        third_files = published_segments[2]["reference"]["snapshot"]["files"]
        require(
            {file["id"] for file in third_files} == set(before["scan_files"]),
            "B3 did not publish the exact flushed files",
        )
        after = qualify_phase(
            connection, "after-third-publication", model, points, published, report, scratch,
            expected_sources={**retained_b, "B3": tail_rows},
        )
        require(
            after["snapshot_id"] == before["snapshot_id"] and after["source_bytes"] == before["source_bytes"],
            "Publishing B3 changed the business ReadView",
        )
        require(
            after["changed_row_sources"] == {str(row_id): "B3" for row_id in REPLACED},
            "The newly indexed tail lost a replacement version",
        )
        report["third_publication"] = {
            "snapshot_id": after["snapshot_id"],
            "previous_revision": before["index_revision"],
            "published_revision": after["index_revision"],
            "visible_rows": tail_rows,
            "physical_rows": sum(file["row_count"] for file in third_files),
            "files": sorted(file["id"] for file in third_files),
        }

        selected = published_segments[1:]
        selected_generations = [s["reference"]["generation"]["generation"] for s in selected]
        selected_files = {
            file["id"]: file for segment in selected for file in segment["reference"]["snapshot"]["files"]
        }
        retired_dirs = [Path(s["root"]) / name for s, name in zip(selected, selected_generations)]
        MATRIX.WRITE.query_parameters(
            connection,
            "SELECT * FROM ducklake_merge_vortex_index_segments('lake','main','items','knn',?,?::VARCHAR[],?)",
            [str(root / "indexes" / "merged.json"), selected_generations, published["revision"]],
        )
        merged = BASE.head(connection)
        merged_segments = merged["reference"]["segments"]
        require(
            merged["revision"] == published["revision"] + 1 and len(merged_segments) == 2
            and merged_segments[0] == first,
            "Selective merge did not publish one replacement and retain B1",
        )
        replacement = merged_segments[1]["reference"]
        merged_generation = replacement["generation"]["generation"]
        require(
            merged_generation not in selected_generations
            and {file["id"]: file for file in replacement["snapshot"]["files"]} == selected_files,
            "Merged generation did not cover the same selected source files",
        )
        require(all(path.is_dir() for path in retired_dirs), "Selected generations are missing before GC")
        [gc] = query(connection, f"SELECT * FROM ducklake_collect_vortex_generations('lake',16,{BUDGET})")
        require(
            gc["collected_generations"] == 2 and all(not path.exists() for path in retired_dirs)
            and BASE.signature(first) == frozen,
            "GC did not reclaim exactly the selected retired generations and retain the sealed B1",
        )
        after_merge = qualify_phase(
            connection, "after-selective-merge", model, points, merged, report, scratch,
            expected_sources={"B1": retained_b["B1"], "B2": retained_b["B2"] + tail_rows},
        )
        require(
            after_merge["snapshot_id"] == after["snapshot_id"]
            and after_merge["source_bytes"] == after["source_bytes"]
            and after_merge["changed_row_sources"] == {str(row_id): "B2" for row_id in REPLACED},
            "Selective merge changed the business ReadView or lost a replacement version",
        )
        report["selective_merge"] = {
            "snapshot_id": after_merge["snapshot_id"],
            "previous_revision": after["index_revision"],
            "published_revision": after_merge["index_revision"],
            "selected_generations": selected_generations,
            "merged_generation": merged_generation,
            "retained_generation": first["reference"]["generation"]["generation"],
            "physical_rows": sum(file["row_count"] for file in selected_files.values()),
            "visible_rows": after_merge["rows_by_source"]["B2"],
            "collected_generations": gc["collected_generations"],
        }
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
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
        "status": "running", "seed": SEED, "dimension": DIMENSION, "k": TOP_K, "minimum_recall": MINIMUM_RECALL,
        "affinity": args.cpus, "thread_environment": threads, "phases": [],
    }
    try:
        with PIN.pinned_affinity(args.cpus):
            exercise(root, report, scratch)
        require(PIN.thread_environment() == threads, "Thread environment changed")
        report["status"] = "passed"
    except Exception as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        (root / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
