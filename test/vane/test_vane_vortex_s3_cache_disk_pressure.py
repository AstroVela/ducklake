#!/usr/bin/env python3
"""Drive a single 64 MiB SPFresh cache past capacity with disjoint DuckLake tables."""

import argparse
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_cache_pressure as p
import test_vane_vortex_s3_cache_workload as w
from vortex_remote_backend import require


# One isolated hot table, a probe absent throughout the sweep and five background tables.
TABLES = ("items", "probe") + tuple(f"background_{i}" for i in range(5))
PROBE = w.QUERY_ROWS
BACKGROUND = 2 * w.QUERY_ROWS


def rotate(vector, slot):
    # Permute coordinates on both sides of L2. The exact cutoffs and ties
    # stay fixed, while each table builds and reads its own vector blocks.
    shift = 17 * slot
    return vector[shift:] + vector[:shift]


def plans(count):
    require(count in (8, w.QUERY_ROWS), "DISK_QUERY_COUNT")
    hot = list(range(p.HOT))
    burst = 8 if count == 8 else 20
    sweep = []
    for slot in range(2, len(TABLES)):
        for start in range(0, count, burst):
            sweep.extend(slot * w.QUERY_ROWS + i for i in range(start, start + burst))
            sweep.extend(hot)
    probes = [i for i in sweep if i < p.HOT]
    return {
        "control": {"fill": hot, "replay": probes * 2},
        "seed": {"cold": [PROBE]},
        "disk": {
            "recovered": [PROBE], "prime": hot, "fill": sweep,
            "revisit": [PROBE], "replay": sweep,
        },
    }


def working_set(first, second, *, diagnostic):
    """Bound distinct verified fills and refills without counting coalescing gaps."""
    def window(samples):
        seen = p.Coverage()
        unique = sum(
            seen.add(obj, 0, offset, size)
            for sample in samples for obj, offset, size in sample["ranges"]
        )
        wire = sum(sample["s3_bytes"] for sample in samples)
        new = sum(sample["s3_first_seen_bytes"] for sample in samples)
        require(0 <= new <= unique <= wire, "DISK_COVERAGE_BOUNDS")
        result = {"get_bytes": wire, "unique_get_bytes": unique, "new_get_bytes": new}
        if diagnostic:
            fills = sum(sample["cache"]["source_fills"]["bytes"] for sample in samples)
            require(0 <= fills <= wire, "DISK_FILL_BOUNDS")
            # Charge every non-fill byte against the union, even if it was
            # fetched more than once. This may undercount distinct payload.
            result["fill_bytes"] = fills
            result["distinct_fill_lower_bound"] = max(0, unique - (wire - fills))
        return result

    a, b = window(first), window(second)
    # The probe and background each own disjoint (key, version) sets.
    # Their two windows include every non-empty GET in that set.
    require(a["new_get_bytes"] == a["unique_get_bytes"], "DISK_UNEXPECTED_PREWARM")
    overlap = b["unique_get_bytes"] - b["new_get_bytes"]
    require(overlap <= a["unique_get_bytes"], "DISK_OVERLAP_BOUNDS")
    out = {"first": a, "second": b, "overlap_get_bytes": overlap}
    if diagnostic:
        combined = a["unique_get_bytes"] + b["new_get_bytes"]
        out["refill_lower_bound"] = max(
            0, a["distinct_fill_lower_bound"] + b["distinct_fill_lower_bound"] - combined,
        )
    return out


def evidence(seed, disk, mode):
    diagnostic = mode == "diagnostic"

    def background(name):
        return [s for s in disk[name]["samples"] if s["query_id"] >= BACKGROUND]

    return {
        "probe": working_set(seed["cold"]["samples"], disk["revisit"]["samples"], diagnostic=diagnostic),
        "background": working_set(background("fill"), background("replay"), diagnostic=diagnostic),
    }


class DiskPressureWorkload(p.PressureWorkload):
    summary_key = "disk_summary"
    mixed_phases = {("disk", "fill"), ("disk", "replay")}

    @staticmethod
    def table_rows(rows):
        tables = {"items": rows}
        for slot, table in enumerate(TABLES[1:], 1):
            tables[table] = {
                key: {
                    **row, "embedding": rotate(row["embedding"], slot),
                    "payload": table + ":" + row["payload"],
                }
                for key, row in rows.items()
            }
        return tables

    @staticmethod
    def configure(report, args):
        require(args.s3_range_mss_bytes is None, "DISK_DEFAULT_MSS")
        report.update(
            workload="disk-pressure-v1", disk_runner=w.file_fingerprint(Path(__file__)),
            pressure_runner=w.file_fingerprint(Path(p.__file__)), tables=list(TABLES),
            scenarios=plans(args.query_count), reverse=args.reverse, runs=[], quality={},
            disk_summary={}, evidence={},
        )

    def validate_query(self, result, query, oracle):
        return w.validate_result(
            result, query, oracle, self.tables[query.table], self.routes, self.snapshots[query.table]["identity"],
        )

    def account_sample(self, sample, coverage):
        super().account_sample(sample, coverage)
        table = TABLES[sample["query_id"] // w.QUERY_ROWS]
        require(
            all(self.range_tables[obj] == table for obj, _, _ in sample["ranges"]),
            "DISK_CROSS_TABLE_READ",
        )

    def execute(self, queries, report):
        report["stage"] = "disk_oracles"
        self.object_ids = {obj: i for i, obj in enumerate(sorted(self.object_roles))}
        report["object_roles"] = [self.object_roles[obj] for obj in self.object_ids]
        self.range_tables = report["object_tables"] = [self.object_tables[obj] for obj in self.object_ids]
        canonical = {q.number: w.oracle_for(q, self.rows, self.routes) for q in queries}
        requests, oracles, references = {}, {}, {}
        for phases in report["scenarios"].values():
            for numbers in phases.values():
                for number in numbers:
                    if number not in requests:
                        slot, qid = divmod(number, w.QUERY_ROWS)
                        q = queries[qid]
                        requests[number] = w.Query(number, rotate(q.point, slot), q.category, TABLES[slot])
                        oracles[number] = canonical[qid]

        def run(name, mode, cache, coverage):
            report["stage"] = f"{name}_{mode}"
            record = {"scenario": name, "mode": mode, "worker": {}, "phases": {}}
            report["runs"].append(record)
            with w.recording(record):
                self.measure_worker(
                    cache, coverage, record, report["scenarios"][name], requests, oracles, references,
                    report["quality"], recovered=name == "disk",
                )
            summary = report["disk_summary"].setdefault(name, {})
            for phase, values in record["phases"].items():
                summary.setdefault(phase, {})[mode] = values["summary"]
            print(f"{name} {mode} complete", flush=True)
            return record["phases"]

        for group in (("disk", "control") if self.args.reverse else ("control", "disk")):
            for mode in reversed(p.MODES) if self.args.reverse else p.MODES:
                directory = TemporaryDirectory(prefix="capacity-", dir=self.args.output_dir)
                with w.preserved_exit(directory, report, "cache_cleanup", "cache_cleanup_failure") as root:
                    cache, coverage = Path(root) / "cache", p.Coverage()
                    require(not cache.exists(), "WORKLOAD_CACHE_NOT_FRESH")
                    if group == "control":
                        run(group, mode, cache, coverage)
                        continue
                    seed = run("seed", mode, cache, coverage)
                    # Keep the inode alive across SQL worker replacement. Both
                    # workers must use the same cache file and byte history.
                    with (cache / "blocks").open("rb") as blocks:
                        disk = run("disk", mode, cache, coverage)
                        require(os.path.samestat(os.fstat(blocks.fileno()), (cache / "blocks").stat()),
                                "DISK_DEVICE_REPLACED")
                    report["evidence"][mode] = evidence(seed, disk, mode)

    @staticmethod
    def gates(report):
        require(
            w.file_fingerprint(Path(__file__)) == report["disk_runner"]
            and w.file_fingerprint(Path(p.__file__)) == report["pressure_runner"], "DISK_RUNNER_CHANGED",
        )
        quality = report["quality"]
        expected = {str(n) for phases in report["scenarios"].values() for ids in phases.values() for n in ids}
        require(set(quality) == expected, "DISK_MISSING_QUERY")
        summary = report["disk_summary"]
        control = summary["control"]["replay"]
        ram = control["diagnostic"]["cache"]
        recovered = summary["disk"]["recovered"]
        disk = recovered["diagnostic"]["cache"]
        seed = summary["seed"]["cold"]["diagnostic"]["cache"]
        gates = {
            "recall": all(q["recall_at_10"] >= w.MINIMUM_RECALL for q in quality.values()),
            "origin_accounting": report["origin_accounting"]["passed"],
            "workers": all(not run["worker_failures"] for run in report["runs"]),
            "hot_control": (
                all(control[mode]["s3_range_get_attempts"] == 0 for mode in p.MODES)
                and ram["memory_hits"]["entries"] == ram["resolved_entries"] and ram["memory_evictions"] == 0
            ),
            "disk_recovery": (
                all(recovered[mode]["s3_range_get_attempts"] == 0 for mode in p.MODES)
                and disk["device_read_request_bytes"] > 0 and disk["source_fills"]["bytes"] == 0
                and disk["disk_hits"]["entries"] == seed["source_fills"]["entries"] > 0
                and disk["disk_hits"]["bytes"] == seed["source_fills"]["bytes"] > 0
                and seed["memory_evictions"] == disk["memory_evictions"] == 0
            ),
        }
        if report["query_count"] == w.QUERY_ROWS:
            measured = report["evidence"]
            fill = summary["disk"]["fill"]["diagnostic"]["cache"]
            gates["over_capacity"] = (
                measured["diagnostic"]["background"]["first"]["distinct_fill_lower_bound"] > w.CACHE_BYTES["disk"]
                and measured["timed"]["background"]["first"]["unique_get_bytes"] > w.CACHE_BYTES["disk"]
                and fill["memory_evictions"] > 0 and fill["device_write_request_bytes"] > 0
            )
            for group in ("probe", "background"):
                gates[f"{group}_refetch"] = (
                    measured["diagnostic"][group]["refill_lower_bound"] > 0
                    and measured["timed"][group]["overlap_get_bytes"] > 0
                )
        return gates


def main():
    require(__debug__, "WORKLOAD_REQUIRES_ASSERTIONS")
    parser = argparse.ArgumentParser(description=__doc__)
    w.add_service_arguments(parser)
    parser.add_argument("--query-count", type=int, choices=(8, w.QUERY_ROWS), default=w.QUERY_ROWS)
    parser.add_argument("--reverse", action="store_true", help="Reverse scenario and diagnostic/timing order")
    parser.set_defaults(profile_cold_ranges=False, profile_warm=False, profile_restart=False, s3_range_mss_bytes=None)
    with w.workload_environment():
        w.run(parser.parse_args(), DiskPressureWorkload)


if __name__ == "__main__":
    main()
