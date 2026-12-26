#!/usr/bin/env python3
"""Drive a single 64 MiB SPFresh cache past capacity with disjoint DuckLake tables."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_cache_pressure as p
import test_vane_vortex_s3_cache_workload as w
import vortex_foyer_residency as residency
from vortex_remote_backend import require


# One isolated hot table, a probe absent throughout the sweep and five background tables.
TABLES = ("items", "probe") + tuple(f"background_{i}" for i in range(5))
PROBE = w.QUERY_ROWS
BACKGROUND = 2 * w.QUERY_ROWS
ORDERS = ("natural", "rotate", "stripe")


def inventory(blocks):
    """Compact the sequences seen on checksummed index pages. Never expose key hashes."""
    _, records = residency.scan(blocks.fileno(), residency.checksum_function())
    require(bool(records), "DISK_EMPTY_INVENTORY")
    ranges = []
    for number in sorted(records):
        if ranges and ranges[-1][1] + 1 == number:
            ranges[-1][1] = number
        else:
            ranges.append([number, number])
    return ranges


def reconcile(counts, recovered, closed):
    # One writer and no deletes in this fixture. A stale page can repeat an
    # old sequence, but cannot fill a hole in the union of observed numbers.
    copies = closed["reinsertion"]
    inserted = recovered + closed["source_fills"]["entries"]
    require(counts["seed"] == [[1, recovered]] and recovered > 0, "DISK_SEED_INVENTORY")
    if copies is not None:
        inserted += copies["enqueue_attempts"]
    require(counts["end"][-1][1] == inserted, "DISK_INSERTION_SEQUENCE")
    prefix = 0
    indexes = [counts["seed"], *counts["snapshots"], counts["end"]]
    for lo, hi in sorted(span for index in indexes for span in index):
        require(0 < lo <= hi <= inserted and lo <= prefix + 1, "DISK_UNPUBLISHED_ENTRY")
        prefix = max(prefix, hi)
    require(prefix == inserted, "DISK_UNPUBLISHED_ENTRY")


class PublicationAudit:
    """Sample only the diagnostic device. Reclamation can erase early sequences before close."""

    def __init__(self, blocks):
        self.blocks = blocks
        self.counts = {"seed": inventory(blocks), "snapshots": []}
        self.last = 0

    def __call__(self, phase, sample, current):
        written = current["device_write_request_bytes"]
        if written - self.last >= 4 * residency.REGION:
            self.counts["snapshots"].append(inventory(self.blocks))
            self.last = written


def rotate(vector, slot):
    # Permute coordinates on both sides of L2. The exact cutoffs and ties
    # stay fixed, while each table builds and reads its own vector blocks.
    shift = 17 * slot
    return vector[shift:] + vector[:shift]


def plans(count, order="natural", every=None, shift=0, *, probe_after="fill"):
    require(count in (8, w.QUERY_ROWS), "DISK_QUERY_COUNT")
    require(order in ORDERS, "DISK_TABLE_ORDER")
    require(probe_after in ("fill", "replay"), "DISK_PROBE_AFTER")
    # Keep the stripe size independent of the hot interval. Rotation moves
    # every table but preserves all switch points and within-table order.
    stripe = 4 if count == 8 else 20
    step = stripe if order == "stripe" else count
    slots = list(range(2, len(TABLES)))
    if order == "rotate":
        slots = slots[1:] + slots[:1]
    every = default_interval(count) if every is None else every
    require(every in ((4, 8) if count == 8 else (10, 20, 25, 50)), "DISK_HOT_INTERVAL")
    require(0 <= shift < every, "DISK_HOT_SHIFT")
    hot = list(range(p.HOT))
    sweep = []
    position = 0
    for start in range(0, count, step):
        for slot in slots:
            for i in range(start, start + step):
                position += 1
                sweep.append(slot * w.QUERY_ROWS + i)
                if (position + shift) % every == 0:
                    sweep.extend(hot)
    probes = [i for i in sweep if i < p.HOT]
    # Keep the same probe and the same number of SQL calls in both treatments.
    # In the replay treatment the two background sweeps are uninterrupted.
    disk = {"recovered": [PROBE], "prime": hot}
    for phase in ("fill", "replay"):
        disk[phase] = sweep
        if phase == probe_after:
            disk["revisit"] = [PROBE]
    return {
        "control": {"fill": hot, "replay": probes * 2},
        "seed": {"cold": [PROBE]},
        "disk": disk,
    }


def default_interval(count):
    return 8 if count == 8 else 20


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
        if args.reinsertion is not None:
            # The region observer assumes only source fills allocate new
            # insertion sequences. Rewrites allocate their own as well.
            require(not args.observe_regions, "DISK_REINSERTION_OBSERVER")
            report["reinsertion"] = args.reinsertion
            report["inventory_reader"] = w.file_fingerprint(Path(residency.__file__))
            boot = Path("/proc/sys/kernel/random/boot_id").read_bytes().strip()
            require(len(boot) == 36, "DISK_COMPARISON_CLOCK")
            report["boot_sha256"] = hashlib.sha256(boot).hexdigest()
        every = default_interval(args.query_count) if args.hot_every is None else args.hot_every
        plan = plans(args.query_count, args.background_order, every, args.hot_shift, probe_after=args.probe_after)
        report.update(
            workload="disk-pressure-v2", disk_runner=w.file_fingerprint(Path(__file__)),
            pressure_runner=w.file_fingerprint(Path(p.__file__)), tables=list(TABLES),
            background_order=args.background_order, hot_every=every, hot_shift=args.hot_shift,
            scenarios=plan, reverse=args.reverse, runs=[], quality={},
            disk_summary={}, evidence={},
        )
        if args.observe_regions:
            report["region_observer"] = w.file_fingerprint(Path(residency.__file__))

    def open_worker_cache(self, sql, cache, run):
        policy = self.args.reinsertion
        if policy is None:
            return super().open_worker_cache(sql, cache, run)
        run["stage"] = "open_experiment"
        mode = run["mode"]
        opened = run["cache_open"] = json.loads(sql(f"VORTEX CACHE OPEN {policy.upper()} {mode.upper()}"))
        initial = opened.pop("initial")
        require(opened["policy"] == policy and opened["budget"] == w.CACHE_BYTES
                and type(opened["pid"]) is int and opened["pid"] > 0
                and os.sched_getaffinity(opened["pid"]) == os.sched_getaffinity(0), "DISK_EXPERIMENT_IDENTITY")
        if mode == "timed":
            require(initial is None, "DISK_TIMED_COUNTERS")
            return None
        run["initial"] = p.validate_snapshot(initial, cache, initial=True)
        require(initial["pid"] == opened["pid"] and (initial["reinsertion"] is None) == (policy == "off"),
                "DISK_EXPERIMENT_MODE")
        if policy != "off":
            require(all(initial["reinsertion"][k] == 0 for k in p.REINSERTION), "DISK_EXPERIMENT_INITIAL")
        return initial

    def close_worker_cache(self, sql, run, previous):
        if self.args.reinsertion is None or run["mode"] == "timed":
            return super().close_worker_cache(sql, run, previous)
        # Reclaim and the last device flush can extend past the last SQL sample.
        final = run["closed_stats"] = json.loads(sql("VORTEX CACHE CLOSE STATS"))
        require(final["opened"] is False and final["pid"] == previous["pid"] and final["budget"] == w.CACHE_BYTES
                and all(final[k] == previous[k] for k in (*p.COUNTERS, "memory_evictions", "memory_used_bytes"))
                and all(final[k] >= previous[k] for k in p.CUMULATIVE), "DISK_EXPERIMENT_CLOSE")
        final.update(p.rss(final["pid"]))
        p.check_reinsertion(previous, final)
        decisions = final["reinsertion"]
        if self.args.reinsertion == "off":
            require(decisions is None, "DISK_UNEXPECTED_REINSERTION")
        else:
            size = decisions["selected_aligned_bytes"]
            queued = decisions["enqueued_aligned_bytes"]
            useful = decisions["rehit_aligned_bytes"]
            copies = decisions["enqueue_attempts"]
            hits = decisions["disk_rehits"]
            ram = decisions["eviction_enqueues"]
            require(decisions["history_bytes"] == run["initial"]["reinsertion"]["history_bytes"] > 0
                    and 0 <= hits <= copies <= decisions["selected"]
                    and hits <= final["disk_hits"]["entries"] and decisions["tracking_gaps"] == 0
                    and ram <= min(copies, decisions["deferred"]) and decisions["deferred"] <= decisions["examined"]
                    and (self.args.reinsertion == "deferred" or decisions["deferred"] == 0)
                    and decisions["selected"] + decisions["over_budget"] <= decisions["examined"]
                    and hits * 4096 <= useful <= queued <= size and copies * 4096 <= queued
                    and useful % 4096 == queued % 4096 == 0 and bool(queued) == bool(copies)
                    and bool(useful) == bool(hits)
                    and size % 4096 == 0 and bool(size) == bool(decisions["selected"])
                    and decisions["selected"] * 4096 <= size <= final["source_fills"]["bytes"] // 2,
                    "DISK_REINSERTION_BUDGET")
            reads = decisions["copy_read_request_bytes"]
            ram_used = decisions["eviction_rehit_aligned_bytes"]
            ram_size = decisions["eviction_aligned_bytes"]
            ram_hits = decisions["eviction_rehits"]
            require(0 <= ram_hits <= ram and 0 <= hits - ram_hits <= copies - ram
                    and ram_hits * 4096 <= ram_used <= min(ram_size, useful)
                    and ram * 4096 <= ram_size <= queued and (copies - ram) * 4096 <= queued - ram_size
                    and ram_used % 4096 == ram_size % 4096 == 0, "DISK_REHIT_PATH")
            require(queued - ram_size <= reads <= final["device_read_request_bytes"]
                    - run["initial"]["device_read_request_bytes"] and reads % 4096 == 0, "DISK_COPY_READS")
            if run["scenario"] == "disk" and self.args.query_count == w.QUERY_ROWS:
                require(decisions["enqueue_attempts"] > 0, "DISK_NO_COPY_ATTEMPT")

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

        def run(name, mode, cache, coverage, observe=None):
            report["stage"] = f"{name}_{mode}"
            record = {"scenario": name, "mode": mode, "worker": {}, "phases": {}}
            report["runs"].append(record)
            with w.recording(record):
                self.measure_worker(
                    cache, coverage, record, report["scenarios"][name], requests, oracles, references,
                    report["quality"], recovered=name == "disk", observe=observe,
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
                        observe = None
                        audit = None
                        if self.args.reinsertion is not None and mode == "diagnostic":
                            audit = PublicationAudit(blocks)
                            report["inventory"] = audit.counts
                        if self.args.observe_regions and mode == "diagnostic":
                            report["stage"] = "region_observer"
                            observe = residency.HotRegions(
                                blocks, report["scenarios"]["disk"]["fill"], p.HOT, self.deadline,
                            )
                        disk = run("disk", mode, cache, coverage, audit or observe)
                        if audit is not None:
                            audit.counts["end"] = inventory(blocks)
                            recovered = disk["recovered"]["summary"]["cache"]["disk_hits"]["entries"]
                            reconcile(audit.counts, recovered, report["runs"][-1]["closed_stats"])
                        if observe is not None:
                            fills = sum(phase["summary"]["cache"]["source_fills"]["entries"] for phase in disk.values())
                            require(observe.prime and observe.last == observe.seed + fills, "DISK_OBSERVATION_INCOMPLETE")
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
        if "region_observer" in report:
            require(w.file_fingerprint(Path(residency.__file__)) == report["region_observer"],
                    "DISK_OBSERVER_CHANGED")
        if "reinsertion" in report:
            require(w.file_fingerprint(Path(residency.__file__)) == report["inventory_reader"],
                    "DISK_INVENTORY_READER_CHANGED")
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
    parser.add_argument("--background-order", choices=ORDERS, default="natural")
    parser.add_argument("--hot-every", type=int, help="Background queries per hot group (10/20/25/50, smoke 4/8)")
    parser.add_argument("--hot-shift", type=int, default=0, help="Move all groups earlier by this many background queries")
    parser.add_argument("--probe-after", choices=("fill", "replay"), default="fill",
                        help="Revisit the restart probe after the first or second background sweep")
    parser.add_argument("--observe-regions", action="store_true", help="Track Foyer index entries in diagnostics only")
    parser.add_argument("--reinsertion", choices=("off", "recent", "deferred"),
                        help="Open a fresh comparison worker and include post-flush disk counters")
    parser.set_defaults(profile_cold_ranges=False, profile_warm=False, profile_restart=False, s3_range_mss_bytes=None)
    with w.workload_environment():
        w.run(parser.parse_args(), DiskPressureWorkload)


if __name__ == "__main__":
    main()
