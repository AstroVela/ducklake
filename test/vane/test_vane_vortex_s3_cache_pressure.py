#!/usr/bin/env python3
"""Measure working-set pressure on one R6 cache at a time using the signed SQL fixture."""

import argparse
from bisect import bisect_left
from collections import defaultdict
import hashlib
import json
import math
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_cache_workload as w
from vortex_reinsertion import (
    DECISIONS as REINSERTION, valid_copy_reads, valid_copy_sample, valid_copy_transition, valid_disk_hits, valid_reserve,
)
from vortex_remote_backend import require


COUNTERS = ("memory_hits", "disk_hits", "source_fills")
CUMULATIVE = ("memory_evictions", "device_read_request_bytes", "device_write_request_bytes", "disk_hit_aligned_bytes")
RESOURCE_BYTES = ("memory_used_bytes", "allocated_bytes", "worker_rss_bytes", "worker_hwm_bytes")
MODES = ("timed", "diagnostic")
HOT = w.HOT_QUERIES
CACHE_STATS = "VORTEX CACHE STATS"


def plans(count):
    """Complete cycles with the same number of hot probes in the control and mixture."""
    require(count in (8, w.QUERY_ROWS), "PRESSURE_QUERY_COUNT")
    sizes = (HOT, 8) if count == 8 else (HOT, 32, 64, w.QUERY_ROWS)
    probes = 2 * (count - HOT)
    for size in sizes:
        ids = list(range(size))
        yield f"cycle_{size}", {"fill": ids, "replay": ids * max(2, math.ceil(probes / size))}
    mixed = []
    for cycle in range(2):
        # Each background query appears once per permutation. Avoid changes
        # to random.shuffle between Python versions.
        tail = sorted(range(HOT, count), key=lambda i: hashlib.sha256(f"r6-pressure:{cycle}:{i}".encode()).digest())
        for index, query_id in enumerate(tail):
            mixed.extend((index % HOT, query_id))
    yield "mixed", {"fill": list(range(HOT)), "replay": mixed}


class Coverage:
    """Per-worker union of successful half-open ranges for each immutable object."""

    def __init__(self):
        self.ranges = defaultdict(list)

    def add(self, key, version, start, length):
        require(start >= 0 and length > 0, "PRESSURE_RANGE_BOUNDS")
        intervals = self.ranges[key, version]
        end = start + length
        first = bisect_left(intervals, (start,))
        if first and intervals[first - 1][1] >= start:
            first -= 1
        last, previous = first, 0
        while last < len(intervals) and intervals[last][0] <= end:
            left, right = intervals[last]
            previous += right - left
            start, end = min(start, left), max(end, right)
            last += 1
        intervals[first:last] = [(start, end)]
        return end - start - previous


def rss(pid):
    fields = {}
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        key, _, value = line.partition(":")
        if key in ("VmRSS", "VmHWM"):
            amount, unit = value.split()
            require(unit == "kB" and int(amount) > 0, "PRESSURE_RSS_UNIT")
            fields[key] = int(amount) * 1024
    return {"worker_rss_bytes": fields["VmRSS"], "worker_hwm_bytes": fields["VmHWM"]}


def snapshot(sql, cache, *, initial=False):
    return validate_snapshot(json.loads(sql(CACHE_STATS)), cache, initial=initial)


def validate_snapshot(current, cache, *, initial):
    require(current["opened"] is initial and current["budget"] == w.CACHE_BYTES, "PRESSURE_CACHE_IDENTITY")
    pid = current["pid"]
    require(type(pid) is int and pid > 0 and os.sched_getaffinity(pid) == os.sched_getaffinity(0),
            "PRESSURE_WORKER_AFFINITY")
    for field in COUNTERS:
        counter = current[field]
        require(set(counter) == {"entries", "bytes"}
                and all(type(n) is int and n >= 0 for n in counter.values()), "PRESSURE_COUNTER")
        if initial:
            require(not any(counter.values()), "PRESSURE_NEW_CACHE_COUNTERS")
    for field in (*CUMULATIVE, "memory_used_bytes"):
        require(type(current[field]) is int and current[field] >= 0, "PRESSURE_CACHE_BYTES")
    require(current["memory_used_bytes"] <= w.CACHE_BYTES["ram"], "PRESSURE_RAM_BUDGET")
    if initial:
        require(current["memory_used_bytes"] == current["memory_evictions"] == 0, "PRESSURE_NEW_CACHE_RAM")
        require(current["disk_hit_aligned_bytes"] == 0, "PRESSURE_NEW_CACHE_COUNTERS")
    else:
        require(current["memory_used_bytes"] > 0, "PRESSURE_EMPTY_CACHE")
    info = (cache / "blocks").stat()
    require(info.st_dev == cache.parent.stat().st_dev and info.st_size == w.CACHE_BYTES["disk"],
            "PRESSURE_DEVICE_SIZE")
    current["allocated_bytes"] = info.st_blocks * 512
    current.update(rss(pid))
    return current


def check_reinsertion(before, after, run):
    previous, current = before.get("reinsertion"), after.get("reinsertion")
    policy = (run or {}).get("cache_open", {}).get("policy")
    if previous is None and current is None:
        require(policy in (None, "off"), "PRESSURE_REINSERTION_REGRESSION")
        return
    require(previous is not None and current is not None
            and current["history_bytes"] == previous["history_bytes"] > 0
            and all(type(current[k]) is int and current[k] >= previous[k] >= 0 for k in REINSERTION),
            "PRESSURE_REINSERTION_REGRESSION")
    entries, size = (after["disk_hits"][k] - before["disk_hits"][k] for k in ("entries", "bytes"))
    aligned = after["disk_hit_aligned_bytes"] - before["disk_hit_aligned_bytes"]
    fills = after["source_fills"]["bytes"] - before["source_fills"]["bytes"]
    require(valid_copy_transition(previous, current)
            and current["eviction_enqueues"] <= after["memory_evictions"]
            and valid_copy_sample(previous, current, fills, entries, size, aligned),
            "PRESSURE_REHIT_TRANSITION")
    require(valid_reserve(previous, current, policy, after["memory_hits"]),
            "PRESSURE_RESERVED_CREDIT")
    total = after["device_read_request_bytes"] - run["initial"]["device_read_request_bytes"]
    require(valid_copy_reads(current, total - after["disk_hit_aligned_bytes"]), "DISK_COPY_READS")


def delta(before, after, *, recovered=False, run=None):
    require(before["pid"] == after["pid"], "PRESSURE_WORKER_CHANGED")
    change = {field: after[field] for field in RESOURCE_BYTES}
    check_reinsertion(before, after, run)
    if after.get("reinsertion") is not None:
        # Unlike per-query hit deltas, asynchronous decisions can lag their
        # triggering fills. Keep the cumulative observations through close.
        change["reinsertion_totals"] = after["reinsertion"]
    for field in CUMULATIVE:
        change[field] = after[field] - before[field]
        require(change[field] >= 0, "PRESSURE_COUNTER_REGRESSION")
    for field in COUNTERS:
        counts = {key: after[field][key] - before[field][key] for key in ("entries", "bytes")}
        require(0 <= counts["entries"] <= counts["bytes"]
                and bool(counts["entries"]) == bool(counts["bytes"]), "PRESSURE_COUNTER_REGRESSION")
        change[field] = counts
    require(any(change[name]["entries"] for name in COUNTERS), "PRESSURE_NO_RESOLUTIONS")
    if before["opened"]:
        if recovered:
            require(
                change["disk_hits"]["entries"] > 0 and change["device_read_request_bytes"] > 0
                and change["source_fills"]["entries"] == 0, "PRESSURE_NOT_RECOVERED",
            )
        else:
            require(change["source_fills"]["entries"] > 0, "PRESSURE_NO_COLD_FILL")
    require(valid_disk_hits(change["disk_hits"], change["disk_hit_aligned_bytes"], change["device_read_request_bytes"]),
            "PRESSURE_DISK_READS")
    return change


def cache_summary(samples):
    stats = [sample["cache"] for sample in samples]
    total = {
        name: {field: sum(row[name][field] for row in stats) for field in ("entries", "bytes")}
        for name in COUNTERS
    }
    for field in ("entries", "bytes"):
        resolved = sum(total[name][field] for name in COUNTERS)
        require(resolved > 0, "PRESSURE_NO_RESOLUTIONS")
        total[f"resolved_{field}"] = resolved
        for name in COUNTERS:
            total[name][f"{field}_share"] = round(total[name][field] / resolved, 8)
    total.update({field: sum(row[field] for row in stats) for field in CUMULATIVE})
    total["sampled_peak"] = {field: max(row[field] for row in stats) for field in RESOURCE_BYTES}
    return total


def summarize(samples, *, diagnostic, wall_ns=None):
    if diagnostic:
        summary = {"queries": len(samples), "cache": cache_summary(samples)}
        for field in ("s3_range_get_attempts", "s3_range_gets", "s3_bytes"):
            summary[field] = sum(row[field] for row in samples)
    else:
        summary = w.summarize(samples)
        if wall_ns is not None:
            summary["closed_loop_qps"] = round(len(samples) * 1e9 / wall_ns, 4)
    summary["s3_first_seen_bytes"] = sum(row["s3_first_seen_bytes"] for row in samples)
    summary["s3_repeated_bytes"] = summary["s3_bytes"] - summary["s3_first_seen_bytes"]
    summary["min_recall_at_10"] = min(row["recall_at_10"] for row in samples)
    summary["mean_recall_at_10"] = round(sum(row["recall_at_10"] for row in samples) / len(samples), 6)
    return summary


class PressureWorkload(w.Workload):
    summary_key = "pressure_summary"
    requires_strace = False
    mixed_phases = {("mixed", "replay")}

    @staticmethod
    def configure(report, args):
        require(args.s3_range_mss_bytes is None, "PRESSURE_DEFAULT_MSS")
        report.update(
            workload="cache-pressure-v1", pressure_runner=w.file_fingerprint(Path(__file__)),
            scenarios=dict(plans(args.query_count)), reverse=args.reverse, runs=[], quality={},
        )

    @staticmethod
    def workers(report):
        return [run["worker"] for run in report["runs"]]

    @staticmethod
    def origin_observations(report):
        for run in report["runs"]:
            for phase in run.get("phases", {}).values():
                for sample in phase["samples"]:
                    yield sample, sample
            worker = run["worker"]
            if "worker_total" in worker:
                yield worker["worker_total"], worker

    @staticmethod
    def gates(report):
        require(w.file_fingerprint(Path(__file__)) == report["pressure_runner"], "PRESSURE_RUNNER_CHANGED")
        quality = report["quality"]
        require(set(quality) == {str(i) for i in range(report["query_count"])}, "PRESSURE_MISSING_QUERY")
        summary = report["pressure_summary"]
        control = summary["cycle_4"]["replay"]
        cache = control["diagnostic"]["cache"]
        gates = {
            "recall": all(q["recall_at_10"] >= w.MINIMUM_RECALL for q in quality.values()),
            "origin_accounting": report["origin_accounting"]["passed"],
            "workers": all(not run["worker_failures"] for run in report["runs"]),
            "hot_control": (
                all(control[mode]["s3_range_get_attempts"] == 0 for mode in MODES)
                and cache["memory_hits"]["entries"] == cache["resolved_entries"]
                and cache["memory_evictions"] == 0
            ),
        }
        # The short smoke run validates the fixture without claiming RAM pressure.
        if report["query_count"] == w.QUERY_ROWS:
            replay = summary["cycle_100"]["replay"]["diagnostic"]["cache"]
            gates["ram_pressure"] = (
                replay["memory_evictions"] > 0 and replay["disk_hits"]["entries"] > 0
                and replay["device_read_request_bytes"] > 0
            )
        return gates

    def execute(self, queries, report):
        report["stage"] = "pressure_oracles"
        self.object_ids = {obj: index for index, obj in enumerate(sorted(self.object_roles))}
        report["object_roles"] = [self.object_roles[obj] for obj in self.object_ids]
        oracles = {q.number: w.oracle_for(q, self.rows, self.routes) for q in queries}
        references = {}
        summary = report["pressure_summary"] = {}
        scenarios = list(report["scenarios"].items())
        if self.args.reverse:
            scenarios.reverse()
        for name, phases in scenarios:
            summary[name] = {}
            for mode in reversed(MODES) if self.args.reverse else MODES:
                report["stage"] = f"{name}_{mode}"
                run = {"scenario": name, "mode": mode, "worker": {}, "phases": {}}
                report["runs"].append(run)
                with w.recording(run):
                    self.run_worker(run, phases, queries, oracles, references, report["quality"])
                for phase, observation in run["phases"].items():
                    summary[name].setdefault(phase, {})[mode] = observation["summary"]
                print(f"{name} {mode} complete", flush=True)

    def run_worker(self, run, phases, queries, oracles, references, quality):
        coverage = Coverage()
        directory = TemporaryDirectory(prefix="pressure-", dir=self.args.output_dir)
        with w.preserved_exit(directory, run, "cache_cleanup", "cache_cleanup_failure") as root:
            cache = Path(root) / "cache"
            require(not cache.exists(), "WORKLOAD_CACHE_NOT_FRESH")
            self.measure_worker(cache, coverage, run, phases, queries, oracles, references, quality)

    def open_worker_cache(self, sql, cache, run):
        if run["mode"] == "diagnostic":
            run["stage"] = "open_diagnostics"
            run["initial"] = snapshot(sql, cache, initial=True)
            return run["initial"]

    def close_worker_cache(self, sql, run, previous):
        require(sql(w.CLOSE_CACHE) == "true", "WORKLOAD_CACHE_CLOSE")

    def measure_worker(self, cache, coverage, run, phases, queries, oracles, references, quality, *,
                       recovered=False, observe=None):
        diagnostic = run["mode"] == "diagnostic"
        require(observe is None or diagnostic, "PRESSURE_TIMED_OBSERVER")
        run["stage"] = "attach"
        with self.prepared_client(cache, run["worker"]) as sql:
            previous = self.open_worker_cache(sql, cache, run)
            for phase, ids in phases.items():
                run["stage"] = phase
                observation = run["phases"][phase] = {"samples": []}
                # All validation and range accounting run outside the timed
                # batch. Diagnostic probes execute in a different worker.
                results = []
                primary_failed = False
                start = perf_counter_ns()
                try:
                    for number in ids:
                        sample = {"query_id": number}
                        observation["samples"].append(sample)
                        results.append(self.measure(sql, queries[number], sample))
                        if diagnostic:
                            current = snapshot(sql, cache)
                            sample["cache"] = delta(previous, current, recovered=recovered, run=run)
                            previous = current
                            if observe is not None:
                                observe(phase, sample, current)
                except BaseException:
                    primary_failed = True
                    raise
                finally:
                    wall_ns = perf_counter_ns() - start
                    observation.update(wall_ns=wall_ns, completed_queries=len(results))
                    if not primary_failed:
                        run["stage"] = phase + "_validation"
                    try:
                        self.validate_phase(observation["samples"], results, coverage,
                                            queries, oracles, references, quality)
                    except BaseException as error:
                        if not primary_failed:
                            raise
                        observation["validation_failure"] = w.failure_details(phase + "_validation", error)
                samples = observation["samples"]
                totals = observation["summary"] = summarize(samples, diagnostic=diagnostic, wall_ns=wall_ns)
                if (run["scenario"], phase) in self.mixed_phases:
                    totals["hot"] = summarize([s for s in samples if s["query_id"] < HOT], diagnostic=diagnostic)
                    totals["background"] = summarize(
                        [s for s in samples if s["query_id"] >= HOT], diagnostic=diagnostic,
                    )
            if not diagnostic:
                # The node must already exist with counters disabled.
                # Only probe after the last timed batch.
                run["stage"] = "timing_control"
                sql(CACHE_STATS, error="Cache statistics were not enabled at open")
                run["disabled_stats_verified"] = True
            run["stage"] = "close"
            self.close_worker_cache(sql, run, previous)
        run["stage"] = "device"
        info = (cache / "blocks").stat()
        require(info.st_dev == self.args.output_dir.stat().st_dev and info.st_size == w.CACHE_BYTES["disk"],
                "PRESSURE_DEVICE_SIZE")
        run["closed_device"] = {"file_bytes": info.st_size, "allocated_bytes": info.st_blocks * 512}
        run["stage"] = "worker_accounting"
        samples = [sample for phase in run["phases"].values() for sample in phase["samples"]]
        failures = run["worker_failures"] = w.worker_gate(run["scenario"], run["worker"], samples)
        if any(sample["s3_range_get_attempts"] != sample["s3_range_gets"] for sample in samples):
            failures.append("incomplete_get")
        if recovered:
            if samples[0]["s3_range_get_attempts"]:
                failures.append("recovery_get")
        elif any(role["requests"] == 0 for role in samples[0]["by_role"].values()):
            failures.append("missing_cold_role")

    def validate_phase(self, samples, results, coverage, queries, oracles, references, quality):
        # A timed-out query can already have issued GETs. Finish the entire
        # frozen prefix even when an earlier validation detects bad output.
        first_error = None
        for index, sample in enumerate(samples):
            if "origin_event_end" in sample:
                try:
                    self.account_sample(sample, coverage)
                except Exception as error:
                    sample["accounting_failure"] = w.failure_details("sample_accounting", error)
                    first_error = first_error or error
            if index >= len(results):
                continue
            number, result = sample["query_id"], results[index]
            try:
                if number in references:
                    w.compare_result(result, references[number], sample, "PRESSURE_RESULT_CHANGED")
                else:
                    quality[str(number)] = self.validate_query(result, queries[number], oracles[number])
                    references[number] = result
                sample["recall_at_10"] = quality[str(number)]["recall_at_10"]
            except Exception as error:
                sample["validation_failure"] = w.failure_details("sample_validation", error)
                first_error = first_error or error
        if first_error is not None:
            raise first_error

    def validate_query(self, result, query, oracle):
        return w.validate_result(result, query, oracle, self.rows, self.routes, self.identity)

    def account_sample(self, sample, coverage):
        with self.store.origin_lock:
            events = self.store.origin_events[sample["origin_event_start"]:sample["origin_event_end"]]
        # Stable indices allow replaying the interval math without exposing keys or version IDs.
        ranges = [entry for kind, _, entry in events if kind == "success"]
        sample["ranges"] = [[self.object_ids[key, version], offset, length] for key, version, offset, length in ranges]
        new = sum(coverage.add(*entry) for entry in ranges)
        require(0 <= new <= sample["s3_bytes"], "PRESSURE_RANGE_ACCOUNTING")
        sample.update(s3_first_seen_bytes=new, s3_repeated_bytes=sample["s3_bytes"] - new)
        if "cache" in sample:
            require(sample["cache"]["source_fills"]["bytes"] <= sample["s3_bytes"], "PRESSURE_UNBACKED_FILL")


def main():
    require(__debug__, "WORKLOAD_REQUIRES_ASSERTIONS")
    parser = argparse.ArgumentParser(description=__doc__)
    w.add_service_arguments(parser)
    parser.add_argument("--query-count", type=int, choices=(8, w.QUERY_ROWS), default=w.QUERY_ROWS)
    parser.add_argument("--reverse", action="store_true", help="Reverse scenario and diagnostic/timing order")
    parser.set_defaults(profile_cold_ranges=False, profile_warm=False, profile_restart=False, s3_range_mss_bytes=None)
    with w.workload_environment():
        w.run(parser.parse_args(), PressureWorkload)


if __name__ == "__main__":
    main()
