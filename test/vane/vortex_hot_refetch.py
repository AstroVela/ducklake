#!/usr/bin/env python3
"""Reconstruct hot entry placement from paired disk pressure reports."""

import argparse
import csv
import json
import math
from pathlib import Path


HOT = [0, 1, 2, 3]
SLOTS = 16
MIB = 1 << 20


def check(condition, message):
    if not condition:
        raise ValueError(message)


def p95(samples):
    times = sorted(row["latency_ns"] for row in samples)
    return round(times[math.ceil(len(times) * 0.95) - 1] / 1e6, 3)


def gets(samples):
    return sum(row["s3_range_gets"] for row in samples)


def misses(samples):
    return sum(row["s3_range_gets"] > 0 for row in samples)


def check_schedule(report):
    count, order = report["query_count"], report["background_order"]
    check(count in (8, 100) and order in ("natural", "rotate", "stripe"), "Unknown treatment")
    check(0 <= report["hot_shift"] < report["hot_every"], "Invalid hot shift")
    plan = report["scenarios"]
    sweep = plan["disk"]["fill"]
    check(plan["disk"] == {"recovered": [100], "prime": HOT, "fill": sweep,
                           "revisit": [100], "replay": sweep}
          and plan["seed"] == {"cold": [100]} and plan["control"]["fill"] == HOT, "Unexpected probe schedule")
    background = [q for q in sweep if q not in HOT]
    check(len(background) == count * 5, "Background count changed")
    # Compute expected table and query from a linear position independently
    # of the runner's nested loops.
    stripe = (4 if count == 8 else 20) if order == "stripe" else count
    for i, q in enumerate(background):
        table = (i // stripe + int(order == "rotate")) % 5
        number = i // (stripe * 5) * stripe + i % stripe
        check(q == (table + 2) * 100 + number, "Background order differs from treatment")
    modes = ["diagnostic", "timed"] if report["reverse"] else ["timed", "diagnostic"]
    controls = [("control", mode) for mode in modes]
    pairs = [(name, mode) for mode in modes for name in ("seed", "disk")]
    expected = pairs + controls if report["reverse"] else controls + pairs
    check([(r["scenario"], r["mode"]) for r in report["runs"]] == expected, "Unexpected worker order")


class Inventory:
    """Replay anonymous placements and discard the contents of replaced regions."""

    def __init__(self, seed, prime):
        self.expected = seed
        self.last = 0
        self.prime = prime
        self.heads = [0] * SLOTS
        self.live = {}
        self.retired = 0

    def advance(self, row, *, allow_hot=False):
        self.expected += row["cache"]["source_fills"]["entries"]
        if "regions" not in row:
            return set()
        mark = row["regions"]
        heads = mark["heads"]
        check(mark["last"] == self.expected and len(heads) == SLOTS and 0 in heads, "Unsettled region index")
        active = [n for n in heads if n]
        check(len(set(active)) == len(active), "Duplicate region head")
        for old, new in zip(self.heads, heads):
            if old != new:
                check(new == 0 or self.last < new <= self.expected, "Invalid region generation")
                self.retired += int(old != 0)
        self.live = {key: slot for key, slot in self.live.items() if heads[slot] == self.heads[slot]}
        added = set()
        for key, slot in mark["placed"]:
            check(allow_hot and 0 <= key < self.prime and key not in self.live, "Invalid hot placement")
            check(0 <= slot < SLOTS and heads[slot], "Hot placement in an empty region")
            self.live[key] = slot
            added.add(key)
        counts = [0] * SLOTS
        for slot in self.live.values():
            counts[slot] += 1
        check(counts == mark["hot_per_region"], "Hot inventory differs from scanned counts")
        check(len(added) <= self.expected - self.last, "More placements than insertions")
        self.heads, self.last = heads, self.expected
        return added


def hot_groups(phases, seed):
    """Report entry state immediately before and after each diagnostic hot group."""
    def samples(phase):
        return phases[phase]["samples"]

    prime = sum(row["cache"]["source_fills"]["entries"] for row in samples("prime"))
    inventory = Inventory(seed, prime)
    inventory.advance(samples("recovered")[0])
    for row in samples("prime"):
        inventory.advance(row, allow_hot=row["query_id"] == HOT[-1])
    check(prime and len(inventory.live) == prime, "Incomplete initial hot inventory")
    position = 0
    previous_retired = 0
    for phase in ("fill", "replay"):
        if phase == "replay":
            inventory.advance(samples("revisit")[0])
        batch = samples(phase)
        i = 0
        while i < len(batch):
            if batch[i]["query_id"] >= 200:
                position += 1
                inventory.advance(batch[i])
                i += 1
                continue
            group = batch[i:i + len(HOT)]
            check([s["query_id"] for s in group] == HOT, "Unexpected hot order")
            check(i and "regions" in batch[i - 1] and "regions" in group[-1], "Missing hot boundary")
            before = set(inventory.live)
            retired = inventory.retired
            for row in group[:-1]:
                inventory.advance(row)
            added = inventory.advance(group[-1], allow_hot=True)
            slot, query = divmod(batch[i - 1]["query_id"], 100)
            fills = sum(row["cache"]["source_fills"]["entries"] for row in group)
            check(len(added) <= fills, "Placements exceed hot fills")
            yield {
                "phase": phase, "background_position": position, "preceding_table": slot - 2,
                "preceding_sift_id": query, "regions_retired_between": retired - previous_retired,
                "regions_retired_during": inventory.retired - retired, "prime_entries": prime,
                "absent_before": prime - len(before), "absent_after": prime - len(inventory.live),
                "refilled_absent": len(added - before), "refilled_present": len(added & before),
                "unmatched_fills": fills - len(added), "diagnostic_gets": gets(group),
                "diagnostic_queries_with_get": misses(group),
                **{tier: sum(row["cache"][tier]["entries"] for row in group)
                   for tier in ("source_fills", "memory_hits", "disk_hits")},
            }
            previous_retired = inventory.retired
            i += len(HOT)
        check("regions" in batch[-1] and inventory.last == inventory.expected, "Unobserved sweep tail")


def summarize(report):
    check(report["workload"] == "disk-pressure-v2" and report["status"] == "passed"
          and report["gates"] and all(report["gates"].values()) and report.get("region_observer"),
          "Expected a successful disk pressure run with --observe-regions")
    check(report["cache_budget_bytes"] == {"ram": 16 * MIB, "disk": 64 * MIB}
          and report["s3_range_mss_bytes"] is None, "Cache or TCP settings changed")
    check_schedule(report)
    label = {k: report[k] for k in ("background_order", "hot_every", "hot_shift", "reverse")}
    count = report["query_count"]
    every, shift = label["hot_every"], label["hot_shift"]
    plan = report["scenarios"]
    index = {}
    for run in report["runs"]:
        name, mode = run["scenario"], run["mode"]
        check(run["state"] == "complete" and not run["worker_failures"] and
              run.get("disabled_stats_verified", False) == (mode == "timed"), "Invalid worker evidence")
        phases = run["phases"]
        check(list(phases) == list(plan[name]), "Unexpected phase order")
        for phase, record in phases.items():
            check([r["query_id"] for r in record["samples"]] == plan[name][phase], "Unexpected query order")
            if (name, mode) != ("disk", "diagnostic"):
                check(not any("regions" in r for r in record["samples"]), "Observer outside diagnostic sweep")
        index[name, mode] = phases
    disk = index["disk", "timed"]
    control = index["control", "timed"]["replay"]["samples"]
    background, hot = [], []
    for phase in ("fill", "replay"):
        for row in disk[phase]["samples"]:
            if row["query_id"] in HOT:
                hot.append(row)
            else:
                background.append(row)
    seed = index["seed", "diagnostic"]["cold"]["samples"][0]["cache"]["source_fills"]["entries"]
    groups = []
    for n, diag in enumerate(hot_groups(index["disk", "diagnostic"], seed), 1):
        span = slice(4 * (n - 1), 4 * n)
        a, b = control[span], hot[span]
        check([s["query_id"] for s in a] == [s["query_id"] for s in b] == HOT and not gets(a),
              "Unmatched hot control")
        check(diag["background_position"] == n * every - shift, "Hot cadence changed")
        groups.append({
            **label, "group": n, **diag, "timed_gets": gets(b), "timed_queries_with_get": misses(b),
            "timed_bytes": sum(r["s3_bytes"] for r in b),
            "timed_mean_ms": round(sum(r["latency_ns"] for r in b) / 4e6, 3),
            "control_mean_ms": round(sum(r["latency_ns"] for r in a) / 4e6, 3),
        })
    check(len(background) == 10 * count == len(groups) * every
          and len(hot) == len(control) == len(groups) * 4, "Wrong sweep size")
    summary = {
        **label, "hot_queries": len(hot), "hot_queries_with_get": misses(hot),
        "control_p95_ms": p95(control), "hot_p95_ms": p95(hot), "hot_gets": gets(hot),
        "hot_bytes": sum(r["s3_bytes"] for r in hot), "background_gets": gets(background),
        "background_bytes": sum(r["s3_bytes"] for r in background),
        "groups_all_present": sum(not g["absent_before"] for g in groups),
        "gets_all_present": sum(g["diagnostic_gets"] for g in groups if not g["absent_before"]),
        "groups_absent_no_get": sum(g["absent_before"] > 0 and not g["diagnostic_gets"] for g in groups),
        "groups_all_absent": sum(g["prime_entries"] == g["absent_before"] for g in groups),
        "gets_all_absent": sum(g["diagnostic_gets"] for g in groups if g["prime_entries"] == g["absent_before"]),
        **{field: sum(g[field] for g in groups)
           for field in ("diagnostic_gets", "source_fills", "refilled_absent", "refilled_present", "unmatched_fills")},
    }
    for mode in ("timed", "diagnostic"):
        bursts = [g for g in groups if g[mode + "_queries_with_get"] == len(HOT)]
        summary[mode + "_groups_all_four"] = " ".join(str(g["group"]) for g in bursts)
        summary[mode + "_background_positions"] = " ".join(str(g["background_position"]) for g in bursts)
        summary[mode + "_gets_in_groups_all_four"] = sum(g[mode + "_gets"] for g in bursts)
    return summary, groups


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("reports", nargs="+", type=Path)
    args = parser.parse_args()
    reference, cases, totals, groups = None, set(), [], []
    for path in args.reports:
        report = json.loads(path.read_text())
        inputs = {k: report[k] for k in (
            "dataset", "quality", "cpu_affinity", "query_count", "native_artifacts", "minio_sha256",
            "disk_runner", "pressure_runner", "runner_sha256", "region_observer",
        )}
        if reference is None:
            reference = inputs
        check(reference == inputs, "Inputs, runner, results or routes differ across runs")
        key = tuple(report[k] for k in ("background_order", "hot_every", "hot_shift", "reverse"))
        check(key not in cases, "Duplicate case")
        cases.add(key)
        total, observations = summarize(report)
        totals.append(total)
        groups.extend(observations)
    for order, every, shift, reverse in cases:
        check((order, every, shift, not reverse) in cases, "Each schedule needs both worker orders")
    args.output_dir.mkdir(mode=0o700)
    for name, rows in (("summary", totals), ("groups", groups)):
        with (args.output_dir / (name + ".csv")).open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    main()
