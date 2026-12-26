#!/usr/bin/env python3
"""Compare equal-capacity disk reclaim treatments from raw pressure samples."""

import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

import vortex_hot_refetch as hot
from vortex_hot_refetch import check


BUDGET = {"ram": 16 * hot.MIB, "disk": 64 * hot.MIB}
POLICIES = ("off", "recent", "deferred")
SCHEDULE = ("background_order", "hot_every", "hot_shift", "probe_after")
INPUTS = tuple(key for key in hot.INPUT_FIELDS if key != "region_observer") + (
    "boot_sha256", "object_roles", "object_tables", "inventory_reader",
)
TABLES = ["items", "probe", *(f"background_{i}" for i in range(5))]
TIERS = ("memory_hits", "disk_hits", "source_fills")
IO = ("device_read_request_bytes", "device_write_request_bytes")
DECISIONS = (
    "examined", "over_budget", "selected", "enqueue_attempts", "selected_aligned_bytes",
    "reserved_skips", "reserved_enqueues", "reserved_aligned_bytes",
    "deferred", "eviction_enqueues", "enqueued_aligned_bytes",
    "copy_read_requests", "copy_read_request_bytes",
    "eviction_aligned_bytes", "eviction_rehits", "eviction_rehit_aligned_bytes",
    "disk_rehits", "rehit_aligned_bytes", "tracking_gaps",
)


def count(value):
    check(type(value) is int and value >= 0, "Invalid counter")
    return value


def rate(part, total):
    return round(100 * part / total, 4) if total else None


# Uncompressed Foyer entries have a header, key and two u64 length prefixes.
OVERHEAD = 36 + 40 + 2 * 8


def batch(entries, size):
    # At most one MiB of entry data plus a page for serialization and alignment.
    return 0 <= entries and entries * 4096 <= size <= entries * (hot.MIB + 4096) and size % 4096 == 0


def fits_payload(payload, *groups, other_entries=0):
    """Bound each (entry count, aligned bytes) group and any remaining entries."""
    if other_entries < 0:
        return False
    least, most = other_entries, other_entries * hot.MIB
    for entries, size in groups:
        if not batch(entries, size):
            return False
        # Every first page holds at least one byte. The first extra page
        # needs 4096 - OVERHEAD more bytes, every further page needs 4096.
        extra = size - 4096 * entries
        least += entries + extra - OVERHEAD * min(entries, extra // 4096)
        # Entries needing a 257th page have at most 1 MiB of payload.
        capped = max(0, (size - entries * hot.MIB) // 4096)
        most += size - OVERHEAD * entries - (4096 - OVERHEAD) * capped
    return least <= payload <= most


def valid_disk_hits(counter, aligned, reads):
    return aligned <= reads and fits_payload(counter["bytes"], (counter["entries"], aligned))


def valid_copy_reads(stats, nonforeground):
    # A disk selection may still be waiting for its device request.
    # A completed load may be stale or waiting for submission.
    loaded, size = stats["copy_read_requests"], stats["copy_read_request_bytes"]
    ram, resident = stats["eviction_enqueues"], stats["eviction_aligned_bytes"]
    return (batch(loaded, size)
            and batch(stats["selected"] - ram - loaded, stats["selected_aligned_bytes"] - resident - size)
            and batch(loaded - (stats["enqueue_attempts"] - ram), size - (stats["enqueued_aligned_bytes"] - resident))
            and size <= nonforeground)


def valid_credit(before, after, fills):
    """Fill and selection may interleave within a sample. Reject impossible ending balances."""
    limit = BUDGET["disk"] // 2
    spent = 2 * (after["selected_aligned_bytes"] - before["selected_aligned_bytes"])
    available = before["credit_bytes"] + fills
    # All fills first gives the most overflow, spending as we go gives the least.
    return (type(after["credit_bytes"]) is int and 0 <= before["credit_bytes"] <= limit and fills >= 0
            and max(0, min(limit, available) - spent) <= after["credit_bytes"] <= min(limit, available - spent))


def valid_reserve(before, after, policy, memory_hits):
    """Only a RAM hit after deferral can authorize a write below the reserve."""
    if policy != "deferred":
        return policy == "recent" and not any(after[k] for k in (
            "deferred", "reserved_skips", "reserved_enqueues", "reserved_aligned_bytes"))
    # The driver fixes the region at 4 MiB and the credit limit at half the device.
    floor = 2 * min(4 * hot.MIB, BUDGET["disk"] // 16)
    reserved = after["reserved_enqueues"] - before["reserved_enqueues"]
    used = after["reserved_aligned_bytes"] - before["reserved_aligned_bytes"]
    ram = after["eviction_enqueues"] - before["eviction_enqueues"]
    written = after["eviction_aligned_bytes"] - before["eviction_aligned_bytes"]
    selected = after["selected_aligned_bytes"] - before["selected_aligned_bytes"]
    # Each ordinary selection leaves at least the floor. Only reserved
    # writes after the last ordinary selection can reduce it. At the first
    # crossing only ordinary charges and that one write can have been paid.
    first = min(hot.MIB + 4096, used - (reserved - 1) * 4096)
    return (fits_payload(memory_hits["bytes"], (after["reserved_enqueues"], after["reserved_aligned_bytes"]),
                         other_entries=memory_hits["entries"] - after["reserved_enqueues"])
            and batch(reserved, used) and batch(ram - reserved, written - used)
            and (selected == used or after["credit_bytes"] + 2 * used >= floor)
            and (not reserved or before["credit_bytes"] - 2 * (selected - used + first) < floor))


def valid_copy_transition(before, after):
    """Validate the prefix seen by one query, including both copy paths."""
    def paths(s):
        ram = (s["eviction_enqueues"], s["eviction_aligned_bytes"],
               s["eviction_rehits"], s["eviction_rehit_aligned_bytes"])
        total = (s["enqueue_attempts"], s["enqueued_aligned_bytes"], s["disk_rehits"], s["rehit_aligned_bytes"])
        return ram, tuple(a - b for a, b in zip(total, ram))

    selected = after["selected"] - before["selected"]
    selected_bytes = after["selected_aligned_bytes"] - before["selected_aligned_bytes"]
    ram = after["eviction_enqueues"] - before["eviction_enqueues"]
    ram_bytes = after["eviction_aligned_bytes"] - before["eviction_aligned_bytes"]
    examined = after["examined"] - before["examined"]
    deferred = after["deferred"] - before["deferred"]
    # RAM selection and submission share the statistics lock. A disk load
    # can complete later, but its selection can never fund a RAM submission.
    if not (after["tracking_gaps"] == 0 and after["eviction_enqueues"] <= after["deferred"]
            and selected - ram <= examined - deferred
            and after["selected"] + after["over_budget"] <= after["examined"]
            and batch(selected - ram, selected_bytes - ram_bytes)
            and batch(after["copy_read_requests"] - before["copy_read_requests"],
                      after["copy_read_request_bytes"] - before["copy_read_request_bytes"])
            and after["reserved_skips"] - before["reserved_skips"] <= after["over_budget"] - before["over_budget"]
            and batch(after["selected"] - after["enqueue_attempts"],
                      after["selected_aligned_bytes"] - after["enqueued_aligned_bytes"])):
        return False
    for (n0, size0, h0, used0), (n, size, h, used) in zip(paths(before), paths(after)):
        # A return may consume an earlier submission. Both the cumulative
        # outstanding pool and the additions since the last sample must fit.
        if not (batch(n - h, size - used) and batch(n - n0, size - size0) and batch(h - h0, used - used0)):
            return False
    return True


def valid_copy_sample(before, after, fill_bytes, disk_entries, disk_bytes, disk_aligned):
    """Only credit already-earned writes and this query's verified disk resolutions."""
    hits = after["disk_rehits"] - before["disk_rehits"]
    used = after["rehit_aligned_bytes"] - before["rehit_aligned_bytes"]
    ram_hits = after["eviction_rehits"] - before["eviction_rehits"]
    ram_used = after["eviction_rehit_aligned_bytes"] - before["eviction_rehit_aligned_bytes"]
    return (fits_payload(disk_bytes, (ram_hits, ram_used), (hits - ram_hits, used - ram_used),
                         (disk_entries - hits, disk_aligned - used))
            and valid_credit(before, after, fill_bytes))


def check_inventory(report, index, cost):
    """Prove all attempted rewrites were present before retirement or at close."""
    inventory = report["inventory"]
    first = index["seed", "diagnostic"]["cold"]["samples"]
    recovered = index["disk", "diagnostic"]["recovered"]["samples"]
    initial = sum(count(s["cache"]["source_fills"]["entries"]) for s in first)
    check(inventory["seed"] == [[1, initial]] and initial > 0
          and initial == sum(count(s["cache"]["disk_hits"]["entries"]) for s in recovered),
          "Seed inventory does not match recovered entries")
    last = initial + cost["fill_entries"] + cost["enqueue_attempts"]
    check(inventory["end"] and inventory["end"][-1][1] == last, "Incomplete insertion sequence")
    spans = []
    for snapshot in (inventory["seed"], *inventory["snapshots"], inventory["end"]):
        previous = 0
        for lo, hi in snapshot:
            check(previous < count(lo) <= count(hi) <= last, "Invalid index ranges")
            spans.append((lo, hi))
            previous = hi
    covered = 0
    for start, stop in sorted(spans):
        check(start <= covered + 1, "Unconfirmed copy publication")
        covered = max(covered, stop)
    check(covered == last, "Incomplete publication history")


def retired_unhit_min(inventory, samples, cost):
    """Conservative lower bounds per copy path in the serial pressure worker."""
    # check_inventory has established one sequence per fill and rewrite.
    # A fill is recorded before delivering its result. The rewriter samples
    # attempts under its enqueue lock. At each completed SQL boundary we
    # therefore know a sequence prefix, but not the order within the SQL.
    last_absent = inventory["end"][0][0] - 1
    fills = inventory["seed"][0][1]
    early = ram = 0
    for sample in samples:
        cache = sample["cache"]
        fills += cache["source_fills"]["entries"]
        decisions = cache.get("reinsertion_totals", {})
        submitted = decisions.get("enqueue_attempts", 0)
        if fills + submitted > last_absent:
            break  # Exclude the entire interval crossing the first surviving sequence.
        early, ram = submitted, decisions.get("eviction_enqueues", 0)

    # Give every observed return, even a later one, to the early copies
    # of its path first. No assumption about the lifetime of the others.
    missed_ram = max(0, ram - cost["eviction_rehits"])
    missed_disk = max(0, early - ram - (cost["disk_rehits"] - cost["eviction_rehits"]))
    return dict(unhit_retired_min=missed_ram + missed_disk, unhit_retired_ram_min=missed_ram,
                unhit_retired_immediate_min=missed_disk)


def write_cost(run, policy, samples):
    """Whole reopened worker including prime, probe, both sweeps and shutdown."""
    initial, final = run["initial"], run["closed_stats"]
    check(initial["opened"] is True and final["opened"] is False
          and initial["pid"] == final["pid"] == run["cache_open"]["pid"]
          and initial["budget"] == final["budget"] == BUDGET, "Cache changed before close")
    for field in TIERS:
        for unit in ("entries", "bytes"):
            check(count(initial[field][unit]) == 0
                  and count(final[field][unit]) == sum(count(s["cache"][field][unit]) for s in samples),
                  "Closed entry counts disagree with sample deltas")
    totals = {}
    for metric in ("memory_used_bytes", "worker_hwm_bytes"):
        totals["peak_" + metric] = max(count(initial[metric]), count(final[metric]),
                                       *(count(s["cache"][metric]) for s in samples))
    check(0 < totals["peak_memory_used_bytes"] <= BUDGET["ram"], "RAM budget exceeded")
    check(final["memory_used_bytes"] == samples[-1]["cache"]["memory_used_bytes"]
          and count(final["memory_evictions"]) == sum(count(s["cache"]["memory_evictions"]) for s in samples),
          "Closing RAM counters changed")
    for field in IO:
        total = count(final[field]) - count(initial[field])
        sampled = sum(count(s["cache"][field]) for s in samples)
        check(total >= sampled, "Closed device counters precede the last sample")
        totals[field] = total
        totals["after_last_" + field] = total - sampled
    fills = totals["fill_bytes"] = final["source_fills"]["bytes"]
    totals["fill_entries"] = final["source_fills"]["entries"]
    check(fills > 0 and totals[IO[1]] > 0, "Empty write measurement")
    totals["write_amplification"] = round(totals[IO[1]] / fills, 6)
    foreground = totals["disk_hit_aligned_bytes"] = count(final["disk_hit_aligned_bytes"])
    check(count(initial["disk_hit_aligned_bytes"]) == 0
          and foreground == sum(count(s["cache"]["disk_hit_aligned_bytes"]) for s in samples)
          and all(valid_disk_hits(c["disk_hits"], c["disk_hit_aligned_bytes"], c[IO[0]])
                  for c in (s["cache"] for s in samples)), "Invalid foreground disk reads")
    before, after = initial["reinsertion"], final["reinsertion"]
    snapshots = [s["cache"].get("reinsertion_totals") for s in samples]
    if policy == "off":
        check(before is None and after is None and all(s is None for s in snapshots),
              "Unexpected reinsertion counters")
        totals.update(dict.fromkeys(("history_bytes", *DECISIONS), 0))
    else:
        check(policy in POLICIES[1:] and before is not None and after is not None, "Missing reinsertion counters")
        totals["history_bytes"] = count(before["history_bytes"])
        check(count(after["history_bytes"]) == totals["history_bytes"] == hot.MIB
              and count(before["credit_bytes"]) == 0
              and all(count(before[k]) == 0 for k in DECISIONS), "Invalid history or starting counters")
        previous, evictions = before, 0
        memory_hits = {"entries": 0, "bytes": 0}
        nonforeground = 0
        for i, current in enumerate((*snapshots, after)):
            check(current is not None and current["history_bytes"] == totals["history_bytes"]
                  and all(count(current[k]) >= previous[k] for k in DECISIONS),
                  "Reinsertion counters missing or decreased")
            check(valid_copy_transition(previous, current), "Invalid copy transition")
            entries = payload = aligned = filled = 0
            if i < len(samples):
                sample = samples[i]["cache"]
                filled = sample["source_fills"]["bytes"]
                evictions += sample["memory_evictions"]
                for unit in memory_hits:
                    memory_hits[unit] += sample["memory_hits"][unit]
                entries, payload = (sample["disk_hits"][k] for k in ("entries", "bytes"))
                aligned = sample["disk_hit_aligned_bytes"]
                nonforeground += sample[IO[0]] - aligned
            else:
                nonforeground += totals["after_last_" + IO[0]]
            check(valid_copy_sample(previous, current, filled, entries, payload, aligned),
                  "Invalid copy budget or rehits exceed verified disk hits")
            check(current["eviction_enqueues"] <= evictions, "RAM copies exceed observed evictions")
            check(valid_reserve(previous, current, policy, memory_hits), "Invalid deferred count or reserved credit")
            check(valid_copy_reads(current, nonforeground), "Invalid copy reads")
            previous = current
        totals.update({k: count(after[k]) for k in DECISIONS})
    copies, hits = totals["enqueue_attempts"], totals["disk_rehits"]
    queued, useful = totals["enqueued_aligned_bytes"], totals["rehit_aligned_bytes"]
    reads = totals["copy_read_request_bytes"]
    ram, ram_hits = totals["eviction_enqueues"], totals["eviction_rehits"]
    totals["closing_credit_bytes"] = after["credit_bytes"] if after is not None else 0
    totals["eviction_rehit_pct"] = rate(ram_hits, ram)
    totals["immediate_rehit_pct"] = rate(hits - ram_hits, copies - ram)
    totals.update(unhit_copies=copies - hits, unhit_aligned_bytes=queued - useful,
                  unreturned_copy_reads=totals["copy_read_requests"] - (hits - ram_hits),
                  unreturned_copy_read_bytes=reads - (useful - totals["eviction_rehit_aligned_bytes"]),
                  disk_rehit_pct=rate(hits, copies), rehit_byte_pct=rate(useful, queued),
                  noncopy_device_read_request_bytes=totals[IO[0]] - reads,
                  other_device_read_request_bytes=totals[IO[0]] - reads - foreground)
    return totals


def repeated_bytes(rows):
    # These immutable objects belong only to the five background tables.
    # Check both sweeps against a fresh interval union, independent of the runner.
    spans = defaultdict(list)
    for row in rows:
        for obj, start, size in row["ranges"]:
            spans[obj].append((count(start), start + count(size)))
    unique = 0
    for intervals in spans.values():
        cursor = 0
        for start, end in sorted(intervals):
            unique += max(0, end - max(start, cursor))
            cursor = max(cursor, end)
    repeated = sum(row["s3_bytes"] for row in rows) - unique
    check(repeated == sum(count(row["s3_repeated_bytes"]) for row in rows), "Background overlap mismatch")
    return repeated


def split_sweeps(phases, every, shift):
    hot_rows, background = [], []
    for phase in ("fill", "replay"):
        for row in phases[phase]["samples"]:
            if row["query_id"] in hot.HOT:
                group, index = divmod(len(hot_rows), len(hot.HOT))
                check(row["query_id"] == hot.HOT[index] and len(background) == (group + 1) * every - shift,
                      "Changed hot group order or position")
                hot_rows.append(row)
            else:
                background.append(row)
    check(len(hot_rows) * every == len(background) * len(hot.HOT), "Incomplete hot groups")
    return hot_rows, background


def summarize(report):
    check(report["workload"] == "disk-pressure-v2" and report["status"] == "passed"
          and "region_observer" not in report and report["reinsertion"] in POLICIES
          and report["signed_postgres_required"] is True and report["s3_range_mss_bytes"] is None
          and report["cache_budget_bytes"] == BUDGET and type(report["reverse"]) is bool
          and report["hot_query_ids"] == hot.HOT and report["client_model"] == "serial-closed-loop",
          "Expected a successful fixed-capacity --reinsertion report")
    hot.check_gates(report["query_count"], report["gates"])
    label = {k: report[k] for k in ("background_order", "hot_every", "hot_shift", "reverse", "reinsertion")}
    label["probe_after"] = hot.check_schedule(report)
    index = hot.checked_phases(report)
    policy = label["reinsertion"]
    cost = None
    expected = {str(q) for plan in report["scenarios"].values() for phase in plan.values() for q in phase}
    check(set(report["quality"]) == expected, "Missing SQL quality results")
    for run in report["runs"]:
        diagnostic = run["mode"] == "diagnostic"
        opened = run["cache_open"]
        check(opened["policy"] == policy and opened["budget"] == BUDGET and count(opened["pid"]) > 0
              and run["closed_device"]["file_bytes"] == BUDGET["disk"], "Wrong policy or device size")
        rows = [s for phase in run["phases"].values() for s in phase["samples"]]
        for row in rows:
            q = row["query_id"]
            check(("cache" in row) == diagnostic and "regions" not in row and count(row["latency_ns"]) > 0,
                  "Unexpected instrumentation")
            check(row["recall_at_10"] == report["quality"][str(q)]["recall_at_10"] >= 0.8, "Invalid recall")
            check(all(0 <= obj < len(report["object_tables"])
                      and report["object_tables"][obj] == report["tables"][q // 100]
                      for obj, _, _ in row["ranges"]), "Cross-table GET")
        if diagnostic:
            observation = write_cost(run, policy, rows)
            if run["scenario"] == "disk":
                cost = observation
            else:
                check(not observation["selected"], "Unexpected copies outside pressure worker")
        else:
            check("closed_stats" not in run and "initial" not in run, "Timed worker collected cache counters")
    check(cost is not None, "Missing device counters")
    check_inventory(report, index, cost)
    pressure = (s for phase in index["disk", "diagnostic"].values() for s in phase["samples"])
    cost.update(retired_unhit_min(report["inventory"], pressure, cost))
    if report["query_count"] == 100 and policy != "off":
        check(cost["enqueue_attempts"] > 0, "No copy attempts under pressure")

    for mode in ("timed", "diagnostic"):
        check(not hot.gets(index["disk", mode]["recovered"]["samples"]), "Restart contacted origin")
        control = index["control", mode]["replay"]["samples"]
        active, background = split_sweeps(index["disk", mode], label["hot_every"], label["hot_shift"])
        check(not hot.gets(control) and [s["query_id"] for s in control] == [s["query_id"] for s in active]
              and len(background) == 10 * report["query_count"], "Unmatched control or background")
        if mode == "timed":
            label.update(
                control_p95_ms=hot.p95(control), hot_queries=len(active), hot_p95_ms=hot.p95(active),
                hot_gets=hot.gets(active), hot_queries_with_get=hot.misses(active),
                hot_bursts=sum(hot.misses(active[i:i + 4]) == 4 for i in range(0, len(active), 4)),
                hot_bytes=sum(s["s3_bytes"] for s in active), background_queries=len(background),
                background_p95_ms=hot.p95(background), background_gets=hot.gets(background),
                background_bytes=sum(s["s3_bytes"] for s in background),
                background_repeated_bytes=repeated_bytes(background),
                sweep_bytes=sum(s["s3_bytes"] for s in active + background),
                disk_worker_bytes=sum(s["s3_bytes"] for phase in index["disk", mode].values()
                                      for s in phase["samples"]),
            )
        else:
            label.update(diagnostic_hot_gets=hot.gets(active),
                         diagnostic_background_bytes=sum(s["s3_bytes"] for s in background),
                         diagnostic_background_repeated_bytes=repeated_bytes(background))
            for tier in TIERS:
                label["hot_" + tier] = sum(s["cache"][tier]["entries"] for s in active)
            # A rehit is a synchronous resolution in the consuming query.
            # Background rewriting by itself can never increase this counter.
            last = 0
            label.update(hot_rehits=0, background_rehits=0, probe_rehits=0)
            for phase in index["disk", mode].values():
                for row in phase["samples"]:
                    current = row["cache"].get("reinsertion_totals", {}).get("disk_rehits", 0)
                    table = report["tables"][row["query_id"] // 100]
                    group = "hot" if table == "items" else "probe" if table == "probe" else "background"
                    label[group + "_rehits"] += current - last
                    last = current
            check(last == cost["disk_rehits"], "Rehit attribution mismatch")
    return {**label, **cost}


def compare(observations):
    cases, rows, sequence = {}, [], []
    last = None
    for start, end, row in sorted(observations, key=lambda item: item[0]):
        check(count(start) < count(end) and (last is None or start >= last), "Overlapping measurement intervals")
        last = end
        case = tuple(row[k] for k in SCHEDULE)
        arm = (row["reverse"], row["reinsertion"])
        check(arm not in cases.setdefault(case, {}), "Duplicate treatment")
        cases[case][arm] = row
        sequence.append((case, *arm))
        rows.append(row)
    forward = [(case, False, policy) for case in cases for policy in POLICIES]
    reverse = [(case, True, policy) for case in reversed(cases) for policy in reversed(POLICIES)]
    check(sequence and sequence == forward + reverse, "Expected paired policies and reversed schedule order")
    comparisons = []
    for schedule, arms in cases.items():
        for reverse in (False, True):
            pair = {**dict(zip(SCHEDULE, schedule)), "reverse": reverse}
            for k in ("hot_p95_ms", "hot_gets", "hot_bursts", "hot_bytes", "background_bytes", "background_gets",
                      "background_repeated_bytes", "sweep_bytes", "disk_worker_bytes", "peak_worker_hwm_bytes",
                      "device_read_request_bytes", "device_write_request_bytes", "fill_bytes", "write_amplification",
                      "enqueue_attempts", "disk_rehits", "unhit_copies", "unhit_aligned_bytes",
                      "copy_read_requests", "copy_read_request_bytes", "unreturned_copy_reads",
                      "unreturned_copy_read_bytes", "noncopy_device_read_request_bytes", "disk_hit_aligned_bytes",
                      "other_device_read_request_bytes"):
                for policy in POLICIES:
                    pair[k + "_" + policy] = arms[reverse, policy][k]
                for candidate, base in (("recent", "off"), ("deferred", "off"), ("deferred", "recent")):
                    prev, new = arms[reverse, base][k], arms[reverse, candidate][k]
                    pair[f"{k}_{candidate}_vs_{base}_pct"] = rate(new - prev, prev)
            comparisons.append(pair)
    return rows, comparisons


def measurement_window(report):
    start, end = count(report["run_start_ns"]), count(report["run_end_ns"])
    check(end - start >= (report["elapsed_seconds"] - 0.001) * 1e9, "Incomplete run interval")
    return start, end


def analyze(reports):
    inputs, observations = None, []
    for report in reports:
        current = {k: report[k] for k in INPUTS}
        tables = report["snapshot"]["tables"]
        check(report["tables"] == TABLES and tables.keys() == set(TABLES), "Unexpected table set or order")
        current["workset"] = {
            table: (data["rows"], count(data["base_source_bytes"]), count(data["index_bundle_bytes"]))
            for table, data in tables.items()
        }
        check(len(current["boot_sha256"]) == 64 and (inputs is None or inputs == current),
              "Changed boot, inputs, table sizes, binaries, environment, results or routes")
        inputs = current
        observations.append((*measurement_window(report), summarize(report)))
    return compare(observations)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("reports", nargs="+", type=Path)
    args = parser.parse_args()
    rows, pairs = analyze(json.loads(path.read_text()) for path in args.reports)
    args.output_dir.mkdir(mode=0o700)
    for filename, contents in (("summary.csv", rows), ("comparisons.csv", pairs)):
        with (args.output_dir / filename).open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=list(contents[0]))
            writer.writeheader()
            writer.writerows(contents)


if __name__ == "__main__":
    main()
