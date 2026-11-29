#!/usr/bin/env python3
"""Qualify the local R7 SQL path through installed signed Vane providers."""

import argparse
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import sys


def load_fixture(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    assert spec is not None and spec.loader is not None
    fixture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixture)
    return fixture


DYNAMIC = load_fixture("test_vane_vortex_dynamic_publication")
INSTALLED = load_fixture("test_vane_native_vortex")
require = DYNAMIC.require


def drive_sql(root):
    with INSTALLED.connect(root, root / "extensions") as connection:
        connection.execute("LOAD json")
        [settings] = INSTALLED.query(
            connection,
            "SELECT current_setting('allow_unsigned_extensions') AS unsigned, " "current_setting('threads') AS threads",
        )
        require(settings == {"unsigned": False, "threads": 2}, "Installed runtime signature or thread setting changed")
        for request in sys.stdin:
            rows = connection.execute(request).fetchall()
            if request.startswith("SELECT to_json("):
                require(len(rows) == 1 and len(rows[0]) == 1, "Expected a single JSON SQL result")
                print("R7 " + rows[0][0], flush=True)
            else:
                print("R7 null", flush=True)


def verify_wheel_notices():
    distribution = importlib.metadata.distribution("vane-extension-ducklake")
    notices = {
        path.name: distribution.locate_file(path)
        for path in distribution.files or ()
        if path.parent.name == "licenses" and path.parent.parent.name.endswith(".dist-info")
    }
    expected = {
        "oneTBB-third-party-programs.txt": (
            b"Intel(R) Instrumentation and Tracing Technology (ITT)",
            b"Copyright (c) 2022 Intel Corporation.",
        ),
        "RocksDB-xxHash.txt": (
            b"2012-2020 Yann Collet",
            b"2012-2021 Yann Collet",
            b"2012-2016, Yann Collet",
            b"2019-present, Yann Collet",
            b"BSD 2-Clause License",
        ),
    }
    for name, markers in expected.items():
        require(name in notices, f"Installed DuckLake wheel omitted {name}")
        content = notices[name].read_bytes()
        require(all(marker in content for marker in markers), f"Installed DuckLake wheel has incomplete {name}")
    return sorted(expected)


def verify(root, report):
    # Each driver invocation imports Vane and loads its installed providers in a fresh process.
    fixture = DYNAMIC.Fixture([sys.executable, "-I", __file__, "--sql-root"], root, report)
    fixture.initialize()
    seed = (
        "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':'seed-'||i} " "FOR i IN range(100)]"
    )
    fixture.mutate("seed", seed)
    first_snapshot = fixture.flush()
    first = fixture.sql(fixture.advance(0, first_snapshot))[0]
    require(
        first == fixture.status()
        and first["revision"] == first["native_builds"] == 1
        and first["applied_cursor"] == first["covered_snapshot"] == first_snapshot,
        "Initial installed publication or reopen differs",
    )
    fixture.query(first, 0, 3)
    fixture.verify_finite_distance_boundary(first)
    head_file = "artifacts/HeadIndex/vectors.bin"
    head_hash = DYNAMIC.sha(root / "dynamic" / first["generation"] / head_file)

    changes = (
        "[{'id':0,'embedding':[-0.5,0,0,0,0,0,0,0]::FLOAT[],'category':'update','payload':NULL},"
        "{'id':1000,'embedding':[-0.25,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':'append'}]"
    )
    fixture.mutate("second", changes, [1])
    hits, routes = fixture.mixed_query(first, fixture.snapshot(), [0] * 8, 3)
    require(
        [hit["id"] for hit in hits] == [1000, 0, 2]
        and routes["ann_calls"] == 1
        and routes["inline_eligible_rows"] == 2,
        "Installed mixed query did not combine the old dynamic generation with the committed inline tail",
    )
    second_snapshot = fixture.flush()
    require(fixture.status() == first, "Business commit changed R7 coverage before publication")
    fixture.query(first, 0, 3)

    second = fixture.sql(fixture.advance(1, second_snapshot))[0]
    reopened = fixture.status()
    require(
        reopened == second
        and reopened["generation"] != first["generation"]
        and reopened["revision"] == 2
        and reopened["previous_cursor"] == first_snapshot
        and reopened["applied_cursor"] == reopened["covered_snapshot"] == second_snapshot
        and (reopened["native_builds"], reopened["native_adds"], reopened["native_deletes"]) == (0, 2, 2),
        "Installed Add/Delete, generation or coverage changed on reopen",
    )
    require(
        DYNAMIC.sha(root / "dynamic" / reopened["generation"] / head_file) == head_hash,
        "Installed increment rebuilt the head vectors",
    )
    hits = fixture.query(reopened, 0, 3)
    reopened_ids = [hit["id"] for hit in hits]
    require(reopened_ids == [1000, 0, 2], "Installed reopen returned the wrong business rows")
    [engine] = fixture.sql("SELECT library_version, source_id FROM pragma_version()")
    with INSTALLED.connect(root, root / "extensions") as connection:
        connection.execute(fixture.enable_background()).fetchall()
        connection.execute(
            fixture.mutation(
                "installed-optimizer",
                "[{'id':1001,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL},"
                "{'id':1002,'embedding':[0.125,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]",
                [2],
            )
        ).fetchall()
        task = INSTALLED.wait_revision(connection, 3)
        [background] = INSTALLED.query(connection, f"SELECT * FROM ducklake_vortex_dynamic_status({fixture.target})")
        require(
            task["task_kind"] == "advance"
            and task["candidate_generation"] == background["generation"]
            and background["previous_cursor"] == reopened["covered_snapshot"]
            and (background["native_builds"], background["native_adds"], background["native_deletes"]) == (0, 2, 1),
            "Installed optimizer did not publish native incremental updates",
        )
        [installed] = INSTALLED.query(
            connection, "SELECT extension_version FROM duckdb_extensions() WHERE extension_name='ducklake'"
        )
    require(fixture.status() == background, "The installed worker publication did not survive reopening")
    report.update(
        engine=engine,
        extension_version=installed["extension_version"],
        native_notices=verify_wheel_notices(),
        first_head=first,
        reopened_head=reopened,
        head_vectors_sha256=head_hash,
        reopened_ids=reopened_ids,
        background_head=background,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    paths = parser.add_mutually_exclusive_group(required=True)
    paths.add_argument("--output-dir", type=Path)
    paths.add_argument("--sql-root", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--cpus")
    args = parser.parse_args()
    require(os.environ.get("VANE_RUNNER") == "local", "Set VANE_RUNNER=local explicitly")
    require(not os.environ.get("LD_LIBRARY_PATH"), "Installed qualification requires a clean library search path")
    if args.sql_root:
        drive_sql(args.sql_root)
        return

    affinity = os.sched_getaffinity(0)
    require(args.cpus, "--cpus is required")
    cpus = {int(cpu) for cpu in args.cpus.split(",")}
    require(cpus and cpus <= affinity, "Requested CPU set is unavailable")
    root = args.output_dir.resolve()
    root.mkdir(mode=0o700)
    report = {
        "status": "running",
        "affinity": sorted(cpus),
        "threads": {key: os.environ.get(key) for key in DYNAMIC.THREAD_ENV},
        "distributions": {
            name: importlib.metadata.version(name)
            for name in ("vane-ai", "vane-extension-ducklake", "vane-extension-vortex")
        },
        "queries": [],
    }
    try:
        os.sched_setaffinity(0, cpus)
        verify(root, report)
        split = root / "serial-lire"
        split.mkdir(mode=0o700)
        DYNAMIC.Fixture([sys.executable, "-I", __file__, "--sql-root"], split, report).verify_serial_lire(faults=False)
        for placement in ("adjacent", "secondary", "distant", "centroid", "existing-secondary"):
            neighbor = root / ("serial-lire-" + placement)
            neighbor.mkdir(mode=0o700)
            fixture = DYNAMIC.Fixture([sys.executable, "-I", __file__, "--sql-root"], neighbor, report)
            fixture.verify_serial_lire_reassign(placement)
        report["status"] = "passed"
    except Exception as error:
        report.update(status="failed", error=str(error))
        raise
    finally:
        os.sched_setaffinity(0, affinity)
        (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
