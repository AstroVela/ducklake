#!/usr/bin/env python3
"""Exercise a DuckLake compaction, base publication and physical GC with an old SQL reader."""

import argparse
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Thread
from uuid import uuid4

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from test_vane_vortex_postgres_attach_sql import (
    attach,
    create_table,
    describe,
    native_oracle,
    native_search,
    stage_base,
    stage_request,
)
from test_vane_vortex_remote_static_b_sql import (
    CATEGORY,
    PROJECTION,
    AuditedObjects,
    literal,
    require_no_pins,
    row,
    sql_client,
)
from vortex_bound_catalog import BoundCatalog
from vortex_postgres_metadata import TypedMetadata
from vortex_remote_backend import Backend, Budget, ContractError, dispatch
from vortex_remote_services import Services
from vortex_static_b_broker import RemoteSearchServer


def expect_contract(code, operation, *args):
    try:
        operation(*args)
    except ContractError as error:
        assert str(error) == code, error
    else:
        raise AssertionError(f"Expected {code}")


def add_fresh(sql, first, difference):
    pivot = row(1170)["embedding"]
    near = [pivot[0] + difference, *pivot[1:]]
    sql(
        f"INSERT INTO lake.items SELECT i,{near}::FLOAT[],"
        f"CASE WHEN i={first} THEN {literal(CATEGORY)} ELSE 'other' END,'fresh-'||i "
        f"FROM range({first},{first + 100}) t(i)"
    )


def active_paths(backend, capture):
    base_dir = Path(capture["file"]["uri"]).parent
    with backend.connect() as c:
        rows = c.execute(
            "SELECT data_file_id,path,path_is_relative FROM native_meta.ducklake_data_file "
            "WHERE table_id=%s AND end_snapshot IS NULL",
            (capture["table"]["table_id"],),
        ).fetchall()
    return {
        file["data_file_id"]: (
            base_dir / file["path"] if file["path_is_relative"] else Path(file["path"])
        )
        for file in rows
    }


def generation_objects(backend, source, generation):
    with backend.connect() as c:
        return {
            file["role"]: file
            for unit in (source, generation)
            for file in backend.files(c, unit)
        }


def check_ranges(ranges, objects):
    allowed = {(file["key"], file["version"]) for file in objects.values()}
    assert ranges and all((key, version) in allowed for key, version, _, _ in ranges), (
        ranges
    )


def collect(attached, table_uuid, unit, files, budget):
    attached.plan_gc(table_uuid, unit, 1, budget)
    for file in files:
        key = file["key"]
        stop, body = attached.stop(table_uuid, unit, key, 1, budget)
        assert stop is not None
        dispatch(stop, body)
        confirmed, _ = attached.stop(table_uuid, unit, key, 1, budget)
        assert confirmed is None
        deletion = attached.delete_payload(table_uuid, unit, key, 1, budget)
        assert deletion is not None
        dispatch(deletion)
    assert attached.finish_gc(table_uuid, unit, 1, budget)["objects"] == 1


def check_rollover(
    args, backend, store, attached, writer, old_reader, current, capture
):
    old_request, old_source, bundle = stage_base(
        attached, capture, args.pack, args.output_dir / "initial", 0
    )
    old_receipt = attached.publish(*old_request, 1)
    assert old_receipt["revision"] == 1
    stale = stage_request(
        attached, old_request[:3], old_source, bundle, 1, "stale-after-merge"
    )
    table_uuid = capture["table"]["table_uuid"]
    old_generation = "generation:" + attached.request_key(
        table_uuid, 1, old_request[-1]
    )
    old_objects = generation_objects(backend, old_source, old_generation)
    assert set(old_objects) == {"source", "index", "manifest"}
    add_fresh(writer, 5000, 1.0)
    old_paths = active_paths(backend, capture)
    assert len(old_paths) == 2 and all(path.is_file() for path in old_paths.values())
    old_hits = native_oracle(old_reader, "lake")

    parked, release = Event(), Event()

    def park_old_query(key, _):
        if key == old_objects["index"]["key"] and not parked.is_set():
            parked.set()
            assert release.wait(13), (
                "Old SQL reader remained parked past the test deadline"
            )

    store.query_only = True
    store.on_range = park_old_query
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(old_reader, native_search())
        try:
            assert parked.wait(10), "Old SQL reader did not reach the index range"
            with backend.connect() as c:
                reader = c.execute(
                    "SELECT identity FROM bound_readers JOIN readers ON reader=id "
                    "WHERE kind='attached_b' AND NOT closed"
                ).fetchone()["identity"]
                assert reader["revision"] == 1
                snapshot = reader["query"]["snapshot_id"]
                assert {file["file"]["id"] for file in reader["query"]["files"]} == set(
                    old_paths
                )
                assert {
                    ref["unit"]
                    for ref in c.execute("SELECT unit FROM refs WHERE kind='reader'")
                } == {
                    old_source,
                    old_generation,
                }

            add_fresh(writer, 6000, 0.5)
            rewritten_paths = active_paths(backend, capture)
            assert (
                len(rewritten_paths) == 3 and old_paths.keys() <= rewritten_paths.keys()
            )
            writer("CALL ducklake_merge_adjacent_files('lake','items')")
            replacement = describe(writer)
            assert replacement["file"]["id"] not in old_paths
            assert replacement["file"]["rows"] == capture["file"]["rows"] + 200
            assert replacement["table"] == capture["table"]
            assert all(path.is_file() for path in old_paths.values())
            mark = len(store.ranges)
            current(native_search(), "DUCKLAKE_BASE_OUTSIDE_SNAPSHOT")
            assert len(store.ranges) == mark

            expect_contract("DUCKLAKE_BASE_REPLACED", attached.publish, *stale, 1)
            attached.cancel(table_uuid, 1, stale[-1], 1)
            store.query_only = False
            request, new_source, _ = stage_base(
                attached, replacement, args.pack, args.output_dir / "replacement", 1
            )
            assert attached.publish(*request, 1)["revision"] == 2
            new_generation = "generation:" + attached.request_key(
                table_uuid, 1, request[-1]
            )
            new_objects = generation_objects(backend, new_source, new_generation)

            expect_contract(
                "DUCKLAKE_NATIVE_SOURCE_RETAINED",
                attached.expire_native,
                table_uuid,
                old_source,
                1,
            )
            writer("CALL ducklake_expire_snapshots('lake',older_than=>now())")
            writer("CALL ducklake_cleanup_old_files('lake',cleanup_all=>true)")
            assert all(not path.exists() for path in rewritten_paths.values()), (
                rewritten_paths
            )
            assert Path(replacement["file"]["uri"]).is_file()
            with backend.connect() as c:
                assert not c.execute(
                    "SELECT 1 FROM native_meta.ducklake_snapshot WHERE snapshot_id=%s",
                    (snapshot,),
                ).fetchone()
                assert not c.execute(
                    "SELECT 1 FROM native_meta.ducklake_files_scheduled_for_deletion "
                    "WHERE data_file_id=ANY(%s)",
                    (list(rewritten_paths),),
                ).fetchone()
            attached.expire_native(table_uuid, old_source, 1)
            budget = Budget(objects=2)
            for unit in (old_source, old_generation):
                expect_contract(
                    "REFERENCED", attached.plan_gc, table_uuid, unit, 1, budget
                )

            store.query_only = True
            mark = len(store.ranges)
            result = json.loads(current(native_search()))
            diagnostics = json.loads(result["diagnostics"])
            assert result["hits"] == native_oracle(current, "lake")
            assert result["hits"][1]["id"] == 6000
            assert diagnostics["index_revision"] == 2
            assert diagnostics["ducklake_data_file_id"] == replacement["file"]["id"]
            assert diagnostics["routes"]["f_files"] == 0
            check_ranges(store.ranges[mark:], new_objects)
            assert not pending.done(), (
                "Old SQL query completed before the new generation was queried"
            )
            resume_mark = len(store.ranges)
        finally:
            release.set()
        held = json.loads(pending.result(timeout=20))
    store.on_range = None
    old_diagnostics = json.loads(held["diagnostics"])
    assert held["hits"] == old_hits and any(hit["id"] == 5000 for hit in held["hits"])
    assert old_diagnostics["snapshot_id"] == snapshot
    assert old_diagnostics["index_revision"] == 1
    assert old_diagnostics["ducklake_data_file_id"] == capture["file"]["id"]
    assert old_diagnostics["routes"]["f_ranked_rows"] == 1
    resumed = store.ranges[resume_mark:]
    check_ranges(resumed, old_objects)
    assert {key for key, _, _, _ in resumed} == {
        old_objects[role]["key"] for role in ("source", "index")
    }
    require_no_pins(backend)

    store.query_only = False
    for unit in (old_source, old_generation):
        collect(
            attached,
            table_uuid,
            unit,
            (file for file in old_objects.values() if file["unit"] == unit),
            budget,
        )
    for file in old_objects.values():
        assert store.read(file["key"], file["version"]) is None
    assert attached.publish(*old_request, 1) == old_receipt
    store.query_only = True
    mark = len(store.ranges)
    assert json.loads(current(native_search())) == result and len(store.ranges) == mark
    require_no_pins(backend)
    return {
        "status": "passed",
        "old_snapshot": snapshot,
        "new_snapshot": diagnostics["snapshot_id"],
        "old_file_id": capture["file"]["id"],
        "new_file_id": replacement["file"]["id"],
        "old_revision": 1,
        "new_revision": 2,
        "native_files_collected": len(rewritten_paths),
        "exact_remote_versions_collected": len(old_objects),
        "old_ranges_after_native_gc": len(resumed),
        "new_warm_ranges": 0,
    }


def exercise(args, services):
    store = AuditedObjects(services.root_client, services.bucket, "rollover/")
    backend = Backend(services.dsn, "r6_rollover", store)
    backend.initialize(str(uuid4()), str(uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    root = args.output_dir
    socket = root / "rollover.sock"
    data = root / "rows.jsonl"
    with data.open("w") as out:
        for i in range(3072):
            record = row(i)
            out.write(json.dumps({key: record[key] for key in PROJECTION}) + "\n")
    with RemoteSearchServer(socket, BoundCatalog(backend, metadata)) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            with (
                sql_client(
                    args.driver, socket, root / "writer-cache", args.postgres_extension
                ) as writer,
                sql_client(
                    args.driver, socket, root / "old-cache", args.postgres_extension
                ) as old_reader,
                sql_client(
                    args.driver, socket, root / "current-cache", args.postgres_extension
                ) as current,
            ):
                writer("LOAD parquet")
                attach(
                    writer, services.dsn, "lake", root / "native-data", "native_meta"
                )
                create_table(writer, "lake", data, 3072)
                capture = describe(writer)
                for sql in (old_reader, current):
                    sql("LOAD parquet")
                    attach(
                        sql, services.dsn, "lake", root / "native-data", "native_meta"
                    )
                return check_rollover(
                    args,
                    backend,
                    store,
                    server.attached,
                    writer,
                    old_reader,
                    current,
                    capture,
                )
        finally:
            server.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("driver", "pack", "pg-bin", "minio", "object-data-dir", "output-dir"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--postgres-extension", type=Path)
    args = parser.parse_args()
    args.output_dir = args.output_dir.resolve()
    args.output_dir.mkdir(mode=0o700)
    with Services(
        args.output_dir / "services", args.pg_bin, args.minio, args.object_data_dir
    ) as services:
        report = exercise(args, services)
    (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
