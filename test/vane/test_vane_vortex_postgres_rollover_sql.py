#!/usr/bin/env python3
"""Exercise a DuckLake compaction, base publication and physical GC with an old SQL reader."""

import argparse
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Thread
from unittest.mock import patch
from uuid import uuid4

from psycopg import sql as pg_sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import QueryCanceled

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
from vortex_attached_catalog import AttachedCatalog
from vortex_bound_catalog import BoundCatalog
from vortex_postgres_metadata import MetadataError, TypedMetadata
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


INLINE_ROLLOVER_ID = 7000


def add_inline_tail(sql, row_id, difference, payload):
    # Keep this matching T row closer than the surrounding B neighbors,
    # while both F inserts retain their own distinct closest matches.
    pivot = row(1170)["embedding"]
    near = [pivot[0] + difference, *pivot[1:]]
    sql("CALL ducklake_set_option('lake','data_inlining_row_limit',16,table_name=>'items')")
    sql(
        f"INSERT INTO lake.items VALUES ({row_id},{near}::FLOAT[],"
        f"{literal(CATEGORY)},{literal(payload)})"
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


def native_metadata_role(backend, role, *, metadata_schema="native_meta", publisher=False):
    # R6 owns the publication state, while the native catalog may use a
    # distinct PostgreSQL owner. Exercise the minimal delegated operation.
    role_id = pg_sql.Identifier(role)
    file_table = pg_sql.Identifier(metadata_schema, "ducklake_data_file")
    cleanup_table = pg_sql.Identifier(metadata_schema, "ducklake_files_scheduled_for_deletion")
    with backend.connect() as c:
        c.execute(pg_sql.SQL("CREATE ROLE {} LOGIN").format(role_id))
        c.execute(
            pg_sql.SQL("GRANT USAGE ON SCHEMA {},{} TO {}").format(
                pg_sql.Identifier(backend.schema), pg_sql.Identifier(metadata_schema), role_id
            )
        )
        c.execute(
            pg_sql.SQL("GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA {} TO {}").format(
                pg_sql.Identifier(backend.schema), role_id
            )
        )
        c.execute(pg_sql.SQL("GRANT SELECT ON {},{} TO {}").format(file_table, cleanup_table, role_id))
        if publisher:
            # PostgreSQL requires UPDATE privilege on at least one column
            # for SELECT FOR SHARE, even though publication writes no native row.
            c.execute(pg_sql.SQL("GRANT UPDATE (file_order) ON {} TO {}").format(file_table, role_id))
    scoped_backend = Backend(make_conninfo(backend.dsn, user=role), backend.schema, backend.objects)
    return AttachedCatalog(scoped_backend, TypedMetadata(scoped_backend))


def check_native_timeout_profile(backend, request, source, file_id):
    # Honor a publisher's stricter native lock budget, including contention
    # on the data-file row rather than just on a relation-level DDL lock.
    role = "r6_rollover_short_publisher"
    publisher = native_metadata_role(backend, role, publisher=True)
    with backend.connect() as c:
        c.execute(pg_sql.SQL("ALTER ROLE {} SET lock_timeout TO '40ms'").format(pg_sql.Identifier(role)))
    # Verify the exact settings rather than asserting an elapsed time on a
    # potentially loaded CI machine. These statements use real PostgreSQL.
    scoped = publisher.backend
    with scoped.connect() as c, scoped._transaction(c):
        assert c.execute("SHOW lock_timeout").fetchone()["lock_timeout"] == "40ms"
        for original, expected in (("40ms", "40ms"), ("2s", "250ms"), ("0", "250ms")):
            c.execute("SELECT set_config('lock_timeout', %s, true)", (original,))
            effective = publisher._native_metadata_row(
                c, pg_sql.SQL("SELECT current_setting('lock_timeout') AS timeout"), ()
            )
            assert effective["timeout"] == expected
            assert c.execute("SHOW lock_timeout").fetchone()["lock_timeout"] == original

    with backend.connect() as locker, locker.transaction():
        assert locker.execute(
            "SELECT 1 FROM native_meta.ducklake_data_file WHERE data_file_id=%s FOR UPDATE",
            (file_id,),
        ).fetchone()
        expect_contract("DUCKLAKE_NATIVE_METADATA_BUSY", publisher.publish, *request, 1)
    with backend.connect() as c:
        assert c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone()
        assert c.execute("SELECT revision FROM bound_heads WHERE table_uuid=%s", (request[1],)).fetchone()["revision"] == 0


def check_retention_visibility(backend, scoped, role, schema, table, predicate, table_uuid, source):
    # A normal maintenance role can own the R6 operations but have a row-
    # scoped native inventory. It must not establish retirement from that
    # partial view of either native retention relation.
    relation = pg_sql.Identifier(schema, table)
    with backend.connect() as c:
        c.execute(pg_sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(relation))
        c.execute(
            pg_sql.SQL("CREATE POLICY retention_scope ON {} TO {} USING ({})").format(
                relation, pg_sql.Identifier(role), pg_sql.SQL(predicate)
            )
        )
    try:
        expect_contract("DUCKLAKE_NATIVE_METADATA_INCOMPLETE", scoped.expire_native, table_uuid, source, 1)
        with backend.connect() as c:
            assert c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone()
    finally:
        with backend.connect() as c:
            c.execute(pg_sql.SQL("DROP POLICY retention_scope ON {}").format(relation))
            c.execute(pg_sql.SQL("ALTER TABLE {} DISABLE ROW LEVEL SECURITY").format(relation))
    expect_contract("DUCKLAKE_NATIVE_SOURCE_RETAINED", scoped.expire_native, table_uuid, source, 1)

def check_retirement_layout(backend, scoped, table_uuid, source):
    # Retirement is still a typed-catalog operation, even when DuckLake
    # has completed native file cleanup. Reject a missing layout before
    # touching the independently retained native reference.
    with backend.connect() as c:
        state = c.execute("DELETE FROM typed_catalog RETURNING *").fetchone()
        assert state is not None
        try:
            try:
                scoped.expire_native(table_uuid, source, 1)
            except MetadataError as error:
                assert str(error) == "UNSUPPORTED_TYPED_LAYOUT"
            else:
                raise AssertionError("Retirement accepted a missing typed layout")
            assert c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone()
        finally:
            c.execute(
                "INSERT INTO typed_catalog VALUES(%(singleton)s,%(layout)s,%(snapshot)s,%(next_table_id)s,%(next_row_id)s)",
                state,
            )


def check_retirement_recheck(backend, scoped, table_uuid, source):
    # Park immediately after the real PostgreSQL absence query, before the
    # retirement commits. Another R6 operation must be able to acquire the
    # catalog control row, and a changed layout must be rechecked afterwards.
    entered, resume = Event(), Event()
    read_native = scoped._native_metadata_row

    def parked(c, query, parameters):
        row = read_native(c, query, parameters)
        assert not row["retained"]
        entered.set()
        assert resume.wait(5), "Retirement remained parked"
        return row

    state = None
    try:
        with (
            patch.object(scoped, "_native_metadata_row", parked),
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            pending = pool.submit(scoped.expire_native, table_uuid, source, 1)
            try:
                assert entered.wait(5), "Retirement did not run its native query"
                with backend.connect() as c, c.transaction():
                    assert c.execute("SELECT 1 FROM control WHERE singleton FOR UPDATE NOWAIT").fetchone()
                    state = c.execute("DELETE FROM typed_catalog RETURNING *").fetchone()
                    assert state is not None
            finally:
                resume.set()
            try:
                pending.result(timeout=5)
            except MetadataError as error:
                assert str(error) == "UNSUPPORTED_TYPED_LAYOUT"
            else:
                raise AssertionError("Retirement did not revalidate the typed layout")
        with backend.connect() as c:
            assert c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone()
    finally:
        if state is not None:
            with backend.connect() as c:
                c.execute(
                    "INSERT INTO typed_catalog VALUES(%(singleton)s,%(layout)s,%(snapshot)s,%(next_table_id)s,%(next_row_id)s)",
                    state,
                )


def check_native_lock_contention(backend, attached, stale, table_uuid, source):
    # Model a normal PostgreSQL maintenance command queued behind the old
    # SQL reader's native relation lock. The publisher/retirer must return
    # while it is queued, not hold the catalog control lock until the reader
    # needs another range authorization. Cancel only our test lock waiter.
    with backend.connect() as observer, backend.connect() as locker:
        relation = observer.execute(
            "SELECT 'native_meta.ducklake_data_file'::regclass::oid AS oid"
        ).fetchone()["oid"]
        locker.execute("BEGIN")
        pid = locker.info.backend_pid
        with ThreadPoolExecutor(max_workers=2) as pool:
            queued = pool.submit(locker.execute, "LOCK TABLE native_meta.ducklake_data_file IN ACCESS EXCLUSIVE MODE")
            try:
                deadline = time.monotonic() + 5
                while not observer.execute(
                    "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_locks "
                    "WHERE pid=%s AND relation=%s AND mode='AccessExclusiveLock' AND NOT granted) AS waiting",
                    (pid, relation),
                ).fetchone()["waiting"]:
                    assert not queued.done(), "Old SQL did not retain its native relation lock"
                    assert time.monotonic() < deadline, "Maintenance lock did not queue"
                    time.sleep(0.01)
                for operation, arguments in (
                    (attached.publish, (*stale, 1)),
                    (attached.expire_native, (table_uuid, source, 1)),
                ):
                    pending = pool.submit(expect_contract, "DUCKLAKE_NATIVE_METADATA_BUSY", operation, *arguments)
                    pending.result(timeout=5)
                    assert not queued.done()
                assert observer.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone()
            finally:
                if not queued.done():
                    observer.execute("SELECT pg_catalog.pg_cancel_backend(%s)", (pid,))
                try:
                    queued.result(timeout=5)
                except QueryCanceled:
                    pass
                finally:
                    locker.execute("ROLLBACK")


def check_rollover(
    args, backend, store, attached, writer, old_reader, current, capture, gate
):
    old_request, old_source, bundle = stage_base(
        attached, capture, args.pack, args.output_dir / "initial", 0
    )
    check_native_timeout_profile(backend, old_request, old_source, capture["file"]["id"])
    retention = native_metadata_role(backend, "r6_rollover_retention")
    publisher = native_metadata_role(backend, "r6_rollover_publisher", publisher=True)
    expect_contract("DUCKLAKE_NATIVE_METADATA_INCOMPLETE", retention.publish, *old_request, 1)
    old_receipt = publisher.publish(*old_request, 1)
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
    # Keep three adjacent physical files in the compaction regression.
    # Only the nearer of the two F matches should enter the old top-k.
    add_fresh(writer, 4000, 100.0)
    add_fresh(writer, 5000, 1.0)
    add_inline_tail(writer, INLINE_ROLLOVER_ID, 1.5, "inline-rollover")
    old_paths = active_paths(backend, capture)
    assert len(old_paths) == 3 and all(path.is_file() for path in old_paths.values())
    old_hits = native_oracle(old_reader, "lake")
    assert any(
        hit["id"] == INLINE_ROLLOVER_ID and hit["payload"] == "inline-rollover"
        for hit in old_hits
    )

    # The old SQL client pauses after broker admission, not in the middle
    # of a range response. Maintenance and pack/upload have their own
    # budgets; they must not consume a production socket read timeout.
    store.query_only = True
    initial_mark = len(store.ranges)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(old_reader, native_search())
        try:
            deadline = time.monotonic() + 30
            while not (gate / "admitted").is_file():
                assert not pending.done(), "Old SQL reader completed before admission"
                assert time.monotonic() < deadline, "Old SQL reader did not reach admission"
                time.sleep(0.01)
            assert len(store.ranges) == initial_mark
            with backend.connect() as c:
                reader = c.execute(
                    "SELECT identity FROM bound_readers JOIN readers ON reader=id "
                    "WHERE kind='attached_b' AND NOT closed"
                ).fetchone()["identity"]
                assert reader["revision"] == 1
                snapshot = reader["query"]["snapshot_id"]
                assert reader["query"]["tail_rows"] == 1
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

            check_native_lock_contention(backend, attached, stale, table_uuid, old_source)
            # Compact the adjacent B/F files before appending another F.
            # The inline T lies outside the merged physical row interval
            # and remains visible in both the old and replacement snapshot.
            rewritten_paths = active_paths(backend, capture)
            assert rewritten_paths == old_paths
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
            assert publisher.publish(*request, 1)["revision"] == 2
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
            retention.expire_native(table_uuid, old_source, 1)
            budget = Budget(objects=2)
            for unit in (old_source, old_generation):
                expect_contract(
                    "REFERENCED", attached.plan_gc, table_uuid, unit, 1, budget
                )

            # Append a different matching F after publishing the new B.
            # The current query must merge new B, new F and the same T;
            # the parked reader still sees its original B/F/T snapshot.
            add_fresh(writer, 6000, 0.5)
            current_paths = active_paths(backend, capture)
            assert len(current_paths) == 2 and replacement["file"]["id"] in current_paths
            store.query_only = True
            mark = len(store.ranges)
            result = json.loads(current(native_search()))
            diagnostics = json.loads(result["diagnostics"])
            assert result["hits"] == native_oracle(current, "lake")
            assert result["hits"][1]["id"] == 6000
            assert any(
                hit["id"] == INLINE_ROLLOVER_ID and hit["payload"] == "inline-rollover"
                for hit in result["hits"]
            )
            assert diagnostics["index_revision"] == 2
            assert diagnostics["ducklake_data_file_id"] == replacement["file"]["id"]
            assert diagnostics["routes"]["f_files"] == 1
            assert diagnostics["routes"]["f_ranked_rows"] == 1
            assert diagnostics["routes"]["t_visible_rows"] == 1
            assert diagnostics["routes"]["t_ranked_rows"] == 1
            assert diagnostics["routes"]["b_ranked_rows"] == 3
            check_ranges(store.ranges[mark:], new_objects)
            assert not pending.done(), (
                "Old SQL query completed before the new generation was queried"
            )
            resume_mark = len(store.ranges)
        finally:
            (gate / "release").touch()
        held = json.loads(pending.result(timeout=60))
    old_diagnostics = json.loads(held["diagnostics"])
    assert held["hits"] == old_hits and any(hit["id"] == 5000 for hit in held["hits"])
    assert all(hit["id"] != 6000 for hit in held["hits"])
    assert old_diagnostics["snapshot_id"] == snapshot
    assert old_diagnostics["index_revision"] == 1
    assert old_diagnostics["ducklake_data_file_id"] == capture["file"]["id"]
    assert old_diagnostics["routes"]["f_files"] == 2
    assert old_diagnostics["routes"]["f_ranked_rows"] == 1
    assert old_diagnostics["routes"]["t_visible_rows"] == 1
    assert old_diagnostics["routes"]["t_ranked_rows"] == 1
    assert old_diagnostics["routes"]["b_ranked_rows"] == 3
    assert any(
        hit["id"] == INLINE_ROLLOVER_ID and hit["payload"] == "inline-rollover"
        for hit in held["hits"]
    )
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
    # A warm new query alone could hide an erroneous deletion of the
    # replacement. Independently verify all three exact sealed versions.
    for file in new_objects.values():
        raw = store.read(file["key"], file["version"])
        assert raw is not None and raw["version"] == file["version"]
        assert raw["etag"] == file["etag"]
        backend.identity(file, raw)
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
        "old_routes": old_diagnostics["routes"],
        "new_routes": diagnostics["routes"],
        "inline_tail_id": INLINE_ROLLOVER_ID,
        "native_files_collected": len(rewritten_paths),
        "exact_remote_versions_collected": len(old_objects),
        "new_exact_remote_versions_retained": len(new_objects),
        "old_ranges_after_native_gc": len(resumed),
        "new_warm_ranges": 0,
    }


def check_native_namespace_reuse(args, services, backend, attached, writer, alias, schema, capture, request, source):
    # Administrators may archive a PostgreSQL metadata namespace and reuse
    # its old name for a fresh DuckLake catalog. Its empty inventory is not
    # evidence that the original sealed native source has been collected.
    archive = "retained_original_namespace"
    replacement_archive = "retained_replacement_namespace"
    native_path = args.output_dir / "retention-native"
    writer(f"DETACH {alias}")
    with backend.connect() as c:
        c.execute(pg_sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(pg_sql.Identifier(schema), pg_sql.Identifier(archive)))
        archived_file = pg_sql.Identifier(archive, "ducklake_data_file")
        assert c.execute(
            pg_sql.SQL("SELECT 1 FROM {} WHERE data_file_id=%s").format(archived_file), (capture["file"]["id"],)
        ).fetchone()
    attach(writer, services.dsn, alias, args.output_dir / "retention-replacement", schema)
    table_uuid = capture["table"]["table_uuid"]
    try:
        expect_contract("DUCKLAKE_NATIVE_METADATA_CHANGED", attached.expire_native, table_uuid, source, 1)
        expect_contract("DUCKLAKE_NATIVE_METADATA_CHANGED", attached.publish, *request, 1)
        with backend.connect() as c:
            assert c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone()
            assert c.execute("SELECT revision FROM bound_heads WHERE table_uuid=%s", (table_uuid,)).fetchone()["revision"] == 0
    finally:
        writer(f"DETACH {alias}")
        with backend.connect() as c, c.transaction():
            c.execute(pg_sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(pg_sql.Identifier(schema), pg_sql.Identifier(replacement_archive)))
            c.execute(pg_sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(pg_sql.Identifier(archive), pg_sql.Identifier(schema)))
        attach(writer, services.dsn, alias, native_path, schema)
    assert describe(writer, alias)["table"] == capture["table"]

    # A namespace can also retain its OID while an individual native
    # retention relation is replaced. Such a relation is not the old queue.
    queue = pg_sql.Identifier(schema, "ducklake_files_scheduled_for_deletion")
    saved_queue = pg_sql.Identifier(schema, "r6_archived_cleanup_queue")
    with backend.connect() as c, c.transaction():
        c.execute(pg_sql.SQL("ALTER TABLE {} RENAME TO r6_archived_cleanup_queue").format(queue))
        c.execute(pg_sql.SQL("CREATE TABLE {} (LIKE {} INCLUDING ALL)").format(queue, saved_queue))
    try:
        expect_contract("DUCKLAKE_NATIVE_METADATA_CHANGED", attached.expire_native, table_uuid, source, 1)
        expect_contract("DUCKLAKE_NATIVE_METADATA_CHANGED", attached.publish, *request, 1)
        with backend.connect() as c:
            assert c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone()
    finally:
        with backend.connect() as c, c.transaction():
            c.execute(pg_sql.SQL("ALTER TABLE {} RENAME TO r6_replacement_cleanup_queue").format(queue))
            c.execute(pg_sql.SQL("ALTER TABLE {} RENAME TO ducklake_files_scheduled_for_deletion").format(saved_queue))


def check_retention_guards(args, services, backend, store, attached, writer, data):
    # No live native reader is held here: changing a row policy is itself
    # a native DDL operation, separate from the parked-reader lock test.
    alias = "retention_lake"
    # Both a single and a doubled percent are ordinary identifier bytes;
    # neither can be treated as a psycopg parameter placeholder.
    schema = "retention_50%_archive%%"
    role = "r6_rollover_guard"
    store.query_only = False
    attach(writer, services.dsn, alias, args.output_dir / "retention-native", schema)
    create_table(writer, alias, data, 128)
    capture = describe(writer, alias)
    request, source, _ = stage_base(attached, capture, args.pack, args.output_dir / "retention-initial", 0)
    table_uuid = capture["table"]["table_uuid"]
    check_native_namespace_reuse(args, services, backend, attached, writer, alias, schema, capture, request, source)
    assert attached.publish(*request, 1)["revision"] == 1
    generation = "generation:" + attached.request_key(table_uuid, 1, request[-1])
    assert attached.unpublish(*request[:3], 1, 1)["revision"] == 2
    # Another export begins before native compaction, with its upload
    # dispatched but its first seal not yet committed.
    context = request[:3]
    payload = Path(capture["file"]["uri"]).read_bytes()
    building = attached.register_attachment(capture, context[0], 16, "unsealed-source", payload, 1)
    dispatch(attached.source_ticket(*context, building, payload, 1), payload)
    scoped = native_metadata_role(backend, role, metadata_schema=schema)
    # The unpublished source is not named or otherwise pinned: a native
    # reference must remain solely because the live DuckLake file exists.
    check_retention_visibility(
        backend, scoped, role, schema, "ducklake_data_file", "end_snapshot IS NOT NULL", table_uuid, source
    )
    vector = row(1170)["embedding"]
    writer(f"INSERT INTO {alias}.items SELECT i,{vector}::FLOAT[],'retention','fresh' FROM range(10000,10100)t(i)")
    writer(f"CALL ducklake_merge_adjacent_files('{alias}','items')")
    with backend.connect() as c:
        file_table = pg_sql.Identifier(schema, "ducklake_data_file")
        queue_table = pg_sql.Identifier(schema, "ducklake_files_scheduled_for_deletion")
        file_id = capture["file"]["id"]
        # Independent inventory oracle: compose the checked numeric file ID
        # as a psycopg Literal, without another percent-placeholder parser.
        query = pg_sql.SQL("SELECT 1 FROM {} WHERE data_file_id={}")
        assert not c.execute(query.format(file_table, pg_sql.Literal(file_id))).fetchone()
        assert c.execute(query.format(queue_table, pg_sql.Literal(file_id))).fetchone()
    # Adjacent merge put the old file in the native physical cleanup queue.
    check_retention_visibility(
        backend, scoped, role, schema, "ducklake_files_scheduled_for_deletion", "false", table_uuid, source
    )
    writer(f"CALL ducklake_expire_snapshots('{alias}',older_than=>now())")
    writer(f"CALL ducklake_cleanup_old_files('{alias}',cleanup_all=>true)")
    assert not Path(capture["file"]["uri"]).exists()
    expect_contract("DUCKLAKE_SOURCE_BUILD_IN_PROGRESS", scoped.expire_native, table_uuid, building, 1)
    with backend.connect() as c:
        assert c.execute(
            "SELECT 1 FROM refs WHERE kind='build' AND holder=%s AND unit=%s", (building, building)
        ).fetchone()
        assert not c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (building,)).fetchone()
    attached.seal_source(*context, building, 1)
    scoped.expire_native(table_uuid, building, 1)
    with backend.connect() as c:
        assert not c.execute("SELECT 1 FROM refs WHERE unit=%s", (building,)).fetchone()
        building_files = backend.files(c, building)
    collect(attached, table_uuid, building, building_files, Budget(objects=1))
    assert store.read(building_files[0]["key"], building_files[0]["version"]) is None
    check_retirement_layout(backend, scoped, table_uuid, source)
    check_retirement_recheck(backend, scoped, table_uuid, source)
    scoped.expire_native(table_uuid, source, 1)
    with backend.connect() as c:
        assert not c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone()
    objects = generation_objects(backend, source, generation)
    budget = Budget(objects=2)
    for unit in (source, generation):
        collect(attached, table_uuid, unit, (file for file in objects.values() if file["unit"] == unit), budget)
    for file in objects.values():
        assert store.read(file["key"], file["version"]) is None
    writer(f"DETACH {alias}")


def exercise(args, services, store):
    backend = Backend(services.dsn, "r6_rollover", store)
    backend.initialize(str(uuid4()), str(uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    root = args.output_dir
    socket = root / "rollover.sock"
    gate = root / "old-reader-gate"
    gate.mkdir(mode=0o700)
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
                    args.driver, socket, root / "old-cache", args.postgres_extension,
                    extra_env={"DUCKLAKE_VORTEX_TEST_ADMISSION_GATE": str(gate)},
                    query_timeout=360,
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
                report = check_rollover(
                    args,
                    backend,
                    store,
                    server.attached,
                    writer,
                    old_reader,
                    current,
                    capture,
                    gate,
                )
                check_retention_guards(args, services, backend, store, server.attached, writer, data)
                report["native_metadata_guards"] = "passed"
                return report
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
        store = AuditedObjects(services.root_client, services.bucket, "rollover/")
        report = exercise(args, services, store)
    (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
