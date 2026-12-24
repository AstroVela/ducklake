#!/usr/bin/env python3
"""Exercise native DuckLake ATTACH snapshot identity over PostgreSQL and versioned MinIO."""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Event, Thread
from unittest.mock import patch
from uuid import uuid4

from psycopg import sql as pg_sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "scripts"))

import vortex_static_b_broker as broker
from postgres_commit_proxy import CommitProxy
from test_vane_vortex_remote_static_b_sql import (
    CATEGORY,
    PROJECTION,
    AuditedObjects,
    literal,
    require_no_pins,
    row,
    sql_client,
)
from vortex_attached_catalog import AttachedCatalog, source_identity
from vortex_bound_catalog import BoundCatalog, pack_binding
from vortex_postgres_metadata import MetadataError, TypedMetadata
from vortex_remote_backend import Backend, Budget, ContractError, dispatch
from vortex_remote_services import Services
from vortex_static_b_broker import RemoteSearchServer


def attach(
    sql,
    dsn,
    catalog,
    directory,
    schema,
    snapshot=None,
    *,
    read_only=False,
    isolation=None,
    metadata_type=None,
    metadata_catalog=None,
):
    options = f"DATA_PATH {literal(directory)}, METADATA_SCHEMA {literal(schema)}, DATA_INLINING_ROW_LIMIT 0"
    if snapshot is not None:
        options += f", SNAPSHOT_VERSION {snapshot}"
    if read_only:
        options += ", READ_ONLY"
    if isolation:
        options += f", META_ISOLATION_LEVEL {literal(isolation)}"
    if metadata_catalog:
        options += f", METADATA_CATALOG {literal(metadata_catalog)}"
    if metadata_type:
        options += f", META_TYPE {literal(metadata_type)}"
    else:
        dsn = "postgres:" + dsn
    sql(f"ATTACH {literal('ducklake:' + dsn)} AS {catalog} ({options})")


def create_table(sql, catalog, data, count, *, data_format="vortex", mixed_case=False):
    columns = "id BIGINT, embedding FLOAT[], category VARCHAR, payload VARCHAR"
    if mixed_case:
        columns = "Id BIGINT, Embedding FLOAT[], Category VARCHAR, Payload VARCHAR"
    sql(f"CREATE TABLE {catalog}.items({columns})")
    sql(
        f"CALL ducklake_set_option('{catalog}','experimental_data_file_format','{data_format}',table_name=>'items')"
    )
    sql(
        f"INSERT INTO {catalog}.items SELECT id,embedding,category,payload FROM read_json({literal(data)},"
        "columns={id:'BIGINT',embedding:'FLOAT[]',category:'VARCHAR',payload:'VARCHAR'}) "
        f"ORDER BY id LIMIT {count}"
    )


def describe(sql, catalog="lake", table="items"):
    statement = f"SELECT attachment FROM ducklake_vortex_remote_source({literal(catalog)},'main',{literal(table)})"
    return json.loads(sql(statement))


def stage_request(attached, context, unit, bundle, expected, request_id):
    request = (*context, 1, request_id)
    attached.prepare(*request, unit, bundle, expected, 1)
    for role, data in (("index", bundle), ("manifest", None)):
        if data is None:
            data = attached.manifest(*request, 1)
            manifest = json.loads(data)
            assert manifest["layout"] == "bound-manifest-v2"
            source = manifest["binding"]
            assert "row_ids" not in source
            assert pack_binding(source)["source_rows"] == source["native_file"]["rows"]
        dispatch(attached.payload_ticket(*request, role, data, 1), data)
        attached.seal(*request, role, 1)
    return request


def stage_base(attached, capture, pack, root, expected, *, dimension=16, absolute_deadline=None):
    binding = pack_binding(source_identity(capture, dimension))
    source = Path(capture["file"]["uri"])
    root.mkdir(mode=0o700, exist_ok=True)
    binding_file = root / "binding.json"
    binding_file.write_text(json.dumps(binding))
    index = root / "index.bundle"
    timeout = 90
    if absolute_deadline is not None:
        remaining = absolute_deadline - time.monotonic()
        if remaining <= 0:
            raise ContractError("WORKLOAD_TIME_BUDGET")
        timeout = min(timeout, remaining)
    subprocess.run(
        [str(pack), str(binding_file), str(source), str(index)], check=True, timeout=timeout
    )
    name = "knn"
    context = (name, binding["table_uuid"], binding["schema_hash"])
    data = source.read_bytes()
    source_id = f"native-file-{capture['file']['id']}"
    unit = attached.register_attachment(capture, name, dimension, source_id, data, 1)
    assert attached.register_attachment(capture, name, dimension, source_id, data, 1) == unit
    different = bytes([data[0] ^ 1]) + data[1:]
    try:
        attached.register_attachment(capture, name, dimension, source_id, different, 1)
    except ContractError as error:
        assert str(error) == "DUCKLAKE_SOURCE_REPLAY_CONFLICT"
    else:
        raise AssertionError("A changed source reused the publication ID")
    dispatch(attached.source_ticket(*context, unit, data, 1), data)
    attached.seal_source(*context, unit, 1)
    bundle = index.read_bytes()
    request = stage_request(
        attached, context, unit, bundle, expected, f"attached-base-{expected + 1}"
    )
    return request, unit, bundle


def native_search(
    catalog="lake", index="knn", category=CATEGORY, table="items", *, k=5
):
    vector = row(1170)["embedding"]
    return (
        "SELECT to_json(r) FROM ducklake_vortex_search_diagnostics("
        f"'{catalog}','main','{table}','{index}',{vector}::FLOAT[],{k}, category:={literal(category)}) r"
    )


def native_oracle(sql, catalog):
    vector = row(1170)["embedding"]
    return json.loads(
        sql(
            "SELECT to_json(list(t)) FROM (SELECT id AS id, embedding AS embedding, "
            "category AS category, payload AS payload,"
            f"list_sum(list_transform(list_zip(embedding,{vector}::FLOAT[]), "
            f"v -> (v[1]-v[2])^2)) AS distance FROM {catalog}.items "
            f"WHERE category={literal(CATEGORY)} ORDER BY distance,id LIMIT 5) t"
        )
    )


def wait_for_postgres(observer, pending, event, text, role="r6_single_slot"):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if pending.done():
            pending.result()
            raise AssertionError("The SQL statement finished before interruption")
        match = observer.execute(
            "SELECT pid FROM pg_stat_activity WHERE usename=%s "
            "AND wait_event=%s AND query LIKE %s",
            (role, event, f"%{text}%"),
        ).fetchone()
        if match:
            return match["pid"]
        time.sleep(0.01)
    raise AssertionError(f"PostgreSQL did not reach {event} while running {text}")


def check_cancelled_metadata(
    reader, reader_pid, backend, store, services, source_dir, service_file
):
    before = len(store.ranges)
    with backend.connect() as postgres:
        postgres.execute("CREATE TABLE native_meta.r6_health_check(id bigint)")
        postgres.execute("CREATE ROLE r6_single_slot LOGIN CONNECTION LIMIT 1")
        postgres.execute("GRANT USAGE ON SCHEMA native_meta TO r6_single_slot")
        postgres.execute(
            "GRANT SELECT ON ALL TABLES IN SCHEMA native_meta TO r6_single_slot"
        )
    attach(
        reader,
        services.dsn.replace("user=r6", "user=r6_single_slot"),
        "limited",
        source_dir,
        "native_meta",
        read_only=True,
    )
    expected = describe(reader, "limited")
    pool_options = (
        "FROM postgres_configure_pool(catalog_name='__ducklake_metadata_limited'"
    )
    reader(
        pool_options
        + ", acquire_mode='wait', max_connections=1, wait_timeout_millis=30000)"
    )
    with backend.connect() as postgres:
        stale = postgres.execute(
            "SELECT pid FROM pg_stat_activity WHERE usename='r6_single_slot' AND state='idle'"
        ).fetchone()["pid"]
        assert postgres.execute(
            "SELECT pg_terminate_backend(%s, 2000) AS stopped", (stale,)
        ).fetchone()["stopped"]
    assert describe(reader, "limited") == expected
    source = native_search("limited")
    prepare = (
        "SELECT * FROM postgres_query('__ducklake_metadata_limited', "
        "'SELECT * FROM native_meta.ducklake_data_file')"
    )

    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        backend.connect() as locker,
        backend.connect() as observer,
    ):

        def interrupt(pending):
            os.kill(reader_pid, signal.SIGUSR1)
            pending.result(timeout=3)
            assert len(store.ranges) == before

        for table, statement, immediate, default_catalog in (
            ("ducklake_data_file", source, False, False),
            ("ducklake_snapshot", source, True, False),
            ("ducklake_snapshot", source, False, True),
            ("ducklake_data_file", prepare, False, False),
            ("r6_health_check", source, False, False),
        ):
            reader(f"SET SESSION immediate_transaction_mode={str(immediate).lower()}")
            if default_catalog:
                reader("USE limited")
            if table == "r6_health_check":
                reader(
                    pool_options
                    + ", health_check_query='SELECT count(*) FROM native_meta.r6_health_check')"
                )
            with locker.transaction():
                locker.execute(
                    f"LOCK TABLE native_meta.{table} IN ACCESS EXCLUSIVE MODE"
                )
                pending = pool.submit(reader, statement, "Interrupted")
                wait_for_postgres(observer, pending, "relation", table)
                interrupt(pending)
            if default_catalog:
                reader("USE memory")
            if table == "r6_health_check":
                reader(pool_options + ", health_check_query='SELECT 1')")
            assert describe(reader, "limited") == expected
            require_no_pins(backend)
            assert (
                reader("SELECT current_setting('immediate_transaction_mode')")
                == str(immediate).lower()
            )
        reader("RESET SESSION immediate_transaction_mode")
        assert reader("SELECT current_setting('pg_staleness_query_enabled')") == "true"

        reader("HOLDER BEGIN")
        try:
            reader(
                "HOLDER SELECT * FROM postgres_query('__ducklake_metadata_limited','SELECT 1')"
            )
            pending = pool.submit(reader, source, "Interrupted")
            try:
                pending.result(timeout=0.1)
            except TimeoutError:
                interrupt(pending)
            else:
                raise AssertionError(
                    "The second transaction did not wait for the only pool slot"
                )
        finally:
            reader("HOLDER ROLLBACK")
        assert describe(reader, "limited") == expected

        reader("HOLDER BEGIN")
        reader(
            "HOLDER SELECT * FROM postgres_query('__ducklake_metadata_limited','SELECT 1')"
        )
        with locker.transaction():
            locker.execute(
                "LOCK TABLE native_meta.r6_health_check IN ACCESS EXCLUSIVE MODE"
            )
            reader(
                pool_options
                + ", health_check_query='SELECT count(*) FROM native_meta.r6_health_check')"
            )
            pool.submit(reader, "HOLDER COMMIT").result(timeout=3)
        reader(pool_options + ", health_check_query='SELECT 1')")

        pending = pool.submit(
            reader,
            "SELECT * FROM postgres_query('__ducklake_metadata_limited','SELECT 1 AS value FROM pg_sleep(60)')",
            "Interrupted",
        )
        wait_for_postgres(observer, pending, "PgSleep", "pg_sleep")
        interrupt(pending)
        assert describe(reader, "limited") == expected

        with socket.socket() as listener, ExitStack() as stalled_connections:
            listener.bind(("127.0.0.1", 0))
            listener.listen(8)
            listener.settimeout(5)
            host, port = listener.getsockname()
            service_file.write_text(
                f"[stalled]\nhostaddr={host}\nport={port}\nsslmode=disable\nconnect_timeout=0\n"
            )
            for attempt in range(8):
                pending = pool.submit(
                    reader,
                    "ATTACH 'ducklake:postgres:service=stalled dbname=stall' "
                    f"AS pending_postgres_{attempt} (DATA_PATH {literal(source_dir)})",
                    "Interrupted",
                )
                connection, _ = listener.accept()
                stalled_connections.enter_context(connection)
                interrupt(pending)
            pool.submit(
                attach,
                reader,
                services.dsn,
                "fresh_after_cancel",
                source_dir,
                "native_meta",
                read_only=True,
            ).result(timeout=10)
        assert describe(reader, "limited") == expected

        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.settimeout(5)
            slow_port = listener.getsockname()[1]
            dsn = services.dsn.replace("host=127.0.0.1", "hostaddr=127.0.0.1,127.0.0.1")
            dsn = dsn.replace(
                f"port={services.pg_port}", f"port={slow_port},{services.pg_port}"
            )
            pending = pool.submit(
                attach,
                reader,
                dsn + " connect_timeout=2",
                "multi_host",
                source_dir,
                "native_meta",
                read_only=True,
            )
            connection, _ = listener.accept()
            with connection:
                pending.result(timeout=6)
        assert describe(reader, "multi_host") == expected
        for value in ("foo", "''"):
            invalid_dsn = literal(
                f"ducklake:postgres:{services.dsn} connect_timeout={value}"
            )
            reader(
                f"ATTACH {invalid_dsn} AS invalid_timeout (DATA_PATH {literal(source_dir)})",
                "invalid integer value",
            )

        reader(
            "SET GLOBAL pg_pool_health_check_query='SELECT count(*) FROM native_meta.r6_health_check'"
        )
        with locker.transaction():
            locker.execute(
                "LOCK TABLE native_meta.r6_health_check IN ACCESS EXCLUSIVE MODE"
            )
            dsn = literal("ducklake:postgres:" + services.dsn)
            pending = pool.submit(
                reader,
                f"ATTACH {dsn} AS health_blocked (DATA_PATH {literal(source_dir)}, METADATA_SCHEMA 'native_meta')",
                "Interrupted",
            )
            wait_for_postgres(observer, pending, "relation", "r6_health_check", "r6")
            interrupt(pending)
        reader("RESET GLOBAL pg_pool_health_check_query")
    require_no_pins(backend)


def check_postgres_copy(reader, reader_pid, backend, services):
    with backend.connect() as postgres:
        postgres.execute(
            "CREATE TABLE native_meta.r6_copy_write(id bigint PRIMARY KEY)"
        )
        postgres.execute("CREATE TABLE native_meta.r6_copy_invalid(value text)")
        postgres.execute("CREATE ROLE r6_copy_slot LOGIN CONNECTION LIMIT 1")
        postgres.execute("GRANT USAGE ON SCHEMA native_meta TO r6_copy_slot")
        postgres.execute(
            "GRANT SELECT, INSERT ON native_meta.r6_copy_write TO r6_copy_slot"
        )
        postgres.execute(
            "GRANT SELECT, INSERT ON native_meta.r6_copy_invalid TO r6_copy_slot"
        )
    reader("SET SESSION pg_staleness_query_enabled=false")
    dsn = literal(services.dsn.replace("user=r6", "user=r6_copy_slot"))
    reader(f"ATTACH {dsn} AS copy_writer (TYPE postgres, SECRET_STORAGE_TABLE '')")
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        backend.connect() as locker,
        backend.connect() as observer,
        locker.transaction(),
    ):
        locker.execute("INSERT INTO native_meta.r6_copy_write VALUES (41)")
        pending = pool.submit(
            reader,
            "INSERT INTO copy_writer.native_meta.r6_copy_write VALUES (41)",
            "Interrupted",
        )
        wait_for_postgres(
            observer, pending, "transactionid", "r6_copy_write", "r6_copy_slot"
        )
        os.kill(reader_pid, signal.SIGUSR1)
        pending.result(timeout=3)

    reader("SET preserve_insertion_order=false")
    reader("BEGIN")
    reader("INSERT INTO copy_writer.native_meta.r6_copy_write VALUES (42)")
    result = reader(
        "SELECT i FROM postgres_query('copy_writer','SELECT generate_series(1,100000) AS i') "
        "WHERE i % 2=0 LIMIT 1"
    )
    assert result == "2"
    reader("COMMIT")
    reader(
        "CALL postgres_execute('copy_writer', 'INSERT INTO native_meta.r6_copy_write VALUES (43)', "
        "use_transaction=false)"
    )

    reader("BEGIN")
    reader("INSERT INTO copy_writer.native_meta.r6_copy_write VALUES (44)")
    assert (
        reader(
            "SELECT i FROM postgres_query('copy_writer', "
            "'SELECT CASE WHEN g=90000 THEN 1/(g-90000) ELSE g END AS i FROM generate_series(1,100000) g') "
            "WHERE i % 2=0 LIMIT 1"
        )
        == "2"
    )
    reader("COMMIT", "division by zero")

    reader("BEGIN")
    reader(
        "INSERT INTO copy_writer.native_meta.r6_copy_invalid VALUES (chr(0))",
        "NULL-byte",
    )
    reader("ROLLBACK")

    reader("BEGIN")
    assert (
        reader(
            "SELECT i FROM postgres_query('copy_writer', "
            "'SELECT CASE WHEN g=90000 THEN 1/(g-90000) ELSE g END AS i FROM generate_series(1,100000) g', "
            "use_transaction=false) WHERE i % 2=0 LIMIT 1"
        )
        == "2"
    )
    reader("COMMIT", "division by zero")

    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        backend.connect() as locker,
        backend.connect() as observer,
        locker.transaction(),
    ):
        locker.execute("SELECT pg_advisory_xact_lock(90000)")
        reader("BEGIN")
        assert (
            reader(
                "SELECT i FROM postgres_query('copy_writer', "
                "'SELECT CASE WHEN g=90000 THEN (SELECT g FROM pg_advisory_xact_lock(g)) "
                "ELSE g END AS i FROM generate_series(1,100000) g', "
                "use_transaction=false) WHERE i % 2=0 LIMIT 1"
            )
            == "2"
        )
        pending = pool.submit(
            reader,
            "CALL postgres_execute('copy_writer', 'INSERT INTO native_meta.r6_copy_write VALUES (45)', "
            "use_transaction=false)",
            "Interrupted",
        )
        wait_for_postgres(
            observer, pending, "advisory", "pg_advisory_xact_lock", "r6_copy_slot"
        )
        os.kill(reader_pid, signal.SIGUSR1)
        pending.result(timeout=3)
    reader("ROLLBACK")
    assert reader("SELECT count(*) FROM copy_writer.native_meta.r6_copy_write") == "3"
    assert reader("SELECT count(*) FROM copy_writer.native_meta.r6_copy_invalid") == "0"
    with backend.connect() as postgres:
        assert postgres.execute(
            "SELECT id FROM native_meta.r6_copy_write ORDER BY id"
        ).fetchall() == [{"id": 41}, {"id": 42}, {"id": 43}]
    reader("DETACH copy_writer")
    reader("RESET preserve_insertion_order")
    reader("RESET SESSION pg_staleness_query_enabled")


def check_postgres_tls(reader, services):
    dsn = literal(services.dsn.replace("sslmode=disable", "sslmode=require"))
    reader(f"ATTACH {dsn} AS tls_reader (TYPE postgres, SECRET_STORAGE_TABLE '')")
    result = reader(
        "SELECT sum(length(payload)) FROM postgres_query('tls_reader', "
        "'SELECT repeat(md5(i::text),27) AS payload FROM generate_series(1,1508) i')"
    )
    assert result == str(1508 * 27 * 32)
    reader("DETACH tls_reader")


def check_capture_inventories(reader, backend, name, original):
    statement = "SELECT attachment FROM ducklake_vortex_remote_source('quoted_reader','main','items')"
    with backend.connect() as postgres:
        # A missing source relation is an identity change. Do not try to lock
        # it in the initial catalog probe before validating its OID.
        data_file = pg_sql.Identifier(name, "ducklake_data_file")
        renamed = pg_sql.Identifier(name, "moved_data_file")
        postgres.execute(pg_sql.SQL("ALTER TABLE {} RENAME TO moved_data_file").format(data_file))
        try:
            reader(statement, "DUCKLAKE_NATIVE_METADATA_CHANGED")
        finally:
            postgres.execute(pg_sql.SQL("ALTER TABLE {} RENAME TO ducklake_data_file").format(renamed))
        assert describe(reader, "quoted_reader") == original

        # A warm schema cache must not mask newly enabled policies, including
        # policies on an empty relation or a registry with no visible layouts.
        for relation in ("ducklake_inlined_data_tables", "ducklake_data_file", "ducklake_delete_file"):
            table = pg_sql.Identifier(name, relation)
            postgres.execute(pg_sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(table))
            reader(statement, "require unfiltered DuckLake metadata")
            postgres.execute(pg_sql.SQL("ALTER TABLE {} DISABLE ROW LEVEL SECURITY").format(table))
            assert describe(reader, "quoted_reader") == original

        # Column-level access passes a zero-row lock probe. Revoke a required
        # column on the cached catalog and on both inventory projections.
        for relation, column in (
            ("ducklake_column", "column_id"),
            ("ducklake_inlined_data_tables", "table_id"),
            ("ducklake_data_file", "data_file_id"),
            ("ducklake_delete_file", "data_file_id"),
        ):
            table = pg_sql.Identifier(name, relation)
            postgres.execute(pg_sql.SQL("REVOKE SELECT ON {} FROM r6_namespace").format(table))
            postgres.execute(pg_sql.SQL("GRANT SELECT({}) ON {} TO r6_namespace").format(
                pg_sql.Identifier(column), table
            ))
            reader(statement, "permission denied")
            postgres.execute(pg_sql.SQL("GRANT SELECT ON {} TO r6_namespace").format(table))
            assert describe(reader, "quoted_reader") == original

        deletes = pg_sql.Identifier(name, "ducklake_delete_file")
        snapshot = original["snapshot_id"]
        source = original["file"]["id"]
        table_id = original["table"]["table_id"]
        insert = pg_sql.SQL(
            "INSERT INTO {}(delete_file_id,table_id,data_file_id,begin_snapshot,end_snapshot) "
            "VALUES (%s,%s,%s,%s,%s)"
        ).format(deletes)
        # A future delete, an expired delete and unrelated rows cannot veto this source.
        for event in (
            (101, table_id, source, snapshot + 1, None),
            (102, table_id, source, snapshot - 1, snapshot),
            (103, table_id, source + 1, snapshot, None),
            (104, table_id + 1, source, snapshot, None),
        ):
            postgres.execute(insert, event)
        assert describe(reader, "quoted_reader") == original
        postgres.execute(insert, (105, table_id, source, snapshot, None))
        reader(statement, "external deletion file")
        postgres.execute(pg_sql.SQL("DELETE FROM {} WHERE delete_file_id BETWEEN 101 AND 105").format(deletes))
        assert describe(reader, "quoted_reader") == original


def check_postgres_namespace(reader, writer, backend, services, data, root):
    name = "lake{SNAPSHOT_ID}\\n'quoted"
    source = root / "literal-data"
    attach(writer, services.dsn, "literal_schema", source, name)
    create_table(writer, "literal_schema", data, 128)
    writer(
        "CALL ducklake_set_option('literal_schema','data_inlining_row_limit',16,table_name=>'items')"
    )
    original = describe(writer, "literal_schema")
    assert original["table"]["metadata_schema"] == name
    assert original["deleted_offsets"] == []

    schema = pg_sql.Identifier(name)
    decoy = pg_sql.Identifier(
        name, f"DUCKLAKE_INLINED_DELETE_{original['table']['table_id']}"
    )
    filter_table = pg_sql.Identifier(name, "ducklake_literal_probe")
    with backend.connect() as postgres:
        postgres.execute(
            pg_sql.SQL(
                "CREATE TABLE {} (file_id bigint, row_id bigint, begin_snapshot bigint)"
            ).format(decoy)
        )
        postgres.execute(
            pg_sql.SQL("CREATE TABLE {} (text_value text, blob_value bytea)").format(
                filter_table
            )
        )
        postgres.execute(
            pg_sql.SQL(
                "INSERT INTO {} VALUES (%s,%s),(%s,%s),(%s,%s),(NULL,NULL)"
            ).format(filter_table),
            (r"dir\temp", b"\\t", "other", b"\xff", "skip", b"\xaa"),
        )
        postgres.execute("CREATE ROLE r6_namespace LOGIN")
        postgres.execute("ALTER ROLE r6_namespace SET standard_conforming_strings=off")
        postgres.execute("ALTER ROLE r6_namespace SET log_statement='all'")
        postgres.execute(
            pg_sql.SQL("GRANT USAGE ON SCHEMA {} TO r6_namespace").format(schema)
        )
        postgres.execute(
            pg_sql.SQL(
                "GRANT SELECT ON ALL TABLES IN SCHEMA {} TO r6_namespace"
            ).format(schema)
        )
    dsn = services.dsn.replace("user=r6", "user=r6_namespace")
    attach(reader, dsn, "quoted_reader", source, name, read_only=True)
    assert (
        reader(
            "FROM postgres_query('__ducklake_metadata_quoted_reader', "
            "'SELECT current_setting(''standard_conforming_strings'')')"
        )
        == "off"
    )
    filters = f"__ducklake_metadata_quoted_reader.{filter_table.as_string()}"
    assert (
        reader(
            f"SELECT count(*) FROM {filters} WHERE "
            "text_value IS NOT DISTINCT FROM ('dir' || chr(92) || 'temp') OR text_value='other'"
        )
        == "2"
    )
    assert (
        reader(
            f"SELECT count(*) FROM {filters} WHERE "
            "text_value IS DISTINCT FROM ('dir' || chr(92) || 'temp') OR text_value='other'"
        )
        == "3"
    )
    assert (
        reader(
            f"SELECT count(*) FROM {filters} WHERE "
            "blob_value IS NOT DISTINCT FROM from_hex('5C74') OR blob_value=from_hex('FF')"
        )
        == "2"
    )
    reader("USE quoted_reader")
    # Advance the schema version after USE so the unqualified function binds cold.
    writer("CREATE SCHEMA literal_schema.empty_schema")
    writer("CREATE TABLE literal_schema.unrelated(id BIGINT, nested STRUCT(v INTEGER, a BIGINT[]))")
    original = describe(writer, "literal_schema")
    with (services.root / "postgres.log").open() as postgres_log:
        postgres_log.seek(0, os.SEEK_END)
        assert describe(reader, "quoted_reader") == original
        statements = postgres_log.readlines()

    def verified_copies(log):
        entries = []
        for line in log:
            if entries and line.startswith("\t"):
                entries[-1] += line
            else:
                entries.append(line)
        copies = [entry for entry in entries if "COPY (" in entry]
        # Binding the unqualified function can first populate the ordinary
        # catalog. Only count reads following the verified schema cache miss.
        probes = [entry for entry in copies if "pg_catalog.has_table_privilege" in entry]
        assert len(probes) == 1 and "ducklake_column_tag" in probes[0], probes
        return copies[copies.index(probes[0]) + 1:]

    verified = verified_copies(statements)
    # The schema, tables and columns share one projection on an empty auxiliary
    # catalog, even with quotes, backslashes and literal braces in the schema name.
    catalogs = [e for e in verified if "is_schema" in e]
    assert len(catalogs) == 1, verified
    assert all(r in catalogs[0] for r in (".ducklake_schema", ".ducklake_table", ".ducklake_column"))
    assert not any('"ducklake_tag"' in e for e in verified), verified
    # Each fixed inventory is read once. The registry excludes future layouts
    # before the cap. The deletion test runs inside the bounded file query.
    inventory = [e for e in verified if "ducklake_inlined_data_tables" in e]
    assert len(inventory) == 1 and "schema_version <=" in inventory[0] and "LIMIT 65" in inventory[0], inventory
    files = [e for e in verified if "ducklake_data_file" in e or "ducklake_delete_file" in e]
    assert len(files) == 1 and "LIMIT 2" in files[0] and "has_external_deletes" in files[0], files
    assert files[0].count("end_snapshot IS NULL") == 2, files

    check_capture_inventories(reader, backend, name, original)

    # Without table SELECT, the normal projection must still reject a role
    # missing required columns, even here with no auxiliary rows.
    macros = pg_sql.Identifier(name, "ducklake_macro")
    with backend.connect() as postgres:
        postgres.execute(pg_sql.SQL("REVOKE SELECT ON {} FROM r6_namespace").format(macros))
        postgres.execute(pg_sql.SQL("GRANT SELECT(macro_id) ON {} TO r6_namespace").format(macros))
    reader(
        "SELECT attachment FROM ducklake_vortex_remote_source('quoted_reader','main','items')",
        "permission denied",
    )
    with backend.connect() as postgres:
        postgres.execute(pg_sql.SQL("GRANT SELECT ON {} TO r6_namespace").format(macros))
    assert describe(reader, "quoted_reader") == original
    assert reader("SELECT count(*) FROM quoted_reader.items") == "128"
    assert reader("SELECT id FROM quoted_reader.items WHERE id=5") == "5"
    writer("DELETE FROM literal_schema.items WHERE id=5")
    # The reader has cached the uppercase sibling before the lowercase deletion table exists.
    with backend.connect() as postgres:
        postgres.execute(
            pg_sql.SQL(
                "GRANT SELECT ON ALL TABLES IN SCHEMA {} TO r6_namespace"
            ).format(schema)
        )
    expected = describe(writer, "literal_schema")
    assert expected["deleted_offsets"] == [5]
    observed = describe(reader, "quoted_reader")
    assert observed == expected, (
        observed["deleted_offsets"],
        expected["deleted_offsets"],
    )
    assert reader("SELECT count(*) FROM quoted_reader.items WHERE id=5") == "0"
    assert reader("SELECT count(*) FROM quoted_reader.items") == "127"
    before_delete = original["snapshot_id"]
    assert (
        reader(
            f"SELECT id FROM quoted_reader.items AT (VERSION => {before_delete}) WHERE id=5"
        )
        == "5"
    )
    delete_snapshot = expected["snapshot_id"]
    assert (
        reader(
            "SELECT id FROM ducklake_table_deletions("
            f"'quoted_reader','main','items',{delete_snapshot},{delete_snapshot})"
        )
        == "5"
    )

    # A future physical inline layout is not part of a historical ReadView.
    # The read-only role has no grant on that new relation.
    # The first inline write creates a new physical layout at a later schema
    # version, without changing the fixed Vortex table schema.
    writer("INSERT INTO literal_schema.items SELECT 9001,embedding,category,payload FROM literal_schema.items WHERE id=0")
    registry = pg_sql.Identifier(name, "ducklake_inlined_data_tables")
    with backend.connect() as postgres:
        historical_version = postgres.execute(
            pg_sql.SQL("SELECT schema_version FROM {} WHERE snapshot_id=%s").format(pg_sql.Identifier(name, "ducklake_snapshot")),
            (before_delete,),
        ).fetchone()["schema_version"]
        layouts = postgres.execute(
            pg_sql.SQL("SELECT table_name FROM {} WHERE table_id=%s AND schema_version>%s").format(registry),
            (original["table"]["table_id"], historical_version),
        ).fetchall()
        assert layouts, layouts
        for layout in layouts:
            qualified = pg_sql.Identifier(name, layout["table_name"]).as_string()
            assert not postgres.execute(
                "SELECT pg_catalog.has_table_privilege('r6_namespace',%s,'SELECT') AS allowed", (qualified,)
            ).fetchone()["allowed"]
    attach(reader, dsn, "quoted_history", source, name, snapshot=before_delete, read_only=True)
    assert describe(reader, "quoted_history") == original
    reader("DETACH quoted_history")

    # A new schema version with tags must read the full catalog again.
    writer("COMMENT ON TABLE literal_schema.items IS 'retained tag'")
    tagged = describe(writer, "literal_schema")
    with (services.root / "postgres.log").open() as log:
        log.seek(0, os.SEEK_END)
        assert describe(reader, "quoted_reader") == tagged
        full = verified_copies(log)
        assert any('"ducklake_tag"' in e for e in full), full
        assert not any("is_schema" in e for e in full), full

    with backend.connect() as postgres:
        postgres.execute(
            pg_sql.SQL(
                "INSERT INTO {}(table_id,table_name,schema_version) "
                "SELECT %s, 'r6_over_budget_'||n, %s FROM generate_series(100,164) n"
            ).format(registry),
            (original["table"]["table_id"], historical_version),
        )
    reader(
        "SELECT attachment FROM ducklake_vortex_remote_source('quoted_reader','main','items')",
        "inline table registry exceeds its relation budget",
    )

    with backend.connect() as postgres:
        table = pg_sql.Identifier(name, "ducklake_column")
        postgres.execute(
            pg_sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(table)
        )
        postgres.execute(
            pg_sql.SQL(
                "CREATE POLICY hidden_probe ON {} FOR SELECT TO r6_namespace USING (false)"
            ).format(table)
        )
    reader(
        "SELECT attachment FROM ducklake_vortex_remote_source('quoted_reader','main','items')",
        "require unfiltered DuckLake metadata",
    )
    reader("USE memory")
    reader("DETACH quoted_reader")


def check_capture_with_local_flush(writer, services, data, root):
    directory = root / "capture-flush-data"
    attach(writer, services.dsn, "capture_flush", directory, "capture_flush_meta")
    create_table(writer, "capture_flush", data, 128)
    writer(
        "CALL ducklake_set_option('capture_flush','data_inlining_row_limit',16,table_name=>'items')"
    )
    writer(
        "INSERT INTO capture_flush.items SELECT 9001,embedding,category,payload "
        "FROM capture_flush.items WHERE id=0"
    )
    # An ordinary inline scan can load its physical layout while a parallel
    # branch captures the same catalog. Neither branch owns the other's scope.
    captured = writer(
        "SELECT attachment FROM ducklake_vortex_remote_source('capture_flush','main','items')"
    )
    threads = int(writer("SELECT current_setting('threads')"))
    try:
        writer("SET threads=2")
        mixed = writer(
            "SELECT sum(n) FROM ("
            "SELECT length(attachment) AS n FROM ducklake_vortex_remote_source('capture_flush','main','items') "
            "UNION ALL SELECT id FROM capture_flush.items WHERE id=9001)"
        )
        assert int(mixed) == len(captured) + 9001
    finally:
        writer(f"SET threads={threads}")
    original = set(directory.rglob("*.vortex"))
    assert len(original) == 1
    writer(
        "WITH flushed AS MATERIALIZED ("
        "SELECT * FROM ducklake_flush_inlined_data('capture_flush', table_name=>'items')) "
        "SELECT attachment FROM (SELECT count(*) AS n FROM flushed) f "
        "CROSS JOIN ducklake_vortex_remote_source('capture_flush','main','items') "
        "WHERE f.n > 0",
        "attached table has uncommitted changes",
    )
    assert writer("SELECT count(*) FROM capture_flush.items WHERE id=9001") == "1"
    assert set(directory.rglob("*.vortex")) == original


def check_stopped_parallel_copy(reader, reader_pid, backend, services):
    with backend.connect() as postgres:
        postgres.execute("CREATE ROLE r6_parallel LOGIN")
        postgres.execute("GRANT USAGE ON SCHEMA native_meta TO r6_parallel")
        postgres.execute(
            "CREATE TABLE native_meta.r6_scan_slow AS "
            "SELECT i::bigint AS id FROM generate_series(1, 15000) i"
        )
        postgres.execute(
            "CREATE TABLE native_meta.r6_scan_fast AS TABLE native_meta.r6_scan_slow"
        )
        postgres.execute(
            "CREATE FUNCTION native_meta.r6_pause_scan(i bigint) RETURNS boolean "
            "VOLATILE LANGUAGE plpgsql AS $$ BEGIN IF i=5000 THEN "
            "PERFORM pg_advisory_xact_lock(448822); END IF; RETURN true; END $$"
        )
        postgres.execute(
            "ALTER TABLE native_meta.r6_scan_slow ENABLE ROW LEVEL SECURITY"
        )
        postgres.execute(
            "CREATE POLICY pause_scan ON native_meta.r6_scan_slow "
            "USING (native_meta.r6_pause_scan(id))"
        )
        postgres.execute(
            "GRANT SELECT ON native_meta.r6_scan_slow,native_meta.r6_scan_fast TO r6_parallel"
        )
        postgres.execute("ANALYZE native_meta.r6_scan_slow")
        postgres.execute("ANALYZE native_meta.r6_scan_fast")
        assert (
            postgres.execute(
                "SELECT min(relpages) AS pages FROM pg_class "
                "WHERE relnamespace='native_meta'::regnamespace "
                "AND relname IN ('r6_scan_slow','r6_scan_fast')"
            ).fetchone()["pages"]
            >= 64
        )

    dsn = literal(services.dsn.replace("user=r6", "user=r6_parallel"))
    reader("SET SESSION pg_pages_per_task=32")
    reader("SET SESSION pg_staleness_query_enabled=false")
    for max_connections, lifetime in ((4, 0), (0, 0), (4, 5)):
        reader(
            f"ATTACH {dsn} AS parallel_pg (TYPE postgres, READ_ONLY, SECRET_STORAGE_TABLE '')"
        )
        reader(
            "FROM postgres_configure_pool(catalog_name='parallel_pg', "
            f"max_connections={max_connections}, max_lifetime_millis={lifetime})"
        )
        with (
            ThreadPoolExecutor(max_workers=1) as pool,
            backend.connect() as observer,
            backend.connect() as locker,
            locker.transaction(),
        ):
            locker.execute("SELECT pg_advisory_xact_lock(448822)")
            pending = pool.submit(
                reader,
                "SELECT CASE WHEN slow THEN error('stop parallel copy ' || "
                "wait_for_postgres_copy_test(id)) ELSE '' END "
                "FROM (SELECT id, true AS slow FROM parallel_pg.native_meta.r6_scan_slow UNION ALL "
                "SELECT id, false AS slow FROM parallel_pg.native_meta.r6_scan_fast)",
                "stop parallel copy",
            )
            blocked_pid = wait_for_postgres(
                observer, pending, "advisory", "r6_scan_slow", "r6_parallel"
            )
            if lifetime:
                time.sleep(2 * lifetime / 1000)
            os.kill(reader_pid, signal.SIGUSR2)
            pending.result(timeout=3)
            deadline = time.monotonic() + 3
            while observer.execute(
                "SELECT 1 FROM pg_stat_activity WHERE pid=%s", (blocked_pid,)
            ).fetchone():
                assert time.monotonic() < deadline, (
                    max_connections,
                    lifetime,
                    blocked_pid,
                )
                time.sleep(0.01)
        assert (
            reader("SELECT count(*) FROM parallel_pg.native_meta.r6_scan_fast")
            == "15000"
        )
        reader("DETACH parallel_pg")
    reader("RESET SESSION pg_pages_per_task")
    reader("RESET SESSION pg_staleness_query_enabled")


def check_empty_postgres_transactions(reader, services):
    dsn = literal(services.dsn)
    reader(f"ATTACH {dsn} AS try_slot (TYPE postgres, SECRET_STORAGE_TABLE '')")
    reader(
        "FROM postgres_configure_pool(catalog_name='try_slot', acquire_mode='try', max_connections=1)"
    )
    reader("HOLDER BEGIN")
    reader("HOLDER SELECT * FROM postgres_query('try_slot','SELECT 1')")
    try:
        reader("SET SESSION immediate_transaction_mode=true")
        for finish in ("ROLLBACK", "COMMIT"):
            reader("BEGIN")
            assert reader("SELECT 1") == "1"
            reader(finish)
    finally:
        reader("HOLDER ROLLBACK")


def check_interrupt_before_metadata_commit(reader, services, data, root):
    directory = root / "commit-boundary-data"
    attach(reader, services.dsn, "commit_boundary", directory, "commit_boundary_meta")
    create_table(reader, "commit_boundary", data, 128)
    original = set(directory.rglob("*.vortex"))
    assert original
    reader("BEGIN")
    reader(
        "INSERT INTO commit_boundary.items "
        "SELECT 9001,embedding,category,payload FROM commit_boundary.items WHERE id=0"
    )
    assert set(directory.rglob("*.vortex")) > original
    error = reader("INTERRUPT POSTGRES COMMIT commit_boundary", "Interrupted")
    assert "outcome is unknown" not in error
    assert set(directory.rglob("*.vortex")) == original
    assert reader("SELECT count(*) FROM commit_boundary.items") == "128"
    reader("DETACH commit_boundary")


def check_postgres_commit_rejection(reader, reader_pid, backend, services, data, root):
    directory = root / "commit-rejection-data"
    with backend.connect() as postgres:
        postgres.execute("CREATE ROLE r6_commit_writer LOGIN")
        postgres.execute(
            "CREATE SCHEMA commit_rejection_meta AUTHORIZATION r6_commit_writer"
        )
        postgres.execute(
            "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_current_xact_id_if_assigned() FROM PUBLIC"
        )
    writer_dsn = services.dsn.replace("user=r6", "user=r6_commit_writer")
    try:
        attach(
            reader, writer_dsn, "commit_rejection", directory, "commit_rejection_meta"
        )
        create_table(reader, "commit_rejection", data, 128)
        assert reader("SELECT count(*) FROM commit_rejection.items") == "128"
    finally:
        with backend.connect() as postgres:
            postgres.execute(
                "GRANT EXECUTE ON FUNCTION pg_catalog.pg_current_xact_id_if_assigned() TO PUBLIC"
            )
    original = set(directory.rglob("*.vortex"))
    assert original
    snapshot_query = (
        "SELECT max(snapshot_id) AS id FROM commit_rejection_meta.ducklake_snapshot"
    )
    with backend.connect() as postgres:
        snapshot = postgres.execute(snapshot_query).fetchone()["id"]
        postgres.execute("CREATE SEQUENCE commit_rejection_meta.retry_attempt")
        postgres.execute(
            "GRANT USAGE ON SEQUENCE commit_rejection_meta.retry_attempt TO r6_commit_writer"
        )
        postgres.execute("CREATE TABLE commit_rejection_meta.commit_gate(id bigint)")
        postgres.execute(
            "GRANT SELECT ON commit_rejection_meta.commit_gate TO r6_commit_writer"
        )
        postgres.execute(
            "CREATE FUNCTION commit_rejection_meta.reject_commit() RETURNS trigger LANGUAGE plpgsql "
            "AS $$ BEGIN RETURN NULL; END; $$"
        )
        postgres.execute(
            "CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON commit_rejection_meta.ducklake_data_file "
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION commit_rejection_meta.reject_commit()"
        )

    insert = (
        "INSERT INTO commit_rejection.items SELECT 9001,embedding,category,payload "
        "FROM commit_rejection.items WHERE id=0"
    )
    for error_code, interrupt, automatic in (
        (" USING ERRCODE='23514'", False, True),
        (" USING ERRCODE='23514'", False, False),
        ("", False, False),
        (" USING ERRCODE='23514'", True, False),
    ):
        with backend.connect() as postgres:
            postgres.execute(
                "ALTER SEQUENCE commit_rejection_meta.retry_attempt RESTART WITH 1"
            )
            postgres.execute(
                "CREATE OR REPLACE FUNCTION commit_rejection_meta.reject_commit() RETURNS trigger LANGUAGE plpgsql "
                "AS $$ BEGIN IF nextval('commit_rejection_meta.retry_attempt')=1 THEN "
                "PERFORM 1 FROM commit_rejection_meta.commit_gate; "
                f"RAISE EXCEPTION 'forced deferred DuckLake write rejection: constraint conflict'{error_code}; "
                "END IF; RETURN NULL; END; $$"
            )
        rejection = "forced deferred DuckLake write rejection"
        if not automatic:
            reader("BEGIN")
            reader(insert)
            assert set(directory.rglob("*.vortex")) > original
        if automatic:
            reader("SET errors_as_json=true")
            error = reader(insert, rejection)
            assert rejection in json.loads(error)["exception_message"]
            reader("RESET errors_as_json")
        elif interrupt:
            with (
                ThreadPoolExecutor(max_workers=1) as pool,
                backend.connect() as locker,
                backend.connect() as observer,
            ):
                with locker.transaction():
                    locker.execute(
                        "LOCK TABLE commit_rejection_meta.commit_gate IN ACCESS EXCLUSIVE MODE"
                    )
                    pending = pool.submit(reader, "COMMIT", rejection)
                    wait_for_postgres(
                        observer, pending, "relation", "COMMIT", "r6_commit_writer"
                    )
                    os.kill(reader_pid, signal.SIGUSR1)
                    try:
                        pending.result(timeout=0.15)
                    except TimeoutError:
                        pass
                    else:
                        raise AssertionError(
                            "A dispatched COMMIT stopped waiting for PostgreSQL"
                        )
                error = pending.result(timeout=5)
        else:
            error = reader("COMMIT", rejection)
        assert "outcome is unknown" not in error, error
        assert set(directory.rglob("*.vortex")) == original
        assert reader("SELECT count(*) FROM commit_rejection.items") == "128"

        with backend.connect() as postgres:
            assert postgres.execute(snapshot_query).fetchone()["id"] == snapshot
            assert (
                postgres.execute(
                    "SELECT last_value FROM commit_rejection_meta.retry_attempt"
                ).fetchone()["last_value"]
                == 1
            )

    with backend.connect() as postgres:
        postgres.execute(
            "ALTER SEQUENCE commit_rejection_meta.retry_attempt RESTART WITH 1"
        )
        postgres.execute(
            "CREATE OR REPLACE FUNCTION commit_rejection_meta.reject_commit() RETURNS trigger LANGUAGE plpgsql "
            "AS $$ BEGIN IF nextval('commit_rejection_meta.retry_attempt')=1 THEN "
            "RAISE EXCEPTION 'forced serialization failure' USING ERRCODE='40001'; END IF; RETURN NULL; END; $$"
        )
    reader("BEGIN")
    reader(
        "CALL ducklake_set_option('commit_rejection','data_inlining_row_limit',16,table_name=>'items')"
    )
    reader(insert)
    assert set(directory.rglob("*.vortex")) == original
    reader(
        "INSERT INTO commit_rejection.items SELECT 9100+i,embedding,category,payload "
        "FROM commit_rejection.items CROSS JOIN range(17) t(i) WHERE id=0"
    )
    assert set(directory.rglob("*.vortex")) > original
    reader("COMMIT", "forced serialization failure")
    assert set(directory.rglob("*.vortex")) == original
    assert reader("SELECT count(*) FROM commit_rejection.items") == "128"
    with backend.connect() as postgres:
        assert postgres.execute(snapshot_query).fetchone()["id"] == snapshot
        assert (
            postgres.execute(
                "SELECT count(*) AS options FROM commit_rejection_meta.ducklake_metadata "
                "WHERE key='data_inlining_row_limit' AND scope='table'"
            ).fetchone()["options"]
            == 0
        )
        postgres.execute(
            "ALTER SEQUENCE commit_rejection_meta.retry_attempt RESTART WITH 1"
        )
        postgres.execute(
            "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_xact_status(xid8) FROM PUBLIC"
        )

    reader("BEGIN")
    reader(insert)
    staged = set(directory.rglob("*.vortex"))
    assert staged > original
    reader("COMMIT")
    assert set(directory.rglob("*.vortex")) == staged
    assert reader("SELECT count(*) FROM commit_rejection.items") == "129"
    with backend.connect() as postgres:
        postgres.execute(
            "GRANT EXECUTE ON FUNCTION pg_catalog.pg_xact_status(xid8) TO PUBLIC"
        )
        assert postgres.execute(snapshot_query).fetchone()["id"] == snapshot + 1
        assert (
            postgres.execute(
                "SELECT last_value FROM commit_rejection_meta.retry_attempt"
            ).fetchone()["last_value"]
            == 2
        )
    reader("DETACH commit_rejection")


def check_postgres_commit_notice(reader, backend, services, data, root):
    directory = root / "commit-notice-data"
    with backend.connect() as postgres:
        postgres.execute("CREATE ROLE r6_commit_notice LOGIN")
        postgres.execute("ALTER ROLE r6_commit_notice SET client_encoding TO 'LATIN1'")
        postgres.execute(
            "CREATE SCHEMA commit_notice_meta AUTHORIZATION r6_commit_notice"
        )
    writer_dsn = services.dsn.replace("user=r6", "user=r6_commit_notice")
    attach(reader, writer_dsn, "commit_notice", directory, "commit_notice_meta")
    create_table(reader, "commit_notice", data, 128)
    original = set(directory.rglob("*.vortex"))
    assert original
    with backend.connect() as postgres:
        postgres.execute(
            "CREATE FUNCTION commit_notice_meta.notify_on_commit() RETURNS trigger LANGUAGE plpgsql "
            "AS $$ BEGIN LISTEN r6_committed; PERFORM pg_notify('r6_committed', chr(128512)); RETURN NULL; END; $$"
        )
        postgres.execute(
            "CREATE CONSTRAINT TRIGGER notify_on_commit AFTER INSERT ON commit_notice_meta.ducklake_data_file "
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION commit_notice_meta.notify_on_commit()"
        )
    reader("BEGIN")
    reader(
        "INSERT INTO commit_notice.items SELECT 9001,embedding,category,payload "
        "FROM commit_notice.items WHERE id=0"
    )
    staged = set(directory.rglob("*.vortex"))
    assert staged > original
    # PostgreSQL 15 emits the COMMIT acknowledgement before reporting the notification encoding error.
    reader("COMMIT")
    assert set(directory.rglob("*.vortex")) == staged
    assert reader("SELECT count(*) FROM commit_notice.items") == "129"

    with backend.connect() as postgres:
        postgres.execute("CREATE TABLE commit_notice_meta.retry_gate(id bigint)")
        postgres.execute("CREATE SEQUENCE commit_notice_meta.retry_attempt")
        postgres.execute(
            "GRANT SELECT ON commit_notice_meta.retry_gate TO r6_commit_notice"
        )
        postgres.execute(
            "GRANT USAGE ON SEQUENCE commit_notice_meta.retry_attempt TO r6_commit_notice"
        )
        postgres.execute(
            "CREATE OR REPLACE FUNCTION commit_notice_meta.notify_on_commit() RETURNS trigger LANGUAGE plpgsql "
            "AS $$ BEGIN IF nextval('commit_notice_meta.retry_attempt')=1 THEN "
            "PERFORM 1 FROM commit_notice_meta.retry_gate; "
            "RAISE EXCEPTION 'retry after concurrent metadata write' USING ERRCODE='40001'; "
            "END IF; RETURN NULL; END; $$"
        )
    reader(
        "FROM postgres_configure_pool(catalog_name='__ducklake_metadata_commit_notice', "
        "acquire_mode='wait', max_connections=1, health_check_query='LISTEN r6_retry; SELECT 1')"
    )
    reader("BEGIN")
    reader(
        "INSERT INTO commit_notice.items SELECT 9002,embedding,category,payload "
        "FROM commit_notice.items WHERE id=0"
    )
    retry_staged = set(directory.rglob("*.vortex"))
    assert retry_staged > staged
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        backend.connect() as locker,
        backend.connect() as observer,
    ):
        with locker.transaction():
            locker.execute(
                "LOCK TABLE commit_notice_meta.retry_gate IN ACCESS EXCLUSIVE MODE"
            )
            pending = pool.submit(reader, "COMMIT")
            wait_for_postgres(
                observer, pending, "relation", "COMMIT", "r6_commit_notice"
            )
            observer.execute("SELECT pg_notify('r6_retry', chr(128512))")
        pending.result(timeout=5)
    assert set(directory.rglob("*.vortex")) == retry_staged
    assert reader("SELECT count(*) FROM commit_notice.items") == "130"
    with backend.connect() as postgres:
        assert (
            postgres.execute(
                "SELECT last_value FROM commit_notice_meta.retry_attempt"
            ).fetchone()["last_value"]
            == 2
        )
    reader("DETACH commit_notice")


def check_postgres_commit_reply(args, services, backend, data, root, fault):
    directory = root / f"{fault}-data"
    schema = f"{fault}_meta"
    flush_inlined = fault == "flush_interrupted"
    metadata_only = fault == "metadata_commit_interrupted"
    mixed_attachments = fault == "partial_commit_interrupted"
    ack_unanswered = fault == "ack_unanswered"
    committed = (
        fault == "ack_paused"
        or ack_unanswered
        or flush_inlined
        or metadata_only
        or mixed_attachments
    )
    data_format = "parquet" if flush_inlined else "vortex"
    proxy_mode = "ack_paused" if committed else fault
    connection = conninfo_to_dict(services.dsn)
    with CommitProxy(connection["host"], int(connection["port"]), proxy_mode) as proxy:
        dsn = make_conninfo(
            services.dsn,
            host="127.0.0.1",
            port=proxy.port,
            sslmode="disable",
            gssencmode="disable",
        )
        reader_pid = []
        with sql_client(
            args.driver,
            root / "unused.sock",
            root / f"{fault}-cache",
            args.postgres_extension,
            interrupt_pid=reader_pid,
        ) as reader:
            reader("LOAD parquet")
            reader("SET threads=2")
            if fault != "status_ack_lost":
                reader("SET errors_as_json=true")
            attach(reader, dsn, fault, directory, schema)
            create_table(reader, fault, data, 128, data_format=data_format)
            if mixed_attachments:
                attach(
                    reader,
                    services.dsn,
                    "other_lake",
                    root / "other-lake-data",
                    "other_lake_meta",
                )
            if flush_inlined:
                reader(
                    f"CALL ducklake_set_option('{fault}','data_inlining_row_limit',16,table_name=>'items')"
                )
                reader(
                    f"INSERT INTO {fault}.items SELECT 9000,embedding,category,payload "
                    f"FROM {fault}.items WHERE id=0"
                )
                reader(f"ALTER TABLE {fault}.items ADD COLUMN extra BIGINT")
                reader(
                    f"INSERT INTO {fault}.items(id,embedding,category,payload) "
                    f"SELECT 9002,embedding,category,payload FROM {fault}.items WHERE id=0"
                )
                registry_query = (
                    f"SELECT table_name FROM {schema}.ducklake_inlined_data_tables UNION ALL "
                    f"SELECT table_name FROM {schema}.ducklake_retired_inlined_data_tables ORDER BY table_name"
                )
                with backend.connect() as postgres:
                    registered = postgres.execute(registry_query).fetchall()
                    assert len(registered) == 2
                reader(
                    f"CALL ducklake_set_option('{fault}','data_inlining_row_limit',0,table_name=>'items')"
                )
            original = set(directory.rglob(f"*.{data_format}"))
            assert original
            if not committed:
                with backend.connect() as postgres:
                    postgres.execute(
                        f"CREATE FUNCTION {schema}.reject_commit() RETURNS trigger LANGUAGE plpgsql "
                        "AS $$ BEGIN RAISE EXCEPTION 'rollback before PostgreSQL status reply'; END; $$"
                    )
                    postgres.execute(
                        f"CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON {schema}.ducklake_data_file "
                        f"DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {schema}.reject_commit()"
                    )
            reader("BEGIN")
            if mixed_attachments:
                reader(
                    "CALL ducklake_set_option('other_lake','data_inlining_row_limit',16)"
                )
            if flush_inlined:
                reader(
                    f"CALL ducklake_flush_inlined_data('{fault}',table_name=>'items')"
                )
            if metadata_only:
                reader(
                    f"CALL ducklake_set_option('{fault}','data_inlining_row_limit',16)"
                )
            else:
                reader(
                    f"INSERT INTO {fault}.items(id,embedding,category,payload) "
                    "SELECT 9001,embedding,category,payload "
                    f"FROM {fault}.items WHERE id=0"
                )
            staged = set(directory.rglob(f"*.{data_format}"))
            assert staged == original if metadata_only else staged > original
            proxy.armed.set()
            if fault == "status_ack_lost":
                error = reader("COMMIT", "rollback before PostgreSQL status reply")
                assert proxy.dropped.wait(2), proxy.observation
                assert proxy.observation["transaction_status"] == "aborted"
                assert "outcome is unknown" not in error, error
                assert set(directory.rglob(f"*.{data_format}")) == original
            else:
                if mixed_attachments:
                    message = "metadata already committed for"
                elif committed and not ack_unanswered:
                    message = "metadata commit succeeded before interruption"
                else:
                    message = "outcome is unknown"
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pending = pool.submit(
                        reader,
                        "WORKER COMMIT",
                        message,
                        allow_success=fault == "ack_paused",
                    )
                    try:
                        assert proxy.ack_paused.wait(5), proxy.observation
                        signal_key = (
                            "server_committed"
                            if committed
                            else "commit_error_forwarded"
                        )
                        assert proxy.observation[signal_key]
                        os.kill(reader_pid[0], signal.SIGUSR1)
                        if committed:
                            try:
                                pending.result(timeout=0.15)
                            except TimeoutError:
                                pass
                            else:
                                raise AssertionError(
                                    "COMMIT returned before its acknowledgement"
                                )
                            if not ack_unanswered:
                                proxy.release_ack.set()
                        result = pending.result(timeout=8)
                        commit_message = (
                            json.loads(result)["exception_message"] if result else ""
                        )
                        if result:
                            assert message in commit_message
                        if mixed_attachments:
                            assert '"partial_commit_interrupted"' in commit_message
                            assert 'Commit for "other_lake" failed' in commit_message
                        if metadata_only:
                            with backend.connect() as postgres:
                                setting = postgres.execute(
                                    f"SELECT value FROM {schema}.ducklake_metadata "
                                    "WHERE key='data_inlining_row_limit' AND scope IS NULL"
                                ).fetchone()
                            assert setting == {"value": "16"}
                        elif committed:
                            assert reader(f"SELECT count(*) FROM {fault}.items") == (
                                "131" if flush_inlined else "129"
                            )
                        if mixed_attachments:
                            with backend.connect() as postgres:
                                assert (
                                    postgres.execute(
                                        "SELECT value FROM other_lake_meta.ducklake_metadata "
                                        "WHERE key='data_inlining_row_limit' AND value='16'"
                                    ).fetchone()
                                    is None
                                )
                        if flush_inlined:
                            with backend.connect() as postgres:
                                assert (
                                    postgres.execute(registry_query).fetchall()
                                    == registered
                                )
                                for relation in registered:
                                    assert postgres.execute(
                                        pg_sql.SQL(
                                            "SELECT COUNT(*) AS rows FROM {}"
                                        ).format(
                                            pg_sql.Identifier(
                                                schema, relation["table_name"]
                                            )
                                        )
                                    ).fetchone() == {"rows": 0}
                    finally:
                        proxy.disconnect()
                assert set(directory.rglob(f"*.{data_format}")) == staged


def check_read_only_commit_interrupt(args, writer, services, data, root):
    directory = root / "read-only-commit-data"
    schema = "read_only_commit_meta"
    attach(writer, services.dsn, "read_source", directory, schema)
    create_table(writer, "read_source", data, 128)
    expected = describe(writer, "read_source")
    connection = conninfo_to_dict(services.dsn)
    with CommitProxy(
        connection["host"], int(connection["port"]), "ack_paused"
    ) as proxy:
        dsn = make_conninfo(
            services.dsn,
            host="127.0.0.1",
            port=proxy.port,
            sslmode="disable",
            gssencmode="disable",
        )
        pid = []
        with sql_client(
            args.driver,
            root / "unused.sock",
            root / "read-only-commit-cache",
            args.postgres_extension,
            interrupt_pid=pid,
        ) as reader:
            attach(reader, dsn, "read_source", directory, schema, read_only=True)
            proxy.armed.set()
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(
                    reader,
                    "SELECT attachment FROM ducklake_vortex_remote_source('read_source','main','items')",
                    "Interrupted",
                )
                try:
                    assert proxy.ack_paused.wait(5), proxy.observation
                    assert proxy.observation["server_committed"], proxy.observation
                    os.kill(pid[0], signal.SIGUSR1)
                    pending.result(timeout=3)
                finally:
                    proxy.release_ack.set()
            assert describe(reader, "read_source") == expected


def check_postgres_catalog_lock_interrupt(args, writer, services, backend, data, root):
    directory = root / "catalog-lock-data"
    schema = "catalog_lock_meta"
    attach(writer, services.dsn, "catalog_lock", directory, schema)
    create_table(writer, "catalog_lock", data, 128)
    role = "r6_catalog_reader"
    dsn = make_conninfo(services.dsn, user=role, application_name="r6_catalog_wait")
    probe = (
        "SELECT 1,'cache_gate',1 FROM catalog_lock_meta.r6_cache_gate "
        "WHERE ${SCHEMA}='catalog_lock_meta'"
    )
    pid = []
    with (
        sql_client(
            args.driver,
            root / "unused.sock",
            root / "catalog-lock-cache",
            args.postgres_extension,
            interrupt_pid=pid,
        ) as reader,
        backend.connect() as locker,
        backend.connect() as observer,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        locker.execute(f"CREATE TABLE {schema}.r6_cache_gate(id bigint)")
        locker.execute(f"CREATE ROLE {role} LOGIN BYPASSRLS")
        locker.execute(f"GRANT USAGE ON SCHEMA {schema} TO {role}")
        locker.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role}")
        attach(reader, dsn, "catalog_lock", directory, schema, read_only=True)
        assert describe(reader, "catalog_lock")["file"]["rows"] == 128
        writer("CREATE TABLE catalog_lock.neighbor(id BIGINT)")
        # A nonempty tag forces the scanner catalog path whose lock is under test.
        writer("COMMENT ON TABLE catalog_lock.neighbor IS 'scanner lock test'")
        reader("HOLDER SET pg_staleness_query_enabled=true")
        reader(f"HOLDER SET pg_staleness_query={literal(probe)}")

        def pause_after_preflight(expected_error):
            reader("CALL pg_clear_cache()")
            locker.execute(f"LOCK TABLE {schema}.r6_cache_gate IN ACCESS EXCLUSIVE MODE")
            reader(
                "START HOLDER SELECT count(*) FROM __ducklake_metadata_catalog_lock."
                f"{schema}.ducklake_table"
            )
            wait_for_postgres(observer, Future(), "relation", "r6_cache_gate", role)
            pending = pool.submit(
                reader,
                "SELECT attachment FROM ducklake_vortex_remote_source('catalog_lock','main','items')",
                expected_error,
            )
            deadline = time.monotonic() + 5
            # On this cold schema miss the auxiliary relation probe is the
            # last query before the scanner waits for the held catalog lock.
            while not observer.execute(
                "SELECT 1 FROM pg_stat_activity WHERE application_name='r6_catalog_wait' "
                "AND state='idle in transaction' AND query LIKE '%pg_catalog.has_table_privilege(%ducklake_tag%'"
            ).fetchone():
                assert time.monotonic() < deadline and not pending.done()
                time.sleep(0.01)
            time.sleep(0.05)
            assert not pending.done()
            return pending

        with locker.transaction():
            pending = pause_after_preflight("Interrupted")
            os.kill(pid[0], signal.SIGUSR1)
            pending.result(timeout=3)
        reader("JOIN HOLDER")
        capture = describe(reader, "catalog_lock")
        assert capture["file"]["rows"] == 128

        # Locks on the inventory cannot prevent role changes during catalog
        # loading. Losing BYPASSRLS must not make a live delete disappear.
        writer("CREATE TABLE catalog_lock.sibling(id BIGINT)")
        locker.execute(f"ALTER TABLE {schema}.ducklake_delete_file ENABLE ROW LEVEL SECURITY")
        locker.execute(
            f"INSERT INTO {schema}.ducklake_delete_file(delete_file_id,table_id,data_file_id,begin_snapshot) "
            "VALUES (101,%s,%s,%s)",
            (capture["table"]["table_id"], capture["file"]["id"], capture["snapshot_id"]),
        )
        with locker.transaction():
            pending = pause_after_preflight("require unfiltered DuckLake metadata")
            observer.execute(f"ALTER ROLE {role} NOBYPASSRLS")
        pending.result(timeout=5)
        reader("JOIN HOLDER")
        locker.execute(f"ALTER TABLE {schema}.ducklake_delete_file DISABLE ROW LEVEL SECURITY")
        reader(
            "SELECT attachment FROM ducklake_vortex_remote_source('catalog_lock','main','items')",
            "external deletion file",
        )


def check_postgres_pool_reset_interrupt(args, services, backend, root):
    schema = "pool_reset_meta"
    with backend.connect() as postgres:
        postgres.execute(f"CREATE SCHEMA {schema}")
        postgres.execute(f"CREATE TABLE {schema}.items(id bigint)")
        postgres.execute(f"INSERT INTO {schema}.items VALUES (1)")
    connection = conninfo_to_dict(services.dsn)
    with CommitProxy(
        connection["host"],
        int(connection["port"]),
        "ack_paused",
        command="DISCARD ALL",
        after_sql="r6_reset_probe",
    ) as proxy:
        dsn = make_conninfo(
            services.dsn,
            host="127.0.0.1",
            port=proxy.port,
            sslmode="disable",
            gssencmode="disable",
        )
        pid = []
        with sql_client(
            args.driver,
            root / "unused.sock",
            root / "pool-reset-cache",
            args.postgres_extension,
            interrupt_pid=pid,
        ) as reader:
            reader(f"ATTACH {literal(dsn)} AS reset_scan (TYPE postgres, READ_ONLY)")
            reader("SET pg_staleness_query_enabled=true")
            probe = f"SELECT 1,'r6_reset_probe',1 WHERE ${{SCHEMA}}='{schema}'"
            reader(f"SET pg_staleness_query={literal(probe)}")
            statement = f"SELECT count(*) FROM reset_scan.{schema}.items"
            assert reader(statement) == "1"
            proxy.armed.set()
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(
                    reader, statement, "Interrupted", allow_success=True
                )
                try:
                    assert proxy.ack_paused.wait(5), proxy.observation
                    assert proxy.observation["command_complete"] == "DISCARD ALL"
                    os.kill(pid[0], signal.SIGUSR1)
                    pending.result(timeout=3)
                finally:
                    proxy.release_ack.set()
            assert reader(statement) == "1"


def check_later_read_commit_error(args, services, backend, data, root):
    directory = root / "partial-read-data"
    schema = "partial_read_meta"

    def end_read_session(postgres):
        ended = postgres.execute(
            "SELECT pg_terminate_backend(pid, 2000) AS terminated FROM pg_stat_activity "
            "WHERE application_name='r6_expired_reader' AND state='idle in transaction'"
        ).fetchall()
        assert ended == [{"terminated": True}]

    with sql_client(
        args.driver,
        root / "unused.sock",
        root / "partial-read-cache",
        args.postgres_extension,
    ) as reader:
        reader("LOAD parquet")
        reader("SET errors_as_json=true")
        attach(reader, services.dsn, "successful_writer", directory, schema)
        create_table(reader, "successful_writer", data, 128)
        read_dsn = make_conninfo(services.dsn, application_name="r6_expired_reader")
        attach(reader, read_dsn, "expired_reader", directory, schema, read_only=True)
        reader("BEGIN")
        assert reader("SELECT count(*) FROM expired_reader.items") == "128"
        reader(
            "INSERT INTO successful_writer.items SELECT 9001,embedding,category,payload "
            "FROM successful_writer.items WHERE id=0"
        )
        with backend.connect() as postgres:
            end_read_session(postgres)
        result = reader("COMMIT", "metadata already committed for")
        message = json.loads(result)["exception_message"]
        assert '"successful_writer"' in message
        assert 'Commit for "expired_reader" failed' in message
        assert reader("SELECT count(*) FROM successful_writer.items") == "129"

        reader("SET errors_as_json=false")
        with backend.connect() as postgres:
            postgres.execute(f"CREATE TABLE {schema}.copy_commit_gate(id bigint)")
            postgres.execute(
                f"CREATE FUNCTION {schema}.hold_copy_commit() RETURNS trigger LANGUAGE plpgsql "
                f"AS $$ BEGIN PERFORM 1 FROM {schema}.copy_commit_gate; RETURN NULL; END; $$"
            )
            postgres.execute(
                f"CREATE CONSTRAINT TRIGGER hold_copy_commit AFTER INSERT ON {schema}.ducklake_data_file "
                f"DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {schema}.hold_copy_commit()"
            )
        with (
            ThreadPoolExecutor(max_workers=1) as pool,
            backend.connect() as locker,
            backend.connect() as observer,
        ):
            with locker.transaction():
                locker.execute(
                    f"LOCK TABLE {schema}.copy_commit_gate IN ACCESS EXCLUSIVE MODE"
                )
                pending = pool.submit(
                    reader,
                    "COPY FROM DATABASE expired_reader TO successful_writer (DATA)",
                    "metadata already committed for",
                )
                wait_for_postgres(observer, pending, "relation", "COMMIT", "r6")
                end_read_session(observer)
            message = pending.result(timeout=8)
        assert '"successful_writer"' in message
        assert 'Commit for "expired_reader" failed' in message
        assert reader("SELECT count(*) FROM successful_writer.items") == "258"


def check_unpublish(reader, writer, server, context):
    attached = server.attached
    backend = attached.backend
    baseline = json.loads(reader(native_search("history")))
    with backend.connect() as c:
        published = c.execute(
            "SELECT r.id,r.source FROM bound_heads h JOIN requests r ON r.id=h.request "
            "WHERE h.table_uuid=%s",
            (context[1],),
        ).fetchone()
    generation = "generation:" + published["id"]
    entered, release = Event(), Event()
    receive = broker.receive

    def delay(peer, *args):
        request = receive(peer, *args)
        if request == {"op": "deliver"}:
            entered.set()
            assert release.wait(10)
        return request

    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        patch.object(broker, "receive", delay),
    ):
        pending = pool.submit(reader, native_search("history"))
        try:
            assert entered.wait(5), (
                "The admitted historical query did not start delivery"
            )
            receipt = attached.unpublish(*context, 1, 1)
            assert receipt == {
                "table_uuid": context[1],
                "revision": 2,
                "unpublished": True,
            }
            assert attached.unpublish(*context, 1, 1) == receipt
            try:
                attached.plan_gc(context[1], generation, 1, Budget())
            except ContractError as error:
                assert str(error) == "REFERENCED"
            else:
                raise AssertionError("Unpublishing released an active reader pin")
        finally:
            release.set()
        assert json.loads(pending.result(timeout=5)) == baseline
    require_no_pins(backend)
    reader(native_search("history"), "EMPTY_INDEX")
    writer("DROP TABLE lake.items")
    try:
        attached.expire_native(context[1], published["source"], 1)
    except ContractError as error:
        assert str(error) == "DUCKLAKE_NATIVE_SOURCE_RETAINED"
    else:
        raise AssertionError("Unpublishing bypassed DuckLake's historical retention")
    budget = Budget()
    attached.plan_gc(context[1], generation, 1, budget)
    assert set(budget.admitted) == {generation}


def check_postgres_write_retry(reader, writer):
    writer("CREATE TABLE lake.retry_destination(id BIGINT)")
    writer(
        "CALL ducklake_set_option('lake','experimental_data_file_format','vortex',table_name=>'retry_destination')"
    )
    writer("CREATE TABLE lake.retry_advance(id BIGINT)")
    reader("BEGIN")
    reader("INSERT INTO lake.retry_destination VALUES (41)")
    writer("INSERT INTO lake.retry_advance VALUES (1)")
    reader("COMMIT")
    assert reader("SELECT id FROM lake.retry_destination") == "41"

    reader("BEGIN")
    reader("INSERT INTO lake.retry_destination VALUES (42)")
    writer("BEGIN")
    writer("CALL ducklake_set_option('lake','require_commit_message',true)")
    writer(
        "CALL ducklake_set_commit_message('lake','writer','Enable snapshot messages')"
    )
    writer("INSERT INTO lake.retry_advance VALUES (2)")
    writer("COMMIT")
    reader("COMMIT", "Commit Information for the snapshot is required")
    assert reader("SELECT id FROM lake.retry_destination") == "41"
    writer("CALL ducklake_set_option('lake','require_commit_message',false)")


def check_retained_inline_rewrite(writer, services, backend, root):
    directory = root / "rewrite-layout-data"
    schema = "rewrite_layout_meta"
    attach(writer, services.dsn, "rewrite_layout", directory, schema)
    writer("CREATE TABLE rewrite_layout.items(id BIGINT)")
    writer(
        "CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'items')"
    )
    writer("INSERT INTO rewrite_layout.items VALUES (10000)")
    writer("INSERT INTO rewrite_layout.items SELECT range FROM range(20)")
    writer("ALTER TABLE rewrite_layout.items ADD COLUMN cost BIGINT DEFAULT 7")
    # An existing PostgreSQL MVCC snapshot must keep resolving the old physical
    # relation even after current readers retire its now-empty registration.
    with backend.connect() as old_reader:
        old_reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        previous = old_reader.execute(
            f"SELECT table_name,schema_version FROM {schema}.ducklake_inlined_data_tables ORDER BY schema_version"
        ).fetchall()
        assert len(previous) == 2, previous
        writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'items')")
        assert old_reader.execute(
            f"SELECT table_name,schema_version FROM {schema}.ducklake_inlined_data_tables ORDER BY schema_version"
        ).fetchall() == previous
        assert old_reader.execute(pg_sql.SQL("SELECT count(*) AS n FROM {}").format(
            pg_sql.Identifier(schema, previous[0]["table_name"])
        )).fetchone()["n"] == 1
        old_reader.execute("ROLLBACK")
    writer("INSERT INTO rewrite_layout.items VALUES (20000,9)")
    with backend.connect() as postgres:
        tables = postgres.execute(
            f"SELECT table_name,schema_version,true AS retired FROM {schema}.ducklake_retired_inlined_data_tables "
            f"UNION ALL SELECT table_name,schema_version,false FROM {schema}.ducklake_inlined_data_tables "
            "ORDER BY retired DESC,schema_version"
        ).fetchall()
        assert len(tables) == 2, tables
        assert tables[0]["retired"] and not tables[1]["retired"], tables
        counts = [
            postgres.execute(
                pg_sql.SQL("SELECT count(*) AS n FROM {}").format(
                    pg_sql.Identifier(schema, entry["table_name"])
                )
            ).fetchone()["n"]
            for entry in tables
        ]
        assert counts == [0, 1], counts
    writer("DELETE FROM rewrite_layout.items WHERE id < 19")
    writer(
        "CALL ducklake_rewrite_data_files('rewrite_layout','items',delete_threshold=>0.5)"
    )
    assert writer("SELECT count(*) FROM rewrite_layout.items") == "3"
    assert writer("SELECT max(cost) FROM rewrite_layout.items") == "9"
    assert writer("SELECT sum(cost) FROM rewrite_layout.items") == "23"

    # Rewriting the remaining live file can tighten logical bounds even
    # while a superseded inline layout still holds an ended historical row.
    # A subsequent physical flush must not widen those exact bounds.
    writer("CREATE TABLE rewrite_layout.flush_live_bounds(v BIGINT)")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',8,table_name=>'flush_live_bounds')")
    writer("INSERT INTO rewrite_layout.flush_live_bounds VALUES (-100)")
    with backend.connect() as postgres:
        old_version = postgres.execute(f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot").fetchone()["n"]
    writer("DELETE FROM rewrite_layout.flush_live_bounds WHERE v=-100")
    writer("ALTER TABLE rewrite_layout.flush_live_bounds ADD COLUMN k BIGINT DEFAULT 0")
    writer("ALTER TABLE rewrite_layout.flush_live_bounds SET SORTED BY (k)")
    writer("INSERT INTO rewrite_layout.flush_live_bounds VALUES (20,5)")
    writer("INSERT INTO rewrite_layout.flush_live_bounds SELECT 100+range,range FROM range(20)")
    writer("DELETE FROM rewrite_layout.flush_live_bounds WHERE v>=100 AND v<119")
    writer("CALL ducklake_rewrite_data_files('rewrite_layout','flush_live_bounds',delete_threshold=>0.5)")
    assert writer("SELECT min(v) FROM rewrite_layout.flush_live_bounds") == "20"
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'flush_live_bounds')")
    assert writer("SELECT count(*) FROM rewrite_layout.flush_live_bounds") == "2"
    assert writer("SELECT min(v) FROM rewrite_layout.flush_live_bounds") == "20"
    assert writer("SELECT max(v) FROM rewrite_layout.flush_live_bounds") == "119"
    assert writer(f"SELECT min(v) FROM rewrite_layout.flush_live_bounds AT (VERSION=>{old_version})") == "-100"

    # PostgreSQL stores UBIGINT in text columns, whose physical order is not numeric order.
    writer("CREATE TABLE rewrite_layout.amounts(id BIGINT, amount UBIGINT)")
    writer(
        "CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'amounts')"
    )
    writer("INSERT INTO rewrite_layout.amounts VALUES (10000,5)")
    writer("INSERT INTO rewrite_layout.amounts SELECT range,5 FROM range(20)")
    writer("ALTER TABLE rewrite_layout.amounts ADD COLUMN cost BIGINT DEFAULT 7")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'amounts')")
    writer("INSERT INTO rewrite_layout.amounts VALUES (20000,2,7),(20001,10,7)")
    writer("DELETE FROM rewrite_layout.amounts WHERE id < 19")
    writer("CALL ducklake_rewrite_data_files('rewrite_layout','amounts',delete_threshold=>0.5)")
    assert writer("SELECT min(amount) FROM rewrite_layout.amounts") == "2"
    assert writer("SELECT max(amount) FROM rewrite_layout.amounts") == "10"
    assert writer("SELECT sum(amount) FROM rewrite_layout.amounts") == "22"

    # A retained, empty physical layout predates the current sort key. It must not
    # participate in the flush plan for the current nonempty layout.
    writer("CREATE TABLE rewrite_layout.sorted_layout(i BIGINT)")
    writer(
        "CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_layout')"
    )
    writer("INSERT INTO rewrite_layout.sorted_layout VALUES (1)")
    for column in ("c1", "c2", "c3"):
        writer(f"ALTER TABLE rewrite_layout.sorted_layout ADD COLUMN {column} BIGINT DEFAULT 0")
    writer("INSERT INTO rewrite_layout.sorted_layout VALUES (2,3,4,5)")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_layout')")
    writer("ALTER TABLE rewrite_layout.sorted_layout SET SORTED BY (c3)")
    writer("INSERT INTO rewrite_layout.sorted_layout VALUES (3,4,5,6)")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_layout')")
    assert writer("SELECT count(*) FROM rewrite_layout.sorted_layout") == "3"
    assert writer("SELECT sum(c3) FROM rewrite_layout.sorted_layout") == "11"
    with backend.connect() as postgres:
        active = postgres.execute(
            f"SELECT count(*) AS n FROM {schema}.ducklake_inlined_data_tables d "
            f"JOIN {schema}.ducklake_table t USING(table_id) WHERE t.table_name='sorted_layout' "
            "AND t.end_snapshot IS NULL"
        ).fetchone()["n"]
        assert active == 1, active

    # Preserve a nonempty older layout when a sorting expression references a
    # field added later. The physical rewrite uses the initial default.
    writer("CREATE TABLE rewrite_layout.sorted_evolved(id BIGINT)")
    writer(
        "CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_evolved')"
    )
    writer("INSERT INTO rewrite_layout.sorted_evolved VALUES (1),(2)")
    writer(
        "ALTER TABLE rewrite_layout.sorted_evolved ADD COLUMN score BIGINT DEFAULT 7"
    )
    writer("ALTER TABLE rewrite_layout.sorted_evolved SET SORTED BY (score + id)")
    writer("INSERT INTO rewrite_layout.sorted_evolved VALUES (3,1)")
    writer("DELETE FROM rewrite_layout.sorted_evolved WHERE id=1")
    writer(
        "CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_evolved')"
    )
    assert writer("SELECT sum(id) FROM rewrite_layout.sorted_evolved") == "5"
    assert writer("SELECT sum(score) FROM rewrite_layout.sorted_evolved") == "8"

    # Sorting adjacent historical files must preserve each row's stable identity,
    # even when a newly added default changes the output order.
    writer("CREATE TABLE rewrite_layout.sorted_compact(id BIGINT, value BIGINT)")
    writer("INSERT INTO rewrite_layout.sorted_compact VALUES (1,1)")
    writer("INSERT INTO rewrite_layout.sorted_compact VALUES (2,2)")
    old_first = writer("SELECT rowid FROM rewrite_layout.sorted_compact WHERE id=1")
    old_second = writer("SELECT rowid FROM rewrite_layout.sorted_compact WHERE id=2")
    assert old_first != old_second
    writer("ALTER TABLE rewrite_layout.sorted_compact ADD COLUMN extra BIGINT DEFAULT 0")
    writer("ALTER TABLE rewrite_layout.sorted_compact ADD COLUMN factor BIGINT DEFAULT -1")
    writer("ALTER TABLE rewrite_layout.sorted_compact SET SORTED BY (value * factor, id)")
    writer("CALL ducklake_merge_adjacent_files('rewrite_layout','sorted_compact')")
    assert writer("SELECT count(DISTINCT filename) FROM rewrite_layout.sorted_compact") == "1"
    assert writer("SELECT id FROM rewrite_layout.sorted_compact ORDER BY file_row_number LIMIT 1") == "2"
    assert writer("SELECT rowid FROM rewrite_layout.sorted_compact WHERE id=1") == old_first
    assert writer("SELECT rowid FROM rewrite_layout.sorted_compact WHERE id=2") == old_second

    # File-level system IDs must not collide with an ordinary user column on
    # a non-inlined table, including names that collide with a generated suffix.
    for format in ("parquet", "vortex"):
        table = f"reserved_columns_{format}"
        writer(f"CREATE TABLE rewrite_layout.{table}(id BIGINT,_ducklake_internal_row_id BIGINT,"
               "_ducklake_internal_row_id_ BIGINT,_ducklake_internal_snapshot_id BIGINT)")
        if format == "vortex":
            writer(f"CALL ducklake_set_option('rewrite_layout','experimental_data_file_format','vortex',table_name=>'{table}')")
        writer(f"INSERT INTO rewrite_layout.{table} VALUES (1,101,1001,201)")
        writer(f"INSERT INTO rewrite_layout.{table} VALUES (2,102,1002,202)")
        before = [writer(f"SELECT rowid FROM rewrite_layout.{table} WHERE id={value}") for value in (1, 2)]
        writer(f"CALL ducklake_merge_adjacent_files('rewrite_layout','{table}')")
        assert writer(f"SELECT count(DISTINCT filename) FROM rewrite_layout.{table}") == "1"
        assert writer(f"SELECT sum(_ducklake_internal_row_id) FROM rewrite_layout.{table}") == "203"
        assert writer(f"SELECT sum(_ducklake_internal_row_id_) FROM rewrite_layout.{table}") == "2003"
        assert writer(f"SELECT sum(_ducklake_internal_snapshot_id) FROM rewrite_layout.{table}") == "403"
        assert [writer(f"SELECT rowid FROM rewrite_layout.{table} WHERE id={value}") for value in (1, 2)] == before

    # When the current sort is reset, earlier sorted files still carry
    # physical row IDs that need not be contiguous in scan order.
    writer("CREATE TABLE rewrite_layout.sorted_reset(id BIGINT)")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_reset')")
    writer("INSERT INTO rewrite_layout.sorted_reset VALUES (1),(2)")
    writer("ALTER TABLE rewrite_layout.sorted_reset SET SORTED BY (id DESC)")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_reset')")
    assert writer("SELECT id FROM rewrite_layout.sorted_reset ORDER BY file_row_number LIMIT 1") == "2"
    first_id = writer("SELECT rowid FROM rewrite_layout.sorted_reset WHERE id=1")
    second_id = writer("SELECT rowid FROM rewrite_layout.sorted_reset WHERE id=2")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',0,table_name=>'sorted_reset')")
    writer("INSERT INTO rewrite_layout.sorted_reset VALUES (3)")
    writer("ALTER TABLE rewrite_layout.sorted_reset RESET SORTED BY")
    writer("CALL ducklake_merge_adjacent_files('rewrite_layout','sorted_reset')")
    assert writer("SELECT count(DISTINCT filename) FROM rewrite_layout.sorted_reset") == "1"
    assert writer("SELECT rowid FROM rewrite_layout.sorted_reset WHERE id=1") == first_id
    assert writer("SELECT rowid FROM rewrite_layout.sorted_reset WHERE id=2") == second_id

    # Collection elements evolve by field ID, just like top-level structs.
    writer("CREATE TABLE rewrite_layout.sorted_list(id BIGINT, v STRUCT(a INTEGER)[])")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_list')")
    writer("INSERT INTO rewrite_layout.sorted_list VALUES (1,[{'a':5},{'a':6}]),(2,[{'a':2}])")
    writer("ALTER TABLE rewrite_layout.sorted_list ALTER COLUMN v SET DATA TYPE STRUCT(a INTEGER,b INTEGER)[]")
    writer("ALTER TABLE rewrite_layout.sorted_list SET SORTED BY (len(v), coalesce(v[1].b,0))")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_list')")
    assert writer("SELECT id FROM rewrite_layout.sorted_list ORDER BY file_row_number LIMIT 1") == "2"
    assert writer("SELECT sum(len(v)) FROM rewrite_layout.sorted_list") == "3"

    writer("CREATE TABLE rewrite_layout.sorted_map(id BIGINT, v MAP(VARCHAR,STRUCT(a INTEGER)))")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_map')")
    writer("INSERT INTO rewrite_layout.sorted_map VALUES (1,map(['key'],[{'a':5}])),(2,map(['key'],[{'a':2}]))")
    writer("ALTER TABLE rewrite_layout.sorted_map ALTER COLUMN v SET DATA TYPE MAP(VARCHAR,STRUCT(a INTEGER,b INTEGER))")
    writer("ALTER TABLE rewrite_layout.sorted_map SET SORTED BY (v['key'].a)")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_map')")
    assert writer("SELECT id FROM rewrite_layout.sorted_map ORDER BY file_row_number LIMIT 1") == "2"

    # Internal maintenance scans authorize the logical table ID even if the
    # historical physical entry still has the name that was just replaced.
    writer("CREATE TABLE rewrite_layout.rename_merge(id BIGINT)")
    writer("INSERT INTO rewrite_layout.rename_merge VALUES (1)")
    writer("INSERT INTO rewrite_layout.rename_merge VALUES (2)")
    writer("BEGIN")
    writer("ALTER TABLE rewrite_layout.rename_merge RENAME TO rename_merge_new")
    assert writer("SELECT table_name FROM ducklake_merge_adjacent_files('rewrite_layout','rename_merge_new')") == "rename_merge_new"
    # The existing commit rule prohibits combining compaction and logical
    # catalog writes, even though the internal scan can bind the renamed table.
    writer("COMMIT", "Transactions can either make changes OR perform compaction")
    assert writer("SELECT count(DISTINCT filename) FROM rewrite_layout.rename_merge") == "2"
    writer("ALTER TABLE rewrite_layout.rename_merge RENAME TO rename_merge_new")
    assert writer("SELECT table_name FROM ducklake_merge_adjacent_files('rewrite_layout','rename_merge_new')") == "rename_merge_new"
    assert writer("SELECT count(DISTINCT filename) FROM rewrite_layout.rename_merge_new") == "1"
    assert writer("SELECT sum(id) FROM rewrite_layout.rename_merge_new") == "3"

    writer("CREATE TABLE rewrite_layout.rename_flush(id BIGINT)")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'rename_flush')")
    writer("INSERT INTO rewrite_layout.rename_flush VALUES (1),(2)")
    writer("BEGIN")
    writer("ALTER TABLE rewrite_layout.rename_flush RENAME TO rename_flush_new")
    assert writer("SELECT table_name FROM ducklake_flush_inlined_data('rewrite_layout',table_name=>'rename_flush_new')") == "rename_flush_new"
    writer("COMMIT")
    assert writer("SELECT sum(id) FROM rewrite_layout.rename_flush_new") == "3"

    # A flush moves committed rows inside the writer transaction. Historical
    # scans there still have to use each row's original insertion/deletion.
    for format in ("parquet", "vortex"):
        table = f"staged_history_{format}"
        writer(f"CREATE TABLE rewrite_layout.{table}(id BIGINT)")
        if format == "vortex":
            writer(f"CALL ducklake_set_option('rewrite_layout','experimental_data_file_format','vortex',table_name=>'{table}')")
        writer(f"CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'{table}')")
        writer(f"INSERT INTO rewrite_layout.{table} VALUES (1)")
        with backend.connect() as postgres:
            first = postgres.execute(f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot").fetchone()["n"]
        writer(f"INSERT INTO rewrite_layout.{table} VALUES (2)")
        with backend.connect() as postgres:
            both = postgres.execute(f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot").fetchone()["n"]
        writer(f"DELETE FROM rewrite_layout.{table} WHERE id=1")
        with backend.connect() as postgres:
            deleted = postgres.execute(f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot").fetchone()["n"]
        writer("BEGIN")
        writer(f"CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'{table}')")
        assert writer(f"SELECT sum(id) FROM rewrite_layout.{table} AT (VERSION => {first})") == "1"
        assert writer(f"SELECT sum(id) FROM rewrite_layout.{table} AT (VERSION => {both})") == "3"
        assert writer(f"SELECT sum(id) FROM rewrite_layout.{table}") == "2"
        assert writer(
            "SELECT sum(id) FROM ducklake_table_insertions("
            f"'rewrite_layout','main','{table}',{first},{first})"
        ) == "1"
        assert writer(
            "SELECT sum(id) FROM ducklake_table_deletions("
            f"'rewrite_layout','main','{table}',{deleted},{deleted})"
        ) == "1"
        assert writer(f"SELECT count(*) FROM ducklake_flush_inlined_data('rewrite_layout',table_name=>'{table}')") == "0"
        writer("COMMIT")
        assert writer(f"SELECT sum(id) FROM rewrite_layout.{table} AT (VERSION => {first})") == "1"

    # A historical STRUCT member rename preserves its field identity. Sorting
    # must not replace a renamed member with NULL via a name-based STRUCT cast.
    writer("CREATE TABLE rewrite_layout.sorted_struct(id BIGINT, s STRUCT(a INTEGER, keep INTEGER))")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_struct')")
    writer("INSERT INTO rewrite_layout.sorted_struct VALUES (1,{'a':10,'keep':1}),(2,{'a':2,'keep':1}),(3,{'a':5,'keep':1})")
    writer("ALTER TABLE rewrite_layout.sorted_struct RENAME COLUMN s.a TO z")
    writer("ALTER TABLE rewrite_layout.sorted_struct SET SORTED BY (struct_extract(s,'z'))")
    writer("DELETE FROM rewrite_layout.sorted_struct WHERE id=1")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_struct')")
    assert writer("SELECT sum(id) FROM rewrite_layout.sorted_struct") == "5"
    assert writer("SELECT sum(struct_extract(s,'z')) FROM rewrite_layout.sorted_struct") == "7"
    assert writer("SELECT id FROM rewrite_layout.sorted_struct ORDER BY file_row_number LIMIT 1") == "2"

    # Lambda parameters are lexical names, not table fields of the same name.
    writer("CREATE TABLE rewrite_layout.sorted_lambda(id BIGINT, vals INTEGER[], x INTEGER)")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_lambda')")
    writer("INSERT INTO rewrite_layout.sorted_lambda VALUES (1,[10],7),(2,[2],8)")
    writer("ALTER TABLE rewrite_layout.sorted_lambda ALTER COLUMN x TYPE BIGINT")
    writer("ALTER TABLE rewrite_layout.sorted_lambda SET SORTED BY (list_transform(vals, lambda x: x + 1))")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_lambda')")
    assert writer("SELECT sum(id) FROM rewrite_layout.sorted_lambda") == "3"
    assert writer("SELECT id FROM rewrite_layout.sorted_lambda ORDER BY file_row_number LIMIT 1") == "2"

    # A free current column can map to the old name of a lambda parameter.
    # The lambda parameter is alpha-renamed before the historical substitution.
    writer("CREATE TABLE rewrite_layout.sorted_capture(id BIGINT, vals INTEGER[], x BIGINT)")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_capture')")
    writer("INSERT INTO rewrite_layout.sorted_capture VALUES (1,[1],100),(2,[2],0)")
    writer("ALTER TABLE rewrite_layout.sorted_capture RENAME COLUMN x TO weight")
    writer("ALTER TABLE rewrite_layout.sorted_capture SET SORTED BY (list_sum(list_transform(vals, lambda x: x + weight)))")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_capture')")
    assert writer("SELECT id FROM rewrite_layout.sorted_capture ORDER BY file_row_number LIMIT 1") == "2"

    # Coalescing a later alteration of a renamed field must still publish
    # the rewritten sort expression and its field-layout change.
    writer("CREATE TABLE rewrite_layout.sorted_chain(id BIGINT, vals INTEGER[], a BIGINT)")
    writer("ALTER TABLE rewrite_layout.sorted_chain SET SORTED BY (list_sum(list_transform(vals, lambda x: x+a)))")
    writer("BEGIN")
    writer("ALTER TABLE rewrite_layout.sorted_chain RENAME COLUMN a TO weight")
    writer("ALTER TABLE rewrite_layout.sorted_chain ALTER COLUMN weight SET DEFAULT 0")
    writer("COMMIT")
    writer("INSERT INTO rewrite_layout.sorted_chain VALUES (1,[1],100),(2,[2],0)")
    assert writer("SELECT id FROM rewrite_layout.sorted_chain ORDER BY file_row_number LIMIT 1") == "2"

    # A transient reset is not the final partition state of the DDL chain.
    writer("CREATE TABLE rewrite_layout.partition_chain(a BIGINT,b BIGINT)")
    writer("BEGIN")
    writer("ALTER TABLE rewrite_layout.partition_chain SET PARTITIONED BY (a)")
    writer("ALTER TABLE rewrite_layout.partition_chain RESET PARTITIONED BY")
    writer("ALTER TABLE rewrite_layout.partition_chain RENAME TO partition_chain_final")
    writer("ALTER TABLE rewrite_layout.partition_chain_final SET PARTITIONED BY (b)")
    writer("COMMIT")
    writer("INSERT INTO rewrite_layout.partition_chain_final VALUES (1,10),(1,20)")
    assert writer("SELECT count(DISTINCT filename) FROM rewrite_layout.partition_chain_final") == "2"

    # Intermediate definitions that wrote real files remain addressable by
    # those file descriptors, but only the final spec is an active schema.
    writer("CREATE TABLE rewrite_layout.partition_history(a BIGINT,b BIGINT)")
    writer("BEGIN")
    writer("ALTER TABLE rewrite_layout.partition_history SET PARTITIONED BY (a)")
    writer("INSERT INTO rewrite_layout.partition_history VALUES (1,10),(2,10)")
    writer("ALTER TABLE rewrite_layout.partition_history RESET PARTITIONED BY")
    writer("ALTER TABLE rewrite_layout.partition_history SET PARTITIONED BY (b)")
    writer("INSERT INTO rewrite_layout.partition_history VALUES (3,20),(4,30)")
    writer("COMMIT")
    assert writer("SELECT sum(a) FROM rewrite_layout.partition_history") == "10"
    with backend.connect() as postgres:
        table_id = postgres.execute(
            f"SELECT table_id FROM {schema}.ducklake_table WHERE table_name='partition_history' AND end_snapshot IS NULL"
        ).fetchone()["table_id"]
        assert postgres.execute(
            f"SELECT count(DISTINCT partition_id) AS n FROM {schema}.ducklake_data_file WHERE table_id=%s",
            (table_id,),
        ).fetchone()["n"] == 2
        assert postgres.execute(
            f"SELECT count(*) AS n FROM {schema}.ducklake_data_file d "
            f"LEFT JOIN {schema}.ducklake_partition_info p USING(partition_id) "
            "WHERE d.table_id=%s AND p.partition_id IS NULL", (table_id,),
        ).fetchone()["n"] == 0
        assert postgres.execute(
            f"SELECT count(*) AS n FROM {schema}.ducklake_partition_info "
            "WHERE table_id=%s AND begin_snapshot=end_snapshot", (table_id,),
        ).fetchone()["n"] == 1
        assert postgres.execute(
            f"SELECT count(*) AS n FROM {schema}.ducklake_partition_info "
            "WHERE table_id=%s AND end_snapshot IS NULL", (table_id,),
        ).fetchone()["n"] == 1

    # Bucket pruning cannot interpret an older layout by the current spec.
    writer("CREATE TABLE rewrite_layout.bucket_history(k INTEGER)")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'bucket_history')")
    writer("INSERT INTO rewrite_layout.bucket_history VALUES (1),(2),(3)")
    writer("BEGIN")
    writer("ALTER TABLE rewrite_layout.bucket_history SET PARTITIONED BY (bucket(4,k))")
    writer("ALTER TABLE rewrite_layout.bucket_history RENAME TO bucket_history_final")
    writer("COMMIT")
    assert writer("SELECT k FROM rewrite_layout.bucket_history_final WHERE k=2") == "2"
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'bucket_history_final')")
    assert writer("SELECT count(*) FROM rewrite_layout.bucket_history_final") == "3"
    assert writer("SELECT k FROM rewrite_layout.bucket_history_final WHERE k=2") == "2"
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',0,table_name=>'bucket_history_final')")
    writer("INSERT INTO rewrite_layout.bucket_history_final VALUES (4),(5),(6)")
    assert writer("SELECT count(*) FROM rewrite_layout.bucket_history_final") == "6"
    assert writer("SELECT k FROM rewrite_layout.bucket_history_final WHERE k=2") == "2"
    assert writer("SELECT k FROM rewrite_layout.bucket_history_final WHERE k=5") == "5"

    writer("CREATE TABLE rewrite_layout.sorted_json(id BIGINT, doc JSON)")
    writer("ALTER TABLE rewrite_layout.sorted_json SET SORTED BY (json_type(doc -> 'k'))")
    writer("ALTER TABLE rewrite_layout.sorted_json RENAME COLUMN doc TO payload")
    writer("INSERT INTO rewrite_layout.sorted_json VALUES (1,'{\"k\":1}'),(2,'{\"k\":\"x\"}')")
    assert writer("SELECT count(*) FROM rewrite_layout.sorted_json") == "2"
    writer("CREATE SCHEMA sort_util")
    writer("CREATE MACRO sort_util.list_filter(ignored_arg, value_arg) AS value_arg")
    writer("CREATE TABLE rewrite_layout.sorted_macro(id BIGINT, doc JSON)")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_macro')")
    writer("ALTER TABLE rewrite_layout.sorted_macro SET SORTED BY (sort_util.list_filter(1, doc -> 'k'))")
    writer("INSERT INTO rewrite_layout.sorted_macro VALUES (1,'{\"k\":\"z\"}'),(2,'{\"k\":\"a\"}')")
    writer("ALTER TABLE rewrite_layout.sorted_macro RENAME COLUMN doc TO payload")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_macro')")
    assert writer("SELECT id FROM rewrite_layout.sorted_macro ORDER BY file_row_number LIMIT 1") == "2"
    # DuckDB stores a method receiver in the function qualifier until binding.
    writer("CREATE TABLE rewrite_layout.sorted_dot(id BIGINT, old_name VARCHAR)")
    writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_dot')")
    writer("INSERT INTO rewrite_layout.sorted_dot VALUES (1,'z'),(2,'A')")
    writer("ALTER TABLE rewrite_layout.sorted_dot RENAME COLUMN old_name TO fresh")
    writer("ALTER TABLE rewrite_layout.sorted_dot SET SORTED BY (fresh.lower())")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_dot')")
    assert writer("SELECT id FROM rewrite_layout.sorted_dot ORDER BY file_row_number LIMIT 1") == "2"
    writer("ALTER TABLE rewrite_layout.sorted_dot RENAME COLUMN fresh TO payload")
    writer("INSERT INTO rewrite_layout.sorted_dot VALUES (3,'b')")
    writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_dot')")
    assert writer("SELECT count(*) FROM rewrite_layout.sorted_dot") == "3"
    # A table-qualified receiver takes precedence over an identically named
    # STRUCT root. Sort keys reject that qualification rather than change it.
    writer("CREATE TABLE rewrite_layout.sort_ambiguous(label VARCHAR, sort_ambiguous STRUCT(label VARCHAR))")
    writer(
        "ALTER TABLE rewrite_layout.sort_ambiguous SET SORTED BY (sort_ambiguous.label.lower())",
        "Unexpected qualified column reference",
    )
    writer("CREATE TABLE rewrite_layout.sorted_drop(vals INTEGER[])")
    writer("ALTER TABLE rewrite_layout.sorted_drop SET SORTED BY (list_sum(list_transform(vals, lambda x: x+1)))")
    writer("ALTER TABLE rewrite_layout.sorted_drop ADD COLUMN x BIGINT")
    writer("ALTER TABLE rewrite_layout.sorted_drop DROP COLUMN x")

    # A caller's sorting context may differ from the metadata connection.
    # The delete mask is derived from actually written row identities, not
    # by reevaluating the sort expression using another session's timezone.
    writer("SET TimeZone='America/New_York'")
    try:
        writer("CREATE TABLE rewrite_layout.sorted_timezone(id BIGINT, ts TIMESTAMPTZ)")
        writer("ALTER TABLE rewrite_layout.sorted_timezone SET SORTED BY (hour(ts))")
        writer("CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_timezone')")
        writer("INSERT INTO rewrite_layout.sorted_timezone VALUES (1,TIMESTAMPTZ '2025-01-01 00:30:00+00'),(2,TIMESTAMPTZ '2025-01-01 05:30:00+00')")
        writer("DELETE FROM rewrite_layout.sorted_timezone WHERE id=1")
        writer("CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_timezone')")
        assert writer("SELECT id FROM rewrite_layout.sorted_timezone") == "2"
    finally:
        writer("RESET TimeZone")

    # The typed logical order of FLOAT[] differs from PostgreSQL text storage
    # order. Flush must attach each delete to the correct physical output row.
    writer("CREATE TABLE rewrite_layout.sorted_vectors(id BIGINT, embedding FLOAT[])")
    writer(
        "ALTER TABLE rewrite_layout.sorted_vectors SET SORTED BY (struct_extract(struct_pack(k := embedding),'k'))"
    )
    writer(
        "CALL ducklake_set_option('rewrite_layout','experimental_data_file_format','vortex',table_name=>'sorted_vectors')"
    )
    writer(
        "CALL ducklake_set_option('rewrite_layout','data_inlining_row_limit',16,table_name=>'sorted_vectors')"
    )
    writer("INSERT INTO rewrite_layout.sorted_vectors VALUES (1,[2]),(2,[10]),(3,[3])")
    with backend.connect() as postgres:
        before_delete = postgres.execute(
            f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot"
        ).fetchone()["n"]
    writer("DELETE FROM rewrite_layout.sorted_vectors WHERE id=2")
    assert writer("SELECT sum(id) FROM rewrite_layout.sorted_vectors") == "4"
    writer(
        "CALL ducklake_flush_inlined_data('rewrite_layout',table_name=>'sorted_vectors')"
    )
    assert writer("SELECT sum(id) FROM rewrite_layout.sorted_vectors") == "4"
    assert (
        writer(
            f"SELECT sum(id) FROM rewrite_layout.sorted_vectors AT (VERSION => {before_delete})"
        )
        == "6"
    )
    writer("DETACH rewrite_layout")

    # Raw inline payloads must round-trip regardless of the PG connection's
    # standard_conforming_strings setting.
    dsn = make_conninfo(services.dsn, options="-c standard_conforming_strings=off")
    attach(
        writer, dsn, "escaped_write", root / "escaped-write-data", "escaped_write_meta"
    )
    assert (
        writer(
            "FROM postgres_query('__ducklake_metadata_escaped_write', "
            "'SELECT current_setting(''standard_conforming_strings'')')"
        )
        == "off"
    )
    writer("CREATE TABLE escaped_write.items(id BIGINT, payload VARCHAR)")
    writer(
        "CALL ducklake_set_option('escaped_write','experimental_data_file_format','vortex',table_name=>'items')"
    )
    writer(
        "CALL ducklake_set_option('escaped_write','data_inlining_row_limit',16,table_name=>'items')"
    )
    writer("INSERT INTO escaped_write.items VALUES (1,'az'),(2,'q' || chr(92) || 'z')")
    assert (
        writer("SELECT count(*) FROM escaped_write.items WHERE id=1 AND payload='az'")
        == "1"
    )
    assert (
        writer(
            "SELECT count(*) FROM escaped_write.items WHERE id=2 AND payload='q' || chr(92) || 'z'"
        )
        == "1"
    )
    writer("CALL ducklake_flush_inlined_data('escaped_write',table_name=>'items')")
    assert (
        writer("SELECT count(*) FROM escaped_write.items WHERE id=1 AND payload='az'")
        == "1"
    )
    writer("DETACH escaped_write")


def check_mask_only_flush(reader, writer, services, backend, root):
    directory = root / "mask-only-data"
    schema = "mask_only_meta"
    attach(writer, services.dsn, "mask_only", directory, schema)
    writer("CREATE TABLE mask_only.items(id BIGINT)")
    writer("INSERT INTO mask_only.items SELECT range FROM range(20)")
    writer("INSERT INTO mask_only.items SELECT 100+range FROM range(20)")
    writer("DELETE FROM mask_only.items WHERE id IN (0,100)")
    writer(
        "CALL ducklake_set_option('mask_only','data_inlining_row_limit',16,table_name=>'items')"
    )
    with backend.connect() as postgres:
        before_inline = postgres.execute(f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot").fetchone()["n"]
    writer("DELETE FROM mask_only.items WHERE id IN (1,101)")
    with backend.connect() as postgres:
        assert (
            postgres.execute(
                f"SELECT count(*) AS n FROM {schema}.ducklake_inlined_data_tables"
            ).fetchone()["n"]
            == 0
        )
    initial = set(directory.rglob("*.parquet"))
    masks = sorted(directory.rglob("*-delete.parquet"))
    assert len(masks) == 2, masks

    flush = "CALL ducklake_flush_inlined_data('mask_only',table_name=>'items')"
    # A staged file-mask-only flush is also invisible as a physical change
    # until commit, including to an older snapshot in the writer itself.
    writer("BEGIN")
    writer(flush)
    assert writer(
        f"SELECT count(*) FROM mask_only.items AT (VERSION => {before_inline}) WHERE id IN (1,101)"
    ) == "2"
    assert writer("SELECT count(*) FROM mask_only.items") == "36"
    writer("ROLLBACK")
    assert set(directory.rglob("*.parquet")) == initial
    writer("BEGIN")
    writer("EXPLAIN SELECT * FROM ducklake_flush_inlined_data('mask_only',table_name=>'items')")
    assert set(directory.rglob("*.parquet")) == initial
    writer("COMMIT")
    assert set(directory.rglob("*.parquet")) == initial
    # In each attempt one existing mask is unreadable. Completed outputs from other files must be reclaimed.
    for mask in masks:
        held = mask.with_suffix(".held")
        mask.rename(held)
        try:
            writer(flush, mask.name)
            assert set(directory.rglob("*.parquet")) == initial - {mask}
        finally:
            held.rename(mask)

    attach(reader, services.dsn, "mask_only", directory, schema)
    reader("FAIL FLUSH FINALIZE mask_only")
    reader(flush, "Injected PostgreSQL flush finalization failure")
    assert set(directory.rglob("*.parquet")) == initial
    assert writer("SELECT count(*) FROM mask_only.items") == "36"
    reader("DETACH mask_only")
    writer(flush)
    assert writer("SELECT count(*) FROM mask_only.items") == "36"
    # A concurrent small inline delete can repeat a position already
    # represented by an earlier external deletion. The mask retains the
    # earliest snapshot, but the later inline record must also be consumed.
    writer("CREATE TABLE mask_only.overlap(id BIGINT)")
    writer("INSERT INTO mask_only.overlap SELECT range FROM range(20)")
    writer("CALL ducklake_set_option('mask_only','data_inlining_row_limit',8,table_name=>'overlap')")
    attach(reader, services.dsn, "mask_only", directory, schema)
    reader("BEGIN")
    reader("DELETE FROM mask_only.overlap WHERE id=0")
    writer("DELETE FROM mask_only.overlap WHERE id<10")
    reader("COMMIT")
    with backend.connect() as postgres:
        table_id = postgres.execute(
            f"SELECT table_id FROM {schema}.ducklake_table WHERE table_name='overlap' AND end_snapshot IS NULL"
        ).fetchone()["table_id"]
        mask_table = pg_sql.Identifier(schema, f"ducklake_inlined_delete_{table_id}")
        assert postgres.execute(pg_sql.SQL("SELECT count(*) AS n FROM {}").format(mask_table)).fetchone()["n"] == 1
    writer("CALL ducklake_flush_inlined_data('mask_only',table_name=>'overlap')")
    assert writer("SELECT count(*) FROM mask_only.overlap") == "10"
    with backend.connect() as postgres:
        assert postgres.execute(pg_sql.SQL("SELECT count(*) AS n FROM {}").format(mask_table)).fetchone()["n"] == 0

    # A staged compaction is tied to the source file's admitted masks; a
    # staged inline file delete is tied to that same physical file identity.
    # Verify both commit orders for both physical replacement operations.
    for kind in ("merge", "rewrite"):
        for first in ("delete", "compact"):
            table = f"{kind}_{first}_first"
            writer(f"CREATE TABLE mask_only.{table}(id BIGINT)")
            writer(f"INSERT INTO mask_only.{table} SELECT range FROM range(20)")
            if kind == "merge":
                writer(f"INSERT INTO mask_only.{table} SELECT 20+range FROM range(20)")
                compact = f"ducklake_merge_adjacent_files('mask_only','{table}')"
                visible = 40
            else:
                writer(f"DELETE FROM mask_only.{table} WHERE id<10")
                compact = f"ducklake_rewrite_data_files('mask_only','{table}',delete_threshold=>0.5)"
                visible = 10
            writer(f"CALL ducklake_set_option('mask_only','data_inlining_row_limit',8,table_name=>'{table}')")
            reader("BEGIN")
            assert reader(f"SELECT count(*) FROM {compact}") == "1"
            writer("BEGIN")
            writer(f"DELETE FROM mask_only.{table} WHERE id=15")
            if first == "delete":
                writer("COMMIT")
                reader("COMMIT", "Transaction conflict")
            else:
                reader("COMMIT")
                writer("COMMIT", "Transaction conflict")
                assert writer(f"SELECT count(*) FROM mask_only.{table} WHERE id=15") == "1"
                writer(f"DELETE FROM mask_only.{table} WHERE id=15")
            assert writer(f"SELECT count(*) FROM mask_only.{table} WHERE id=15") == "0"
            assert writer(f"SELECT count(*) FROM mask_only.{table}") == str(visible - 1)

    # A physical rewrite may replay across a logical schema change, but its
    # new exact column statistics must not be associated with a reused name.
    writer("CREATE TABLE mask_only.rewrite_schema_retry(v BIGINT)")
    writer("INSERT INTO mask_only.rewrite_schema_retry SELECT range FROM range(20)")
    writer("DELETE FROM mask_only.rewrite_schema_retry WHERE v<19")
    writer("CALL ducklake_set_option('mask_only','data_inlining_row_limit',8,table_name=>'rewrite_schema_retry')")
    reader("BEGIN")
    assert reader("SELECT count(*) FROM ducklake_rewrite_data_files('mask_only','rewrite_schema_retry',delete_threshold=>0.5)") == "1"
    writer("ALTER TABLE mask_only.rewrite_schema_retry RENAME COLUMN v TO original_v")
    writer("ALTER TABLE mask_only.rewrite_schema_retry ADD COLUMN v BIGINT")
    writer("INSERT INTO mask_only.rewrite_schema_retry VALUES (1000,3)")
    reader("COMMIT")
    assert writer("SELECT max(original_v) FROM mask_only.rewrite_schema_retry") == "1000"
    assert writer("SELECT max(v) FROM mask_only.rewrite_schema_retry") == "3"
    assert writer("SELECT count(*) FROM mask_only.rewrite_schema_retry") == "2"

    # A merged positional mask records the actual publication, even when an
    # unrelated writer advances the snapshot between staging and commit.
    writer("CREATE TABLE mask_only.delete_retry_neighbor(id BIGINT)")
    for format in ("parquet", "vortex"):
        table = f"delete_retry_{format}"
        writer(f"CREATE TABLE mask_only.{table}(id BIGINT)")
        if format == "vortex":
            writer(f"CALL ducklake_set_option('mask_only','experimental_data_file_format','vortex',table_name=>'{table}')")
        writer(f"INSERT INTO mask_only.{table} SELECT range FROM range(20)")
        writer(f"DELETE FROM mask_only.{table} WHERE id=0")
        reader("BEGIN")
        reader(f"DELETE FROM mask_only.{table} WHERE id=1")
        reader(f"DELETE FROM mask_only.{table} WHERE id=2")
        assert reader(f"SELECT count(*) FROM mask_only.{table}") == "17"
        writer("INSERT INTO mask_only.delete_retry_neighbor VALUES (1)")
        with backend.connect() as postgres:
            intervening = postgres.execute(f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot").fetchone()["n"]
        reader("COMMIT")
        with backend.connect() as postgres:
            publication = postgres.execute(f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot").fetchone()["n"]
        assert publication > intervening
        assert writer(f"SELECT count(*) FROM mask_only.{table} AT (VERSION => {intervening})") == "19"
        assert writer(f"SELECT sum(id) FROM mask_only.{table} AT (VERSION => {intervening}) WHERE id<3") == "3"
        assert writer(f"SELECT count(*) FROM mask_only.{table}") == "17"
        assert writer(
            "SELECT sum(id) FROM ducklake_table_deletions("
            f"'mask_only','main','{table}',{publication},{publication})"
        ) == "3"
        # Physical flush resolves the publication marker before merging the
        # mask with subsequently committed inline positions.
        writer(f"CALL ducklake_set_option('mask_only','data_inlining_row_limit',8,table_name=>'{table}')")
        writer(f"DELETE FROM mask_only.{table} WHERE id=3")
        writer(f"CALL ducklake_flush_inlined_data('mask_only',table_name=>'{table}')")
        assert writer(f"SELECT count(*) FROM mask_only.{table} AT (VERSION => {intervening})") == "19"
        assert writer(f"SELECT count(*) FROM mask_only.{table}") == "16"

    # Compaction stages each immutable physical source at most once, and
    # delete-rewrite publication is not a logical change at its new snapshot.
    def latest():
        with backend.connect() as postgres:
            return postgres.execute(
                f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot"
            ).fetchone()["n"]

    for format in ("parquet", "vortex"):
        table = f"repeat_compaction_{format}"
        name = f"mask_only.{table}"
        writer(f"CREATE TABLE {name}(id BIGINT)")
        if format == "vortex":
            writer(f"CALL ducklake_set_option('mask_only','experimental_data_file_format','vortex',table_name=>'{table}')")
        writer(f"INSERT INTO {name} VALUES (1),(2)")
        first_inserted = latest()
        writer(f"INSERT INTO {name} VALUES (3),(4)")
        inserted = latest()
        identities = writer(f"SELECT list(rowid ORDER BY id) FROM {name}")
        merge = f"ducklake_merge_adjacent_files('mask_only','{table}')"
        writer("BEGIN")
        assert writer(f"SELECT count(*) FROM {merge}") == "1"
        assert writer(f"SELECT count(*) FROM {merge}") == "0"
        writer("COMMIT")
        assert writer(f"SELECT count(DISTINCT filename) FROM {name}") == "1"
        assert writer(f"SELECT list(rowid ORDER BY id) FROM {name}") == identities
        assert writer(f"SELECT sum(id) FROM {name} AT (VERSION=>{inserted})") == "10"
        writer(f"DELETE FROM {name} WHERE id=1")
        deleted = latest()
        survivors = writer(f"SELECT list(rowid ORDER BY id) FROM {name}")
        rewrite = f"ducklake_rewrite_data_files('mask_only','{table}',delete_threshold=>0.1)"
        writer("BEGIN")
        assert writer(f"SELECT count(*) FROM {rewrite}") == "1"
        assert writer(f"SELECT count(*) FROM {rewrite}") == "0"
        writer("COMMIT")
        rewritten = latest()
        assert writer(f"SELECT sum(id) FROM {name}") == "9"
        assert writer(f"SELECT list(rowid ORDER BY id) FROM {name}") == survivors
        assert writer(f"SELECT sum(id) FROM {name} AT (VERSION=>{deleted})") == "9"
        for kind in ("insertions", "deletions", "changes"):
            assert writer(
                f"SELECT count(*) FROM ducklake_table_{kind}('mask_only','main','{table}',{rewritten},{rewritten})"
            ) == "0"
        assert writer(
            f"SELECT sum(id) FROM ducklake_table_deletions('mask_only','main','{table}',{deleted},{rewritten})"
        ) == "1"
        # At the current (rewrite) snapshot, live extrema no longer contain
        # id=1. Neither change feed may use those table statistics to prune it.
        assert writer(
            f"SELECT count(*) FROM ducklake_table_deletions('mask_only','main','{table}',{deleted},{rewritten}) WHERE id=1"
        ) == "1"
        assert writer(
            f"SELECT count(*) FROM ducklake_table_insertions('mask_only','main','{table}',{first_inserted},{rewritten}) WHERE id=1"
        ) == "1"
        # A later adjacent merge must inherit the rewrite's nonlogical snapshot.
        writer(f"INSERT INTO {name} VALUES (5)")
        appended = latest()
        assert writer(f"SELECT count(*) FROM {merge}") == "1"
        assert writer(
            f"SELECT sum(id) FROM ducklake_table_insertions('mask_only','main','{table}',{rewritten},{appended})"
        ) == "5"
        assert writer(f"SELECT list(rowid ORDER BY id) FROM {name} WHERE id<=4") == survivors

    # Every flat Puffin publication has its own visibility interval. Mixing
    # physical inline flushes and flat vectors must retain older inline history.
    for format in ("parquet", "vortex"):
        table = f"puffin_history_{format}"
        name = f"mask_only.{table}"
        writer(f"CREATE TABLE {name}(id BIGINT)")
        if format == "vortex":
            writer(f"CALL ducklake_set_option('mask_only','experimental_data_file_format','vortex',table_name=>'{table}')")
        writer(f"CALL ducklake_set_option('mask_only','write_deletion_vectors',true,table_name=>'{table}')")
        writer(f"INSERT INTO {name} SELECT range FROM range(20)")
        inserted = latest()
        versions = []
        for offset in range(5):
            limit = 8 if offset in (2, 4) else 0
            writer(f"CALL ducklake_set_option('mask_only','data_inlining_row_limit',{limit},table_name=>'{table}')")
            writer(f"DELETE FROM {name} WHERE id={offset}")
            versions.append(latest())
        assert writer(f"SELECT count(*) FROM {name}") == "15"
        writer(f"CALL ducklake_flush_inlined_data('mask_only',table_name=>'{table}')")
        for offset, version in enumerate(versions):
            assert writer(f"SELECT count(*) FROM {name} AT (VERSION=>{version})") == str(19-offset)
            assert writer(
                f"SELECT count(*) FROM {name} AT (VERSION=>{version}) WHERE id<={offset}"
            ) == "0"
            assert writer(
                f"SELECT list(id ORDER BY id) FROM ducklake_table_deletions('mask_only','main','{table}',{version},{version})"
            ) == f"[{offset}]"
        assert writer(
            f"SELECT list(id ORDER BY id) FROM ducklake_table_deletions('mask_only','main','{table}',{versions[0]},{versions[-1]})"
        ) == "[0, 1, 2, 3, 4]"
        with backend.connect() as postgres:
            table_id = postgres.execute(
                f"SELECT table_id FROM {schema}.ducklake_table WHERE table_name='{table}' AND end_snapshot IS NULL"
            ).fetchone()["table_id"]
            inline = pg_sql.Identifier(schema, f"ducklake_inlined_delete_{table_id}")
            assert postgres.execute(pg_sql.SQL("SELECT array_agg(row_id ORDER BY row_id) AS ids FROM {}").format(inline)).fetchone()["ids"] == [2]
        # Changing the mask representation within a transaction must not
        # backdate its newly staged positions to the committed mask.
        writer(f"CALL ducklake_set_option('mask_only','data_inlining_row_limit',0,table_name=>'{table}')")
        writer("BEGIN")
        writer(f"DELETE FROM {name} WHERE id=5")
        writer(f"CALL ducklake_set_option('mask_only','write_deletion_vectors',false,table_name=>'{table}')")
        writer(f"DELETE FROM {name} WHERE id=6")
        writer("COMMIT")
        final = latest()
        assert writer(f"SELECT count(*) FROM {name} AT (VERSION=>{versions[-1]})") == "15"
        assert writer(
            f"SELECT list(id ORDER BY id) FROM ducklake_table_deletions('mask_only','main','{table}',{final},{final})"
        ) == "[5, 6]"
        # Expiring intermediate snapshot IDs cannot drop predecessors still
        # needed to reconstruct the live source's deletion history.
        writer(f"CALL ducklake_expire_snapshots('mask_only',versions=>[{versions[0]},{versions[1]}])")
        assert writer(
            f"SELECT list(id ORDER BY id) FROM ducklake_table_deletions('mask_only','main','{table}',{inserted},{final})"
        ) == "[0, 1, 2, 3, 4, 5, 6]"
        assert writer(f"SELECT count(*) FROM {name}") == "13"
        # A latest-only change query needs the immediately preceding
        # cumulative mask, not every older retained physical mask.
        with backend.connect() as postgres:
            oldest = postgres.execute(
                f"SELECT d.path FROM {schema}.ducklake_delete_file d JOIN {schema}.ducklake_table t USING(table_id) "
                f"WHERE t.table_name='{table}' AND d.end_snapshot<{final} ORDER BY d.begin_snapshot LIMIT 1"
            ).fetchone()["path"]
        [old_file] = list(directory.rglob(Path(oldest).name))
        held = old_file.with_suffix(".held")
        old_file.rename(held)
        try:
            assert writer(
                f"SELECT list(id ORDER BY id) FROM ducklake_table_deletions('mask_only','main','{table}',{final},{final})"
            ) == "[5, 6]"
        finally:
            held.rename(old_file)

    # Superseding a staged positional mask must retain the committed file's
    # path alongside its ID, not schedule the already-removed staged output.
    writer("CREATE TABLE mask_only.puffin_cleanup(id BIGINT)")
    writer("CALL ducklake_set_option('mask_only','write_deletion_vectors',true,table_name=>'puffin_cleanup')")
    writer("INSERT INTO mask_only.puffin_cleanup SELECT range FROM range(20)")
    writer("DELETE FROM mask_only.puffin_cleanup WHERE id=0")
    before = latest()
    with backend.connect() as postgres:
        original = postgres.execute(
            f"SELECT d.path FROM {schema}.ducklake_delete_file d JOIN {schema}.ducklake_table t USING(table_id) "
            "WHERE t.table_name='puffin_cleanup' AND d.end_snapshot IS NULL"
        ).fetchone()["path"]
    [original_file] = list(directory.rglob(Path(original).name))
    writer("CALL ducklake_set_option('mask_only','write_deletion_vectors',false,table_name=>'puffin_cleanup')")
    writer("BEGIN")
    writer("DELETE FROM mask_only.puffin_cleanup WHERE id=1")
    writer("DELETE FROM mask_only.puffin_cleanup WHERE id=2")
    writer("COMMIT")
    assert writer("SELECT count(*) FROM mask_only.puffin_cleanup") == "17"
    assert writer(f"SELECT count(*) FROM mask_only.puffin_cleanup AT (VERSION=>{before})") == "19"
    assert original_file.exists()
    writer("CALL ducklake_cleanup_old_files('mask_only',cleanup_all=>true)")
    assert not original_file.exists()

    # A physical file can omit a field authorized by allow_missing, while SQL
    # reads its initial default or NULL. Rewrite stats must cover that file too.
    writer("CREATE TABLE mask_only.missing_stats(id BIGINT, v BIGINT DEFAULT 7, n BIGINT)")
    writer("INSERT INTO mask_only.missing_stats VALUES (1,7,0),(2,9,9),(3,9,9)")
    missing_file = root / "missing-rewrite-field.parquet"
    writer(f"COPY (SELECT 20::BIGINT AS id) TO {literal(missing_file)} (FORMAT PARQUET)")
    writer(
        f"CALL ducklake_add_data_files('mask_only','missing_stats',{literal(missing_file)},allow_missing=>true)"
    )
    assert writer("SELECT count(*) FROM mask_only.missing_stats WHERE n IS NULL") == "1"
    writer("DELETE FROM mask_only.missing_stats WHERE id=1")
    writer("CALL ducklake_rewrite_data_files('mask_only','missing_stats',delete_threshold=>0.1)")
    assert writer("SELECT min(v) FROM mask_only.missing_stats") == "7"
    assert writer("SELECT max(v) FROM mask_only.missing_stats") == "9"
    assert writer("SELECT count(*) FROM mask_only.missing_stats WHERE v=7") == "1"
    assert writer("SELECT count(*) FROM mask_only.missing_stats WHERE n IS NULL") == "1"
    # Reload the persisted unknown bounds on the next regular append; they
    # must not be interpreted as an earlier all-NULL population.
    writer("INSERT INTO mask_only.missing_stats VALUES (30,50,50)")
    assert writer("SELECT min(v) FROM mask_only.missing_stats") == "7"
    assert writer("SELECT max(v) FROM mask_only.missing_stats") == "50"
    assert writer("SELECT count(*) FROM mask_only.missing_stats WHERE v=7") == "1"
    assert writer("SELECT count(*) FROM mask_only.missing_stats WHERE n IS NULL") == "1"

    # The reverse ordering is equally important: an exact rewrite followed
    # by an imported file with missing fields must clear those prior bounds.
    writer("CREATE TABLE mask_only.sparse_append(id BIGINT, v BIGINT DEFAULT 7, n BIGINT)")
    writer("INSERT INTO mask_only.sparse_append VALUES (1,9,9),(2,9,9),(3,9,9)")
    writer("DELETE FROM mask_only.sparse_append WHERE id=1")
    writer("CALL ducklake_rewrite_data_files('mask_only','sparse_append',delete_threshold=>0.1)")
    assert writer("SELECT min(v) FROM mask_only.sparse_append") == "9"
    sparse_file = root / "sparse-append-field.parquet"
    writer(f"COPY (SELECT 20::BIGINT AS id) TO {literal(sparse_file)} (FORMAT PARQUET)")
    writer(
        f"CALL ducklake_add_data_files('mask_only','sparse_append',{literal(sparse_file)},allow_missing=>true)"
    )
    assert writer("SELECT min(v) FROM mask_only.sparse_append") == "7"
    assert writer("SELECT count(*) FROM mask_only.sparse_append WHERE n IS NULL") == "1"

    # An initial inline insertion can be removed before publication.
    # The empty staged object must not generate an empty VALUES clause or
    # prevent unrelated work in the same SQL transaction from committing.
    writer("CREATE TABLE mask_only.empty_inline_stats(id BIGINT)")
    writer("CALL ducklake_set_option('mask_only','data_inlining_row_limit',8,table_name=>'empty_inline_stats')")
    writer("BEGIN")
    writer("INSERT INTO mask_only.empty_inline_stats VALUES (1)")
    writer("DELETE FROM mask_only.empty_inline_stats WHERE id=1")
    writer("INSERT INTO mask_only.delete_retry_neighbor VALUES (77)")
    writer("COMMIT")
    assert writer("SELECT count(*) FROM mask_only.empty_inline_stats") == "0"
    assert writer("SELECT count(*) FROM mask_only.delete_retry_neighbor WHERE id=77") == "1"
    writer("INSERT INTO mask_only.empty_inline_stats VALUES (2)")
    assert writer("SELECT sum(id) FROM mask_only.empty_inline_stats") == "2"

    # The row-validation conflict fence survives a table rename overlay.
    writer("CREATE TABLE mask_only.rename_constraint(id BIGINT)")
    writer("INSERT INTO mask_only.rename_constraint VALUES (1)")
    reader("BEGIN")
    reader("ALTER TABLE mask_only.rename_constraint ALTER COLUMN id SET NOT NULL")
    reader("ALTER TABLE mask_only.rename_constraint RENAME TO rename_constraint_new")
    writer("INSERT INTO mask_only.rename_constraint VALUES (NULL)")
    reader("COMMIT", "Transaction conflict")
    assert writer("SELECT count(*) FROM mask_only.rename_constraint WHERE id IS NULL") == "1"

    writer("CREATE VIEW mask_only.rename_view AS SELECT 1 AS id")
    reader("BEGIN")
    reader("ALTER VIEW mask_only.rename_view RENAME TO rename_view_new")
    writer("DROP VIEW mask_only.rename_view")
    reader("COMMIT", "Transaction conflict")
    with backend.connect() as postgres:
        assert postgres.execute(
            f"SELECT count(*) AS n FROM {schema}.ducklake_view "
            "WHERE view_name IN ('rename_view','rename_view_new') AND end_snapshot IS NULL"
        ).fetchone()["n"] == 0
    reader("DETACH mask_only")
    writer("DETACH mask_only")

    # Expiring a historical prefix should reclaim obsolete cumulative masks
    # even while the source file remains live. In contrast, intermediate
    # expired snapshots between retained change-feed endpoints need their masks.
    for puffin in (False, True):
        catalog = f"mask_gc_{int(puffin)}"
        gc_schema = f"{catalog}_meta"
        gc_directory = root / catalog
        attach(writer, services.dsn, catalog, gc_directory, gc_schema)
        writer(f"CREATE TABLE {catalog}.items(id BIGINT)")
        writer(f"CALL ducklake_set_option('{catalog}','write_deletion_vectors',{str(puffin).lower()},table_name=>'items')")
        writer(f"INSERT INTO {catalog}.items SELECT range FROM range(20)")
        versions = []
        for offset in range(4):
            writer(f"DELETE FROM {catalog}.items WHERE id={offset}")
            with backend.connect() as postgres:
                versions.append(postgres.execute(
                    f"SELECT max(snapshot_id) AS n FROM {gc_schema}.ducklake_snapshot"
                ).fetchone()["n"])
        writer(f"CALL ducklake_expire_snapshots('{catalog}',versions=>[{versions[1]},{versions[2]}])")
        changes = f"ducklake_table_deletions('{catalog}','main','items'"
        assert writer(f"SELECT list(id ORDER BY id) FROM {changes},{versions[0]},{versions[3]})") == "[0, 1, 2, 3]"
        with backend.connect() as postgres:
            before = postgres.execute(
                f"SELECT begin_snapshot,end_snapshot,path FROM {gc_schema}.ducklake_delete_file ORDER BY begin_snapshot"
            ).fetchall()
            if puffin:
                assert [m["begin_snapshot"] for m in before] == versions
            else:
                # Positional Parquet masks carry their own row snapshots and
                # use one cumulative physical record beginning at the first delete.
                assert len(before) == 1 and before[0]["begin_snapshot"] == versions[0]
                assert before[0]["end_snapshot"] is None
            expired = postgres.execute(
                f"SELECT snapshot_id FROM {gc_schema}.ducklake_snapshot WHERE snapshot_id<{versions[-1]} ORDER BY snapshot_id"
            ).fetchall()
        old_paths = [next(gc_directory.rglob(Path(m["path"]).name)) for m in before]
        expired_ids = ",".join(str(snapshot["snapshot_id"]) for snapshot in expired)
        writer(f"CALL ducklake_expire_snapshots('{catalog}',versions=>[{expired_ids}])")
        with backend.connect() as postgres:
            retained = postgres.execute(
                f"SELECT begin_snapshot,end_snapshot,path FROM {gc_schema}.ducklake_delete_file ORDER BY begin_snapshot"
            ).fetchall()
            assert retained == (before[-2:] if puffin else before), retained
            if puffin:
                assert retained[0]["end_snapshot"] == versions[-1]
        writer(f"CALL ducklake_cleanup_old_files('{catalog}',cleanup_all=>true)")
        for mask, path in zip(before, old_paths, strict=True):
            assert path.exists() == (mask in retained), path
        assert writer(f"SELECT count(*) FROM {catalog}.items") == "16"
        assert writer(f"SELECT list(id ORDER BY id) FROM {changes},{versions[-1]},{versions[-1]})") == "[3]"
        writer(f"DETACH {catalog}")


def check_lazy_inline_schema_history(reader, writer, services, backend, root):
    directory = root / "lazy-layout-data"
    schema = "lazy_layout_meta"
    attach(writer, services.dsn, "lazy_layout", directory, schema)
    writer("CREATE TABLE lazy_layout.items(id BIGINT)")
    writer("ALTER TABLE lazy_layout.items ADD COLUMN cost BIGINT DEFAULT 7")
    writer("CREATE TABLE lazy_layout.neighbor(value BIGINT)")
    writer("INSERT INTO lazy_layout.neighbor VALUES (88)")
    writer(
        "CALL ducklake_set_option('lazy_layout','data_inlining_row_limit',16,table_name=>'items')"
    )
    writer("INSERT INTO lazy_layout.items VALUES (1,29)")
    with backend.connect() as postgres:
        snapshot = postgres.execute(
            f"SELECT max(snapshot_id) AS id FROM {schema}.ducklake_snapshot"
        ).fetchone()["id"]
        layout = postgres.execute(
            f"SELECT table_id, schema_version FROM {schema}.ducklake_inlined_data_tables"
        ).fetchone()
        assert postgres.execute(
            f"SELECT begin_snapshot FROM {schema}.ducklake_schema_versions "
            "WHERE table_id=%s AND schema_version=%s",
            (layout["table_id"], layout["schema_version"]),
        ).fetchone() == {"begin_snapshot": snapshot}
    writer("CREATE TABLE lazy_layout.advance(value BIGINT)")

    attach(reader, services.dsn, "lazy_layout", directory, schema)
    assert reader("SELECT cost FROM lazy_layout.items WHERE id=1") == "29"
    reader("DETACH lazy_layout")

    # A registry from before this fix may have only the preceding logical table schema version.
    with backend.connect() as postgres:
        postgres.execute(
            f"DELETE FROM {schema}.ducklake_schema_versions WHERE table_id=%s AND schema_version=%s",
            (layout["table_id"], layout["schema_version"]),
        )
    attach(reader, services.dsn, "lazy_layout", directory, schema)
    assert reader("SELECT cost FROM lazy_layout.items WHERE id=1") == "29"
    assert (
        reader(f"SELECT value FROM lazy_layout.neighbor AT (VERSION => {snapshot})")
        == "88"
    )
    reader("CALL ducklake_flush_inlined_data('lazy_layout',table_name=>'items')")
    assert reader("SELECT cost FROM lazy_layout.items WHERE id=1") == "29"
    reader("DETACH lazy_layout")
    writer("DETACH lazy_layout")


def check_read_committed_inline_snapshot(reader, writer, services, root):
    directory = root / "read-committed-inline-data"
    schema = "read_committed_inline_meta"
    attach(writer, services.dsn, "inline_writer", directory, schema)
    attach(
        reader, services.dsn, "inline_reader", directory, schema,
        read_only=True, isolation="read committed",
    )
    writer("CREATE TABLE inline_writer.items(id BIGINT)")
    writer("CALL ducklake_set_option('inline_writer','data_inlining_row_limit',16,table_name=>'items')")
    writer("INSERT INTO inline_writer.items VALUES (1),(2)")
    writer("INSERT INTO inline_writer.items SELECT range+3 FROM range(20)")
    flush = "CALL ducklake_flush_inlined_data('inline_writer',table_name=>'items')"
    scan = "SELECT sum(id) FROM inline_reader.items"
    count = "SELECT count(*) FROM inline_reader.items"
    conflict = "DuckLake inline representation is in use by another PostgreSQL transaction"

    # Binding or explaining maintenance takes no exclusive lease, even for
    # a real nonempty inline layout in a still-open transaction.
    writer("CREATE TABLE inline_writer.empty_table(id BIGINT)")
    writer("BEGIN")
    writer("EXPLAIN SELECT * FROM ducklake_flush_inlined_data('inline_writer',table_name=>'items')")
    writer("EXPLAIN SELECT * FROM ducklake_flush_inlined_data('inline_writer',table_name=>'empty_table')")
    assert reader(count) == "22"
    assert reader(scan) == "253"
    writer("COMMIT")
    assert reader(count) == "22"

    # A read-committed metadata transaction must keep its file and inline
    # representation together even across separate data reads.
    reader("BEGIN")
    assert reader(count) == "22"
    assert reader(scan) == "253"
    writer(flush, conflict)
    assert reader(scan) == "253"
    reader("COMMIT")
    writer(flush)
    assert reader(count) == "22"
    assert reader(scan) == "253"

    # An uncommitted flush cannot expose half of its replacement to a reader.
    writer("INSERT INTO inline_writer.items VALUES (23)")
    writer("BEGIN")
    writer(flush)
    reader(scan, conflict)
    writer("COMMIT")
    assert reader(count) == "23"
    assert reader(scan) == "276"
    # Pin a logical snapshot without scanning data. The next flush can publish
    # one file containing rows from both sides of that snapshot before we
    # acquire the representation lease. Exact count must still agree with scan.
    writer("INSERT INTO inline_writer.items VALUES (24)")
    reader("BEGIN")
    reader("SELECT id FROM ducklake_current_snapshot('inline_reader')")
    writer("INSERT INTO inline_writer.items VALUES (25)")
    writer(flush)
    assert reader(count) == "24"
    assert reader(scan) == "300"
    reader("COMMIT")
    assert reader(count) == "25"

    # The deleted row still belongs to the earlier snapshot. Do not allow a
    # physical flush to remove it before the logical deletion has a commit ID.
    writer("CREATE TABLE inline_writer.pending_inline_delete(id BIGINT)")
    writer("CALL ducklake_set_option('inline_writer','data_inlining_row_limit',8,table_name=>'pending_inline_delete')")
    writer("INSERT INTO inline_writer.pending_inline_delete VALUES (1),(2)")
    before_delete = writer("SELECT id FROM ducklake_current_snapshot('inline_writer')")
    writer("BEGIN")
    writer("DELETE FROM inline_writer.pending_inline_delete WHERE id=1")
    writer(
        "CALL ducklake_flush_inlined_data('inline_writer',table_name=>'pending_inline_delete')",
        "pending inline row deletes",
    )
    writer("ROLLBACK")
    assert writer("SELECT count(*) FROM inline_writer.pending_inline_delete") == "2"
    for mutation in (
        "DELETE FROM inline_writer.pending_inline_delete WHERE id=1",
        "DELETE FROM inline_writer.pending_inline_delete WHERE id IN (1,2)",
        "DROP TABLE inline_writer.pending_inline_delete",
    ):
        writer("BEGIN")
        writer("CALL ducklake_flush_inlined_data('inline_writer',table_name=>'pending_inline_delete')")
        writer(mutation, "staged inline flush")
        writer("ROLLBACK")
        assert writer("SELECT count(*) FROM inline_writer.pending_inline_delete") == "2"
    writer("DELETE FROM inline_writer.pending_inline_delete WHERE id=1")
    writer("CALL ducklake_flush_inlined_data('inline_writer',table_name=>'pending_inline_delete')")
    assert reader(f"SELECT count(*) FROM inline_reader.pending_inline_delete AT (VERSION => {before_delete})") == "2"
    assert reader("SELECT count(*) FROM inline_reader.pending_inline_delete") == "1"

    # The same issue applies to a delete file spanning the pinned snapshot.
    writer("CREATE TABLE inline_writer.masked(id BIGINT)")
    writer("CALL ducklake_set_option('inline_writer','data_inlining_row_limit',16,table_name=>'masked')")
    writer("INSERT INTO inline_writer.masked VALUES (1),(2)")
    writer("DELETE FROM inline_writer.masked WHERE id=1")
    reader("BEGIN")
    reader("SELECT id FROM ducklake_current_snapshot('inline_reader')")
    writer("DELETE FROM inline_writer.masked WHERE id=2")
    writer("CALL ducklake_flush_inlined_data('inline_writer',table_name=>'masked')")
    assert reader("SELECT count(*) FROM inline_reader.masked") == "1"
    assert reader("SELECT sum(id) FROM inline_reader.masked") == "2"
    reader("COMMIT")
    assert reader("SELECT count(*) FROM inline_reader.masked") == "0"
    # Unversioned min/max statistics from a later rewrite cannot be used for
    # the old logical snapshot, even when its exact row count is unchanged.
    writer("CREATE TABLE inline_writer.stats_pinned(id BIGINT)")
    writer("INSERT INTO inline_writer.stats_pinned VALUES (1),(100)")
    reader("BEGIN")
    reader("SELECT id FROM ducklake_current_snapshot('inline_reader')")
    writer("DELETE FROM inline_writer.stats_pinned WHERE id=1")
    writer("INSERT INTO inline_writer.stats_pinned VALUES (200)")
    writer("CALL ducklake_rewrite_data_files('inline_writer','stats_pinned',delete_threshold=>0.5)")
    assert writer("SELECT max(id) FROM inline_writer.stats_pinned") == "200"
    assert reader("SELECT count(*) FROM inline_reader.stats_pinned") == "2"
    assert reader("SELECT max(id) FROM inline_reader.stats_pinned") == "100"
    assert reader("SELECT count(*) FROM inline_reader.stats_pinned WHERE id<50") == "1"
    reader("COMMIT")
    assert reader("SELECT max(id) FROM inline_reader.stats_pinned") == "200"
    # A data-dependent DDL validation must not be replayed over a later
    # ordinary insert (whether file-backed or inline) that adds a NULL.
    attach(reader, services.dsn, "inline_ddl", directory, schema, isolation="read committed")
    for table, inlining in (("constraint_file", 0), ("constraint_inline", 16)):
        writer(f"CREATE TABLE inline_writer.{table}(id BIGINT)")
        writer(f"CALL ducklake_set_option('inline_writer','data_inlining_row_limit',{inlining},table_name=>'{table}')")
        reader("BEGIN")
        reader(f"ALTER TABLE inline_ddl.{table} ALTER COLUMN id SET NOT NULL")
        writer(f"INSERT INTO inline_writer.{table} VALUES (NULL)")
        reader("COMMIT", "Transaction conflict")
        assert writer(f"SELECT count(*) FROM inline_writer.{table} WHERE id IS NULL") == "1"
    # Row-independent schema changes continue to admit a concurrent append.
    for suffix, inlining in (("file", 0), ("inline", 16)):
        for action, ddl in (
            ("default", "ALTER COLUMN id SET DEFAULT 7"),
            ("add", "ADD COLUMN label VARCHAR DEFAULT 'new'"),
            ("rename", "RENAME COLUMN id TO renamed"),
            ("drop_null", "ALTER COLUMN id DROP NOT NULL"),
        ):
            table = f"ddl_{action}_{suffix}"
            columns = "id BIGINT NOT NULL" if action == "drop_null" else "id BIGINT"
            writer(f"CREATE TABLE inline_writer.{table}({columns})")
            writer(f"CALL ducklake_set_option('inline_writer','data_inlining_row_limit',{inlining},table_name=>'{table}')")
            writer(f"INSERT INTO inline_writer.{table} VALUES (1)")
            reader("BEGIN")
            reader(f"ALTER TABLE inline_ddl.{table} {ddl}")
            writer(f"INSERT INTO inline_writer.{table} VALUES (2)")
            reader("COMMIT")
            assert writer(f"SELECT count(*) FROM inline_writer.{table}") == "2"
            if action == "default":
                writer(f"INSERT INTO inline_writer.{table} VALUES (DEFAULT)")
                assert writer(f"SELECT sum(id) FROM inline_writer.{table}") == "10"
            elif action == "add":
                assert writer(f"SELECT count(*) FROM inline_writer.{table} WHERE label='new'") == "2"
            elif action == "rename":
                assert writer(f"SELECT sum(renamed) FROM inline_writer.{table}") == "3"
            else:
                writer(f"INSERT INTO inline_writer.{table} VALUES (NULL)")
                assert writer(f"SELECT count(*) FROM inline_writer.{table} WHERE id IS NULL") == "1"
    reader("DETACH inline_ddl")
    reader("DETACH inline_reader")
    writer("DETACH inline_writer")


def check_legacy_inline_maintenance(reader, writer, services, backend, root):
    directory = root / "legacy-inline-maintenance"
    schema = "legacy_inline_meta"
    attach(writer, services.dsn, "legacy_inline_writer", directory, schema)
    writer("CREATE TABLE legacy_inline_writer.items(id BIGINT)")
    writer("CALL ducklake_set_option('legacy_inline_writer','data_inlining_row_limit',16,table_name=>'items')")
    writer("INSERT INTO legacy_inline_writer.items VALUES (1),(2)")
    # The pre-ledger catalog has one current layout; its maintenance role
    # can replace the inline rows with a file without creating a new relation.
    with backend.connect() as postgres:
        postgres.execute(f"DROP TABLE {schema}.ducklake_retired_inlined_data_tables")
        postgres.execute("CREATE ROLE r6_legacy_inline LOGIN")
        postgres.execute(f"GRANT USAGE ON SCHEMA {schema} TO r6_legacy_inline")
        postgres.execute(f"GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA {schema} TO r6_legacy_inline")
    dsn = services.dsn.replace("user=r6", "user=r6_legacy_inline")
    attach(reader, dsn, "legacy_inline_reader", directory, schema)
    reader("CALL ducklake_flush_inlined_data('legacy_inline_reader',table_name=>'items')")
    assert reader("SELECT sum(id) FROM legacy_inline_reader.items") == "3"
    with backend.connect() as postgres:
        assert postgres.execute(
            f"SELECT to_regclass('{schema}.ducklake_retired_inlined_data_tables') AS ledger"
        ).fetchone()["ledger"] is None
    reader("DETACH legacy_inline_reader")
    writer("DETACH legacy_inline_writer")


def check_postgres_config_visibility(reader, writer, services, backend, root):
    directory = root / "config-data"
    schema = "config_meta"
    writer("SET SESSION immediate_transaction_mode=true")
    attach(writer, services.dsn, "config_writer", directory, schema)
    writer("RESET SESSION immediate_transaction_mode")
    for table in ("settings_a", "settings_b", "settings_c"):
        writer(f"CREATE TABLE config_writer.{table}(id BIGINT)")
    writer("CREATE VIEW config_writer.settings_view AS SELECT 1 AS id")
    writer(
        "CALL ducklake_set_option('config_writer','auto_compact',false,schema=>'main')"
    )
    writer(
        "FROM postgres_configure_pool(catalog_name='__ducklake_metadata_config_writer', "
        "acquire_mode='wait', max_connections=1, wait_timeout_millis=350)"
    )
    attach(
        writer,
        services.dsn,
        "config_visible",
        directory,
        schema,
        metadata_catalog="config_visible_meta",
    )
    writer(
        "FROM postgres_configure_pool(catalog_name='config_visible_meta', "
        "acquire_mode='wait', max_connections=1, wait_timeout_millis=350)"
    )
    writer("SET SESSION immediate_transaction_mode=true")
    writer("BEGIN")
    assert writer("SELECT count(*) FROM config_writer.settings_a") == "0"
    assert writer("SELECT count(*) FROM config_visible.settings_a") == "0"
    writer("ROLLBACK")
    writer("RESET SESSION immediate_transaction_mode")
    writer("DETACH config_visible")

    log_dsn = make_conninfo(services.dsn, options="-c log_statement=all")
    attach(
        reader, log_dsn, "config_reader", directory, schema, isolation="read committed"
    )
    writer(
        "CREATE TABLE config_writer.format_change(id BIGINT, embedding FLOAT[], category VARCHAR, payload VARCHAR)"
    )
    parquet = (
        "CALL ducklake_set_option('config_reader','experimental_data_file_format','parquet',"
        "table_name=>'format_change')"
    )
    reader("BEGIN")
    reader(parquet)
    writer(
        "CALL ducklake_set_option('config_writer','experimental_data_file_format','vortex',"
        "table_name=>'format_change')"
    )
    reader(parquet, "Experimental Vortex tables cannot change their data file format")
    reader("ROLLBACK")

    reader("BEGIN")
    reader("CALL ducklake_expire_snapshots('config_reader', dry_run=>true)")
    writer("CALL ducklake_set_option('config_writer','require_commit_message',true)")
    reader("INSERT INTO config_reader.settings_a VALUES (1)")
    reader("COMMIT", "Commit Information for the snapshot is required")
    assert reader("SELECT count(*) FROM config_reader.settings_a") == "0"
    writer("CALL ducklake_set_option('config_writer','require_commit_message',false)")

    def option_queries(statement):
        with (services.root / "postgres.log").open() as log:
            log.seek(0, os.SEEK_END)
            reader(statement)
            entries = []
            for line in log:
                if entries and line.startswith("\t"):
                    entries[-1] += line
                else:
                    entries.append(line)
            return [
                entry
                for entry in entries
                if "COPY (" in entry
                and "ducklake_metadata" in entry
                and "<> 'experimental_data_file_format'" in entry
            ]

    option_reads = option_queries(
        "CALL ducklake_set_option('config_reader','data_inlining_row_limit',16)"
    )
    assert len(option_reads) == 1, option_reads
    assert "scope = 'table' AND scope_id IN (" in option_reads[0], option_reads
    writer("CREATE SCHEMA config_writer.view_scope")
    writer("CREATE TABLE config_writer.view_scope.items(id BIGINT)")
    writer("CREATE VIEW config_writer.view_scope.settings_view AS SELECT 1 AS id")
    reader("CALL ducklake_set_option('config_reader','data_inlining_row_limit',16,schema=>'view_scope')")
    assert reader("SELECT id FROM config_reader.settings_view") == "1"
    assert reader("SELECT id FROM config_reader.view_scope.settings_view") == "1"
    global_reads = option_queries(
        "SELECT count(*) FROM ducklake_expire_snapshots('config_reader', dry_run=>true)"
    )
    assert len(global_reads) == 1, global_reads
    assert "AND (scope IS NULL)" in global_reads[0], global_reads
    reader("BEGIN")
    try:
        scoped_reads = option_queries("INSERT INTO config_reader.settings_c VALUES (123)")
        assert scoped_reads and all("AND (scope IS NULL" in entry for entry in scoped_reads), scoped_reads
        assert any("scope = 'table' AND scope_id =" in entry for entry in scoped_reads), scoped_reads
    finally:
        reader("ROLLBACK")
    reader("ATTACH ':memory:' AS config_copy")
    for n in range(12):
        reader(f"CREATE TABLE config_copy.settings_copy_{n}(id BIGINT)")
    option_reads = option_queries(
        "COPY FROM DATABASE config_copy TO config_reader (SCHEMA)"
    )
    # Bind, commit-global and one batched commit-scope read are independent
    # of the number of newly created tables.
    assert 1 <= len(option_reads) <= 3, option_reads
    scoped_table_reads = [entry for entry in option_reads if "scope = 'table'" in entry]
    assert len(scoped_table_reads) <= 1, scoped_table_reads
    assert not scoped_table_reads or "scope_id IN (" in scoped_table_reads[0], scoped_table_reads
    reader("DETACH config_copy")
    reader("PREPARE config_write AS INSERT INTO config_reader.settings_b VALUES (42)")
    writer(
        "CALL ducklake_set_option('config_writer','data_inlining_row_limit',0,table_name=>'settings_b')"
    )
    reader("EXECUTE config_write")
    reader("DEALLOCATE config_write")
    with backend.connect() as postgres:
        assert postgres.execute(
            f"SELECT f.record_count FROM {schema}.ducklake_data_file f "
            f"JOIN {schema}.ducklake_table t USING (table_id) "
            "WHERE t.table_name='settings_b' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL"
        ).fetchall() == [{"record_count": 1}]

    writer("CALL ducklake_set_option('config_writer','expire_older_than','0 seconds')")
    expire = (
        "SELECT count(*) FROM ducklake_expire_snapshots('config_reader', dry_run=>true)"
    )
    assert int(reader(expire)) > 0
    reader(f"PREPARE config_expire AS {expire}")
    writer("CALL ducklake_set_option('config_writer','expire_older_than','1 year')")
    assert reader("EXECUTE config_expire") == "0"
    reader("DEALLOCATE config_expire")

    orphan = directory / "settings-retention-orphan.parquet"
    orphan.touch()
    modified = time.time() - 60
    os.utime(orphan, (modified, modified))
    writer("CALL ducklake_set_option('config_writer','delete_older_than','0 seconds')")
    cleanup = (
        "SELECT count(*) FROM ducklake_delete_orphaned_files('config_reader', dry_run=>true) "
        "WHERE suffix(path, '/settings-retention-orphan.parquet')"
    )
    assert reader(cleanup) == "1"
    reader(f"PREPARE config_cleanup AS {cleanup}")
    writer("CALL ducklake_set_option('config_writer','delete_older_than','1 year')")
    assert reader("EXECUTE config_cleanup") == "0"
    reader("DEALLOCATE config_cleanup")
    reader("PRAGMA verify_serializer")
    assert reader(expire) == "0"
    assert reader(cleanup) == "0"
    reader("PRAGMA disable_verify_serializer")

    writer("INSERT INTO config_writer.settings_b VALUES (43)")
    compact = "SELECT count(*) FROM ducklake_merge_adjacent_files('config_reader','settings_b')"
    assert reader(compact) == "0"
    reader(f"PREPARE config_compact AS {compact}")
    writer(
        "CALL ducklake_set_option('config_writer','auto_compact',true,schema=>'main')"
    )
    assert reader("EXECUTE config_compact") == "1"
    reader("DEALLOCATE config_compact")

    writer("CREATE TABLE config_writer.staged_existing(id BIGINT, old_payload VARCHAR)")
    writer("BEGIN")
    writer(
        "ALTER TABLE config_writer.staged_existing RENAME COLUMN old_payload TO payload"
    )
    writer("INSERT INTO config_writer.staged_existing VALUES (1,'existing')")
    writer(
        "CALL ducklake_set_option('config_writer','data_inlining_row_limit',0,table_name=>'staged_existing')"
    )
    writer("COMMIT")
    assert reader("SELECT payload FROM config_reader.staged_existing") == "existing"

    writer("ALTER TABLE config_writer.staged_existing ADD COLUMN extra BIGINT")
    writer(
        "CALL ducklake_set_option('config_writer','data_inlining_row_limit',16,table_name=>'staged_existing')"
    )
    writer("INSERT INTO config_writer.staged_existing VALUES (2,'resumed',42)")
    assert reader("SELECT extra FROM config_reader.staged_existing WHERE id=2") == "42"

    writer("BEGIN")
    writer("CREATE TABLE config_writer.staged_new(id BIGINT, payload VARCHAR)")
    writer("INSERT INTO config_writer.staged_new VALUES (1,'new')")
    writer("CALL ducklake_set_option('config_writer','data_inlining_row_limit',0)")
    writer("COMMIT")
    assert reader("SELECT payload FROM config_reader.staged_new") == "new"
    writer("CREATE TABLE config_writer.prepared_option(id BIGINT)")
    reader(
        "PREPARE config_enable AS SELECT * FROM ducklake_set_option"
        "('config_reader','data_inlining_row_limit',16,table_name=>'prepared_option')"
    )
    writer("ALTER TABLE config_writer.prepared_option ADD COLUMN row_id BIGINT")
    reader(
        "EXECUTE config_enable",
        "conflicts with a reserved DuckLake internal column name",
    )
    reader("DEALLOCATE config_enable")

    writer("BEGIN")
    writer("INSERT INTO config_writer.staged_existing VALUES (3,'staged',43)")
    writer(
        "CALL ducklake_set_option('config_writer','data_inlining_row_limit',0,table_name=>'staged_existing')"
    )
    writer(
        "ALTER TABLE config_writer.staged_existing RENAME COLUMN payload TO row_id",
        "Cannot change to a column layout that cannot store the staged DuckLake inline rows",
    )
    writer("ROLLBACK")
    assert reader("SELECT count(*) FROM config_reader.staged_existing") == "2"
    reader("DETACH config_reader")

    attach(reader, services.dsn, "config_reader", directory, schema)
    for statement in (
        "CALL ducklake_set_option('config_reader','parquet_version',2)",
        "CALL ducklake_delete_orphaned_files('config_reader',cleanup_all=>true)",
        "CALL ducklake_expire_snapshots('config_reader',versions=>[1])",
        "CALL ducklake_merge_adjacent_files('config_reader','settings_b')",
        "CALL ducklake_rewrite_data_files('config_reader','settings_b')",
        "CALL ducklake_flush_inlined_data('config_reader',table_name=>'staged_existing')",
    ):
        reader("BEGIN TRANSACTION READ ONLY")
        reader(statement, "through a read-only attachment or transaction")
        reader("ROLLBACK")
    for cleanup_function in (
        "ducklake_delete_orphaned_files",
        "ducklake_cleanup_old_files",
    ):
        reader("BEGIN")
        assert reader("SELECT count(*) FROM config_reader.settings_b") == "2"
        reader(
            f"CALL {cleanup_function}('config_reader',cleanup_all=>true)",
            "PostgreSQL DuckLake file cleanup requires autocommit",
        )
        reader("ROLLBACK")
    assert orphan.exists()

    writer("BEGIN")
    writer("CALL ducklake_set_option('config_writer','parquet_version',1)")
    with ThreadPoolExecutor(max_workers=1) as pool, backend.connect() as observer:
        pending = pool.submit(
            reader,
            "CALL ducklake_set_option('config_reader','parquet_version',2)",
            "could not serialize access",
        )
        try:
            wait_for_postgres(
                observer, pending, "transactionid", "SET value = value", "r6"
            )
        finally:
            writer("COMMIT")
        pending.result(timeout=5)
        assert observer.execute(
            f"SELECT value FROM {schema}.ducklake_metadata WHERE key='parquet_version' AND scope IS NULL"
        ).fetchall() == [{"value": "V1"}]
    reader("DETACH config_reader")
    with backend.connect() as postgres:
        postgres.execute("CREATE ROLE r6_limited_options LOGIN")
        postgres.execute(f"GRANT USAGE ON SCHEMA {schema} TO r6_limited_options")
        postgres.execute(
            f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO r6_limited_options"
        )
        postgres.execute(
            f"GRANT INSERT, UPDATE ON {schema}.ducklake_metadata TO r6_limited_options"
        )
    limited = services.dsn.replace("user=r6", "user=r6_limited_options")
    attach(reader, limited, "config_limited", directory, schema)
    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER TABLE {schema}.ducklake_metadata ENABLE ROW LEVEL SECURITY"
        )
        postgres.execute(
            f"CREATE POLICY settings_read ON {schema}.ducklake_metadata FOR SELECT "
            "TO r6_limited_options USING (true)"
        )
        postgres.execute(
            f"CREATE POLICY settings_update ON {schema}.ducklake_metadata FOR UPDATE "
            "TO r6_limited_options USING (key <> 'version')"
        )
    reader(
        "CALL ducklake_set_option('config_limited','parquet_version',2)",
        "Failed to update exactly one DuckLake configuration version row",
    )
    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER POLICY settings_update ON {schema}.ducklake_metadata "
            "USING (key <> 'parquet_version')"
        )
    reader(
        "CALL ducklake_set_option('config_limited','parquet_version',2)",
        "Failed to write DuckLake config option",
    )
    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER POLICY settings_read ON {schema}.ducklake_metadata "
            "USING (key <> 'parquet_version' OR value <> 'V1')"
        )
        postgres.execute(
            f"ALTER POLICY settings_update ON {schema}.ducklake_metadata USING (true)"
        )
        postgres.execute(
            f"CREATE POLICY settings_insert ON {schema}.ducklake_metadata FOR INSERT "
            "TO r6_limited_options WITH CHECK (key = 'parquet_version' AND value = 'V2')"
        )
    reader(
        "CALL ducklake_set_option('config_limited','parquet_version',2)",
        "Failed to write DuckLake config option",
    )
    with backend.connect() as postgres:
        assert postgres.execute(
            f"SELECT value FROM {schema}.ducklake_metadata WHERE key='parquet_version' AND scope IS NULL"
        ).fetchall() == [{"value": "V1"}]
        postgres.execute(
            f"ALTER POLICY settings_read ON {schema}.ducklake_metadata "
            "USING (key <> 'require_commit_message')"
        )
        postgres.execute(
            f"GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO r6_limited_options"
        )
    writer("CALL ducklake_set_option('config_writer','require_commit_message',true)")
    reader(
        "INSERT INTO config_limited.settings_a VALUES (77)",
        "PostgreSQL DuckLake options require unfiltered DuckLake metadata",
    )
    assert writer("SELECT count(*) FROM config_writer.settings_a") == "0"
    writer("CALL ducklake_set_option('config_writer','require_commit_message',false)")

    writer("CREATE TABLE config_writer.constraint_guard_file(id BIGINT)")
    writer("INSERT INTO config_writer.constraint_guard_file VALUES (NULL)")
    writer("CREATE TABLE config_writer.constraint_guard_inline(id BIGINT)")
    writer("CALL ducklake_set_option('config_writer','data_inlining_row_limit',8,table_name=>'constraint_guard_inline')")
    writer("INSERT INTO config_writer.constraint_guard_inline VALUES (NULL)")
    with backend.connect() as postgres:
        inline_name = postgres.execute(
            f"SELECT d.table_name FROM {schema}.ducklake_inlined_data_tables d "
            f"JOIN {schema}.ducklake_table t USING (table_id) "
            "WHERE t.table_name='constraint_guard_inline' AND t.end_snapshot IS NULL"
        ).fetchone()["table_name"]
        constraint_inline = pg_sql.Identifier(schema, inline_name)
        postgres.execute(pg_sql.SQL("GRANT SELECT ON {} TO r6_limited_options").format(constraint_inline))
    attach(reader, limited, "config_constraint", directory, schema, isolation="read committed")
    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER TABLE {schema}.ducklake_metadata DISABLE ROW LEVEL SECURITY"
        )
        postgres.execute(
            f"ALTER TABLE {schema}.ducklake_data_file ENABLE ROW LEVEL SECURITY"
        )
        postgres.execute(
            f"CREATE POLICY hide_data_files ON {schema}.ducklake_data_file FOR SELECT "
            "TO r6_limited_options USING (true)"
        )
        snapshot = postgres.execute(
            f"SELECT max(snapshot_id) AS id FROM {schema}.ducklake_snapshot"
        ).fetchone()["id"]
    reader("BEGIN")
    assert reader("SELECT id FROM config_limited.settings_b WHERE id=42") == "42"
    reader(
        "CALL ducklake_expire_snapshots('config_limited',dry_run=>true,versions=>[1])"
    )
    assert reader("SELECT id FROM config_limited.settings_b WHERE id=42") == "42"
    reader("ROLLBACK")
    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER POLICY hide_data_files ON {schema}.ducklake_data_file USING (false)"
        )
    reader(
        "SELECT count(*) FROM ducklake_delete_orphaned_files"
        "('config_limited',cleanup_all=>true,dry_run=>true)",
        "row-level security policy",
    )
    reader(
        "ALTER TABLE config_constraint.constraint_guard_file ALTER COLUMN id SET NOT NULL",
        "row-level security policy",
    )
    assert writer("SELECT count(*) FROM config_writer.constraint_guard_file WHERE id IS NULL") == "1"
    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER TABLE {schema}.ducklake_data_file DISABLE ROW LEVEL SECURITY"
        )
        postgres.execute(pg_sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(constraint_inline))
        postgres.execute(pg_sql.SQL("CREATE POLICY constraint_read ON {} FOR SELECT TO r6_limited_options USING (true)").format(constraint_inline))
    reader(
        "ALTER TABLE config_constraint.constraint_guard_inline ALTER COLUMN id SET NOT NULL",
        "row-level security policy",
    )
    assert writer("SELECT count(*) FROM config_writer.constraint_guard_inline WHERE id IS NULL") == "1"
    with backend.connect() as postgres:
        postgres.execute(pg_sql.SQL("ALTER TABLE {} DISABLE ROW LEVEL SECURITY").format(constraint_inline))
    reader("DETACH config_constraint")

    # Maintenance must verify the catalog under its own metadata settings, even if a regular
    # query has already populated a schema cache entry for the same version.
    assert reader("SELECT id FROM config_limited.settings_b WHERE id=42") == "42"
    with backend.connect() as postgres:
        postgres.execute(f"ALTER TABLE {schema}.ducklake_column ENABLE ROW LEVEL SECURITY")
        postgres.execute(
            f"CREATE POLICY maintenance_columns ON {schema}.ducklake_column FOR SELECT "
            "TO r6_limited_options USING (true)"
        )
    try:
        reader(
            "CALL ducklake_merge_adjacent_files('config_limited','settings_b')",
            "row-level security policy",
        )
    finally:
        with backend.connect() as postgres:
            postgres.execute(f"ALTER TABLE {schema}.ducklake_column DISABLE ROW LEVEL SECURITY")

    writer("CREATE TABLE config_writer.layout_flush(id BIGINT, amount BIGINT DEFAULT 7)")
    writer("CALL ducklake_set_option('config_writer','data_inlining_row_limit',16,table_name=>'layout_flush')")
    writer("INSERT INTO config_writer.layout_flush VALUES (1,29)")
    reader("DESCRIBE config_limited.layout_flush")
    with backend.connect() as postgres:
        layout = postgres.execute(
            f"SELECT t.table_id,d.table_name FROM {schema}.ducklake_table t "
            f"JOIN {schema}.ducklake_inlined_data_tables d USING(table_id) "
            "WHERE t.table_name='layout_flush' AND t.end_snapshot IS NULL"
        ).fetchone()
        physical = pg_sql.Identifier(schema, layout["table_name"])
        postgres.execute(pg_sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON {} TO r6_limited_options").format(physical))
        postgres.execute(f"ALTER TABLE {schema}.ducklake_column ENABLE ROW LEVEL SECURITY")
        postgres.execute(
            f"CREATE POLICY layout_columns ON {schema}.ducklake_column FOR SELECT "
            f"TO r6_limited_options USING (table_id <> {layout['table_id']} OR column_name <> 'amount')"
        )
    try:
        # The ordinary physical-layout cache is independent of the table schema cache.
        assert reader("SELECT id FROM config_limited.layout_flush") == "1"
    finally:
        with backend.connect() as postgres:
            postgres.execute(f"ALTER TABLE {schema}.ducklake_column DISABLE ROW LEVEL SECURITY")
    reader("CALL ducklake_flush_inlined_data('config_limited',table_name=>'layout_flush')")
    assert writer("SELECT amount FROM config_writer.layout_flush") == "29"

    writer("CREATE TABLE config_writer.mapped_merge(id BIGINT, amount BIGINT)")
    for start in (0, 10):
        path = root / f"mapped-input-{start}.parquet"
        writer(
            f"COPY (SELECT range AS id,100+range AS amount FROM range({start},{start+10})) "
            f"TO {literal(path)} (FORMAT PARQUET)"
        )
        writer(
            f"CALL ducklake_add_data_files('config_writer','mapped_merge',{literal(path)})"
        )
    with backend.connect() as postgres:
        assert postgres.execute(
            f"SELECT count(*) AS n FROM {schema}.ducklake_data_file d "
            f"JOIN {schema}.ducklake_table t USING (table_id) "
            "WHERE t.table_name='mapped_merge' AND d.end_snapshot IS NULL AND d.mapping_id IS NOT NULL"
        ).fetchone()["n"] == 2
    # A normal scan warms the name mapping. Compaction nevertheless verifies the mapping
    # in its own unfiltered metadata scope before any file is written.
    assert reader("SELECT sum(amount) FROM config_limited.mapped_merge") == "2190"
    with backend.connect() as postgres:
        postgres.execute(f"ALTER TABLE {schema}.ducklake_name_mapping ENABLE ROW LEVEL SECURITY")
        postgres.execute(
            f"CREATE POLICY maintenance_mapping ON {schema}.ducklake_name_mapping FOR SELECT "
            "TO r6_limited_options USING (true)"
        )
    try:
        reader(
            "CALL ducklake_merge_adjacent_files('config_limited','mapped_merge')",
            "row-level security policy",
        )
        reader(
            "ALTER TABLE config_limited.mapped_merge ALTER COLUMN amount SET NOT NULL",
            "row-level security policy",
        )
        assert writer("SELECT sum(amount) FROM config_writer.mapped_merge") == "2190"
    finally:
        with backend.connect() as postgres:
            postgres.execute(f"ALTER TABLE {schema}.ducklake_name_mapping DISABLE ROW LEVEL SECURITY")
    reader("CALL ducklake_merge_adjacent_files('config_limited','mapped_merge')")
    assert writer("SELECT sum(amount) FROM config_writer.mapped_merge") == "2190"
    with backend.connect() as postgres:
        assert postgres.execute(
            f"SELECT count(*) AS n FROM {schema}.ducklake_data_file d "
            f"JOIN {schema}.ducklake_table t USING (table_id) "
            "WHERE t.table_name='mapped_merge' AND d.end_snapshot IS NULL"
        ).fetchone()["n"] == 1

    # A complete guarded lookup must supersede the ordinary schema cached
    # during a previous policy-visible read. The resulting DDL entry lives
    # beyond the validating statement, including later local ALTERs.
    writer("CREATE TABLE config_writer.constraint_schema(id BIGINT, amount BIGINT)")
    writer("INSERT INTO config_writer.constraint_schema VALUES (1,29)")
    with backend.connect() as postgres:
        table_id = postgres.execute(
            f"SELECT table_id FROM {schema}.ducklake_table WHERE table_name='constraint_schema' AND end_snapshot IS NULL"
        ).fetchone()["table_id"]
        postgres.execute(f"ALTER TABLE {schema}.ducklake_column ENABLE ROW LEVEL SECURITY")
        postgres.execute(
            f"CREATE POLICY constraint_columns ON {schema}.ducklake_column FOR SELECT "
            f"TO r6_limited_options USING (table_id <> {table_id} OR column_name <> 'amount')"
        )
    try:
        assert reader("SELECT id FROM config_limited.constraint_schema") == "1"
    finally:
        with backend.connect() as postgres:
            postgres.execute(f"ALTER TABLE {schema}.ducklake_column DISABLE ROW LEVEL SECURITY")
    reader("BEGIN")
    reader("COMMENT ON TABLE config_limited.constraint_schema IS 'validated descriptor'")
    reader("ALTER TABLE config_limited.constraint_schema ALTER COLUMN amount SET NOT NULL")
    assert reader("SELECT amount FROM config_limited.constraint_schema") == "29"
    reader("ALTER TABLE config_limited.constraint_schema RENAME COLUMN amount TO total")
    reader("ALTER TABLE config_limited.constraint_schema RENAME TO constraint_schema_intermediate")
    reader("ALTER TABLE config_limited.constraint_schema_intermediate RENAME TO constraint_schema_final")
    reader("COMMIT")
    assert writer("SELECT total FROM config_writer.constraint_schema_final") == "29"
    writer("INSERT INTO config_writer.constraint_schema_final VALUES (2,NULL)", "NOT NULL constraint")
    with backend.connect() as postgres:
        assert postgres.execute(
            f"SELECT table_name FROM {schema}.ducklake_table WHERE table_id=%s AND end_snapshot IS NULL",
            (table_id,),
        ).fetchall() == [{"table_name": "constraint_schema_final"}]

    # A mapping created in this same DuckLake transaction is already owned by
    # the transaction and must not be looked up in the committed metadata.
    mapped_local = root / "mapped-local-input.parquet"
    writer(f"COPY (SELECT 1::BIGINT AS id, 29::BIGINT AS amount) TO {literal(mapped_local)} (FORMAT PARQUET)")
    writer("BEGIN")
    writer("CREATE TABLE config_writer.mapped_local(id BIGINT, amount BIGINT)")
    writer(f"CALL ducklake_add_data_files('config_writer','mapped_local',{literal(mapped_local)})")
    writer("ALTER TABLE config_writer.mapped_local ALTER COLUMN amount SET NOT NULL")
    writer("COMMIT")
    assert writer("SELECT amount FROM config_writer.mapped_local") == "29"

    # A table-local schema version can be shared by a different table's later
    # file layout. Whole-catalog compaction must not reuse the later catalog for
    # a historical source group and drop columns from old snapshots.
    writer("BEGIN")
    writer("CREATE TABLE config_writer.layout_merge_a(id BIGINT, amount BIGINT)")
    writer("CREATE TABLE config_writer.layout_merge_z(id BIGINT, amount BIGINT)")
    writer("COMMIT")
    for name in ("layout_merge_a", "layout_merge_z"):
        writer(
            f"CALL ducklake_set_option('config_writer','data_inlining_row_limit',0,table_name=>'{name}')"
        )
    writer("INSERT INTO config_writer.layout_merge_z VALUES (1,31)")
    writer("INSERT INTO config_writer.layout_merge_z VALUES (2,47)")
    with backend.connect() as postgres:
        historical = postgres.execute(
            f"SELECT max(snapshot_id) AS n FROM {schema}.ducklake_snapshot"
        ).fetchone()["n"]
    writer("ALTER TABLE config_writer.layout_merge_z DROP COLUMN amount")
    writer("INSERT INTO config_writer.layout_merge_a VALUES (1,11)")
    writer("INSERT INTO config_writer.layout_merge_a VALUES (2,13)")
    assert (
        writer(
            f"SELECT sum(amount) FROM config_writer.layout_merge_z AT (VERSION => {historical})"
        )
        == "78"
    )
    reader("CALL ducklake_merge_adjacent_files('config_limited')")
    assert (
        writer(
            f"SELECT sum(amount) FROM config_writer.layout_merge_z AT (VERSION => {historical})"
        )
        == "78"
    )
    assert writer("SELECT sum(amount) FROM config_writer.layout_merge_a") == "24"
    with backend.connect() as postgres:
        counts = postgres.execute(
            f"SELECT t.table_name,count(*) AS n FROM {schema}.ducklake_data_file d "
            f"JOIN {schema}.ducklake_table t USING (table_id) "
            "WHERE t.table_name IN ('layout_merge_a','layout_merge_z') "
            "AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL GROUP BY t.table_name "
            "ORDER BY t.table_name"
        ).fetchall()
        assert counts == [
            {"table_name": "layout_merge_a", "n": 1},
            {"table_name": "layout_merge_z", "n": 1},
        ], counts

    writer("CREATE TABLE config_writer.stats_rewrite(id BIGINT)")
    writer("INSERT INTO config_writer.stats_rewrite SELECT range FROM range(20)")
    writer("INSERT INTO config_writer.stats_rewrite VALUES (10000)")
    writer("DELETE FROM config_writer.stats_rewrite WHERE id < 19")
    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER TABLE {schema}.ducklake_file_column_stats ENABLE ROW LEVEL SECURITY"
        )
        postgres.execute(
            f"CREATE POLICY hide_rewrite_stats ON {schema}.ducklake_file_column_stats "
            "FOR SELECT TO r6_limited_options USING (false)"
        )
    files = set(directory.rglob("*.parquet"))
    reader(
        "CALL ducklake_rewrite_data_files('config_limited','stats_rewrite',delete_threshold=>0.5)",
        "Failed to read per-file column stats for rewrite",
    )
    assert writer("SELECT max(id) FROM config_writer.stats_rewrite") == "10000"
    assert set(directory.rglob("*.parquet")) == files

    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER TABLE {schema}.ducklake_file_column_stats DISABLE ROW LEVEL SECURITY"
        )
    reader("FAIL FLUSH FINALIZE config_limited")
    reader(
        "CALL ducklake_flush_inlined_data('config_limited',table_name=>'staged_existing')",
        "Injected PostgreSQL flush finalization failure",
    )
    assert set(directory.rglob("*.parquet")) == files
    assert writer("SELECT count(*) FROM config_writer.staged_existing") == "2"

    with backend.connect() as postgres:
        inline_name = postgres.execute(
            f"SELECT d.table_name FROM {schema}.ducklake_inlined_data_tables d "
            f"JOIN {schema}.ducklake_table t USING (table_id) "
            "WHERE t.table_name='staged_existing' AND t.end_snapshot IS NULL AND d.schema_version IS NOT NULL "
            "ORDER BY d.schema_version DESC LIMIT 1"
        ).fetchone()["table_name"]
        inline_table = pg_sql.Identifier(schema, inline_name)
        postgres.execute(
            pg_sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(inline_table)
        )
        postgres.execute(
            pg_sql.SQL(
                "CREATE POLICY flush_select ON {} FOR SELECT TO r6_limited_options USING (true)"
            ).format(inline_table)
        )
        postgres.execute(
            pg_sql.SQL(
                "CREATE POLICY flush_delete ON {} FOR DELETE TO r6_limited_options USING (false)"
            ).format(inline_table)
        )
    reader(
        "CALL ducklake_flush_inlined_data('config_limited',table_name=>'staged_existing')",
        "row-level security policy",
    )
    assert writer("SELECT count(*) FROM config_writer.staged_existing") == "2"
    with backend.connect() as postgres:
        postgres.execute(
            f"ALTER TABLE {schema}.ducklake_snapshot ENABLE ROW LEVEL SECURITY"
        )
        postgres.execute(
            f"CREATE POLICY hide_snapshot ON {schema}.ducklake_snapshot FOR SELECT "
            "TO r6_limited_options USING (snapshot_id <> 1)"
        )
    reader(
        "SELECT count(*) FROM ducklake_expire_snapshots('config_limited',dry_run=>true,versions=>[1])",
        "row-level security policy",
    )
    reader("DETACH config_limited")

    attach(reader, services.dsn, "config_read_only", directory, schema, snapshot)
    read_only_setting = literal("SELECT current_setting('transaction_read_only')")
    assert (
        reader(
            f"SELECT * FROM postgres_query('__ducklake_metadata_config_read_only',{read_only_setting})"
        )
        == "on"
    )
    reader(
        "CALL ducklake_set_option('config_read_only','parquet_version',2)",
        "Cannot update DuckLake options through a read-only attachment",
    )
    reader(
        "CALL ducklake_delete_orphaned_files('config_read_only',cleanup_all=>true)",
        "Cannot clean up DuckLake files through a read-only attachment",
    )
    reader(
        "CALL ducklake_expire_snapshots('config_read_only',versions=>[1])",
        "Cannot expire DuckLake snapshots through a read-only attachment",
    )
    assert orphan.exists()
    reader("DETACH config_read_only")
    writer("DETACH config_writer")


def search_checks(
    reader, writer, services, server, store, capture, source_dir, root, data
):
    expected_first = native_oracle(reader, "lake")
    writer("CREATE TABLE lake.neighbor(id BIGINT)")
    writer("INSERT INTO lake.neighbor VALUES (1)")
    writer(
        "CALL ducklake_set_option('lake','data_inlining_row_limit',16,table_name=>'items')"
    )
    before = describe(reader)
    assert before["snapshot_id"] > capture["snapshot_id"]
    assert before["file"] == capture["file"] and before["deleted_offsets"] == []
    with server.bound.backend.connect() as c:
        index = c.execute("SELECT key FROM objects WHERE role='index'").fetchone()[
            "key"
        ]

    completions = []

    def delete_during_range(key, _):
        if key != index:
            return
        store.on_range = None
        with server.bound.backend.connect() as c:
            pinned = c.execute(
                "SELECT count(*) AS n FROM refs WHERE kind='reader'"
            ).fetchone()["n"]
            assert pinned == 2, pinned
            view = c.execute(
                "SELECT b.identity FROM bound_readers b JOIN readers r ON b.reader=r.id "
                "WHERE NOT r.closed AND r.kind='attached_b'"
            ).fetchone()["identity"]
            assert "visible_source_rows" not in view and "row_ids" not in view["source"]
            assert view["source"]["native_file"] == before["file"]
            assert view["query"]["files"] == [{"file": before["file"], "deleted_offsets": []}]
        writer("DELETE FROM lake.items WHERE id=1170")
        completions.append(True)

    store.query_only = True
    store.on_range = delete_during_range
    held = json.loads(reader(native_search()))
    held_diagnostics = json.loads(held["diagnostics"])
    assert (
        completions and held["hits"] == expected_first and held["hits"][0]["id"] == 1170
    )
    assert held_diagnostics["snapshot_id"] == before["snapshot_id"]
    assert held_diagnostics["ducklake_table_id"] == capture["table"]["table_id"]
    assert held_diagnostics["ducklake_data_file_id"] == capture["file"]["id"]
    require_no_pins(server.bound.backend)
    after = describe(reader)
    assert (
        after["snapshot_id"] > before["snapshot_id"]
        and len(after["deleted_offsets"]) == 1
    ), after
    expected_after = native_oracle(reader, "lake")
    result = json.loads(reader(native_search()))
    diagnostic = json.loads(result["diagnostics"])
    assert result["hits"] == expected_after and all(
        hit["id"] != 1170 for hit in result["hits"]
    )
    assert diagnostic["snapshot_id"] == after["snapshot_id"]
    assert diagnostic["source_snapshot"] == capture["snapshot_id"]
    assert diagnostic["visible_rows"] == capture["file"]["rows"] - 1
    cold = len(store.ranges)
    assert cold > 0 and json.loads(reader(native_search())) == result
    assert len(store.ranges) == cold
    attach(
        reader,
        services.dsn,
        "historical_caps",
        source_dir,
        "NATIVE_META",
        after["snapshot_id"],
        read_only=True,
        metadata_type="POSTGRES",
    )
    alternate = describe(reader, "historical_caps")
    assert alternate["table"]["metadata_schema"] == "native_meta"
    assert alternate["deleted_offsets"] == after["deleted_offsets"]
    assert (
        json.loads(reader(native_search("historical_caps")))["hits"] == expected_after
    )
    assert len(store.ranges) == cold
    with server.bound.backend.connect() as c:
        c.execute("CREATE ROLE no_delete_access LOGIN")
        c.execute("GRANT USAGE ON SCHEMA native_meta TO no_delete_access")
        c.execute(
            "GRANT SELECT ON ALL TABLES IN SCHEMA native_meta TO no_delete_access"
        )
        deletion_table = f"ducklake_inlined_delete_{capture['table']['table_id']}"
        c.execute(
            f"REVOKE SELECT ON native_meta.{deletion_table} FROM no_delete_access"
        )
    attach(
        reader,
        services.dsn.replace("user=r6", "user=no_delete_access"),
        "restricted",
        source_dir,
        "native_meta",
        read_only=True,
    )
    reader(native_search("restricted"), "permission denied")
    assert len(store.ranges) == cold
    with server.bound.backend.connect() as c:
        c.execute(f"GRANT SELECT ON native_meta.{deletion_table} TO no_delete_access")
        c.execute("CREATE TABLE native_meta.ducklake_jobs(job_id BIGINT)")
        c.execute("ALTER TABLE native_meta.ducklake_jobs ENABLE ROW LEVEL SECURITY")
        c.execute("GRANT SELECT ON native_meta.ducklake_jobs TO no_delete_access")
        c.execute(
            "CREATE POLICY jobs_reader ON native_meta.ducklake_jobs "
            "FOR SELECT TO no_delete_access USING (true)"
        )
        c.execute("ALTER TABLE native_meta.ducklake_column ENABLE ROW LEVEL SECURITY")
        c.execute(
            "CREATE POLICY visible_columns ON native_meta.ducklake_column "
            "FOR SELECT TO no_delete_access USING (column_name <> 'payload')"
        )
    # Ordinary and verified capture schemas must not share an ObjectCache entry.
    attach(
        reader,
        services.dsn.replace("user=r6", "user=no_delete_access"),
        "metadata_refresh",
        source_dir,
        "native_meta",
        read_only=True,
    )
    assert reader("SELECT count(*) FROM metadata_refresh.items") == str(
        capture["file"]["rows"] - 1
    )
    reader(native_search("metadata_refresh"), "require unfiltered DuckLake metadata")
    with server.bound.backend.connect() as c:
        c.execute("ALTER TABLE native_meta.ducklake_column DISABLE ROW LEVEL SECURITY")
    # The same ordinary attachment now has complete metadata; its native read must work
    # without recreating the connection or being affected by an unrelated business table.
    assert json.loads(reader(native_search("metadata_refresh")))["hits"] == expected_after
    assert len(store.ranges) == cold
    # A verified cache entry must not outlive a change to its effective PostgreSQL grants.
    with server.bound.backend.connect() as c:
        c.execute("REVOKE SELECT ON native_meta.ducklake_column FROM no_delete_access")
    reader(native_search("metadata_refresh"), "permission denied")
    with server.bound.backend.connect() as c:
        c.execute("GRANT SELECT ON native_meta.ducklake_column TO no_delete_access")
    assert json.loads(reader(native_search("metadata_refresh")))["hits"] == expected_after
    assert len(store.ranges) == cold

    # Capture must not change how an ordinary SQL branch reads its own inline relation.
    writer("CREATE TABLE lake.inline_policy_probe(id BIGINT)")
    writer("CALL ducklake_set_option('lake','data_inlining_row_limit',16,table_name=>'inline_policy_probe')")
    writer("INSERT INTO lake.inline_policy_probe VALUES (1),(2)")
    with server.bound.backend.connect() as c:
        inline = c.execute(
            "SELECT d.table_name FROM native_meta.ducklake_inlined_data_tables d "
            "JOIN native_meta.ducklake_table t USING(table_id) "
            "WHERE t.table_name='inline_policy_probe' AND t.end_snapshot IS NULL"
        ).fetchone()["table_name"]
        physical = pg_sql.Identifier("native_meta", inline)
        c.execute(pg_sql.SQL("GRANT SELECT ON {} TO no_delete_access").format(physical))
        c.execute(pg_sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(physical))
        c.execute(pg_sql.SQL("CREATE POLICY ordinary_inline_read ON {} FOR SELECT TO no_delete_access USING (true)").format(physical))
    assert reader(
        "WITH captured AS MATERIALIZED (SELECT attachment FROM "
        "ducklake_vortex_remote_source('metadata_refresh','main','items')) "
        "SELECT sum(p.id) FROM captured c CROSS JOIN metadata_refresh.inline_policy_probe p "
        "WHERE length(c.attachment)>0"
    ) == "3"
    with server.bound.backend.connect() as c:
        c.execute("DROP TABLE native_meta.ducklake_jobs")
        c.execute(f"ALTER TABLE native_meta.{deletion_table} ENABLE ROW LEVEL SECURITY")
        c.execute(
            f"CREATE POLICY hide_deletions ON native_meta.{deletion_table} "
            "FOR SELECT TO no_delete_access USING (false)"
        )
    reader(native_search("restricted"), "require unfiltered DuckLake metadata")
    assert len(store.ranges) == cold
    reader(native_search(index="unregistered"), "UNBOUND_DUCKLAKE_INDEX")
    require_no_pins(server.bound.backend)

    attach(
        reader,
        services.dsn,
        "history",
        source_dir,
        "native_meta",
        before["snapshot_id"],
    )
    historical = json.loads(reader(native_search("history")))
    assert (
        historical["hits"] == expected_first
        and json.loads(historical["diagnostics"]) == held_diagnostics
    )
    attach(reader, services.dsn, "other", root / "other-data", "different_meta")
    create_table(reader, "other", data, 128)
    assert (
        describe(reader, "other")["table"]["table_uuid"]
        != capture["table"]["table_uuid"]
    )
    reader(native_search("other"), "UNBOUND_DUCKLAKE_INDEX")
    reader("BEGIN")
    reader(native_search(), "autocommit")
    reader("ROLLBACK")
    count = len(store.ranges)
    require_no_pins(server.bound.backend)
    return {
        "status": "passed",
        "source_snapshot": capture["snapshot_id"],
        "held_snapshot": before["snapshot_id"],
        "post_delete_snapshot": after["snapshot_id"],
        "table_uuid": capture["table"]["table_uuid"],
        "data_file_id": capture["file"]["id"],
        "source_rows": capture["file"]["rows"],
        "origin_ranges": count,
        "warm_ranges": 0,
    }


def append_mixed(writer):
    vector = row(1170)["embedding"]
    plus_one = [vector[0] + 1, *vector[1:]]
    plus_two = [vector[0] + 2, *vector[1:]]
    far = [vector[0] + 100, *vector[1:]]
    writer(
        "INSERT INTO lake.items SELECT i,"
        f"CASE i WHEN 5000 THEN {plus_one} WHEN 5001 THEN {plus_two} ELSE {vector} END::FLOAT[],"
        f"CASE WHEN i<5002 THEN {literal(CATEGORY)} ELSE 'green' END,'fresh-'||i FROM range(5000,5100)t(i)"
    )
    writer(
        f"INSERT INTO lake.items VALUES (6000,{vector},{literal(CATEGORY)},'original-tail'),"
        f"(6001,{plus_two},{literal(CATEGORY)},NULL),"
        f"(6002,{vector},'masked',repeat('private',150000)),"
        f"(6003,{far},{literal(CATEGORY)},repeat('private',150000)),"
        f"(6099,{vector},'t-only','published via metadata')"
    )


def check_literal_inline_tail(reader, backend, table_id, snapshot_id):
    literal_name = "r6_tail_{SNAPSHOT_ID}"
    literal_table = pg_sql.Identifier("native_meta", literal_name)
    decoy = pg_sql.Identifier("native_meta", f"r6_tail_{snapshot_id}")
    with backend.connect() as postgres:
        rows = postgres.execute(
            "SELECT table_name FROM native_meta.ducklake_inlined_data_tables WHERE table_id=%s",
            (table_id,),
        ).fetchall()
        assert len(rows) == 1, rows
        original_name = rows[0]["table_name"]
        with postgres.transaction():
            postgres.execute(
                pg_sql.SQL("ALTER TABLE {} RENAME TO {}").format(
                    pg_sql.Identifier("native_meta", original_name),
                    pg_sql.Identifier(literal_name),
                )
            )
            postgres.execute(
                pg_sql.SQL("CREATE TABLE {} (LIKE {})").format(decoy, literal_table)
            )
            postgres.execute(
                "UPDATE native_meta.ducklake_inlined_data_tables SET table_name=%s "
                "WHERE table_id=%s AND table_name=%s",
                (literal_name, table_id, original_name),
            )
        try:
            result = json.loads(reader(native_search(category="t-only")))
            assert [(hit["id"], hit["payload"]) for hit in result["hits"]] == [
                (6099, "published via metadata")
            ]
            # The initial table layout need not have a separate schema-version entry.
            history = postgres.execute(
                "SELECT begin_snapshot,schema_version,table_id FROM native_meta.ducklake_schema_versions "
                "WHERE table_id=%s",
                (table_id,),
            ).fetchall()
            assert history
            postgres.execute(
                "DELETE FROM native_meta.ducklake_schema_versions WHERE table_id=%s",
                (table_id,),
            )
            try:
                initial = json.loads(reader(native_search(category="t-only")))
                assert initial["hits"] == result["hits"]
            finally:
                for entry in history:
                    postgres.execute(
                        "INSERT INTO native_meta.ducklake_schema_versions VALUES (%s,%s,%s)",
                        (entry["begin_snapshot"], entry["schema_version"], entry["table_id"]),
                    )
        finally:
            with postgres.transaction():
                postgres.execute(pg_sql.SQL("DROP TABLE {}").format(decoy))
                postgres.execute(
                    pg_sql.SQL("ALTER TABLE {} RENAME TO {}").format(
                        literal_table, pg_sql.Identifier(original_name)
                    )
                )
                postgres.execute(
                    "UPDATE native_meta.ducklake_inlined_data_tables SET table_name=%s "
                    "WHERE table_id=%s AND table_name=%s",
                    (original_name, table_id, literal_name),
                )


def check_tail_capture_budgets(reader, writer, services, store, source_dir):
    dsn = make_conninfo(services.dsn, options="-c log_statement=all")
    attach(reader, dsn, "tail_budget", source_dir, "native_meta", read_only=True)
    writer(
        "CALL ducklake_set_option('lake','data_inlining_row_limit',2048,table_name=>'items')"
    )

    def reject_before_projection(error, probe, table="items"):
        mark = len(store.ranges)
        with (services.root / "postgres.log").open() as log:
            log.seek(0, os.SEEK_END)
            reader(native_search("tail_budget", table=table), error)
            copies = [
                entry
                for entry in log
                if "COPY (" in entry
                and "ducklake_inlined_data_" in entry
                and "ducklake_inlined_data_tables" not in entry
            ]
        assert len(store.ranges) == mark
        assert not any(" AS col1" in entry for entry in copies), copies
        assert any(probe in entry and "AS row_bytes" in entry for entry in copies), (
            copies
        )
        return copies

    for row_count, category, error, probe in (
        (
            65,
            "repeat('x',65536)",
            "DuckLake T exceeds its capture byte budget",
            "octet_length(",
        ),
        (
            1025,
            "'short'",
            "DuckLake T exceeds its row or vector byte budget",
            "LIMIT 1025",
        ),
    ):
        writer(
            "INSERT INTO lake.items SELECT i,[i::FLOAT,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"
            f"{category},'tail budget' FROM range(20000,{20000 + row_count})t(i)"
        )
        reject_before_projection(error, probe)
        writer("DELETE FROM lake.items WHERE id >= 20000")

    writer(
        "INSERT INTO lake.items SELECT i,[i::FLOAT,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"
        "repeat(chr(1),65536),'escaped tail category' FROM range(20000,20032)t(i)"
    )
    escaped = json.loads(reader(native_search("tail_budget", category="t-only")))
    assert [hit["id"] for hit in escaped["hits"]] == [6099]
    assert json.loads(escaped["diagnostics"])["routes"]["t_visible_rows"] >= 32
    writer("DELETE FROM lake.items WHERE id >= 20000")

    writer(
        "CALL ducklake_set_option('lake','data_inlining_row_limit',16,table_name=>'items')"
    )

    writer(
        "CREATE TABLE lake.tail_history(id BIGINT, embedding FLOAT[], category VARCHAR, payload VARCHAR)"
    )
    writer(
        "CALL ducklake_set_option('lake','data_inlining_row_limit',2048,table_name=>'tail_history')"
    )
    vector = row(1170)["embedding"]
    insert = (
        "INSERT INTO lake.tail_history(id,embedding,category,payload) "
        f"SELECT i,{vector}::FLOAT[],'short','tail budget' FROM range"
    )
    writer(f"{insert}(0,600)t(i)")
    writer("ALTER TABLE lake.tail_history ADD COLUMN marker BIGINT")
    writer(f"{insert}(600,1200)t(i)")
    writer(
        "CALL ducklake_set_option('lake','experimental_data_file_format','vortex',table_name=>'tail_history')"
    )
    writer(
        "CALL ducklake_set_option('lake','data_inlining_row_limit',0,table_name=>'tail_history')"
    )
    writer(f"{insert}(1200,1328)t(i)")
    copies = reject_before_projection(
        "DuckLake T exceeds its row or vector byte budget",
        "LIMIT 1025",
        table="tail_history",
    )
    assert len(copies) >= 3, copies


def check_renamed_inline_tail(args, writer, services, store, source_dir, root, socket):
    writer(
        "CREATE TABLE lake.tail_rename(id BIGINT, old_embedding FLOAT[], category VARCHAR, payload VARCHAR)"
    )
    writer("ALTER TABLE lake.tail_rename RENAME COLUMN old_embedding TO embedding")
    writer(
        "CALL ducklake_set_option('lake','experimental_data_file_format','vortex',table_name=>'tail_rename')"
    )
    vector = row(1170)["embedding"]
    writer(
        f"INSERT INTO lake.tail_rename SELECT i,{vector}::FLOAT[],'short','base' FROM range(128)t(i)"
    )
    writer(
        "CALL ducklake_set_option('lake','data_inlining_row_limit',16,table_name=>'tail_rename')"
    )
    writer(f"INSERT INTO lake.tail_rename VALUES (200,{vector},'short','after rename')")

    writer("CREATE TABLE lake.tail_rename_companion(id BIGINT)")
    writer(
        "CALL ducklake_set_option('lake','data_inlining_row_limit',16,table_name=>'tail_rename_companion')"
    )
    writer("BEGIN")
    writer("ALTER TABLE lake.tail_rename RENAME COLUMN embedding TO old_embedding")
    writer("INSERT INTO lake.tail_rename_companion VALUES (1)")
    writer(
        f"INSERT INTO lake.tail_rename VALUES (201,{vector},'short','during rename')"
    )
    writer("COMMIT")
    writer("ALTER TABLE lake.tail_rename RENAME COLUMN old_embedding TO embedding")

    with sql_client(
        args.driver, socket, root / "tail-rename-cache", args.postgres_extension
    ) as cold:
        attach(cold, services.dsn, "lake", source_dir, "native_meta")
        mark = len(store.ranges)
        cold(native_search(table="tail_rename"), "UNBOUND_DUCKLAKE_INDEX")
        assert len(store.ranges) == mark


def check_f_projection_budgets(reader, writer):
    vector = row(1170)["embedding"]
    # Separate writes above the inline threshold produce two F files. Each
    # fits by itself. Eighteen hits require both files and still fit together.
    for start in (30000, 30017):
        writer(
            f"INSERT INTO lake.items SELECT i,{vector}::FLOAT[],'ranked-budget',repeat('payload',90000) "
            f"FROM range({start},{start + 17})t(i)"
        )
    assert reader(
        "SELECT sum(length(payload)) FROM ducklake_vortex_search("
        f"'lake','main','items','knn',{vector}::FLOAT[],18,category:='ranked-budget')"
    ) == str(18 * 630000)
    reader(
        native_search(category="ranked-budget", k=64), "DUCKLAKE_RANKED_BUSINESS_BUDGET"
    )
    writer("DELETE FROM lake.items WHERE id >= 30000")
    writer(
        "INSERT INTO lake.items SELECT i,CASE WHEN i=30000 THEN "
        f"list_append({vector}::FLOAT[],1::FLOAT) ELSE {vector}::FLOAT[] END,'vector-width','probe' "
        "FROM range(30000,30017)t(i)"
    )
    reader(native_search(category="vector-width"), "Index vector dimension mismatch")
    writer("DELETE FROM lake.items WHERE id >= 30000")
    writer(
        "INSERT INTO lake.items SELECT i,CASE WHEN i=30008 THEN "
        f"list_resize({vector}::FLOAT[],65536,0::FLOAT) ELSE {vector}::FLOAT[] END,"
        "CASE WHEN i=30008 THEN 'skipped-width' ELSE 'bounded-width' END,'gap' "
        "FROM range(30000,30017)t(i)"
    )
    bounded = json.loads(reader(native_search(category="bounded-width")))
    assert len(bounded["hits"]) == 5 and all(hit["id"] != 30008 for hit in bounded["hits"])
    reader(native_search(category="skipped-width"), "Index vector dimension mismatch")
    writer("DELETE FROM lake.items WHERE id >= 30000")


def check_mixed(
    args, writer, services, backend, server, store, capture, source_dir, root, socket
):
    append_mixed(writer)
    with backend.connect() as c:
        index = c.execute("SELECT key FROM objects WHERE role='index'").fetchone()[
            "key"
        ]
        written = c.execute(
            "SELECT path,path_is_relative,record_count FROM native_meta.ducklake_data_file "
            "WHERE table_id=%s AND data_file_id<>%s AND end_snapshot IS NULL",
            (capture["table"]["table_id"], capture["file"]["id"]),
        ).fetchall()
    assert len(written) == 1 and written[0]["record_count"] == 100, written
    with sql_client(
        args.driver, socket, root / "disabled-fs-cache", args.postgres_extension
    ) as policy:
        policy(
            f"ATTACH {literal('ducklake:postgres:' + services.dsn)} AS lake "
            f"(DATA_PATH {literal(source_dir.resolve())}, METADATA_SCHEMA 'native_meta', OVERRIDE_DATA_PATH true)"
        )
        policy("SET disabled_filesystems='LocalFileSystem'")
        mark = len(store.ranges)
        policy(
            native_search(),
            "File system LocalFileSystem has been disabled by configuration",
        )
        assert len(store.ranges) == mark
    fresh = Path(written[0]["path"])
    if written[0]["path_is_relative"]:
        fresh = Path(capture["file"]["uri"]).parent / fresh
    moved = fresh.with_suffix(".held-fd")

    with sql_client(
        args.driver, socket, root / "admission-cache", args.postgres_extension
    ) as admission_reader:
        attach(admission_reader, services.dsn, "lake", source_dir, "native_meta")
        oracle = native_oracle(admission_reader, "lake")
        original_capture = server.attached.capture_attachment
        admitted = []

        def remove_at_admission(*args):
            original_capture(*args)
            fresh.rename(moved)
            admitted.append(True)

        try:
            with patch.object(
                server.attached, "capture_attachment", remove_at_admission
            ):
                held = json.loads(admission_reader(native_search()))
            assert admitted and held["hits"] == oracle, held
        finally:
            if moved.exists():
                moved.rename(fresh)
        require_no_pins(backend)

        fresh.rename(moved)
        mark = len(store.ranges)
        try:
            admission_reader(native_search(), "DUCKLAKE_F_UNAVAILABLE")
            assert len(store.ranges) == mark
            require_no_pins(backend)
        finally:
            moved.rename(fresh)

    completed = []

    def mutate_after_candidate_capture(key, _):
        if key != index:
            return
        store.on_range = None
        with backend.connect() as c:
            capture_row = c.execute(
                "SELECT b.identity FROM bound_readers b JOIN readers r ON b.reader=r.id "
                "WHERE NOT r.closed AND r.kind='attached_b'"
            ).fetchone()["identity"]["query"]
            assert len(capture_row["files"]) == 2 and capture_row["tail_rows"] == 5
        writer("BEGIN")
        writer("UPDATE lake.items SET payload='updated-tail' WHERE id=6000")
        writer("DELETE FROM lake.items WHERE id=5000")
        writer("COMMIT")
        # Simulate the native path disappearing after the mixed query opened it.
        fresh.rename(moved)
        completed.append(capture_row["snapshot_id"])

    with sql_client(
        args.driver, socket, root / "mixed-cache", args.postgres_extension
    ) as reader:
        attach(reader, services.dsn, "lake", source_dir, "native_meta")
        oracle = native_oracle(reader, "lake")
        store.on_range = mutate_after_candidate_capture
        try:
            held = json.loads(reader(native_search()))
        finally:
            if moved.exists():
                moved.rename(fresh)
        report = json.loads(held["diagnostics"])
        routes = report["routes"]
        assert completed == [report["snapshot_id"]]
        assert held["hits"] == oracle, held
        assert [hit["id"] for hit in held["hits"][:4]] == [6000, 5000, 5001, 6001]
        assert held["hits"][0]["payload"] == "original-tail"
        assert routes == {
            "b_eligible_rows": 962,
            "b_candidates": 5,
            "b_ranked_rows": 1,
            "f_files": 1,
            "f_visible_rows": 100,
            "f_eligible_rows": 2,
            "f_ranked_rows": 2,
            "t_visible_rows": 5,
            "t_eligible_rows": 3,
            "t_ranked_rows": 2,
        }, routes
        assert any(hit["id"] < 5000 for hit in held["hits"])
        require_no_pins(backend)
        updated = json.loads(reader(native_search()))
        updated_report = json.loads(updated["diagnostics"])
        assert updated["hits"] == native_oracle(reader, "lake")
        assert updated["hits"][0]["payload"] == "updated-tail"
        assert all(hit["id"] != 5000 for hit in updated["hits"])
        assert updated_report["snapshot_id"] > report["snapshot_id"]
        assert updated_report["routes"]["f_visible_rows"] == 99
        mark = len(store.ranges)
        assert (
            json.loads(reader(native_search())) == updated and len(store.ranges) == mark
        )
        attach(
            reader,
            services.dsn,
            "mixed_history",
            source_dir,
            "native_meta",
            report["snapshot_id"],
        )
        assert json.loads(reader(native_search("mixed_history"))) == held
        t_only = json.loads(reader(native_search(category="t-only")))
        assert [hit["id"] for hit in t_only["hits"]] == [6099]
        check_literal_inline_tail(
            reader, backend, capture["table"]["table_id"], updated_report["snapshot_id"]
        )
        vector = [200000.0] * 16
        writer(
            f"INSERT INTO lake.items VALUES (6999,{vector},repeat('x',65537),'long category')"
        )
        assert json.loads(reader(native_search()))["hits"] == updated["hits"]
        assert (
            reader(
                "SELECT length(category) FROM ducklake_vortex_search("
                f"'lake','main','items','knn',{vector}::FLOAT[],1)"
            )
            == "65537"
        )
        writer("DELETE FROM lake.items WHERE id=6999")
        check_renamed_inline_tail(
            args, writer, services, store, source_dir, root, socket
        )
        check_tail_capture_budgets(reader, writer, services, store, source_dir)
        check_f_projection_budgets(reader, writer)
        writer(
            "INSERT INTO lake.items SELECT i,[i::FLOAT,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],'green','budget' "
            "FROM range(10000,18193)t(i)"
        )
        mark = len(store.ranges)
        reader(native_search(), "DUCKLAKE_F_BUDGET")
        assert len(store.ranges) == mark
        require_no_pins(backend)
        return {
            "before_delete": report,
            "after_delete": updated_report,
            "warm_ranges": 0,
        }


def check_historical_inline_defaults(args, writer, services, server, store, data, root):
    vector = row(1170)["embedding"]
    for mode in ("value", "null", "oversized", "promoted", "transitive"):
        catalog = f"inline_initial_{mode}"
        directory = root / f"{catalog}-data"
        schema = f"{catalog}_meta"
        attach(writer, services.dsn, catalog, directory, schema)
        category = f"legacy-{mode}"
        if mode == "promoted":
            value = "promoted tail"
            second_vector = vector.copy()
            second_vector[1] += 1.0
            writer(f"CREATE TABLE {catalog}.items(id INTEGER, embedding SMALLINT[], category VARCHAR, payload VARCHAR)")
            writer(f"CALL ducklake_set_option('{catalog}','data_inlining_row_limit',16,table_name=>'items')")
            # Both narrow physical IDs are fetched in the same ranked batch.
            writer(f"INSERT INTO {catalog}.items VALUES "
                   f"(9000,{vector}::SMALLINT[],{literal(category)},{literal(value)}),"
                   f"(-9010,{second_vector}::SMALLINT[],{literal(category)},'second promoted')")
            writer(f"ALTER TABLE {catalog}.items ALTER COLUMN id SET DATA TYPE BIGINT")
            writer(f"ALTER TABLE {catalog}.items ALTER COLUMN embedding SET DATA TYPE FLOAT[]")
        elif mode == "transitive":
            value = "transitive tail"
            boolean_vector = [component % 2 == 0 for component in range(16)]
            expected_transitive_vector = [float(component) for component in boolean_vector]
            writer(f"CREATE TABLE {catalog}.items(id BOOLEAN, embedding BOOLEAN[], category VARCHAR, payload VARCHAR)")
            writer(f"CALL ducklake_set_option('{catalog}','data_inlining_row_limit',16,table_name=>'items')")
            writer(f"INSERT INTO {catalog}.items VALUES (true,{boolean_vector}::BOOLEAN[],{literal(category)},{literal(value)})")
            # The final type need not be the common type of the original and
            # final representations; every intermediate DDL step was valid.
            writer(f"ALTER TABLE {catalog}.items ALTER COLUMN id SET DATA TYPE INTEGER")
            writer(f"ALTER TABLE {catalog}.items ALTER COLUMN id SET DATA TYPE BIGINT")
            writer(f"ALTER TABLE {catalog}.items ALTER COLUMN embedding SET DATA TYPE INTEGER[]")
            writer(f"ALTER TABLE {catalog}.items ALTER COLUMN embedding SET DATA TYPE FLOAT[]")
        else:
            writer(f"CREATE TABLE {catalog}.items(embedding FLOAT[])")
            writer(f"CALL ducklake_set_option('{catalog}','data_inlining_row_limit',16,table_name=>'items')")
            writer(f"INSERT INTO {catalog}.items VALUES ({vector}::FLOAT[])")
            if mode == "null":
                writer(f"ALTER TABLE {catalog}.items ADD COLUMN id BIGINT")
                writer(f"ALTER TABLE {catalog}.items ADD COLUMN category VARCHAR")
            else:
                writer(f"ALTER TABLE {catalog}.items ADD COLUMN id BIGINT DEFAULT 9000")
                writer(f"ALTER TABLE {catalog}.items ADD COLUMN category VARCHAR DEFAULT {literal(category)}")
            value = None
            if mode == "value":
                value = "original '猫"
            elif mode == "oversized":
                value = "x" * (1024 * 1024 + 1)
            default = "" if value is None else f" DEFAULT {literal(value)}"
            writer(f"ALTER TABLE {catalog}.items ADD COLUMN payload VARCHAR{default}")
        # The schema's current defaults can differ from the initial defaults
        # which apply to the historical inline layout.
        writer(f"ALTER TABLE {catalog}.items ALTER COLUMN id SET DEFAULT 9001")
        writer(f"ALTER TABLE {catalog}.items ALTER COLUMN category SET DEFAULT 'later-category'")
        writer(f"ALTER TABLE {catalog}.items ALTER COLUMN payload SET DEFAULT 'later-payload'")
        writer(f"CALL ducklake_set_option('{catalog}','experimental_data_file_format','vortex',table_name=>'items')")
        writer(f"CALL ducklake_set_option('{catalog}','data_inlining_row_limit',0,table_name=>'items')")
        writer(
            f"INSERT INTO {catalog}.items(id,embedding,category,payload) "
            f"SELECT id,embedding,category,payload FROM read_json({literal(data)},"
            "columns={id:'BIGINT',embedding:'FLOAT[]',category:'VARCHAR',payload:'VARCHAR'}) "
            "ORDER BY id LIMIT 128"
        )
        capture = describe(writer, catalog)
        assert capture["file"]["rows"] == 128
        publication = root / f"{catalog}-publication"
        publication.mkdir()
        with patch.object(store, "query_only", False):
            request, _, _ = stage_base(server.attached, capture, args.pack, publication, 0)
            assert server.attached.publish(*request, 1)["revision"] == 1
        # A B-only selection must not materialize any old inline payload,
        # even if its initial default exceeds the selected payload limit.
        assert len(json.loads(writer(native_search(catalog)))["hits"]) == 5
        if mode == "oversized":
            writer(native_search(catalog, category=category), "exceeds its byte budget")
        elif mode == "promoted":
            hits = json.loads(writer(native_search(catalog, category=category)))["hits"]
            assert [hit["id"] for hit in hits] == [9000, -9010], hits
            assert [hit["embedding"] for hit in hits] == [vector, second_vector]
            assert [hit["payload"] for hit in hits] == [value, "second promoted"]
            assert all(hit["category"] == category for hit in hits)
            ordinary = json.loads(writer(
                f"SELECT to_json(list(struct_pack(id:=id,category:=category,payload:=payload) ORDER BY id)) "
                f"FROM {catalog}.items WHERE category={literal(category)}"
            ))
            assert ordinary == [
                {key: hit[key] for key in ("id", "category", "payload")}
                for hit in sorted(hits, key=lambda hit: hit["id"])
            ]
        else:
            if mode == "null":
                search = (
                    "SELECT to_json(r) FROM ducklake_vortex_search_diagnostics("
                    f"'{catalog}','main','items','knn',{vector}::FLOAT[],1) r"
                )
                expected_id, expected_category, predicate = None, None, "id IS NULL"
            else:
                search = native_search(catalog, category=category)
                expected_id = 1 if mode == "transitive" else 9000
                expected_category, predicate = category, f"category={literal(category)}"
            hits = json.loads(writer(search))["hits"]
            assert len(hits) == 1 and hits[0]["id"] == expected_id
            assert hits[0]["category"] == expected_category and hits[0]["payload"] == value
            expected_vector = expected_transitive_vector if mode == "transitive" else vector
            assert hits[0]["embedding"] == expected_vector
            ordinary = json.loads(writer(
                f"SELECT to_json(struct_pack(id:=id,category:=category,payload:=payload)) "
                f"FROM {catalog}.items WHERE {predicate}"
            ))
            assert ordinary == {key: hits[0][key] for key in ("id", "category", "payload")}
        if mode == "value":
            writer(f"CALL ducklake_set_option('{catalog}','data_inlining_row_limit',16,table_name=>'items')")
            writer(f"INSERT INTO {catalog}.items(embedding) VALUES ({vector}::FLOAT[])")
            later = json.loads(writer(native_search(catalog, category="later-category")))["hits"]
            assert len(later) == 1 and later[0]["id"] == 9001 and later[0]["payload"] == "later-payload"
        writer(f"DETACH {catalog}")


def check_f_descriptor_delivery(args, writer, services, server, store, data, root, socket):
    alias = "descriptor_join"
    directory = root / "descriptor-join-data"
    schema = "descriptor_join_meta"
    attach(writer, services.dsn, alias, directory, schema)
    create_table(writer, alias, data, 128)
    capture = describe(writer, alias)
    publication = root / "descriptor-join-publication"
    publication.mkdir()
    with patch.object(store, "query_only", False):
        request, _, _ = stage_base(server.attached, capture, args.pack, publication, 0)
        assert server.attached.publish(*request, 1)["revision"] == 1

    vector = row(1170)["embedding"]
    for file in range(16):
        start = 1000 + file * 20
        writer(
            f"INSERT INTO {alias}.items SELECT i,{vector}::FLOAT[],"
            f"CASE WHEN i%2=0 THEN {literal(CATEGORY)} ELSE 'green' END,'fresh' "
            f"FROM range({start},{start+20})t(i)"
        )
    with sql_client(
        args.driver, socket, root / "descriptor-join-cache", args.postgres_extension
    ) as reader:
        attach(reader, services.dsn, alias, directory, schema)
        reader("SET threads=1")
        reader("SET disabled_optimizers='common_subplan'")
        report = json.loads(reader(native_search(alias)))
        assert json.loads(report["diagnostics"])["routes"]["f_files"] == 16
        first = (
            f"ducklake_vortex_search('{alias}','main','items','knn',"
            f"{vector}::FLOAT[],5, category:={literal(CATEGORY)})"
        )
        second = (
            f"ducklake_vortex_search('{alias}','main','items','knn',"
            f"{vector}::FLOAT[],5, category:='green')"
        )
        # Each scan reserves 17 descriptors during materialization, so it must not hold
        # the reservation for a subsequent EOF while the other input is being scanned.
        assert (
            reader(f"SELECT count(*) FROM {first} a POSITIONAL JOIN {second} b") == "5"
        )
    require_no_pins(server.bound.backend)


def check_previous_layout(services, store, capture):
    # In an isolated catalog, simulate the last layout's version marker
    # before admitting any operation that could mix the two formats.
    backend = Backend(services.dsn, "r6_expanded_offsets", store)
    backend.initialize(str(uuid4()), str(uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    catalog = AttachedCatalog(backend, metadata)
    data = Path(capture["file"]["uri"]).read_bytes()
    with backend.connect() as c:
        c.execute("ALTER TABLE typed_catalog DROP CONSTRAINT typed_catalog_layout_check")
        c.execute("UPDATE typed_catalog SET layout=2 WHERE singleton")
        for method, arguments in (
            (catalog.register_attachment, (capture, "knn", 16, "old-base", data, 1)),
            (catalog.open_session, (str(uuid4()), str(uuid4()))),
            (catalog.expire_native, (capture["table"]["table_uuid"], "old-base", 1)),
        ):
            try:
                method(*arguments)
            except MetadataError as error:
                assert str(error) == "UNSUPPORTED_TYPED_LAYOUT"
            else:
                raise AssertionError(f"Layout 2 accepted {method.__name__}")
        assert not c.execute(
            "SELECT EXISTS(SELECT 1 FROM bound_tables) OR EXISTS(SELECT 1 FROM units) "
            "OR EXISTS(SELECT 1 FROM refs) AS changed"
        ).fetchone()["changed"]
    require_no_pins(backend)


def exercise(args, services):
    store = AuditedObjects(services.root_client, services.bucket, "attached-b/")
    backend = Backend(services.dsn, "r6_attached_b", store)
    backend.initialize(str(uuid4()), str(uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    root = args.output_dir
    path = root / "b.sock"
    service_file = root / "pg-service.conf"
    source_dir = Path(os.path.relpath(root / "native-data"))
    data = root / "rows.jsonl"
    with data.open("w") as out:
        for number in range(3072):
            record = row(number)
            out.write(json.dumps({key: record[key] for key in PROJECTION}) + "\n")
    with RemoteSearchServer(path, BoundCatalog(backend, metadata)) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            reader_pid = []
            with (
                sql_client(
                    args.driver,
                    path,
                    root / "cache",
                    args.postgres_extension,
                    interrupt_pid=reader_pid,
                    extra_env={
                        "PGSERVICEFILE": str(service_file),
                        "PGCONNECT_TIMEOUT": "2",
                    },
                ) as reader,
                sql_client(
                    args.driver, path, root / "unused-cache", args.postgres_extension
                ) as writer,
            ):
                reader("LOAD parquet")
                reader("SET GLOBAL pg_staleness_query_enabled=true")
                writer("LOAD parquet")
                attach(writer, services.dsn, "lake", source_dir, "native_meta")
                create_table(writer, "lake", data, 3072, mixed_case=True)
                with backend.connect() as c:
                    files = c.execute(
                        "SELECT file_format,record_count FROM native_meta.ducklake_data_file"
                    ).fetchall()
                    assert files == [{"file_format": "vortex", "record_count": 3072}]
                    table = c.execute(
                        "SELECT table_id FROM native_meta.ducklake_table WHERE table_name='items'"
                    ).fetchone()
                    snapshot = c.execute(
                        "SELECT schema_version FROM native_meta.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1"
                    ).fetchone()
                    c.execute(
                        "CREATE TABLE native_meta.r6_empty_inline(begin_snapshot bigint,end_snapshot bigint)"
                    )
                    c.execute(
                        "INSERT INTO native_meta.ducklake_inlined_data_tables(table_id,table_name,schema_version) "
                        "VALUES(%s,'r6_empty_inline',%s)",
                        (table["table_id"], snapshot["schema_version"]),
                    )
                attach(reader, services.dsn, "lake", source_dir, "native_meta")
                capture = describe(reader)
                assert capture["file"]["rows"] == 3072
                assert Path(capture["file"]["uri"]).is_absolute()
                check_previous_layout(services, store, capture)
                with backend.connect() as c, c.transaction():
                    c.execute(
                        "DELETE FROM native_meta.ducklake_inlined_data_tables WHERE table_name='r6_empty_inline'"
                    )
                    c.execute("DROP TABLE native_meta.r6_empty_inline")
                assert describe(reader) == capture
                reader("SET threads=2")
                reader("SET disabled_optimizers='common_subplan'")
                source = "SELECT attachment FROM ducklake_vortex_remote_source('lake','main','items')"
                assert (
                    reader(f"SELECT count(*) FROM ({source} UNION ALL {source})") == "2"
                )
                reader("RESET disabled_optimizers")
                attach(
                    reader,
                    services.dsn,
                    "read_committed",
                    source_dir,
                    "native_meta",
                    isolation="READ COMMITTED",
                )
                reader(
                    native_search("read_committed"),
                    "require repeatable read or serializable",
                )
                writer("CREATE VIEW lake.items_view AS SELECT * FROM lake.items")
                reader(
                    "SELECT * FROM ducklake_vortex_remote_source('lake','main','items_view')",
                    "require a DuckLake base table",
                )
                reader(
                    native_search(table="items_view"), "require a DuckLake base table"
                )
                reader(native_search(), "UNBOUND_DUCKLAKE_INDEX")
                assert not store.ranges
                request, _, _ = stage_base(server.attached, capture, args.pack, root, 0)
                assert server.attached.publish(*request, 1)["revision"] == 1
                context = request[:3]
                check_cancelled_metadata(
                    reader,
                    reader_pid[0],
                    backend,
                    store,
                    services,
                    source_dir,
                    service_file,
                )
                check_postgres_copy(reader, reader_pid[0], backend, services)
                check_postgres_tls(reader, services)
                check_stopped_parallel_copy(reader, reader_pid[0], backend, services)
                with sql_client(
                    args.driver,
                    path,
                    root / "try-pool-cache",
                    args.postgres_extension,
                    interrupt_pid=[],
                ) as try_pool:
                    check_empty_postgres_transactions(try_pool, services)
                report = search_checks(
                    reader,
                    writer,
                    services,
                    server,
                    store,
                    capture,
                    source_dir,
                    root,
                    data,
                )
                with sql_client(
                    args.driver, path, root / "locked-cache", args.postgres_extension
                ) as locked:
                    attach(
                        locked,
                        services.dsn,
                        "history",
                        source_dir,
                        "native_meta",
                        report["held_snapshot"],
                    )
                    locked("SET GLOBAL pg_use_ctid_scan=true")
                    locked("SET lock_configuration=true")
                    result = json.loads(locked(native_search("history")))
                    assert result["hits"][0]["id"] == 1170
                    assert (
                        locked("SELECT current_setting('pg_use_ctid_scan')") == "true"
                    )
                report["mixed"] = check_mixed(
                    args,
                    writer,
                    services,
                    backend,
                    server,
                    store,
                    capture,
                    source_dir,
                    root,
                    path,
                )
                check_unpublish(reader, writer, server, context)
                check_postgres_write_retry(reader, writer)
                check_retained_inline_rewrite(writer, services, backend, root)
                check_mask_only_flush(reader, writer, services, backend, root)
                check_lazy_inline_schema_history(
                    reader, writer, services, backend, root
                )
                check_read_committed_inline_snapshot(reader, writer, services, root)
                check_legacy_inline_maintenance(reader, writer, services, backend, root)
                check_postgres_config_visibility(
                    reader, writer, services, backend, root
                )
                check_interrupt_before_metadata_commit(reader, services, data, root)
                check_postgres_commit_rejection(
                    reader, reader_pid[0], backend, services, data, root
                )
                check_postgres_commit_notice(reader, backend, services, data, root)
                for fault in (
                    "status_ack_lost",
                    "error_ready_paused",
                    "ack_paused",
                    "ack_unanswered",
                    "flush_interrupted",
                    "metadata_commit_interrupted",
                    "partial_commit_interrupted",
                ):
                    check_postgres_commit_reply(
                        args, services, backend, data, root, fault
                    )
                check_read_only_commit_interrupt(args, writer, services, data, root)
                check_postgres_catalog_lock_interrupt(
                    args, writer, services, backend, data, root
                )
                check_postgres_pool_reset_interrupt(args, services, backend, root)
                check_later_read_commit_error(args, services, backend, data, root)
                check_postgres_namespace(reader, writer, backend, services, data, root)
                check_capture_with_local_flush(writer, services, data, root)
                check_f_descriptor_delivery(
                    args, writer, services, server, store, data, root, path
                )
                check_historical_inline_defaults(args, writer, services, server, store, data, root)
                require_no_pins(backend)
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
        args.output_dir / "services",
        args.pg_bin,
        args.minio,
        args.object_data_dir,
        postgres_tls=True,
    ) as services:
        report = exercise(args, services)
    (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
