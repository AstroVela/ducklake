#!/usr/bin/env python3
"""Exercise native DuckLake ATTACH snapshot identity over PostgreSQL and versioned MinIO."""

import argparse
import json
import subprocess
import sys
from pathlib import Path
from threading import Thread
from uuid import uuid4

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from test_vane_vortex_remote_static_b_sql import (
    CATEGORY,
    PROJECTION,
    AuditedObjects,
    literal,
    require_no_pins,
    row,
    sql_client,
)
from vortex_attached_catalog import source_identity
from vortex_bound_catalog import BoundCatalog, pack_binding
from vortex_postgres_metadata import TypedMetadata
from vortex_remote_backend import Backend, dispatch
from vortex_remote_services import Services
from vortex_static_b_broker import RemoteSearchServer


def attach(sql, dsn, catalog, directory, schema, snapshot=None, *, read_only=False):
    options = f"DATA_PATH {literal(directory)}, METADATA_SCHEMA {literal(schema)}, DATA_INLINING_ROW_LIMIT 0"
    if snapshot is not None:
        options += f", SNAPSHOT_VERSION {snapshot}"
    if read_only:
        options += ", READ_ONLY"
    sql(f"ATTACH {literal('ducklake:postgres:' + dsn)} AS {catalog} ({options})")


def create_table(sql, catalog, data, count):
    sql(
        f"CREATE TABLE {catalog}.items(id BIGINT, embedding FLOAT[], category VARCHAR, payload VARCHAR)"
    )
    sql(
        f"CALL ducklake_set_option('{catalog}','experimental_data_file_format','vortex',table_name=>'items')"
    )
    sql(
        f"INSERT INTO {catalog}.items SELECT id,embedding,category,payload FROM read_json({literal(data)},"
        "columns={id:'BIGINT',embedding:'FLOAT[]',category:'VARCHAR',payload:'VARCHAR'}) "
        f"ORDER BY id LIMIT {count}"
    )


def describe(sql, catalog="lake"):
    statement = f"SELECT attachment FROM ducklake_vortex_remote_source('{catalog}','main','items')"
    return json.loads(sql(statement))


def publish(attached, capture, pack, root):
    binding = pack_binding(source_identity(capture, 16))
    source = Path(capture["file"]["uri"])
    binding_file = root / "binding.json"
    binding_file.write_text(json.dumps(binding))
    index = root / "index.bundle"
    subprocess.run(
        [str(pack), str(binding_file), str(source), str(index)], check=True, timeout=90
    )
    name = "knn"
    context = (name, binding["table_uuid"], binding["schema_hash"])
    data = source.read_bytes()
    unit = attached.register_attachment(
        capture, name, 16, "actual-vortex-file", data, 1
    )
    dispatch(attached.source_ticket(*context, unit, data, 1), data)
    attached.seal_source(*context, unit, 1)
    request = (*context, 1, "attached-base")
    bundle = index.read_bytes()
    attached.prepare(*request, unit, bundle, 0, 1)
    dispatch(attached.payload_ticket(*request, "index", bundle, 1), bundle)
    attached.seal(*request, "index", 1)
    manifest = attached.manifest(*request, 1)
    dispatch(attached.payload_ticket(*request, "manifest", manifest, 1), manifest)
    attached.seal(*request, "manifest", 1)
    assert attached.publish(*request, 1)["revision"] == 1


def native_search(catalog="lake", index="knn"):
    vector = row(1170)["embedding"]
    return (
        "SELECT to_json(r) FROM ducklake_vortex_search_diagnostics("
        f"'{catalog}','main','items','{index}',{vector}::FLOAT[],5, category:={literal(CATEGORY)}) r"
    )


def native_oracle(sql, catalog):
    vector = row(1170)["embedding"]
    return json.loads(
        sql(
            "SELECT to_json(list(t)) FROM (SELECT id,embedding,category,payload,"
            f"list_sum(list_transform(list_zip(embedding,{vector}::FLOAT[]), "
            f"v -> (v[1]-v[2])^2)) AS distance FROM {catalog}.items "
            f"WHERE category={literal(CATEGORY)} ORDER BY distance,id LIMIT 5) t"
        )
    )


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
    writer(
        "INSERT INTO lake.items SELECT i,[i::FLOAT,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],'new','tail' FROM range(5000,5100)t(i)"
    )
    count = len(store.ranges)
    reader(native_search(), "UNCOVERED_STATIC_B_ROWS")
    assert len(store.ranges) == count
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


def exercise(args, services):
    store = AuditedObjects(services.root_client, services.bucket, "attached-b/")
    backend = Backend(services.dsn, "r6_attached_b", store)
    backend.initialize(str(uuid4()), str(uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    root = args.output_dir
    path = root / "b.sock"
    source_dir = root / "native-data"
    data = root / "rows.jsonl"
    with data.open("w") as out:
        for number in range(3072):
            record = row(number)
            out.write(json.dumps({key: record[key] for key in PROJECTION}) + "\n")
    with RemoteSearchServer(path, BoundCatalog(backend, metadata)) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            with (
                sql_client(
                    args.driver, path, root / "cache", args.postgres_extension
                ) as reader,
                sql_client(
                    args.driver, path, root / "unused-cache", args.postgres_extension
                ) as writer,
            ):
                reader("LOAD parquet")
                writer("LOAD parquet")
                attach(writer, services.dsn, "lake", source_dir, "native_meta")
                create_table(writer, "lake", data, 3072)
                with backend.connect() as c:
                    files = c.execute(
                        "SELECT file_format,record_count FROM native_meta.ducklake_data_file"
                    ).fetchall()
                    assert files == [{"file_format": "vortex", "record_count": 3072}]
                attach(reader, services.dsn, "lake", source_dir, "native_meta")
                capture = describe(reader)
                assert capture["file"]["rows"] == 3072
                reader(native_search(), "UNBOUND_DUCKLAKE_INDEX")
                assert not store.ranges
                publish(server.attached, capture, args.pack, root)
                return search_checks(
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
