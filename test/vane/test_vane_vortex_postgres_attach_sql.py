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


def stage_request(attached, context, unit, bundle, expected, request_id):
    request = (*context, 1, request_id)
    attached.prepare(*request, unit, bundle, expected, 1)
    for role, data in (("index", bundle), ("manifest", None)):
        if data is None:
            data = attached.manifest(*request, 1)
        dispatch(attached.payload_ticket(*request, role, data, 1), data)
        attached.seal(*request, role, 1)
    return request


def stage_base(attached, capture, pack, root, expected):
    binding = pack_binding(source_identity(capture, 16))
    source = Path(capture["file"]["uri"])
    root.mkdir(mode=0o700, exist_ok=True)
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
        capture, name, 16, f"native-file-{capture['file']['id']}", data, 1
    )
    dispatch(attached.source_ticket(*context, unit, data, 1), data)
    attached.seal_source(*context, unit, 1)
    bundle = index.read_bytes()
    request = stage_request(
        attached, context, unit, bundle, expected, f"attached-base-{expected + 1}"
    )
    return request, unit, bundle


def native_search(catalog="lake", index="knn", category=CATEGORY):
    vector = row(1170)["embedding"]
    return (
        "SELECT to_json(r) FROM ducklake_vortex_search_diagnostics("
        f"'{catalog}','main','items','{index}',{vector}::FLOAT[],5, category:={literal(category)}) r"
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


def check_mixed(
    args, writer, services, backend, store, capture, source_dir, root, socket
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
    fresh = Path(written[0]["path"])
    if written[0]["path_is_relative"]:
        fresh = Path(capture["file"]["uri"]).parent / fresh
    moved = fresh.with_suffix(".held-fd")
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
                request, _, _ = stage_base(server.attached, capture, args.pack, root, 0)
                assert server.attached.publish(*request, 1)["revision"] == 1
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
                report["mixed"] = check_mixed(
                    args,
                    writer,
                    services,
                    backend,
                    store,
                    capture,
                    source_dir,
                    root,
                    path,
                )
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
        report = exercise(args, services)
    (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
