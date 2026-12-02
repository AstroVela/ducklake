#!/usr/bin/env python3
"""Run native DuckLake SQL against a versioned MinIO SPFresh bundle and PostgreSQL ReadView."""

import argparse
import json
import os
import select
import signal
import socket as unix_socket
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from pathlib import Path
from threading import Event, Thread
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "scripts"))

import vortex_static_b_broker as broker
from vortex_bound_catalog import BoundCatalog
from vortex_postgres_metadata import TypedMetadata
from vortex_remote_backend import (
    RANGE_BLOCK_BYTES,
    Backend,
    ContractError,
    S3Objects,
    dispatch,
)
from vortex_remote_services import Services, wait_ready
from vortex_static_b_broker import RemoteSearchServer

CATEGORY = "blue'猫"
PROJECTION = ("id", "embedding", "category", "payload")


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def row(i):
    return {
        "id": i,
        "embedding": [
            float(1000 * (i // 64) + i % 64),
            *[float((i + j) % 7) for j in range(15)],
        ],
        "category": None if i % 17 == 0 else (CATEGORY if i % 3 == 0 else "green"),
        "payload": None
        if i % 23 == 0
        else "".join(sha256(f"{i}:{j}".encode()).hexdigest() for j in range(8)),
        "f32": None,
        "f64": None,
        "data": None,
        "numbers": None,
    }


class AuditedObjects(S3Objects):
    def __init__(self, *args):
        super().__init__(*args)
        self.query_only = False
        self.ranges = []
        self.on_range = None
        self.corrupt_key = None

    def read(self, *args, **kwargs):
        assert not self.query_only, "Full-object GET during native SQL"
        return super().read(*args, **kwargs)

    def read_exact_once(self, *args, **kwargs):
        assert not self.query_only, "Full-version GET during native SQL"
        return super().read_exact_once(*args, **kwargs)

    def read_range_once(self, key, version, etag, size, offset, length):
        data = super().read_range_once(key, version, etag, size, offset, length)
        self.ranges.append((key, version, offset, length))
        if self.on_range:
            self.on_range(key, offset)
        if key == self.corrupt_key:
            self.corrupt_key = None
            return bytes([data[0] ^ 1]) + data[1:]
        return data


def sql_environment(socket, cache):
    return dict(
        os.environ,
        DUCKLAKE_VORTEX_BROKER_SOCKET=str(socket),
        DUCKLAKE_VORTEX_CACHE_DIRECTORY=str(cache),
    )


@contextmanager
def sql_client(executable, socket, cache, *, interrupt_pid=None):
    env = sql_environment(socket, cache)
    if interrupt_pid is not None:
        env["DUCKLAKE_VORTEX_TEST_INTERRUPT"] = "1"
    with subprocess.Popen(
        [str(executable)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        env=env,
    ) as child:
        if interrupt_pid is not None:
            interrupt_pid.append(child.pid)

        def query(sql, error=None):
            child.stdin.write(sql + "\n")
            child.stdin.flush()
            assert select.select([child.stdout], [], [], 60)[0], "SQL did not answer"
            line = child.stdout.readline().rstrip("\n")
            status, _, result = line.partition(" ")
            if error:
                assert status == "ERROR" and error in result, line
            else:
                assert status == "OK", line
            return result

        try:
            yield query
        finally:
            child.stdin.close()
            try:
                assert child.wait(timeout=15) == 0
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise


def publish(bound, context, snapshot, sql, pack, root):
    name, table_uuid, schema_hash = context
    with bound.backend.transaction() as (c, _):
        table = bound.target(c, *context)
        identity, rows = bound.snapshot(c, table, snapshot)
    assert [item["physical_row_id"] for item in rows] == identity["row_ids"]
    assert identity["row_ids"] != sorted(identity["row_ids"]), (
        "Fixture must distinguish the two possible orders"
    )
    typed = root / "source.jsonl"
    with typed.open("w") as out:
        for offset, record in enumerate(rows):
            out.write(
                json.dumps(
                    dict(
                        source_ordinal=offset,
                        **{key: record[key] for key in PROJECTION},
                    )
                )
                + "\n"
            )
    fields = ", ".join(
        f'{field} AS "__ducklake_vortex_v1_field_{number}"'
        for field, number in zip(
            PROJECTION, identity["field_ids"][: len(PROJECTION)], strict=True
        )
    )
    source = root / "source.vortex"
    sql(
        "COPY (SELECT "
        + fields
        + " FROM read_json("
        + literal(typed)
        + ", columns={source_ordinal:'BIGINT',id:'BIGINT',embedding:'FLOAT[]',category:'VARCHAR',payload:'VARCHAR'})"
        + " ORDER BY source_ordinal) TO "
        + literal(source)
        + " (FORMAT VORTEX)"
    )
    binding = root / "binding.json"
    binding.write_text(
        json.dumps(
            {
                "table_uuid": table_uuid,
                "schema_hash": schema_hash,
                "source_snapshot": snapshot,
                "source_rows": len(rows),
                "row_digest": identity["row_digest"],
                "field_ids": identity["field_ids"],
                "dimension": identity["dimension"],
            }
        )
    )
    bundle = root / "index.bundle"
    subprocess.run(
        [str(pack.resolve()), str(binding), str(source), bundle.name],
        cwd=root,
        check=True,
        timeout=90,
    )
    source_bytes, index_bytes = source.read_bytes(), bundle.read_bytes()
    unit = bound.register_source(*context, snapshot, "b-source", source_bytes, 1)
    dispatch(bound.source_ticket(*context, unit, source_bytes, 1), source_bytes)
    bound.seal_source(*context, unit, 1)
    request = (name, table_uuid, schema_hash, 1, "b-head")
    bound.prepare(*request, unit, index_bytes, 0, 1)
    for role, data in (("index", index_bytes), ("manifest", None)):
        if data is None:
            data = bound.manifest(*request, 1)
        dispatch(bound.payload_ticket(*request, role, data, 1), data)
        bound.seal(*request, role, 1)
    assert bound.publish(*request, 1)["revision"] == 1
    length = int.from_bytes(index_bytes[8:12], "little")
    assert index_bytes[:8] == b"DLSPB001"
    artifacts = json.loads(index_bytes[12 : 12 + length])["artifacts"]
    prefix = (
        12
        + length
        + sum(
            a["size"] for a in artifacts if a["path"] != "spfresh/native/postings.bin"
        )
    )
    posting_start = (
        (prefix + RANGE_BLOCK_BYTES - 1) // RANGE_BLOCK_BYTES * RANGE_BLOCK_BYTES
    )
    with bound.backend.transaction() as (c, _):
        objects = c.execute("SELECT * FROM objects ORDER BY role").fetchall()
    return {obj["role"]: obj for obj in objects}, posting_start


def require_no_pins(backend):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with backend.connect() as c:
            live = c.execute(
                "SELECT EXISTS(SELECT 1 FROM refs WHERE kind='reader') OR "
                "EXISTS(SELECT 1 FROM reader_sessions) OR "
                "EXISTS(SELECT 1 FROM readers) OR EXISTS(SELECT 1 FROM bound_readers) AS live"
            ).fetchone()["live"]
        if not live:
            return
        time.sleep(0.01)
    raise AssertionError("SQL left a reader session or pin behind")


def require_reader_pins(backend, expected):
    with backend.connect() as c:
        assert (
            c.execute("SELECT count(*) AS n FROM refs WHERE kind='reader'").fetchone()[
                "n"
            ]
            == expected
        )


def cancel_during_range(args, backend, socket, store, query):
    entered, release = Event(), Event()
    before = len(store.ranges)

    def pause(*_):
        entered.set()
        assert release.wait(10), (
            "Timed out waiting for the blocked range to be released"
        )

    store.on_range = pause
    pid = []
    try:
        with (
            sql_client(
                args.driver, socket, args.output_dir / "cache-cancel", interrupt_pid=pid
            ) as sql,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            pending = pool.submit(sql, query, "Interrupted")
            try:
                assert entered.wait(5), "SQL did not reach the blocked range"
                os.kill(pid[0], signal.SIGUSR1)
                pending.result(timeout=3)
                # The broker keeps both pins while its already dispatched read settles.
                require_reader_pins(backend, 2)
            finally:
                release.set()
    finally:
        store.on_range = None
    require_no_pins(backend)
    assert len(store.ranges) == before + 1


def cancel_during_delivery(args, backend, path, query):
    receive = broker.receive
    pid = []
    with (
        sql_client(
            args.driver, path, args.output_dir / "cache-delivery", interrupt_pid=pid
        ) as sql,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        sql(query)

        def cancel_at(operation):
            entered, release = Event(), Event()

            def pause(stream):
                payload = receive(stream)
                if payload["op"] == operation:
                    entered.set()
                    assert release.wait(10)
                return payload

            with patch.object(broker, "receive", pause):
                pending = pool.submit(sql, query, "Interrupted")
                try:
                    assert entered.wait(5), f"SQL missed {operation}"
                    os.kill(pid[0], signal.SIGUSR1)
                    pending.result(timeout=3)
                    require_reader_pins(backend, 2)
                finally:
                    release.set()
                require_no_pins(backend)

        cancel_at("deliver")
        cancel_at("close")


def send_request(stream, payload):
    data = json.dumps(payload).encode()
    stream.write(len(data).to_bytes(4, "big") + data)
    stream.flush()


def response(stream):
    header = stream.read(5)
    assert len(header) == 5
    size = int.from_bytes(header[:4], "big") - 1
    assert 0 <= size < broker.MAX_RESPONSE
    data = stream.read(size)
    assert len(data) == size and header[4] == 0, data
    return data


@contextmanager
def broker_peer(path, context):
    with unix_socket.socket(unix_socket.AF_UNIX, unix_socket.SOCK_STREAM) as peer:
        peer.settimeout(10)
        peer.connect(str(path))
        with peer.makefile("rwb") as stream:
            name, table_uuid, schema_hash = context
            send_request(
                stream,
                {
                    "op": "open",
                    "name": name,
                    "table_uuid": table_uuid,
                    "schema_hash": schema_hash,
                },
            )
            assert response(stream)
            yield peer, stream


def check_idle_view(server, context):
    with (
        patch.object(server, "frame_timeout", 0.15),
        broker_peer(server.path, context) as (_, stream),
    ):
        time.sleep(0.4)
        send_request(stream, {"op": "authorize"})
        assert not response(stream)
        send_request(stream, {"op": "close"})
        assert not response(stream)
    require_no_pins(server.bound.backend)


def check_cancelled_origin_limit(server, store, context):
    first, second, third, fourth = (
        {"op": "read", "role": "source", "offset": offset, "length": RANGE_BLOCK_BYTES}
        for offset in range(0, 4 * RANGE_BLOCK_BYTES, RANGE_BLOCK_BYTES)
    )
    parked = {offset: Event() for offset in (first["offset"], second["offset"])}
    received = {item["offset"]: Event() for item in (third, fourth)}
    third_started, release = Event(), Event()
    receive = broker.receive
    before = len(store.ranges)

    def record(stream):
        payload = receive(stream)
        if payload.get("offset") in received:
            received[payload["offset"]].set()
        return payload

    def pause(_, offset):
        if offset in parked:
            parked[offset].set()
            assert release.wait(10)
        elif offset == third["offset"]:
            third_started.set()

    store.on_range = pause
    try:
        with ExitStack() as peers, patch.object(broker, "receive", record):
            for request in (first, second):
                peer, stream = peers.enter_context(broker_peer(server.path, context))
                send_request(stream, request)
                assert parked[request["offset"]].wait(5)
                peer.shutdown(unix_socket.SHUT_RDWR)
            _, stream = peers.enter_context(broker_peer(server.path, context))
            send_request(stream, third)
            assert received[third["offset"]].wait(5)
            queued, queued_stream = peers.enter_context(
                broker_peer(server.path, context)
            )
            send_request(queued_stream, fourth)
            assert received[fourth["offset"]].wait(5)
            queued.shutdown(unix_socket.SHUT_RDWR)
            assert not third_started.wait(0.3), (
                "Cancellation released an active origin slot"
            )
            require_reader_pins(server.bound.backend, 8)
            release.set()
            assert len(response(stream)) == RANGE_BLOCK_BYTES
            send_request(stream, {"op": "close"})
            assert not response(stream)
    finally:
        release.set()
        store.on_range = None
    require_no_pins(server.bound.backend)
    assert sorted(entry[2] for entry in store.ranges[before:]) == [
        item["offset"] for item in (first, second, third)
    ]


def check_broker_restart(path, backend, context, services):
    env = dict(
        os.environ,
        DUCKLAKE_VORTEX_PG_DSN=services.dsn,
        AWS_ACCESS_KEY_ID="r6-admin",
        AWS_SECRET_ACCESS_KEY=services.secret,
        AWS_DEFAULT_REGION="us-east-1",
    )
    for variable in ("AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN"):
        env.pop(variable, None)
    command = [
        sys.executable,
        "-B",
        broker.__file__,
        "--socket",
        str(path),
        "--pg-schema",
        "r6_static_b",
        "--s3-endpoint",
        services.endpoint,
        "--bucket",
        services.bucket,
        "--prefix",
        "static-b/",
    ]

    def accepting():
        with unix_socket.socket(unix_socket.AF_UNIX, unix_socket.SOCK_STREAM) as peer:
            peer.connect(str(path))
            return True

    for hard_stop in (True, False):
        with subprocess.Popen(command, env=env) as process:
            try:
                wait_ready(accepting, process)
                if hard_stop:
                    contender = subprocess.run(
                        command,
                        check=False,
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    assert (
                        contender.returncode != 0
                        and "BROKER_SOCKET_IN_USE" in contender.stderr
                    ), contender.stderr
                    with broker_peer(path, context) as (_, stream):
                        send_request(stream, {"op": "close"})
                        assert not response(stream)
                    process.kill()
                    assert process.wait(timeout=10) == -signal.SIGKILL
                    assert path.is_socket()
                else:
                    with broker_peer(path, context):
                        require_reader_pins(backend, 2)
                        process.terminate()
                        assert process.wait(timeout=10) == 0
                    assert not path.exists()
                require_no_pins(backend)
            finally:
                if process.poll() is None:
                    process.kill()


def check_cache_recovery(args, server, store, query, index_key, posting_start):
    backend = server.bound.backend
    retry = args.output_dir / "cache-retry"
    retry.touch()
    with sql_client(args.driver, server.path, retry) as sql:
        sql(query, "cache directory must be private")
        retry.unlink()
        unowned = retry / "query-work"
        unowned.mkdir(mode=0o700, parents=True)
        retry.chmod(0o700)
        keep = unowned / "keep"
        keep.write_text("unrelated")
        sql(query, "staging directory is unowned")
        assert keep.read_text() == "unrelated"
        keep.unlink()
        sql(query)
    require_no_pins(backend)

    cache = args.output_dir / "cache-crash"
    workspace = cache / "query-work"
    parked, release = Event(), Event()

    def pause(key, offset):
        if key == index_key and offset >= posting_start:
            parked.set()
            assert release.wait(10)

    store.on_range = pause
    try:
        with subprocess.Popen(
            [str(args.driver)],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            text=True,
            env=sql_environment(server.path, cache),
        ) as child:
            try:
                child.stdin.write(query + "\n")
                child.stdin.flush()
                assert parked.wait(10), "SQL did not reach a posting read after staging"
                assert list(workspace.glob("query-*/*/manifest.json"))
                child.kill()
                assert child.wait(timeout=5) == -signal.SIGKILL
            finally:
                release.set()
                if child.poll() is None:
                    child.kill()
    finally:
        store.on_range = None
    require_no_pins(backend)
    assert list(workspace.iterdir()), "The hard stop must leave a stale workspace"
    keep = cache / "other-file"
    keep.write_text("keep")
    with sql_client(args.driver, server.path, cache) as sql:
        sql(query)
        assert list(workspace.glob("query-*")) == []
        assert keep.read_text() == "keep"
    require_no_pins(backend)


def check_storage_layout(services, store):
    old = Backend(services.dsn, "r6_static_b_old_layout", store)
    old.initialize(str(uuid.uuid4()), str(uuid.uuid4()))
    with old.connect() as c:
        c.execute("ALTER TABLE control DROP CONSTRAINT control_layout_check")
        c.execute("UPDATE control SET layout=1 WHERE singleton")
        c.execute("ALTER TABLE objects DROP COLUMN range_hashes")
    try:
        old.register_source("obsolete-layout", b"source", "1", 1)
    except ContractError as error:
        assert str(error) == "UNSUPPORTED_LAYOUT"
    else:
        raise AssertionError("Old storage schema accepted a new source")
    with old.connect() as c:
        assert not c.execute("SELECT 1 FROM units LIMIT 1").fetchone()
        assert not c.execute("SELECT 1 FROM objects LIMIT 1").fetchone()


def exercise(args, services):
    store = AuditedObjects(services.root_client, services.bucket, "static-b/")
    check_storage_layout(services, store)
    backend = Backend(services.dsn, "r6_static_b", store)
    backend.initialize(str(uuid.uuid4()), str(uuid.uuid4()))
    metadata = TypedMetadata(backend)
    metadata.initialize(1)
    name, table_uuid = "vectors", str(uuid.uuid4())
    table = metadata.create(
        name, table_uuid, 16, 1, (2, 2**32 + 5, 8, 2**32 + 12, 18, 31, 42, 2**63 - 1)
    )
    context = (name, table_uuid, table["schema_hash"])
    rows = [row(i) for i in range(10_240)]
    for begin in (512, 0, *range(1024, len(rows), 512)):
        snapshot = metadata.mutate(
            name,
            table_uuid,
            1,
            f"seed-{begin}",
            rows[begin : begin + 512],
            [],
            context[2],
            1,
        )
    socket = args.output_dir / "broker.sock"
    with RemoteSearchServer(socket, BoundCatalog(backend, metadata)) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            with sql_client(
                args.driver, socket, args.output_dir / "cache-corrupt"
            ) as sql:
                objects, posting_start = publish(
                    server.bound,
                    context,
                    snapshot["snapshot_id"],
                    sql,
                    args.pack,
                    args.output_dir,
                )
                # An unqualified GET now lands on a different S3 version.
                for role in ("source", "index"):
                    services.root_client.put_object(
                        Bucket=services.bucket,
                        Key=objects[role]["key"],
                        Body=b"unpublished version",
                    )
                store.query_only = True
                store.corrupt_key = objects["source"]["key"]
                sql(
                    f"SELECT id FROM ducklake_vortex_remote_search({search_args(context, rows[1170]['embedding'])})",
                    "object block checksum mismatch",
                )
                assert store.corrupt_key is None
                require_no_pins(backend)
            query = f"SELECT id FROM ducklake_vortex_remote_search({search_args(context, rows[1170]['embedding'])})"
            cancel_during_range(args, backend, socket, store, query)
            cancel_during_delivery(args, backend, socket, query)
            check_idle_view(server, context)
            check_cancelled_origin_limit(server, store, context)
            check_broker_restart(
                args.output_dir / "restart.sock", backend, context, services
            )
            check_cache_recovery(
                args, server, store, query, objects["index"]["key"], posting_start
            )
            store.ranges.clear()
            with sql_client(args.driver, socket, args.output_dir / "cache") as sql:
                return search_checks(
                    sql,
                    server.bound,
                    metadata,
                    context,
                    rows,
                    snapshot,
                    objects,
                    posting_start,
                    store,
                )
        finally:
            server.shutdown()
            thread.join()


def search_args(context, vector):
    table = ",".join(map(literal, context))
    return f"{table},{vector}::FLOAT[],5"


def search_checks(
    sql, bound, metadata, context, rows, seed, objects, posting_start, store
):
    name, table_uuid, schema_hash = context
    target = rows[1170]
    q = target["embedding"]
    args = search_args(context, q)
    filtered = args + f", category:={literal(CATEGORY)}"
    diagnoses = "SELECT to_json(d) FROM ducklake_vortex_remote_search_diagnostics("

    def expected(eligible):
        hits = [
            {
                **{key: record[key] for key in PROJECTION},
                "distance": sum(
                    (x - y) ** 2 for x, y in zip(record["embedding"], q, strict=True)
                ),
            }
            for record in eligible
        ]
        return sorted(hits, key=lambda record: (record["distance"], record["id"]))[:5]

    def query(arguments):
        result = json.loads(sql(diagnoses + arguments + ") d"))
        return json.loads(result["diagnostics"]), result["hits"]

    mutations = []

    def pinned_mutation(key, offset):
        if key != objects["index"]["key"] or offset < posting_start:
            return
        store.on_range = None
        with bound.backend.connect() as c:
            pinned = c.execute("SELECT unit FROM refs WHERE kind='reader'").fetchall()
            assert {item["unit"] for item in pinned} == {
                objects[role]["unit"] for role in ("source", "index")
            }
        mutations.append(
            metadata.mutate(
                name, table_uuid, 1, "delete-hit", [], [target["id"]], schema_hash, 1
            )
        )

    store.on_range = pinned_mutation
    # A remote query has only the persisted seal and visible row IDs from PG.
    with patch.object(
        bound, "snapshot", side_effect=AssertionError("SQL fetched whole typed PG rows")
    ):
        diagnostic, hits = query(filtered)
        eligible = [record for record in rows if record["category"] == CATEGORY]
        assert hits == expected(eligible), hits
        assert diagnostic["generation"].startswith("generation-")
        assert diagnostic == {
            "eligible_rows": len(eligible),
            "ranked_take_rows": len(hits),
            "snapshot_id": seed["snapshot_id"],
            "source_snapshot": seed["snapshot_id"],
            "visible_rows": len(rows),
            "index_revision": 1,
            "generation": diagnostic["generation"],
        }, diagnostic
        assert len(mutations) == 1 and hits[0]["id"] == target["id"]
        require_no_pins(bound.backend)
        cold = list(store.ranges)
        source_bytes = sum(
            length for key, _, _, length in cold if key == objects["source"]["key"]
        )
        posting_bytes = sum(
            length
            for key, _, off, length in cold
            if key == objects["index"]["key"] and off >= posting_start
        )
        assert 0 < source_bytes < objects["source"]["size"], (
            source_bytes,
            objects["source"]["size"],
        )
        assert 0 < posting_bytes < objects["index"]["size"] - posting_start, (
            posting_bytes,
            objects["index"]["size"],
        )
        assert {(key, version) for key, version, _, _ in cold} == {
            (objects[role]["key"], objects[role]["version"])
            for role in ("source", "index")
        }
        after_delete, hits = query(filtered)
        assert hits == expected(
            [record for record in eligible if record["id"] != target["id"]]
        ), hits
        assert (
            after_delete["snapshot_id"] == mutations[0]["snapshot_id"]
            and after_delete["visible_rows"] == len(rows) - 1
        )
        # The first take after DELETE can request new source pages; the exact retry is warm.
        post_delete = len(store.ranges)
        assert query(filtered) == (after_delete, hits)
        assert len(store.ranges) == post_delete, "Warm SQL reissued reads to S3"
        assert query(args + ", category:='absent'")[1] == []
        sql(f"SELECT id FROM ducklake_vortex_remote_search({filtered}) LIMIT 1")
        keep = [record for record in rows if record["id"] != target["id"]]
        assert query(args)[1] == expected(keep)
        require_no_pins(bound.backend)
        count = len(store.ranges)
        sql(diagnoses + args.replace(schema_hash, "a" * 64) + ") d", "STALE_SCHEMA")
        metadata.mutate(
            name, table_uuid, 1, "fresh-row", [row(len(rows))], [], schema_hash, 1
        )
        sql(diagnoses + filtered + ") d", "UNCOVERED_STATIC_B_ROWS")
        sql("BEGIN")
        sql(diagnoses + filtered + ") d", "requires autocommit")
        sql("ROLLBACK")
        sql("SET enable_external_access=false")
        sql(diagnoses + filtered + ") d", "requires external access")
        assert len(store.ranges) == count
        require_no_pins(bound.backend)
    return {
        "status": "passed",
        "source_bytes": source_bytes,
        "source_size": objects["source"]["size"],
        "posting_bytes": posting_bytes,
        "posting_size": objects["index"]["size"] - posting_start,
        "cold_ranges": len(cold),
        "warm_ranges": 0,
        "source_rows": len(rows),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("driver", "pack", "pg-bin", "minio", "object-data-dir", "output-dir"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    args.output_dir = args.output_dir.resolve()
    args.output_dir.mkdir(mode=0o700)
    with Services(
        args.output_dir / "services", args.pg_bin, args.minio, args.object_data_dir
    ) as services:
        evidence = exercise(args, services)
    (args.output_dir / "report.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print(json.dumps(evidence))


if __name__ == "__main__":
    main()
