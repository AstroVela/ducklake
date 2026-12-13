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
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from unittest.mock import Mock, patch

import psycopg
from psycopg.pq import TransactionStatus

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "scripts"))

import vortex_static_b_broker as broker
from postgres_commit_proxy import CommitProxy
from vortex_bound_catalog import BoundCatalog, pack_binding
from vortex_postgres_metadata import MetadataError, TypedMetadata
from vortex_reader_sessions import ReaderReclaimer
from vortex_remote_backend import (
    RANGE_BLOCK_BYTES,
    Backend,
    Budget,
    CommitUnknown,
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
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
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

    def read_range_once(self, key, version, etag, size, offset, length, *, connection=None):
        data = super().read_range_once(key, version, etag, size, offset, length, connection=connection)
        self.ranges.append((key, version, offset, length))
        if self.on_range:
            self.on_range(key, offset)
        if key == self.corrupt_key:
            self.corrupt_key = None
            return bytes([data[0] ^ 1]) + data[1:]
        return data


def sql_environment(socket, cache, home):
    # The native SQL worker receives a broker socket, not the broker's
    # credentials or the user's persistent DuckDB default secrets. HOME
    # is private before the native driver constructs its DuckDB instance.
    env = {
        name: value for name, value in os.environ.items()
        if not name.startswith(("AWS_", "MINIO_ROOT_")) and name not in ("BOTO_CONFIG", "BOTO_PATH")
    }
    return dict(
        env,
        HOME=str(home),
        XDG_CONFIG_HOME=str(Path(home) / ".config"),
        XDG_DATA_HOME=str(Path(home) / ".local" / "share"),
        XDG_CACHE_HOME=str(Path(home) / ".cache"),
        AWS_CONFIG_FILE=os.devnull,
        AWS_SHARED_CREDENTIALS_FILE=os.devnull,
        AWS_EC2_METADATA_DISABLED="true",
        DUCKLAKE_VORTEX_BROKER_SOCKET=str(socket),
        DUCKLAKE_VORTEX_CACHE_DIRECTORY=str(cache),
    )


class CompleteSQLResponseError(AssertionError):
    """The worker returned a complete line, but it is not an accepted response."""

    def __init__(self, message, code, status=None):
        super().__init__(message)
        self.code = code
        self.status = status if status in ("OK", "ERROR") else None


class SQLWorkerCleanupError(AssertionError):
    def __init__(self, code, exit_code=None, *, kill_requested=None):
        super().__init__(code)
        self.code = code
        self.exit_code = exit_code
        self.kill_requested = kill_requested


def write_sql_line(stream, payload, deadline):
    # The child can stop reading after returning the previous response. A
    # large SQL statement may not fit in a pipe, so writes are also bounded.
    data = memoryview(payload)
    while data:
        remaining = deadline - time.monotonic()
        assert remaining > 0 and select.select([], [stream], [], remaining)[1], "SQL did not accept the statement"
        try:
            written = os.write(stream.fileno(), data)
        except BlockingIOError:
            continue
        assert written > 0, "SQL worker did not accept the statement"
        data = data[written:]


def read_sql_line(stream, pending, deadline):
    # Waiting for the first byte is not a response deadline: a native
    # driver may write a JSON line in multiple pipe writes.
    search_from = 0
    while True:
        newline = pending.find(b"\n", search_from)
        if newline >= 0:
            line = bytes(pending[:newline])
            del pending[:newline + 1]
            try:
                return line.decode("utf-8")
            except UnicodeDecodeError as error:
                raise CompleteSQLResponseError("SQL response was not UTF-8", "SQL_RESPONSE_ENCODING") from error
        search_from = len(pending)
        remaining = deadline - time.monotonic()
        assert remaining > 0 and select.select([stream], [], [], remaining)[0], "SQL did not answer"
        chunk = os.read(stream.fileno(), 64 * 1024)
        assert chunk, "SQL worker closed stdout before a complete response"
        pending.extend(chunk)


@contextmanager
def private_sql_home():
    context = TemporaryDirectory(prefix="r6-sql-home-")
    home = Path(context.__enter__())
    try:
        yield home
    except BaseException as primary:
        try:
            context.__exit__(type(primary), primary, primary.__traceback__)
        except BaseException as cleanup:
            primary.sql_home_cleanup = cleanup
        raise
    else:
        try:
            context.__exit__(None, None, None)
        except BaseException as cleanup:
            cleanup.sql_home_cleanup_only = True
            raise


@contextmanager
def sql_client(
    executable,
    socket,
    cache,
    postgres_extension=None,
    *,
    interrupt_pid=None,
    extra_env=None,
    query_timeout=60,
    absolute_deadline=None,
    command_prefix=(),
):
    with private_sql_home() as home:
        env = sql_environment(socket, cache, home)
        if extra_env:
            assert not ({"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME"} & extra_env.keys())
            env.update(extra_env)
        if interrupt_pid is not None:
            env["DUCKLAKE_VORTEX_TEST_INTERRUPT"] = "1"
        assert not command_prefix or interrupt_pid is None, "A wrapper changes the child PID"
        command = [*map(str, command_prefix), str(executable)]
        if postgres_extension is not None:
            command.append(str(postgres_extension))
        # Own the process explicitly: Popen.__exit__ would perform another
        # unbounded wait after a failed bounded shutdown.
        child = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env,
        )
        if interrupt_pid is not None:
            interrupt_pid.append(child.pid)

        pending = bytearray()
        transport_failed = False
        kill_requested = False

        def query(sql, error=None, *, allow_success=False, timeout=None):
            nonlocal transport_failed, kill_requested
            assert not transport_failed, "SQL transport already failed"
            seconds = query_timeout if timeout is None else min(query_timeout, timeout)
            now = time.monotonic()
            deadline = now + seconds
            if absolute_deadline is not None:
                deadline = min(deadline, absolute_deadline)
            assert seconds > 0 and deadline > now, "SQL did not answer"
            try:
                write_sql_line(child.stdin, (sql + "\n").encode("utf-8"), deadline)
                line = read_sql_line(child.stdout, pending, deadline)
                if time.monotonic() > deadline:
                    raise CompleteSQLResponseError("SQL did not answer", "SQL_RESPONSE_DEADLINE")
            except BaseException as primary:
                # Never send EOF to a worker holding an incomplete command,
                # or reuse a worker whose response no longer has a known boundary.
                transport_failed = True
                if child.poll() is None:
                    kill_requested = True
                    try:
                        child.kill()
                    except BaseException as cleanup:
                        primary.sql_worker_kill_failure = cleanup
                raise
            status, _, result = line.partition(" ")
            expected_error = bool(error and (status != "OK" or not allow_success))
            accepted = status == "ERROR" and error in result if expected_error else status == "OK"
            if not accepted:
                code = "SQL_ERROR_RESPONSE" if status == "ERROR" else "SQL_UNEXPECTED_RESPONSE"
                raise CompleteSQLResponseError(line, code, status)
            return result

        def close_worker():
            close_error = None
            try:
                try:
                    child.stdin.close()
                except BaseException as error:
                    close_error = error
                grace = 15
                if absolute_deadline is not None:
                    grace = max(0, min(grace, absolute_deadline - time.monotonic()))
                try:
                    code = child.wait(timeout=grace)
                except subprocess.TimeoutExpired as error:
                    # The measurement deadline ends graceful native work;
                    # only the bounded SIGKILL reap may run afterwards.
                    expired = absolute_deadline is not None and time.monotonic() >= absolute_deadline
                    child.kill()
                    try:
                        child.wait(timeout=15)
                    except subprocess.TimeoutExpired as final:
                        raise SQLWorkerCleanupError("SQL_WORKER_KILL_TIMEOUT", kill_requested=True) from final
                    check = "SQL_WORKER_SESSION_DEADLINE" if expired else "SQL_WORKER_SHUTDOWN_TIMEOUT"
                    raise SQLWorkerCleanupError(check, child.returncode, kill_requested=True) from error
                if transport_failed:
                    # A broken pipe can mean a self-crash, not a successful
                    # coordinator kill. Preserve the actual wait status and
                    # whether a kill was requested, even when the primary
                    # transport failure is already propagating.
                    if kill_requested and code == -signal.SIGKILL:
                        check = "SQL_WORKER_KILL_REQUESTED"
                    elif code != 0:
                        check = "SQL_WORKER_EXIT_NONZERO"
                    else:
                        check = "SQL_WORKER_EXIT_AFTER_TRANSPORT"
                    raise SQLWorkerCleanupError(check, code, kill_requested=kill_requested)
                if code != 0:
                    raise SQLWorkerCleanupError("SQL_WORKER_EXIT_NONZERO", code)
                if close_error is not None:
                    raise close_error
            finally:
                child.stdout.close()

        try:
            # No buffered writes: a deadline can interrupt a partially sent line.
            os.set_blocking(child.stdin.fileno(), False)
            # Verify the actual native secret manager before any caller can
            # issue ATTACH. A private home is set before startup so even
            # extension initialization cannot load the user's default secret.
            secret_directory = home / ".duckdb" / "stored_secrets"
            assert Path(query("SELECT current_setting('secret_directory')")) == secret_directory
            assert query("SELECT count(*) FROM duckdb_secrets()") == "0"
            yield query
        except BaseException as primary:
            try:
                close_worker()
            except BaseException as cleanup:
                # Keep the first SQL/validation failure. The benchmark
                # records the separate shutdown outcome, not a replacement.
                primary.sql_worker_cleanup = cleanup
            raise
        else:
            close_worker()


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

    def export(path, order):
        sql(
            "COPY (SELECT "
            + fields
            + " FROM read_json("
            + literal(typed)
            + ", columns={source_ordinal:'BIGINT',id:'BIGINT',embedding:'FLOAT[]',category:'VARCHAR',payload:'VARCHAR'})"
            + " ORDER BY source_ordinal "
            + order
            + ") TO "
            + literal(path)
            + " (FORMAT VORTEX)"
        )

    source = root / "source.vortex"
    export(source, "ASC")
    binding = root / "binding.json"
    explicit_binding = pack_binding(identity)
    assert explicit_binding["field_ids"] == identity["field_ids"]
    assert len(explicit_binding["field_ids"]) == 8
    binding.write_text(json.dumps(explicit_binding))

    reordered = root / "reordered.vortex"
    export(reordered, "DESC")
    invalid_bundle = root / "reordered.bundle"

    def reject(binding_path, source_path, reason):
        rejected = subprocess.run(
            [
                str(pack.resolve()),
                str(binding_path),
                str(source_path),
                str(invalid_bundle),
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert rejected.returncode != 0 and reason in rejected.stderr, rejected.stderr
        assert not invalid_bundle.exists()

    reject(binding, reordered, "differ from the captured R6 projection or order")
    truncated = root / "truncated-binding.json"
    truncated.write_text(
        json.dumps({**explicit_binding, "field_ids": explicit_binding["field_ids"][:4]})
    )
    reject(truncated, source, "Invalid Static B source or field binding")
    pipe = root / "pack-input.fifo"
    os.mkfifo(pipe, 0o600)
    reject(pipe, source, "pack input must be a regular file")
    reject(binding, pipe, "pack input must be a regular file")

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


def require_reader_pins(backend, expected, *, wait=0):
    deadline = time.monotonic() + wait
    while True:
        with backend.connect() as c:
            pins = c.execute(
                "SELECT count(*) AS n FROM refs WHERE kind='reader'"
            ).fetchone()["n"]
        if pins == expected:
            return
        assert time.monotonic() < deadline, (pins, expected)
        time.sleep(0.01)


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

            def pause(stream, *args):
                payload = receive(stream, *args)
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


def check_pinned_view(bound, context):
    """Exercise the prepared control and pin statements, including a blocked reader."""
    backend = bound.backend
    session = bound.open_session(str(uuid.uuid4()), str(uuid.uuid4()))
    reader = str(uuid.uuid4())

    def expect(code, action):
        try:
            action()
        except (ContractError, MetadataError) as error:
            assert str(error) == code, (error, code)
        else:
            raise AssertionError(f"ReadView unexpectedly accepted {code}")

    try:
        bound.capture(session, *context, reader, kind="static_b")
        with backend.connect() as c:
            def recheck(connection=c):
                return bound._materialization_view(connection, session, reader, include_identity=False)

            def admission():
                return bound._materialization_view(c, session, reader)

            def plans():
                return backend.range_plans(c, *session.pin_query(reader, include_identity=False))

            def prepared():
                return c.execute(
                    "SELECT name,generic_plans FROM pg_prepared_statements "
                    "WHERE name IN ('vortex_control','vortex_pins') ORDER BY name"
                ).fetchall()

            with c.transaction(force_rollback=True):
                full = admission()
                assert full.pop("identity")["source"]["table_uuid"] == context[1]

            # Use non-default session settings. The two lock/proof statements
            # must still see READ COMMITTED, and writes must still force sync.
            def settings():
                return c.execute(
                    "SELECT current_setting('transaction_isolation') AS isolation, "
                    "current_setting('synchronous_commit') AS sync"
                ).fetchone()

            c.execute("SET default_transaction_isolation='serializable'")
            c.execute("SET synchronous_commit=off")
            defaults = {"isolation": "serializable", "sync": "off"}
            assert settings() == defaults
            threshold = c.prepare_threshold
            with plans():
                assert c.prepare_threshold is None
                counted = Mock(wraps=c)
                counted.info = c.info
                for _ in range(8):
                    assert recheck(counted) == full
                    assert c.info.transaction_status == TransactionStatus.IDLE
                    assert settings() == defaults
                assert counted.execute.call_count == 8
                for call in counted.execute.call_args_list:
                    assert call.args == (
                        "BEGIN ISOLATION LEVEL READ COMMITTED; EXECUTE vortex_control; EXECUTE vortex_pins; ROLLBACK",
                    )
                    assert call.kwargs == {"prepare": False}
                assert prepared() == [
                    {"name": name, "generic_plans": 8} for name in ("vortex_control", "vortex_pins")
                ]
                with c.transaction(force_rollback=True):
                    expect("RANGE_TRANSACTION_ACTIVE", recheck)
                    assert c.info.transaction_status == TransactionStatus.INTRANS
                expect("READVIEW_BINDING_CHANGED", lambda: bound._materialization_view(
                    c, session, str(uuid.uuid4()), include_identity=False,
                ))
            assert not prepared() and c.prepare_threshold == threshold
            for rollback in (True, False):
                counted = Mock(wraps=c)
                with backend._transaction(counted, rollback=rollback):
                    assert settings() == {"isolation": "read committed", "sync": "off" if rollback else "on"}
                    if rollback:
                        assert bound._materialization_view(counted, session, reader)["id"] == reader
                calls = [call.args[0] for call in counted.execute.call_args_list]
                assert calls[0] == "BEGIN ISOLATION LEVEL READ COMMITTED"
                if rollback:
                    assert len(calls) == 4 and "FOR UPDATE" in calls[1] and calls[-1] == "ROLLBACK"
                else:
                    assert calls[1:] == ["SET LOCAL synchronous_commit=on", "COMMIT"]
                assert settings() == defaults
            c.execute("RESET default_transaction_isolation")
            c.execute("RESET synchronous_commit")

            # Lose the pin plan after preparation. The second EXECUTE fails
            # after the control lock has already been taken. Do not resubmit
            # the batch or leave a failed transaction on the operation socket.
            with backend.connect() as broken:
                counted = Mock(wraps=broken)
                counted.info = broken.info
                try:
                    with backend.range_plans(broken, *session.pin_query(reader, include_identity=False)):
                        broken.execute("DEALLOCATE vortex_pins")
                        recheck(counted)
                except psycopg.errors.InvalidSqlStatementName:
                    assert counted.execute.call_count == 1
                    assert broken.closed
                else:
                    raise AssertionError("Missing pin plan did not fail the ReadView")

            # Each change is private to a rolled-back transaction. Preserve
            # both rejection precedence and the distinction between failures.
            for statement, params, code in (
                ("DELETE FROM typed_catalog", (), "UNSUPPORTED_TYPED_LAYOUT"),
                ("UPDATE reader_sessions SET owner_uuid=%s WHERE session_uuid=%s",
                 (uuid.uuid4(), session.id), "READER_FENCED"),
                ("UPDATE reader_sessions SET backend_pid=backend_pid+1 WHERE session_uuid=%s",
                 (session.id,), "READER_FENCED"),
                ("DELETE FROM reader_session_views WHERE reader=%s", (reader,), "READER_VIEW_OWNER_MISMATCH"),
                ("UPDATE readers SET closed=true WHERE id=%s", (reader,), "VIEW_CLOSED"),
                ("DELETE FROM refs WHERE kind='reader' AND holder=%s", (reader,), "VIEW_NOT_PINNED"),
            ):
                with c.transaction(force_rollback=True):
                    assert c.execute(statement, params).rowcount
                    expect(code, admission)

            # Even matching session metadata cannot validate a reused PID
            # with the wrong start timestamp. The physical backend wins.
            with c.transaction(force_rollback=True):
                changed = c.execute(
                    "UPDATE reader_sessions SET backend_start=backend_start + interval '1 second' "
                    "WHERE session_uuid=%s RETURNING backend_start", (session.id,),
                ).fetchone()["backend_start"]
                with patch.object(session, "started", changed):
                    expect("READER_DISCONNECTED", lambda: session.require_active(c))

            # A different backend holding the exact same advisory key cannot
            # stand in for the original live session.
            assert session.connection.execute(
                "SELECT pg_advisory_unlock(%s) AS released", (session.key,)
            ).fetchone()["released"]
            try:
                with backend.connect() as other:
                    other.execute("SELECT pg_advisory_lock(%s)", (session.key,))
                    expect("READER_DISCONNECTED", lambda: session.require_active(c))
                    with plans():
                        expect("READER_DISCONNECTED", recheck)
                        assert c.info.transaction_status == TransactionStatus.IDLE
            finally:
                session.connection.execute("SELECT pg_advisory_lock(%s)", (session.key,))

        def wait_for_revocation():
            with bound.open_ranges(session, reader) as view, backend.connect() as writer:
                view.authorize()
                with ThreadPoolExecutor(max_workers=1) as pool:
                    with writer.transaction():
                        backend._control(writer)
                        writer.execute("UPDATE readers SET closed=true WHERE id=%s", (reader,))
                        pending = pool.submit(view.authorize)
                        deadline = time.monotonic() + 5
                        while not writer.execute(
                            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() "
                            "AND pg_backend_pid()=ANY(pg_blocking_pids(pid))) AS waiting"
                        ).fetchone()["waiting"]:
                            assert not pending.done() and time.monotonic() < deadline
                            time.sleep(0.01)
                    # Only the statement after the lock wait can see the
                    # revocation. A single joined FOR UPDATE would be stale.
                    pending.result(timeout=10)
                    # Fail before the context's separate final authorization
                    # could reject and conceal a stale success above.
                    raise AssertionError("Control-lock waiter accepted a revoked ReadView")

        expect("VIEW_CLOSED", wait_for_revocation)
    finally:
        try:
            bound.close_broker_query(session, reader)
        finally:
            session.disconnect()
    require_no_pins(backend)


def check_broker_connections(server, context):
    """Track the real handler's three distinct connections and transaction boundaries."""
    backend = server.bound.backend
    connect, transaction = backend.connect, backend._transaction
    connections, transactions = [], []

    def observe_connect():
        if len(connections) == 2:
            operation, lifetime = connections
            assert operation.closed and not lifetime.closed
        connection = connect()
        connections.append(connection)
        return connection

    @contextmanager
    def observe_transaction(c, *, rollback=False):
        with transaction(c, rollback=rollback):
            yield
        assert c.info.transaction_status == TransactionStatus.IDLE
        transactions.append((c, rollback))

    execute_batch = backend._range_transaction
    batches = []

    def observe_batch(c):
        assert c.info.transaction_status == TransactionStatus.IDLE
        cursor = execute_batch(c)
        assert c.info.transaction_status == TransactionStatus.IDLE
        transactions.append((c, True))
        batches.append(c)
        return cursor

    with (
        patch.object(backend, "connect", observe_connect),
        patch.object(backend, "_transaction", observe_transaction),
        patch.object(backend, "_range_transaction", observe_batch),
        broker_peer(server.path, context) as (_, stream),
    ):
        operation, lifetime = connections
        assert operation is not lifetime
        with connect() as probe:
            locks = probe.execute(
                "SELECT pid,objsubid FROM pg_locks WHERE locktype='advisory' "
                "AND granted AND pid IN (%s,%s)",
                (operation.info.backend_pid, lifetime.info.backend_pid),
            ).fetchall()
            assert {(r["pid"], r["objsubid"]) for r in locks} == {
                (lifetime.info.backend_pid, 1), (operation.info.backend_pid, 2)
            }

        def during_read(*_):
            assert operation.info.transaction_status == TransactionStatus.IDLE
            assert transactions == [(operation, False)] * 2 + [(operation, True)] * 2

        # A real GET is bracketed by checks, with no open transaction during I/O.
        with patch.object(backend.objects, "on_range", side_effect=during_read) as callback:
            send_request(stream, {"op": "read", "role": "source", "offset": 0, "length": RANGE_BLOCK_BYTES})
            assert len(response(stream)) == RANGE_BLOCK_BYTES
            callback.assert_called_once()
        assert transactions == [(operation, False)] * 2 + [(operation, True)] * 3
        for name in ("authorize", "deliver", "close"):
            send_request(stream, {"op": name})
            assert not response(stream)
    operation, lifetime, cleanup = connections
    assert cleanup is not operation and cleanup is not lifetime
    assert all(c.closed for c in connections)
    # Separate commits for registration and capture. Initial, pre/post GET,
    # authorize, deliver and final checks each end in their own rollback.
    assert transactions == [(operation, False)] * 2 + [(operation, True)] * 6 + [(cleanup, False)]
    assert batches == [operation] * 5
    require_no_pins(backend)


def check_broker_failures(bound, context, services):
    backend = bound.backend
    connect = backend.connect

    @contextmanager
    def query(operation, reader):
        def connections():
            yield operation
            lifetime = connect()
            yield lifetime
            assert operation.closed and not lifetime.closed
            yield connect()

        with (
            patch.object(backend, "connect", side_effect=connections()),
            bound.broker_session(str(uuid.uuid4()), str(uuid.uuid4()), reader) as session,
        ):
            yield session

    # Abort after the actual pin writes with the control row locked. A
    # cleanup that waits behind the failed transaction would block here.
    pin = bound._pin_view

    def abort(c, *args):
        pin(c, *args)
        raise ContractError("INJECTED_AFTER_PIN")

    reader = str(uuid.uuid4())
    with closing(connect()) as operation, patch.object(bound, "_pin_view", abort):
        try:
            with query(operation, reader) as session:
                bound.capture(session, *context, reader, kind="static_b")
        except ContractError as error:
            assert str(error) == "INJECTED_AFTER_PIN"
        else:
            raise AssertionError("Capture abort hidden")
        assert operation.closed and session.connection.closed
    require_no_pins(backend)

    for mode in ("before_forward", "ack_lost"):
        reader = str(uuid.uuid4())
        # Route only the operation through the fault injector. The proxy
        # shuts down every connection routed through it when it drops COMMIT.
        with CommitProxy("127.0.0.1", services.pg_port, mode) as proxy:
            routed = Backend(services.dsn + f" port={proxy.port}", backend.schema, backend.objects)
            with closing(routed.connect()) as operation:
                try:
                    with query(operation, reader) as session:
                        proxy.armed.set()
                        bound.capture(session, *context, reader, kind="static_b")
                except CommitUnknown:
                    pass
                else:
                    raise AssertionError("Capture COMMIT uncertainty hidden")
            assert proxy.dropped.wait(5) and proxy.observation["injected"] == 1
            assert proxy.observation["server_committed"] == (mode == "ack_lost")
            assert operation.closed and session.connection.closed
        require_no_pins(backend)

    reader = str(uuid.uuid4())
    with closing(connect()) as operation, connect() as probe:
        lost = False
        try:
            with query(operation, reader) as session:
                bound.capture(session, *context, reader, kind="static_b")
                with bound.open_ranges(session, reader) as view:
                    assert probe.execute(
                        "SELECT pg_terminate_backend(%s, 5000) AS stopped", (operation.info.backend_pid,)
                    ).fetchone()["stopped"]
                    lost = True
                    view.authorize()
                    raise AssertionError("Authorized after losing the operation lock")
        except psycopg.OperationalError:
            assert lost
        assert operation.closed and session.connection.closed
    require_no_pins(backend)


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


def check_cancelled_origin_limit(args, server, store, context, query):
    first, second, third, fourth = (
        {"op": "read", "role": "source", "offset": offset, "length": RANGE_BLOCK_BYTES}
        for offset in range(0, 4 * RANGE_BLOCK_BYTES, RANGE_BLOCK_BYTES)
    )
    parked = {offset: Event() for offset in (first["offset"], second["offset"])}
    received = {item["offset"]: Event() for item in (third, fourth)}
    third_started, release = Event(), Event()
    receive = broker.receive
    before = len(store.ranges)

    def record(stream, *args):
        payload = receive(stream, *args)
        if payload.get("offset") in received:
            received[payload["offset"]].set()
        return payload

    def pause(_, offset):
        if offset in parked and not parked[offset].is_set():
            parked[offset].set()
            assert release.wait(15)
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
            require_reader_pins(server.bound.backend, 6, wait=3)
            assert len(store.ranges) == before + 2
            with sql_client(
                args.driver, server.path, args.output_dir / "cache-other"
            ) as sql:
                sql(query)
            require_reader_pins(server.bound.backend, 6)
            after_foreign = len(store.ranges)
            release.set()
            assert len(response(stream)) == RANGE_BLOCK_BYTES
            send_request(stream, {"op": "close"})
            assert not response(stream)
    finally:
        release.set()
        store.on_range = None
    require_no_pins(server.bound.backend)
    assert [entry[2] for entry in store.ranges[after_foreign:]] == [third["offset"]]


def check_reader_lifetime(server, store, context, *, active_get):
    backend = server.bound.backend
    reclaimer = ReaderReclaimer(backend, server.bound.metadata)
    entered, release = Event(), Event()

    def pause(*_):
        entered.set()
        assert release.wait(10)

    try:
        with (
            ThreadPoolExecutor(max_workers=1) as pool,
            broker_peer(server.path, context) as (_, stream),
        ):
            if active_get:
                store.on_range = pause
                send_request(
                    stream,
                    {
                        "op": "read",
                        "role": "source",
                        "offset": 0,
                        "length": RANGE_BLOCK_BYTES,
                    },
                )
                assert entered.wait(5)
            with backend.connect() as c:
                row = c.execute(
                    "SELECT session_uuid, backend_pid, reader FROM reader_sessions "
                    "JOIN reader_session_views USING (session_uuid)"
                ).fetchone()
                session = str(row["session_uuid"])
                if not active_get:
                    healthy = pool.submit(reclaimer.begin, session, 1, 1, Budget())
                    try:
                        healthy.result(timeout=3)
                    except ContractError as error:
                        assert str(error) == "READER_ACTIVE"
                    else:
                        raise AssertionError("Reclaimer accepted a live idle reader")
                assert c.execute(
                    "SELECT pg_terminate_backend(%s, 5000) AS stopped",
                    (row["backend_pid"],),
                ).fetchone()["stopped"]
            reader = row["reader"]
            budget = Budget(objects=2)
            pending = pool.submit(reclaimer.begin, session, 1, 1, budget)
            try:
                if active_get:
                    time.sleep(0.3)
                    assert not pending.done(), (
                        "Reclaimer overtook the active S3 request"
                    )
                    require_reader_pins(backend, 2)
                    release.set()
                assert pending.result(timeout=4)["fence"] == 2
            finally:
                release.set()
            assert (
                len(reclaimer.view(session, 1, reader, 1, budget)["released_units"])
                == 2
            )
            assert reclaimer.finish(session, 1, 1, budget)["finished"]
            require_reader_pins(backend, 0)
    finally:
        release.set()
        store.on_range = None
    # Reclaim receipts are retained. Remove this fixture's completed records
    # before checking the clean private-session lifecycle in subsequent cases.
    with backend.connect() as c, c.transaction():
        c.execute("DELETE FROM reader_reclaims WHERE reader=%s", (reader,))
        c.execute("DELETE FROM reader_session_views WHERE reader=%s", (reader,))
        c.execute("DELETE FROM bound_readers WHERE reader=%s", (reader,))
        c.execute("DELETE FROM readers WHERE id=%s", (reader,))
        c.execute("DELETE FROM reader_sessions WHERE session_uuid=%s", (session,))
    require_no_pins(backend)


def check_broker_restart(path, backend, context, services):
    env = dict(
        os.environ,
        DUCKLAKE_VORTEX_PG_DSN=services.dsn,
        AWS_ACCESS_KEY_ID="r6-admin",
        AWS_SECRET_ACCESS_KEY=services.secret,
        # The production CLI's explicit signing region must win.
        AWS_DEFAULT_REGION="us-west-2",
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
        "--s3-region",
        "us-east-1",
        "--bucket",
        services.bucket,
        "--prefix",
        "static-b/",
    ]
    before_publish = """
import os
import signal
import sys
sys.path.insert(0, sys.argv.pop(1))
import vortex_static_b_broker as broker
broker.RemoteSearchServer.publish_socket = lambda *_: os.kill(os.getpid(), signal.SIGKILL)
broker.main()
"""
    stopped = subprocess.run(
        [
            *command[:2],
            "-c",
            before_publish,
            str(Path(broker.__file__).parent),
            *command[3:],
        ],
        check=False,
        env=env,
        timeout=10,
    )
    assert stopped.returncode == -signal.SIGKILL and not path.exists()
    assert (path.with_name(path.name + ".bind") / "socket").is_socket()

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


def check_foreign_socket(server):
    path = server.path.with_name("foreign.sock")
    with unix_socket.socket(unix_socket.AF_UNIX, unix_socket.SOCK_STREAM) as foreign:
        foreign.bind(str(path))
        inode = path.lstat().st_ino
        try:
            with RemoteSearchServer(path, server.bound):
                raise AssertionError("An unowned socket was replaced")
        except ContractError as error:
            assert str(error) == "BROKER_SOCKET_PATH_OCCUPIED"
        assert path.lstat().st_ino == inode
        foreign.listen()
        with unix_socket.socket(unix_socket.AF_UNIX, unix_socket.SOCK_STREAM) as peer:
            peer.connect(str(path))
        path.unlink()


def check_cache_recovery(args, server, store, query, index_key, posting_start, target_id):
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
        foreign_blocks = retry / "blocks"
        large = 65 * 1024 * 1024
        with foreign_blocks.open("wb") as file:
            file.seek(large)
            file.write(b"tail")
        foreign_blocks.chmod(0o600)
        sql(query, "cache directory is unowned")
        assert foreign_blocks.stat().st_size == large + 4
        with foreign_blocks.open("rb") as file:
            file.seek(large)
            assert file.read() == b"tail"
        assert keep.read_text() == "unrelated"
        foreign_blocks.unlink()
        keep.unlink()
        unowned.rmdir()
        sql(query)
    require_no_pins(backend)

    owned = retry / "query-work"
    (owned / ".ducklake-vortex-workspace-v1").unlink()
    marker_conflict = owned / "keep"
    marker_conflict.write_text("unrelated staging")
    with sql_client(args.driver, server.path, retry) as sql:
        sql(query, "staging directory is unowned")
        assert marker_conflict.read_text() == "unrelated staging"
        marker_conflict.unlink()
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
        with TemporaryDirectory(prefix="r6-sql-home-") as home, subprocess.Popen(
            [str(args.driver)],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            text=True,
            env=sql_environment(server.path, cache, home),
        ) as child:
            try:
                child.stdin.write(query + "\n")
                child.stdin.flush()
                assert parked.wait(10), "SQL did not reach a posting read after staging"
                (routing,) = workspace.glob("query-*")
                (lease,) = routing.iterdir()
                assert lease.name.startswith(".vortex-index-")
                assert (lease / "spfresh" / "rows.bin").stat().st_mode & 0o777 == 0o400
                assert not list(routing.glob("*/manifest.json"))
                assert not (lease / "spfresh" / "native" / "postings.bin").exists()
                child.kill()
                assert child.wait(timeout=5) == -signal.SIGKILL
            finally:
                release.set()
                if child.poll() is None:
                    child.kill()
    finally:
        store.on_range = None
    require_no_pins(backend)
    stale = set(workspace.glob("query-*"))
    assert len(stale) == 1, "Expected one abandoned routing workspace"
    keep = cache / "other-file"
    keep.write_text("keep")
    archive = workspace / "query-archive"
    archive.mkdir()
    (archive / "keep").write_text("keep archive")
    with sql_client(args.driver, server.path, cache) as sql:
        # The native driver only returns values for a single row and column.
        ranked_ids = f"SELECT to_json(list(id)) FROM ({query}) hits"
        first = json.loads(sql(ranked_ids))
        assert len(first) == len(set(first)) == 5 and first[0] == target_id, first
        require_no_pins(backend)
        assert all(not path.exists() for path in stale)
        # Only the node's verified lease survives delivery. A second broker
        # session for the same immutable version must reuse that exact lease.
        (routing,) = set(workspace.glob("query-*")) - {archive}
        (lease,) = routing.glob(".vortex-index-*")
        rows = lease / "spfresh" / "rows.bin"
        identity = rows.stat()
        assert not (lease / "spfresh" / "native" / "postings.bin").exists()
        # Deny the first recheck on a warm node. Cleanup must release the
        # rejected reader and leave the verified files usable by a later query.
        view = server.bound._materialization_view

        def deny_recheck(*args, include_identity=True):
            if not include_identity:
                raise ContractError("READER_FENCED")
            return view(*args, include_identity=True)

        with patch.object(server.bound, "_materialization_view", deny_recheck):
            sql(ranked_ids, "READER_FENCED")
        require_no_pins(backend)
        assert json.loads(sql(ranked_ids)) == first
        require_no_pins(backend)
        assert set(workspace.glob("query-*")) == {archive, routing}
        assert list(routing.iterdir()) == [lease]
        assert os.path.samestat(identity, rows.stat())
        assert keep.read_text() == "keep"
        assert (archive / "keep").read_text() == "keep archive"
    assert list(workspace.glob("query-*")) == [archive]
    require_no_pins(backend)


def check_storage_layout(services, store):
    old = Backend(services.dsn, "r6_static_b_old_layout", store)
    old.initialize(str(uuid.uuid4()), str(uuid.uuid4()))
    unit = old.register_source("captured", b"source", "1", 1)
    with old.connect() as c:
        c.execute(
            "INSERT INTO readers VALUES('old-reader','vector',NULL,0,jsonb_build_array(%s::text),false)",
            (unit,),
        )
        c.execute("INSERT INTO refs VALUES('reader','old-reader',%s)", (unit,))
        c.execute(
            "INSERT INTO requests(id,payload_hash,source,expected,claim,state) "
            "VALUES('old-request','hash',%s,0,1,'prepared')",
            (unit,),
        )
        c.execute("ALTER TABLE control DROP CONSTRAINT control_layout_check")
        c.execute("UPDATE control SET layout=1 WHERE singleton")
        c.execute("ALTER TABLE objects DROP COLUMN range_hashes")
    with patch.object(store, "query_only", True):
        for operation, arguments in (
            (old.register_source, ("obsolete-layout", b"source", "1", 1)),
            (old.materialize, ("old-reader",)),
            (old.status, ("old-request",)),
            (old.reconcile, ("old-request", "hash")),
        ):
            try:
                operation(*arguments)
            except ContractError as error:
                assert str(error) == "UNSUPPORTED_LAYOUT"
            else:
                raise AssertionError(
                    f"Old storage schema accepted {operation.__name__}"
                )
    assert not old.copies
    with old.connect() as c:
        assert c.execute("SELECT id FROM units").fetchall() == [{"id": unit}]
        assert c.execute("SELECT unit FROM objects").fetchall() == [{"unit": unit}]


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
    for row_id, component in ((10000, -1.0), (10001, -2.0)):
        rows[row_id].update(embedding=[component] + [0.0] * 15, category="native-score")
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
                sql("PROFILE VORTEX SELECT error('profile-query-failure')", "profile-query-failure")
                assert sql("SELECT 42") == "42"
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
            check_pinned_view(server.bound, context)
            check_broker_connections(server, context)
            check_broker_failures(server.bound, context, services)
            check_idle_view(server, context)
            check_cancelled_origin_limit(args, server, store, context, query)
            check_reader_lifetime(server, store, context, active_get=False)
            check_reader_lifetime(server, store, context, active_get=True)
            check_foreign_socket(server)
            check_broker_restart(
                args.output_dir / "restart.sock", backend, context, services
            )
            check_cache_recovery(
                args, server, store, query, objects["index"]["key"], posting_start, rows[1170]["id"]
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
        # Header and manifest share one cache block in this fixture. The
        # dense reader can fill through padding, never through a posting.
        fixed = [
            (off, length) for key, _, off, length in cold
            if key == objects["index"]["key"] and off < posting_start
        ]
        assert fixed[0] == (0, RANGE_BLOCK_BYTES), fixed
        cursor = 0
        for off, length in fixed:
            assert off == cursor and 0 < length <= 1024 * 1024, fixed
            cursor += length
        assert cursor == posting_start, (fixed, posting_start)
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
        edge = search_args(context, [1.0000001192092896] + [0.0] * 15)
        native_hits = query(edge + ", category:='native-score'")[1]
        assert [(hit["id"], hit["distance"]) for hit in native_hits] == [
            (10000, 4.0),
            (10001, 9.0),
        ]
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
