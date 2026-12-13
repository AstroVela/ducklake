"""Explicit PostgreSQL reader ownership; no TTL, reconnect or orphan adoption."""

from contextlib import closing, contextmanager, nullcontext
import struct

from psycopg.types.json import Jsonb

from vortex_remote_backend import require, sha
from vortex_postgres_metadata import canonical_uuid, integer


def _operation_key(lifetime_key):
    # PostgreSQL's two-integer advisory key space is separate from bigint lifetime keys.
    return struct.unpack("!ii", lifetime_key.to_bytes(8, "big", signed=True))


# Ask for the holder's activity only. The PID can be reused, so match its
# start timestamp as well as the exact database and both lock-key halves.
LIFETIME_LOCK_SQL = """SELECT 1 FROM pg_catalog.pg_locks l
    JOIN pg_catalog.pg_stat_get_activity(%s::integer) a ON a.pid=l.pid WHERE
    l.locktype='advisory' AND l.granted AND l.mode='ExclusiveLock' AND l.objsubid=1
    AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())
    AND a.backend_start=%s AND l.classid=%s AND l.objid=%s"""
OWNED_VIEW_SQL = "SELECT 1 FROM reader_session_views WHERE reader=%s AND session_uuid=%s AND session_fence=%s"


def _lifetime_parameters(key, pid, started):
    bits = key & (2**64 - 1)
    return pid, started, bits >> 32, bits & (2**32 - 1)


def _lifetime_lock_held(c, key, pid, started):
    return c.execute(LIFETIME_LOCK_SQL, _lifetime_parameters(key, pid, started)).fetchone() is not None


def _operation_connection(backend, shared):
    # A broker owns the shared connection for exactly one query. Ordinary
    # multi-view sessions instead own a fresh connection for each operation.
    return closing(backend.connect()) if shared is None else nullcontext(shared)


class ReaderSession:
    def __init__(self, backend, metadata, session_uuid, owner_uuid, connection, row):
        self.backend, self.metadata = backend, metadata
        self.id, self.owner, self.connection = session_uuid, owner_uuid, connection
        self.fence, self.key = row["fence"], row["lock_key"]
        self.pid, self.started = row["backend_pid"], row["backend_start"]
        self._broker_connection = None

    @classmethod
    def open(cls, backend, metadata, session_uuid, owner_uuid):
        return cls._register(backend, metadata, session_uuid, owner_uuid, None)

    @classmethod
    @contextmanager
    def broker(cls, backend, metadata, session_uuid, owner_uuid):
        """Lend one operation connection to this private reader until its final check."""
        with closing(backend.connect()) as operation:
            session = cls._register(backend, metadata, session_uuid, owner_uuid, operation)
            session._broker_connection = operation
            try:
                yield session
            finally:
                session._broker_connection = None

    @classmethod
    def _register(cls, backend, metadata, session_uuid, owner_uuid, operation):
        parsed, owner = canonical_uuid(session_uuid), canonical_uuid(owner_uuid)
        connection = None
        try:
            with _operation_connection(backend, operation) as c, backend._transaction(c):
                state = backend._control(c)
                metadata.catalog(c)
                require(
                    not c.execute("SELECT 1 FROM reader_sessions WHERE session_uuid=%s", (parsed,)).fetchone(),
                    "READER_SESSION_EXISTS",
                )
                key = int.from_bytes(
                    bytes.fromhex(sha((str(state["catalog"]) + ":" + session_uuid).encode()))[:8], "big", signed=True
                )
                connection = backend.connect()
                process = connection.execute(
                    "SELECT pid,backend_start,pg_try_advisory_lock(%s) AS held "
                    "FROM pg_catalog.pg_stat_get_activity(pg_backend_pid())", (key,),
                ).fetchone()
                require(process and process["held"], "READER_LOCK_BUSY")
                row = c.execute(
                    "INSERT INTO reader_sessions VALUES(%s,%s,%s,%s,%s,1,'active',NULL,NULL) RETURNING *",
                    (parsed, owner, key, process["pid"], process["backend_start"]),
                ).fetchone()
            return cls(backend, metadata, session_uuid, owner_uuid, connection, row)
        except BaseException:
            if connection is not None:
                connection.close()
            raise

    def disconnect(self):
        # Disconnecting this holder never removes durable pins or changes metadata.
        self.connection.close()

    def _require_connection(self):
        require(not self.connection.closed and self.connection.info.backend_pid == self.pid, "READER_DISCONNECTED")

    def require_lock(self, c):
        self._require_connection()
        require(
            _lifetime_lock_held(c, self.key, self.pid, self.started),
            "READER_DISCONNECTED",
        )

    def _require_owner(self, row):
        require(
            row
            and row["state"] == "active"
            and row["fence"] == self.fence
            and str(row["owner_uuid"]) == self.owner
            and row["lock_key"] == self.key
            and row["backend_pid"] == self.pid
            and row["backend_start"] == self.started,
            "READER_FENCED",
        )

    def require_active(self, c):
        row = c.execute(
            f"""SELECT t.layout,s.*,EXISTS ({LIFETIME_LOCK_SQL}) AS lifetime_held
                FROM typed_catalog t LEFT JOIN reader_sessions s ON s.session_uuid=%s WHERE t.singleton""",
            (*_lifetime_parameters(self.key, self.pid, self.started), canonical_uuid(self.id)),
        ).fetchone()
        self.metadata.require_layout(row)
        self._require_owner(row)
        self._require_connection()
        require(row["lifetime_held"], "READER_DISCONNECTED")

    @contextmanager
    def operation(self, backend, metadata):
        require(self.backend is backend and self.metadata is metadata, "READER_CATALOG_MISMATCH")
        with _operation_connection(backend, self._broker_connection) as c, backend._transaction(c):
            state = backend._control(c)
            self.require_active(c)
            yield c, state
            self.require_lock(c)

    @contextmanager
    def serialized_operation(self, backend, metadata):
        require(self.backend is backend and self.metadata is metadata, "READER_CATALOG_MISMATCH")
        with _operation_connection(backend, self._broker_connection) as c:
            # Keep the session operation ordered through local completion and disconnect.
            c.execute("SELECT pg_advisory_lock(%s::integer,%s::integer)", _operation_key(self.key))
            yield c

    def view(self, c, reader):
        require(
            c.execute(OWNED_VIEW_SQL, (reader, canonical_uuid(self.id), self.fence)).fetchone(),
            "READER_VIEW_OWNER_MISMATCH",
        )

    def pin_query(self, reader, *, include_identity):
        # Execute only after taking the control lock, with a fresh READ
        # COMMITTED snapshot. The anchor preserves the specific rejection
        # even if a joined row has disappeared.
        session = canonical_uuid(self.id)
        identity = ",b.identity" if include_identity else ""
        return (
            f"""SELECT t.layout,s.state,s.fence,s.owner_uuid,s.lock_key,s.backend_pid,s.backend_start,
                EXISTS ({LIFETIME_LOCK_SQL}) AS lifetime_held,
                EXISTS ({OWNED_VIEW_SQL}) AS owns_view,
                ARRAY(SELECT unit FROM refs WHERE kind='reader' AND holder=%s) AS pins,
                r.id,r.kind,r.root,r.revision,r.units,r.closed,b.table_uuid,b.snapshot_id{identity}
            FROM (VALUES (1)) AS anchor(n)
            LEFT JOIN typed_catalog t ON t.singleton
            LEFT JOIN reader_sessions s ON s.session_uuid=%s
            LEFT JOIN readers r ON r.id=%s AND NOT r.closed
            LEFT JOIN bound_readers b ON b.reader=r.id""",
            (
                *_lifetime_parameters(self.key, self.pid, self.started),
                reader, session, self.fence, reader, session, reader,
            ),
        )

    def checked_view(self, row, reader, *, include_identity):
        self.metadata.require_layout(row)
        self._require_owner(row)
        self._require_connection()
        require(row["lifetime_held"], "READER_DISCONNECTED")
        require(row["owns_view"], "READER_VIEW_OWNER_MISMATCH")
        require(row["table_uuid"] is not None, "VIEW_CLOSED")
        require(row["id"] == reader, "READVIEW_BINDING_CHANGED")
        require(set(row["pins"]) == set(row["units"]), "VIEW_NOT_PINNED")
        fields = ("id", "kind", "root", "revision", "units", "closed", "table_uuid", "snapshot_id")
        if include_identity:
            fields += ("identity",)
        return {field: row[field] for field in fields}


class ReaderReclaimer:
    def __init__(self, backend, metadata):
        require(metadata.backend is backend, "METADATA_CATALOG_MISMATCH")
        self.backend, self.metadata = backend, metadata

    def status(self, session_uuid):
        with self.backend.transaction() as (c, _):
            self.metadata.catalog(c)
            row = c.execute(
                "SELECT * FROM reader_sessions WHERE session_uuid=%s", (canonical_uuid(session_uuid),)
            ).fetchone()
            require(row is not None, "UNKNOWN_READER_SESSION")
            return row

    @staticmethod
    def charge(budget, key):
        # Releasing a bounded view's at-most-two pins reads/deletes no payload.
        # Use the caller's existing global work budget; never allocate one here.
        if key in budget.admitted:
            require(budget.admitted[key] == 0, "GC_BUDGET")
        else:
            budget.check(key, 0)
            budget.admitted[key] = 0

    @staticmethod
    def target(c, session_uuid, original):
        parsed = canonical_uuid(session_uuid)
        integer(original, 1, 2**63 - 1, "BAD_READER_FENCE")
        row = c.execute("SELECT * FROM reader_sessions WHERE session_uuid=%s", (parsed,)).fetchone()
        require(row is not None, "UNKNOWN_READER_SESSION")
        require(original == 1, "STALE_READER_FENCE")
        return row

    def begin(self, session_uuid, original, token, budget):
        token = integer(token, 1, 2**63 - 1, "BAD_OWNER")
        with closing(self.backend.connect()) as c, self.backend._transaction(c):
            self.backend._control(c, token, lock=False)
            self.metadata.catalog(c)
            row = self.target(c, session_uuid, original)
            key = row["lock_key"]
            if row["state"] == "active" and row["fence"] == original:
                require(
                    not _lifetime_lock_held(c, key, row["backend_pid"], row["backend_start"]),
                    "READER_ACTIVE",
                )
            # Wait for this reader without holding the catalog-wide control row.
            c.execute("SELECT pg_advisory_xact_lock(%s::integer,%s::integer)", _operation_key(key))
            self.backend._control(c, token)
            self.metadata.catalog(c)
            row = self.target(c, session_uuid, original)
            require(row["lock_key"] == key, "READER_SESSION_CHANGED")
            if row["intent"] is not None:
                return row["intent"]
            require(row["state"] == "active" and row["fence"] == original, "READER_SESSION_CLOSED")
            require(
                c.execute("SELECT pg_try_advisory_xact_lock(%s) AS held", (row["lock_key"],)).fetchone()["held"],
                "READER_ACTIVE",
            )
            self.charge(budget, "reader-session:" + session_uuid)
            intent = {
                "session_uuid": session_uuid,
                "owner_uuid": str(row["owner_uuid"]),
                "original_fence": original,
                "fence": original + 1,
            }
            c.execute(
                "UPDATE reader_sessions SET fence=%s,state='reclaiming',intent=%s WHERE session_uuid=%s",
                (original + 1, Jsonb(intent), canonical_uuid(session_uuid)),
            )
        return intent

    def view(self, session_uuid, original, reader, token, budget):
        with self.metadata._write_transaction(token) as (c, _):
            self.metadata.catalog(c)
            row = self.target(c, session_uuid, original)
            require(row["intent"] is not None and row["fence"] == original + 1, "NO_READER_RECLAIM_INTENT")
            require(
                c.execute(
                    "SELECT 1 FROM reader_session_views WHERE reader=%s AND session_uuid=%s AND session_fence=%s",
                    (reader, canonical_uuid(session_uuid), original),
                ).fetchone(),
                "READER_VIEW_OWNER_MISMATCH",
            )
            old = c.execute("SELECT receipt FROM reader_reclaims WHERE reader=%s", (reader,)).fetchone()
            if old is not None:
                return old["receipt"]
            require(row["state"] == "reclaiming", "READER_SESSION_CLOSED")
            view = c.execute("SELECT * FROM readers WHERE id=%s", (reader,)).fetchone()
            require(not view["closed"], "VIEW_CLOSED")
            pins = [
                r["unit"]
                for r in c.execute(
                    "SELECT unit FROM refs WHERE kind='reader' AND holder=%s ORDER BY unit", (reader,)
                ).fetchall()
            ]
            require(len(view["units"]) <= 2 and (not pins or pins == sorted(view["units"])), "READER_PIN_SET")
            self.charge(budget, "reader-view:" + reader)
            receipt = {
                "session_uuid": session_uuid,
                "reader": reader,
                "original_fence": original,
                "fence": original + 1,
                "released_units": pins,
                "bytes": 0,
            }
            c.execute("DELETE FROM refs WHERE kind='reader' AND holder=%s", (reader,))
            c.execute("UPDATE readers SET closed=true WHERE id=%s", (reader,))
            c.execute(
                "INSERT INTO reader_reclaims VALUES(%s,%s,%s,%s)",
                (reader, canonical_uuid(session_uuid), original, Jsonb(receipt)),
            )
        return receipt

    def finish(self, session_uuid, original, token, budget):
        with self.metadata._write_transaction(token) as (c, _):
            self.metadata.catalog(c)
            row = self.target(c, session_uuid, original)
            require(row["intent"] is not None and row["fence"] == original + 1, "NO_READER_RECLAIM_INTENT")
            if row["receipt"] is not None:
                return row["receipt"]
            require(row["state"] == "reclaiming", "READER_SESSION_CLOSED")
            require(
                not c.execute(
                    "SELECT 1 FROM reader_session_views b JOIN readers r ON r.id=b.reader WHERE b.session_uuid=%s AND NOT r.closed",
                    (canonical_uuid(session_uuid),),
                ).fetchone(),
                "READER_VIEWS_REMAIN",
            )
            require(
                not c.execute(
                    "SELECT 1 FROM refs r JOIN reader_session_views b ON r.kind='reader' AND r.holder=b.reader WHERE b.session_uuid=%s",
                    (canonical_uuid(session_uuid),),
                ).fetchone(),
                "READER_PINS_REMAIN",
            )
            self.charge(budget, "reader-session:" + session_uuid)
            receipt = dict(row["intent"], finished=True)
            c.execute(
                "UPDATE reader_sessions SET state='reclaimed',receipt=%s WHERE session_uuid=%s",
                (Jsonb(receipt), canonical_uuid(session_uuid)),
            )
        return receipt
