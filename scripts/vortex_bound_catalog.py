"""Strict typed identity boundary for the experimental PostgreSQL/S3 components.

Every entry uses a UUID/schema or a persisted scoped identity. No identity is
inferred from the storage fixture's catalog-wide table seed, and no old layout
or unbound request is adopted on failure.
"""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import re
import struct
from threading import Lock
from types import MappingProxyType

from psycopg.types.json import Jsonb

from vortex_remote_backend import CommitUnknown, LIMITS, RANGE_BLOCK_BYTES, canonical, require, sha
from vortex_postgres_metadata import MAX_EPOCH, canonical_uuid, encoded_row, integer, normalized
from vortex_reader_sessions import ReaderSession


def native_row_count(source):
    require("native_file" in source and "row_ids" not in source, "UNSUPPORTED_DUCKLAKE_SOURCE_LAYOUT")
    return integer(source["native_file"]["rows"], 65, LIMITS["rows"], "ROW_VECTOR_BUDGET")


def source_row_count(source):
    # Native row addresses are file offsets. Explicit typed sources can
    # instead have an arbitrary physical ID at each offset.
    if "native_file" in source:
        return native_row_count(source)
    return len(source["row_ids"])


def pack_binding(source):
    return {
        "table_uuid": source["table_uuid"],
        "schema_hash": source["schema_hash"],
        "source_snapshot": source["snapshot_id"],
        "source_rows": source_row_count(source),
        "row_digest": source["row_digest"],
        "projection_digest": source.get("projection_digest"),
        "field_ids": source["field_ids"],
        "dimension": source["dimension"],
    }


@dataclass(frozen=True)
class PinnedObject:
    key: str
    role: str
    version: str
    etag: str
    size: int
    sha: str
    range_hashes: str


class RangeReadView:
    """Objects and visibility from an owned query, valid while its operation lock is held."""

    def __init__(self, objects, captured, catalog_uuid, authorize, store, connection):
        self.objects = MappingProxyType(objects)
        self.snapshot_id = captured["snapshot_id"]
        self.catalog_uuid = catalog_uuid
        self.identity = captured["identity"]
        self._authorize = authorize
        self._store = store
        self._connection = connection
        self._active = True
        self._lock = Lock()

    def _check(self):
        require(self._active, "RANGE_VIEW_RELEASED")
        self._authorize()

    def authorize(self):
        with self._lock:
            self._check()

    def read(self, key, offset, length):
        # The operation connection is shared. Finish waits for an active GET before
        # releasing the PG advisory lock that fences physical reclamation.
        with self._lock:
            self._check()
            obj = self.objects.get(key)
            require(obj is not None, "OBJECT_NOT_IN_READVIEW")
            data = self._store.read_range_once(
                obj.key, obj.version, obj.etag, obj.size, offset, length, connection=self._connection,
            )
            self._check()
            return data

    def _finish(self, validate):
        with self._lock:
            try:
                if validate:
                    self._check()
            finally:
                self._active = False
                if self._connection is not None:
                    self._connection.close()


class BoundCatalog:
    def __init__(self, backend, metadata):
        require(metadata.backend is backend, "METADATA_CATALOG_MISMATCH")
        self.backend, self.metadata, self.copies = backend, metadata, {}
        self._copies_lock = Lock()

    @staticmethod
    def label(value):
        require(type(value) is str and re.fullmatch(r"[a-z0-9-]{1,80}", value), "BAD_IDENTIFIER")
        return value

    @classmethod
    def request_key(cls, table_uuid, epoch, request_id):
        canonical_uuid(table_uuid)
        integer(epoch, 1, MAX_EPOCH, "BAD_EPOCH")
        return f"{table_uuid}:{epoch}:{cls.label(request_id)}"

    def target(self, c, name, table_uuid, schema_hash, epoch=None):
        self.metadata.catalog(c)
        table = self.metadata.target(c, name, table_uuid)
        require(bytes(table["schema_hash"]).hex() == schema_hash, "STALE_SCHEMA")
        if epoch is not None:
            integer(epoch, 1, MAX_EPOCH, "BAD_EPOCH")
            require(epoch >= int(table["request_epoch"]), "EXPIRED_REQUEST")
            require(epoch == int(table["request_epoch"]), "FUTURE_REQUEST")
        return table

    @staticmethod
    def schema(c, table):
        fields = c.execute(
            "SELECT * FROM typed_fields WHERE table_uuid=%s ORDER BY ordinal", (table["table_uuid"],)
        ).fetchall()
        data = b"".join(
            struct.pack("!qI", f["field_id"], f["ordinal"])
            + bytes(f["name"])
            + b"\0"
            + f["logical_type"].encode()
            + bytes([f["nullable"]])
            for f in fields
        ) + struct.pack("!I", table["dimension"])
        require(sha(data) == bytes(table["schema_hash"]).hex(), "SCHEMA_DESCRIPTOR_CHANGED")
        vector = next((f for f in fields if f["ordinal"] == 1), None)
        require(vector and vector["logical_type"] == "FLOAT[]" and not vector["nullable"], "VECTOR_FIELD_MISMATCH")
        return {
            "table_uuid": str(table["table_uuid"]),
            "table_id": table["table_id"],
            "schema_hash": bytes(table["schema_hash"]).hex(),
            "dimension": table["dimension"],
            "vector_field_id": vector["field_id"],
            "field_ids": [f["field_id"] for f in fields],
        }

    def snapshot(self, c, table, snapshot):
        state = self.metadata.catalog(c)
        integer(snapshot, 0, 2**63 - 1, "BAD_SNAPSHOT")
        require(
            table["begin_snapshot"] <= snapshot <= state["snapshot"]
            and (table["end_snapshot"] is None or snapshot < table["end_snapshot"]),
            "TABLE_NOT_IN_SNAPSHOT",
        )
        # Bound typed capture bytes before fetching variable-width row contents.
        size = c.execute(
            """SELECT count(*) AS n,coalesce(sum(128+cardinality(embedding)*5+
            coalesce(octet_length(category),0)+coalesce(octet_length(payload),0)+coalesce(octet_length(data),0)+
            coalesce(cardinality(numbers)*5,0)),0) AS bytes FROM typed_rows WHERE table_uuid=%s AND
            begin_snapshot<=%s AND (end_snapshot IS NULL OR end_snapshot>%s)""",
            (table["table_uuid"], snapshot, snapshot),
        ).fetchone()
        require(size["n"] <= LIMITS["rows"] and size["bytes"] <= LIMITS["source"], "TYPED_CAPTURE_BUDGET")
        rows = self.metadata._rows(c, table["table_uuid"], snapshot)
        digest = hashlib.sha256()
        projection = hashlib.sha256()
        for row in rows:
            digest.update(struct.pack("!q", row["physical_row_id"]))
            typed = normalized({k: v for k, v in row.items() if k != "physical_row_id"}, table["dimension"])
            digest.update(encoded_row(typed))
            projection.update(encoded_row(dict(typed, f32=None, f64=None, data=None, numbers=None)))
        identity = dict(
            self.schema(c, table),
            snapshot_id=snapshot,
            row_ids=[r["physical_row_id"] for r in rows],
            row_digest=digest.hexdigest(),
            projection_digest=projection.hexdigest(),
        )
        return identity, rows

    @staticmethod
    def stored_unit(c, unit, table_uuid):
        canonical_uuid(table_uuid)
        binding = c.execute(
            "SELECT b.*,u.kind,u.state,u.table_uuid AS storage_uuid FROM bound_units b JOIN units u ON u.id=b.unit WHERE b.unit=%s",
            (unit,),
        ).fetchone()
        require(
            binding and str(binding["table_uuid"]) == table_uuid and str(binding["storage_uuid"]) == table_uuid,
            "UNIT_BINDING_MISMATCH",
        )
        return binding

    def unit(self, c, unit, table_uuid):
        binding = self.stored_unit(c, unit, table_uuid)
        table = c.execute("SELECT * FROM typed_tables WHERE table_uuid=%s", (binding["table_uuid"],)).fetchone()
        require(table is not None, "UNKNOWN_TABLE_UUID")
        identity, _ = self.snapshot(c, table, binding["identity"]["snapshot_id"])
        require(identity == binding["identity"], "SOURCE_BINDING_CHANGED")
        return binding

    @staticmethod
    def insert_binding(c, unit, identity):
        c.execute(
            "INSERT INTO bound_units VALUES(%s,%s,%s,%s,%s,%s)",
            (
                unit,
                canonical_uuid(identity["table_uuid"]),
                identity["table_id"],
                bytes.fromhex(identity["schema_hash"]),
                identity["dimension"],
                Jsonb(identity),
            ),
        )

    def register_source(self, name, table_uuid, schema_hash, snapshot, source_id, data, token):
        with self.metadata._write_transaction(token) as (c, _):
            table = self.target(c, name, table_uuid, schema_hash)
            identity, _ = self.snapshot(c, table, snapshot)
            return self._allocate_source(c, identity, source_id, data, token)

    def _allocate_source(self, c, identity, source_id, data, token):
        self.label(source_id)
        require(0 < len(data) <= LIMITS["source"], "SOURCE_BUDGET")
        require(source_row_count(identity) * identity["dimension"] * 4 <= LIMITS["vector"], "ROW_VECTOR_BUDGET")
        table_uuid = identity["table_uuid"]
        unit = f"source:{table_uuid}:{source_id}"
        key = self.backend.objects.prefix + f"{table_uuid}/owner-{token}/source-{source_id}"
        c.execute(
            "INSERT INTO units VALUES(%s,'source',%s,'allocated',%s,%s)",
            (unit, len(data), str(identity["snapshot_id"]), canonical_uuid(table_uuid)),
        )
        c.execute(
            "INSERT INTO objects(key,unit,role,size,sha) VALUES(%s,%s,'source',%s,%s)",
            (key, unit, len(data), sha(data)),
        )
        self.insert_binding(c, unit, identity)
        c.execute("INSERT INTO refs VALUES('build',%s,%s)", (unit, unit))
        return unit

    def source_ticket(self, name, table_uuid, schema_hash, unit, data, token):
        with self.metadata._write_transaction(token) as (c, _):
            self.target(c, name, table_uuid, schema_hash)
            self.unit(c, unit, table_uuid)
            return self.backend._source_ticket(c, unit, data)

    def seal_source(self, name, table_uuid, schema_hash, unit, token):
        with self.metadata._write_transaction(token) as (c, _):
            self.target(c, name, table_uuid, schema_hash)
            self.unit(c, unit, table_uuid)
            self.backend._seal_source(c, unit)

    def abandon_source(self, name, table_uuid, schema_hash, unit, token):
        with self.metadata._write_transaction(token) as (c, _):
            self.target(c, name, table_uuid, schema_hash)
            binding = self.unit(c, unit, table_uuid)
            require(binding["kind"] == "source" and binding["state"] == "allocated", "SOURCE_CLOSED")
            # Retirement still waits for explicit, budgeted GC of the allocated unit.
            c.execute("DELETE FROM refs WHERE kind='build' AND holder=%s AND unit=%s", (unit, unit))

    def prepare(self, name, table_uuid, schema_hash, epoch, request_id, source, data, expected, token):
        key = self.request_key(table_uuid, epoch, request_id)
        require(0 < len(data) <= LIMITS["artifact"], "ARTIFACT_BUDGET")
        integer(expected, 0, 2**63 - 1, "BAD_REVISION")
        with self.metadata._write_transaction(token) as (c, _):
            table = self.target(c, name, table_uuid, schema_hash, epoch)
            old = c.execute("SELECT * FROM requests WHERE id=%s", (key,)).fetchone()
            if old is not None:
                require(old["source"] == source and old["expected"] == expected, "PAYLOAD_MISMATCH")
            binding = self.unit(c, source, table_uuid)
            require(binding["kind"] == "source", "INPUT_SNAPSHOT_CHANGED")
            source_file = c.execute(
                "SELECT key,version,size,sha FROM objects WHERE unit=%s AND role='source' AND sealed", (source,)
            ).fetchone()
            require(source_file and source_file["version"] not in (None, "null"), "INPUT_SNAPSHOT_CHANGED")
            index_sha = sha(data)
            digest_input = [key, binding["identity"], {"unit": source, **source_file}, index_sha, len(data), expected]
            payload_hash = sha(canonical(digest_input).encode())
            # GC preserves the sealed object's metadata, which still identifies an exact replay.
            if old is not None:
                require(old["payload_hash"] == payload_hash, "PAYLOAD_MISMATCH")
                return old
            require(
                binding["state"] == "ready"
                and c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone(),
                "INPUT_SNAPSHOT_CHANGED",
            )
            require(65 <= source_row_count(binding["identity"]) <= LIMITS["rows"], "ROW_VECTOR_BUDGET")
            head = c.execute("SELECT * FROM bound_heads WHERE table_uuid=%s", (table["table_uuid"],)).fetchone()
            require(head["revision"] == expected, "REVISION_CONFLICT")
            unit = "generation:" + key
            prefix = self.backend.objects.prefix + f"{table_uuid}/owner-{token}/{epoch}/{request_id}/"
            c.execute(
                "INSERT INTO units VALUES(%s,'generation',%s,'allocated',%s,%s)",
                (unit, len(data), str(binding["identity"]["snapshot_id"]), table["table_uuid"]),
            )
            c.execute(
                "INSERT INTO objects(key,unit,role,size,sha) VALUES(%s,%s,'index',%s,%s),(%s,%s,'manifest',0,NULL)",
                (prefix + "index", unit, len(data), index_sha, prefix + "manifest", unit),
            )
            self.insert_binding(c, unit, binding["identity"])
            c.execute(
                "INSERT INTO requests VALUES(%s,%s,%s,%s,%s,'prepared',NULL,NULL)",
                (key, payload_hash, source, expected, token),
            )
            c.execute(
                "INSERT INTO bound_requests VALUES(%s,%s,%s,%s)", (key, table["table_uuid"], Decimal(epoch), request_id)
            )
            for ref in (unit, source):
                c.execute("INSERT INTO refs VALUES('build',%s,%s)", (key, ref))
        return self.status(table_uuid, epoch, request_id)

    def status(self, table_uuid, epoch, request_id):
        key = self.request_key(table_uuid, epoch, request_id)
        with self.backend.transaction() as (c, _):
            self.metadata.catalog(c)
            require(
                c.execute("SELECT 1 FROM bound_requests WHERE request=%s", (key,)).fetchone(), "UNKNOWN_BOUND_REQUEST"
            )
            return self.backend.request(c, key)

    def request(self, c, name, table_uuid, schema_hash, epoch, request_id, token):
        self.target(c, name, table_uuid, schema_hash, epoch)
        key = self.request_key(table_uuid, epoch, request_id)
        require(
            c.execute(
                "SELECT 1 FROM bound_requests WHERE request=%s AND table_uuid=%s AND request_epoch=%s AND request_id=%s",
                (key, canonical_uuid(table_uuid), Decimal(epoch), request_id),
            ).fetchone(),
            "UNKNOWN_BOUND_REQUEST",
        )
        req = self.backend.request(c, key, token)
        self.unit(c, req["source"], table_uuid)
        self.unit(c, "generation:" + key, table_uuid)
        return req

    def adopt(self, name, table_uuid, schema_hash, epoch, request_id, token):
        with self.metadata._write_transaction(token) as (c, _):
            self.target(c, name, table_uuid, schema_hash, epoch)
            key = self.request_key(table_uuid, epoch, request_id)
            require(
                c.execute(
                    "SELECT 1 FROM bound_requests WHERE request=%s AND table_uuid=%s AND request_epoch=%s AND request_id=%s",
                    (key, canonical_uuid(table_uuid), Decimal(epoch), request_id),
                ).fetchone(),
                "UNKNOWN_BOUND_REQUEST",
            )
            req = self.backend.request(c, key)
            require(req["state"] == "prepared", "REQUEST_CLOSED")
            self.unit(c, req["source"], table_uuid)
            self.unit(c, "generation:" + key, table_uuid)
            c.execute("UPDATE requests SET claim=%s WHERE id=%s", (token, key))

    def payload_ticket(self, name, table_uuid, schema_hash, epoch, request_id, role, data, token):
        require(role in ("index", "manifest"), "BAD_ROLE")
        with self.metadata._write_transaction(token) as (c, _):
            req = self.request(c, name, table_uuid, schema_hash, epoch, request_id, token)
            obj = next(o for o in self.backend.files(c, "generation:" + req["id"]) if o["role"] == role)
            require(obj["sha"] is not None and not obj["sealed"], "NOT_UPLOADABLE")
            self.backend.identity(obj, {"sha": sha(data), "size": len(data)})
            return self.backend.objects.ticket(obj["key"], data=data, condition="*")

    def seal(self, name, table_uuid, schema_hash, epoch, request_id, role, token):
        require(role in ("index", "manifest"), "BAD_ROLE")
        with self.metadata._write_transaction(token) as (c, _):
            req = self.request(c, name, table_uuid, schema_hash, epoch, request_id, token)
            obj = next(o for o in self.backend.files(c, "generation:" + req["id"]) if o["role"] == role)
            require(obj["sha"] is not None, "NOT_UPLOADABLE")
            self.backend.seal_object(c, obj)

    def manifest(self, name, table_uuid, schema_hash, epoch, request_id, token):
        with self.metadata._write_transaction(token) as (c, state):
            req = self.request(c, name, table_uuid, schema_hash, epoch, request_id, token)
            binding = self.unit(c, req["source"], table_uuid)["identity"]
            source = self.backend.files(c, req["source"])[0]
            index = next(o for o in self.backend.files(c, "generation:" + req["id"]) if o["role"] == "index")
            require(source["sealed"] and index["sealed"], "INDEX_NOT_SEALED")
            body = canonical(
                {
                    "layout": "bound-manifest-v2",
                    "catalog_uuid": str(state["catalog"]),
                    "binding": binding,
                    "request_epoch": epoch,
                    "request_id": request_id,
                    "request_key": req["id"],
                    "payload_hash": req["payload_hash"],
                    "expected_revision": req["expected"],
                    "store": {k: state[k] for k in ("endpoint", "bucket", "prefix")},
                    "objects": [{k: o[k] for k in ("key", "version", "size", "sha")} for o in (source, index)],
                }
            )
            require(len(body.encode()) <= LIMITS["manifest"], "MANIFEST_BUDGET")
            require(req["manifest"] is None or req["manifest"] == body, "MANIFEST_CHANGED")
            c.execute("UPDATE requests SET manifest=%s WHERE id=%s", (body, req["id"]))
            c.execute(
                "UPDATE objects SET size=%s,sha=%s WHERE unit=%s AND role='manifest'",
                (len(body.encode()), sha(body.encode()), "generation:" + req["id"]),
            )
        return body.encode()

    def check_publication_source(self, c, source, table_uuid):
        require(
            c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone(),
            "INPUT_SNAPSHOT_CHANGED",
        )

    def publish(self, name, table_uuid, schema_hash, epoch, request_id, token):
        with self.metadata._write_transaction(token) as (c, state):
            table = self.target(c, name, table_uuid, schema_hash, epoch)
            key = self.request_key(table_uuid, epoch, request_id)
            old = self.backend.request(c, key)
            require(
                c.execute("SELECT 1 FROM bound_requests WHERE request=%s", (key,)).fetchone(), "UNKNOWN_BOUND_REQUEST"
            )
            if old["receipt"] is not None:
                return old["receipt"]
            req = self.request(c, name, table_uuid, schema_hash, epoch, request_id, token)
            head = c.execute("SELECT * FROM bound_heads WHERE table_uuid=%s", (table["table_uuid"],)).fetchone()
            require(req["expected"] == head["revision"], "REVISION_CONFLICT")
            unit = "generation:" + key
            require(
                req["manifest"] is not None and all(o["sealed"] for o in self.backend.files(c, unit)),
                "UNSEALED_PUBLICATION",
            )
            require(
                c.execute("SELECT state FROM units WHERE id=%s", (unit,)).fetchone()["state"] == "allocated",
                "INPUT_SNAPSHOT_CHANGED",
            )
            self.check_publication_source(c, req["source"], table_uuid)
            receipt = {
                "table_uuid": table_uuid,
                "table_id": table["table_id"],
                "request_epoch": epoch,
                "request_id": request_id,
                "payload_hash": req["payload_hash"],
                "revision": head["revision"] + 1,
                "catalog_revision": state["revision"] + 1,
            }
            c.execute(
                "UPDATE bound_heads SET revision=%s,request=%s WHERE table_uuid=%s",
                (receipt["revision"], key, table["table_uuid"]),
            )
            c.execute(
                "DELETE FROM refs WHERE (kind='named' AND holder=%s) OR (kind='build' AND holder=%s)",
                ("bound:" + table_uuid, key),
            )
            for ref in (unit, req["source"]):
                c.execute("INSERT INTO refs VALUES('named',%s,%s)", ("bound:" + table_uuid, ref))
            c.execute("UPDATE units SET state='ready' WHERE id=%s", (unit,))
            c.execute(
                "UPDATE units SET state='retired' WHERE kind='generation' AND state='ready' AND id<>%s AND id IN (SELECT unit FROM bound_units WHERE table_uuid=%s) AND NOT EXISTS(SELECT 1 FROM refs WHERE refs.unit=units.id AND kind='named')",
                (unit, table["table_uuid"]),
            )
            c.execute("UPDATE control SET revision=%s,head=%s WHERE singleton", (receipt["catalog_revision"], key))
            c.execute("UPDATE requests SET state='committed',receipt=%s WHERE id=%s", (Jsonb(receipt), key))
        return receipt

    def reconcile(self, table_uuid, epoch, request_id, payload_hash):
        req = self.status(table_uuid, epoch, request_id)
        require(req["payload_hash"] == payload_hash, "PAYLOAD_MISMATCH")
        return req["receipt"]

    def cancel(self, table_uuid, epoch, request_id, token):
        key = self.request_key(table_uuid, epoch, request_id)
        with self.metadata._write_transaction(token) as (c, _):
            self.metadata.catalog(c)
            require(
                c.execute(
                    "SELECT 1 FROM bound_requests WHERE request=%s AND table_uuid=%s", (key, canonical_uuid(table_uuid))
                ).fetchone(),
                "UNKNOWN_BOUND_REQUEST",
            )
            req = self.backend.request(c, key)
            require(req["state"] == "prepared", "REQUEST_CLOSED")
            c.execute("UPDATE requests SET state='cancelled' WHERE id=%s", (key,))
            c.execute("DELETE FROM refs WHERE kind='build' AND holder=%s", (key,))

    def open_session(self, session_uuid, owner_uuid):
        return ReaderSession.open(self.backend, self.metadata, session_uuid, owner_uuid)

    @contextmanager
    def broker_session(self, session_uuid, owner_uuid, reader_id):
        session = None
        try:
            with ReaderSession.broker(self.backend, self.metadata, session_uuid, owner_uuid) as session:
                yield session
        finally:
            # The operation connection must be closed before cleanup, including
            # on failed capture/COMMIT. Keep the lifetime holder until retirement.
            if session is not None:
                try:
                    self.close_broker_query(session, reader_id)
                finally:
                    session.disconnect()

    def close_session(self, session):
        with session.serialized_operation(self.backend, self.metadata) as c:
            try:
                with self.backend._transaction(c):
                    self.backend._control(c)
                    session.require_active(c)
                    require(
                        not c.execute(
                            "SELECT 1 FROM reader_session_views b JOIN readers r ON r.id=b.reader WHERE b.session_uuid=%s AND NOT r.closed",
                            (canonical_uuid(session.id),),
                        ).fetchone(),
                        "READER_VIEWS_REMAIN",
                    )
                    receipt = {
                        "session_uuid": session.id,
                        "owner_uuid": session.owner,
                        "original_fence": session.fence,
                        "fence": session.fence + 1,
                        "closed": True,
                    }
                    c.execute(
                        "UPDATE reader_sessions SET fence=fence+1,state='closed',receipt=%s WHERE session_uuid=%s",
                        (Jsonb(receipt), canonical_uuid(session.id)),
                    )
                    session.require_lock(c)
            except CommitUnknown:
                session.disconnect()
                raise
            session.disconnect()
        return receipt

    def close_broker_query(self, session, reader_id):
        """Retire the private session and its one view after the range operation ends."""
        session_uuid = canonical_uuid(session.id)
        with session.operation(self.backend, self.metadata) as (c, _):
            views = c.execute(
                "SELECT reader,session_fence FROM reader_session_views WHERE session_uuid=%s LIMIT 2",
                (session_uuid,),
            ).fetchall()
            if views:
                require(
                    views == [{"reader": reader_id, "session_fence": session.fence}],
                    "READER_VIEW_OWNER_MISMATCH",
                )
                c.execute("DELETE FROM refs WHERE kind='reader' AND holder=%s", (reader_id,))
                c.execute("DELETE FROM reader_session_views WHERE reader=%s", (reader_id,))
                c.execute("DELETE FROM bound_readers WHERE reader=%s", (reader_id,))
                c.execute("DELETE FROM readers WHERE id=%s", (reader_id,))
            c.execute("DELETE FROM reader_sessions WHERE session_uuid=%s", (session_uuid,))

    def capture(self, session, name, table_uuid, schema_hash, reader_id, kind="vector", source=None):
        require(kind in ("vector", "sql", "static_b"), "BAD_READER_KIND")
        static_b = kind == "static_b"
        with session.operation(self.backend, self.metadata) as (c, _):
            table = self.target(c, name, table_uuid, schema_hash)
            snapshot = self.metadata.catalog(c)["snapshot"]
            if static_b:
                schema = self.schema(c, table)
                ids = c.execute(
                    """SELECT physical_row_id FROM typed_rows WHERE table_uuid=%s
                    AND begin_snapshot<=%s AND (end_snapshot IS NULL OR end_snapshot>%s)
                    ORDER BY id LIMIT %s""",
                    (table["table_uuid"], snapshot, snapshot, LIMITS["rows"] + 1),
                ).fetchall()
                require(len(ids) <= LIMITS["rows"], "TYPED_CAPTURE_BUDGET")
                query = dict(schema, snapshot_id=snapshot, row_ids=[r["physical_row_id"] for r in ids])
            else:
                query, _ = self.snapshot(c, table, snapshot)
            head = c.execute("SELECT * FROM bound_heads WHERE table_uuid=%s", (table["table_uuid"],)).fetchone()
            resolve = self.stored_unit if static_b else self.unit
            if kind in ("vector", "static_b"):
                require(head["request"] is not None, "EMPTY_INDEX")
                req = self.backend.request(c, head["request"])
                units = sorted([req["source"], "generation:" + req["id"]])
                source_identity = resolve(c, req["source"], table_uuid)["identity"]
            else:
                require(
                    source is not None
                    and c.execute("SELECT 1 FROM refs WHERE kind='native' AND unit=%s", (source,)).fetchone(),
                    "EXPIRED_NATIVE_HISTORY",
                )
                source_identity = self.unit(c, source, table_uuid)["identity"]
                self.backend._require_source_gc_idle(c)
                units = [source]
            visible = sorted(set(query["row_ids"]) & set(source_identity["row_ids"]))
            if static_b:
                require(len(visible) == len(query["row_ids"]), "UNCOVERED_STATIC_B_ROWS")
                require(
                    all(source_identity[k] == schema[k] for k in schema)
                    and source_identity["snapshot_id"] <= snapshot,
                    "STATIC_B_SCHEMA_CHANGED",
                )
            identity = {
                "query": query,
                "source": source_identity,
                "root": head["request"],
                "revision": head["revision"],
                "visible_source_rows": visible,
            }
            self._pin_view(c, session, reader_id, kind, table_uuid, units, identity)
        return identity

    def _pin_view(self, c, session, reader_id, kind, table_uuid, units, identity):
        static_b = kind in ("static_b", "attached_b")
        resolve = self.stored_unit if static_b else self.unit
        for unit in units:
            bound = resolve(c, unit, table_uuid)
            require(bound["state"] == "ready", "OBJECT_RETIRING")
            if static_b:
                require(bound["identity"] == identity["source"], "SOURCE_BINDING_CHANGED")
        # Write the view and all pins in one statement under the control lock.
        # Derive the references from exactly the units recorded on the reader.
        c.execute(
            """WITH opened AS (
                INSERT INTO readers VALUES(%s,%s,%s,%s,%s,false) RETURNING id,units
            ), pins AS (
                INSERT INTO refs SELECT 'reader',id,jsonb_array_elements_text(units) FROM opened
            ), binding AS (
                INSERT INTO bound_readers SELECT id,%s,%s,%s FROM opened RETURNING reader
            )
            INSERT INTO reader_session_views(reader,session_uuid,session_fence)
            SELECT reader,%s,%s FROM binding""",
            (
                reader_id, kind, identity["root"], identity["revision"], Jsonb(units),
                canonical_uuid(table_uuid), identity["query"]["snapshot_id"], Jsonb(identity),
                canonical_uuid(session.id), session.fence,
            ),
        )

    def _materialization_view(self, c, session, reader_id, *, include_identity=True):
        if include_identity:
            self.backend._control(c)
            row = c.execute(*session.pin_query(reader_id, include_identity=True)).fetchone()
        else:
            row = self.backend.range_row(c)
        return session.checked_view(row, reader_id, include_identity=include_identity)

    def _accept_materialization(self, c, session, reader_id, view):
        with self.backend._transaction(c):
            require(self._materialization_view(c, session, reader_id) == view, "READVIEW_BINDING_CHANGED")
            accepted = c.execute(
                """UPDATE reader_session_views SET accepted_materializations=accepted_materializations+1
                WHERE reader=%s AND session_uuid=%s AND session_fence=%s RETURNING accepted_materializations""",
                (reader_id, canonical_uuid(session.id), session.fence),
            ).fetchone()
            require(accepted is not None, "READER_VIEW_OWNER_MISMATCH")
        return accepted["accepted_materializations"]

    @contextmanager
    def open_ranges(self, session, reader_id):
        """Hold one bound vector view through range reads and final query authorization."""
        with session.serialized_operation(self.backend, self.metadata) as c, ExitStack() as stack:
            with self.backend._transaction(c, rollback=True):
                captured = self._materialization_view(c, session, reader_id)
                static_b = captured["kind"] in ("static_b", "attached_b")
                require(static_b or captured["kind"] == "vector", "RANGE_VIEW_REQUIRES_VECTOR")
                catalog_uuid = str(self.backend._control(c, lock=False)["catalog"])
                objects = {}
                for unit in captured["units"]:
                    if static_b:
                        binding = self.stored_unit(c, unit, str(captured["table_uuid"]))
                        require(binding["identity"] == captured["identity"]["source"], "SOURCE_BINDING_CHANGED")
                    else:
                        self.unit(c, unit, str(captured["table_uuid"]))
                    for obj in self.backend.files(c, unit):
                        require(
                            obj["sealed"] and obj["version"] not in (None, "null")
                            and obj["etag"] and obj["sha"] and obj["size"] > 0
                            and obj["range_hashes"]
                            and len(obj["range_hashes"]) == ((obj["size"] + RANGE_BLOCK_BYTES - 1) // RANGE_BLOCK_BYTES) * 64,
                            "UNSEALED_READVIEW",
                        )
                        objects[obj["key"]] = PinnedObject(
                            obj["key"], obj["role"], obj["version"], obj["etag"], obj["size"], obj["sha"],
                            obj["range_hashes"],
                        )

            # Identity is insert-only through this catalog. Static B validates the
            # full binding once and rechecks the same pin and fence on each read.
            expected = {k: v for k, v in captured.items() if k != "identity"} if static_b else captured

            if static_b:
                stack.enter_context(self.backend.range_plans(c, *session.pin_query(reader_id, include_identity=False)))

            def authorize():
                if static_b:
                    current = self._materialization_view(c, session, reader_id, include_identity=False)
                else:
                    with self.backend._transaction(c, rollback=True):
                        current = self._materialization_view(c, session, reader_id)
                require(current == expected, "READVIEW_BINDING_CHANGED")

            ranges = RangeReadView(
                objects, captured, catalog_uuid, authorize, self.backend.objects,
                self.backend.objects.range_connection() if static_b else None,
            )
            completed = False
            try:
                yield ranges
                completed = True
            finally:
                ranges._finish(completed)

    def materialize(self, session, reader_id):
        with session.serialized_operation(self.backend, self.metadata) as c:
            # This snapshot is read-only. Roll back its row lock before any S3 request.
            with self.backend._transaction(c, rollback=True):
                view = self._materialization_view(c, session, reader_id)
                require(view["kind"] not in ("static_b", "attached_b"), "STATIC_B_REQUIRES_RANGES")
                table = c.execute("SELECT * FROM typed_tables WHERE table_uuid=%s", (view["table_uuid"],)).fetchone()
                query, rows = self.snapshot(c, table, view["snapshot_id"])
                require(query == view["identity"]["query"], "READVIEW_BINDING_CHANGED")
                files = []
                for unit in view["units"]:
                    self.unit(c, unit, str(view["table_uuid"]))
                    files.extend(self.backend.files(c, unit))
                require(
                    all(obj["sealed"] and obj["version"] not in (None, "null") for obj in files), "UNSEALED_READVIEW"
                )

            result = {
                "session_uuid": session.id,
                "session_fence": session.fence,
                "identity": view["identity"],
                "rows": rows,
                "objects": {},
            }
            for obj in files:
                # Authorize just this version while the fence and its pins are serialized.
                with self.backend._transaction(c, rollback=True):
                    require(self._materialization_view(c, session, reader_id) == view, "READVIEW_BINDING_CHANGED")
                raw = self.backend.objects.read_exact_once(obj["key"], obj["version"])
                session.require_lock(c)
                self.backend.identity(obj, raw)
                require(raw["version"] == obj["version"], "IDENTITY_MISMATCH")
                result["objects"][obj["key"]] = raw["data"]

            with self._copies_lock:
                with self.backend._transaction(c):
                    require(self._materialization_view(c, session, reader_id) == view, "READVIEW_BINDING_CHANGED")
                # A peer may have removed pins while the COMMIT acknowledgement was in transit.
                result["acceptance"] = self._accept_materialization(c, session, reader_id, view)
                self.copies[reader_id] = result
        return result

    def release_copy_pin(self, session, reader_id):
        with self._copies_lock, session.operation(self.backend, self.metadata) as (c, _):
            session.view(c, reader_id)
            require(
                reader_id in self.copies
                and self.copies[reader_id]["session_uuid"] == session.id
                and self.copies[reader_id]["session_fence"] == session.fence,
                "COPY_INCOMPLETE",
            )
            require(
                c.execute(
                    "SELECT 1 FROM bound_readers b JOIN readers r ON r.id=b.reader WHERE reader=%s AND NOT closed",
                    (reader_id,),
                ).fetchone(),
                "VIEW_CLOSED",
            )
            c.execute("DELETE FROM refs WHERE kind='reader' AND holder=%s", (reader_id,))

    def close_view(self, session, reader_id):
        with self._copies_lock:
            with session.operation(self.backend, self.metadata) as (c, _):
                session.view(c, reader_id)
                c.execute("UPDATE readers SET closed=true WHERE id=%s", (reader_id,))
                c.execute("DELETE FROM refs WHERE kind='reader' AND holder=%s", (reader_id,))
            self.copies.pop(reader_id, None)

    def validate_gc(self, table_uuid, unit, token):
        with self.metadata._write_transaction(token) as (c, _):
            self.metadata.catalog(c)
            self.unit(c, unit, table_uuid)

    def expire_native(self, table_uuid, source, token):
        self.validate_gc(table_uuid, source, token)
        return self.backend.expire_native(source, token)

    def plan_gc(self, table_uuid, unit, token, budget):
        self.validate_gc(table_uuid, unit, token)
        return self.backend.plan_gc(unit, token, budget)

    def stop(self, table_uuid, unit, key, token, budget):
        self.validate_gc(table_uuid, unit, token)
        return self.backend.stop(unit, key, token, budget)

    def delete_payload(self, table_uuid, unit, key, token, budget):
        self.validate_gc(table_uuid, unit, token)
        return self.backend.delete_payload(unit, key, token, budget)

    def finish_gc(self, table_uuid, unit, token, budget):
        self.validate_gc(table_uuid, unit, token)
        return self.backend.finish_gc(unit, token, budget)
