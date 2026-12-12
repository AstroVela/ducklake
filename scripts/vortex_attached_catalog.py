"""Bind DuckLake's native PostgreSQL inventory to R6 publication and reader pins."""

from contextlib import closing
from itertools import pairwise
from re import fullmatch

from psycopg import sql
from psycopg.errors import InsufficientPrivilege, InvalidSchemaName, LockNotAvailable, UndefinedTable
from psycopg.types.json import Jsonb
from vortex_bound_catalog import BoundCatalog, native_row_count
from vortex_postgres_metadata import canonical_uuid, integer, text
from vortex_remote_backend import ContractError, LIMITS, canonical, require, sha

MAX_ID = 2**63 - 1
MAX_OID = 2**32 - 1
NATIVE_IDENTITY_FIELDS = {"database_oid", "namespace_oid", "data_file_oid", "cleanup_queue_oid"}
MAX_F_FILES = 16
MAX_F_ROWS = 8192
MAX_T_ROWS = 1024


def table_identity(table):
    require(
        type(table) is dict
        and set(table)
        == {"metadata_schema", "metadata_identity", "schema_uuid", "table_uuid", "table_id", "field_ids"},
        "BAD_DUCKLAKE_TABLE",
    )
    schema = text(table["metadata_schema"])
    require(
        0 < len(schema) <= 63 and b"\0" not in schema, "BAD_DUCKLAKE_METADATA_SCHEMA"
    )
    native = table["metadata_identity"]
    require(type(native) is dict and set(native) == NATIVE_IDENTITY_FIELDS, "BAD_DUCKLAKE_METADATA_IDENTITY")
    for oid in native.values():
        integer(oid, 1, MAX_OID, "BAD_DUCKLAKE_METADATA_IDENTITY")
    canonical_uuid(table["schema_uuid"])
    canonical_uuid(table["table_uuid"])
    integer(table["table_id"], 0, MAX_ID, "BAD_DUCKLAKE_TABLE")
    fields = table["field_ids"]
    require(type(fields) is list and len(fields) == 4, "BAD_DUCKLAKE_FIELDS")
    for field in fields:
        integer(field, 0, MAX_ID, "BAD_DUCKLAKE_FIELDS")
    require(len(set(fields)) == 4, "BAD_DUCKLAKE_FIELDS")


def file_identity(file, deleted, snapshot):
    require(
        type(file) is dict
        and set(file) == {"id", "uri", "rows", "size", "begin_snapshot"},
        "BAD_DUCKLAKE_FILE",
    )
    integer(file["id"], 0, MAX_ID, "BAD_DUCKLAKE_FILE")
    uri = text(file["uri"])
    require(0 < len(uri) <= 65536 and b"\0" not in uri, "BAD_DUCKLAKE_FILE")
    rows = integer(file["rows"], 1, LIMITS["rows"], "ROW_VECTOR_BUDGET")
    integer(file["size"], 1, LIMITS["source"], "SOURCE_BUDGET")
    integer(file["begin_snapshot"], 0, snapshot, "BAD_DUCKLAKE_FILE")
    require(
        type(deleted) is list
        and len(deleted) <= rows
        and all(type(i) is int and 0 <= i < rows for i in deleted)
        and all(a < b for a, b in pairwise(deleted)),
        "BAD_DUCKLAKE_DELETIONS",
    )


def query_inventory(capture):
    require(
        type(capture) is dict
        and set(capture) == {"table", "snapshot_id", "files", "tail_rows", "tail_sha"},
        "BAD_DUCKLAKE_CAPTURE",
    )
    table_identity(capture["table"])
    snapshot = integer(capture["snapshot_id"], 0, MAX_ID, "BAD_SNAPSHOT")
    integer(capture["tail_rows"], 0, MAX_T_ROWS, "DUCKLAKE_T_BUDGET")
    require(
        type(capture["tail_sha"]) is str
        and fullmatch(r"[0-9a-f]{64}", capture["tail_sha"]),
        "BAD_DUCKLAKE_TAIL",
    )
    files = capture["files"]
    require(
        type(files) is list and 1 <= len(files) <= MAX_F_FILES + 1, "DUCKLAKE_F_BUDGET"
    )
    for entry in files:
        require(
            type(entry) is dict and set(entry) == {"file", "deleted_offsets"},
            "BAD_DUCKLAKE_INVENTORY",
        )
        file_identity(entry["file"], entry["deleted_offsets"], snapshot)
    require(
        all(a["file"]["id"] < b["file"]["id"] for a, b in pairwise(files)),
        "BAD_DUCKLAKE_INVENTORY",
    )
    return {entry["file"]["id"]: entry for entry in files}


def source_identity(capture, dimension):
    require(
        type(capture) is dict
        and set(capture) == {"table", "snapshot_id", "file", "deleted_offsets"},
        "BAD_DUCKLAKE_CAPTURE",
    )
    table, file = capture["table"], capture["file"]
    table_identity(table)
    snapshot = integer(capture["snapshot_id"], 0, MAX_ID, "BAD_SNAPSHOT")
    file_identity(file, capture["deleted_offsets"], snapshot)
    require(file["rows"] >= 65, "ROW_VECTOR_BUDGET")
    integer(dimension, 1, 4096, "DIMENSION_MISMATCH")
    require(file["rows"] * dimension * 4 <= LIMITS["vector"], "ROW_VECTOR_BUDGET")
    return {
        **table,
        "dimension": dimension,
        "schema_hash": sha(canonical([table, dimension]).encode()),
        "snapshot_id": snapshot,
        "native_file": file,
        "row_digest": sha(canonical([table, file]).encode()),
    }


def _take_base(files, source, snapshot):
    base = source["native_file"]
    covered = files.pop(base["id"], None)
    require(
        covered and covered["file"] == base and source["snapshot_id"] <= snapshot,
        "DUCKLAKE_BASE_OUTSIDE_SNAPSHOT",
    )
    return covered


def attached_offsets(captured):
    # Reconstruct the wire projection only after opening the pinned view.
    # Never read the live catalog or use the publication snapshot's deletes.
    query = captured["query"]
    covered = _take_base(query_inventory(query), captured["source"], query["snapshot_id"])
    deleted = set(covered["deleted_offsets"])
    return [offset for offset in range(covered["file"]["rows"]) if offset not in deleted]


class AttachedCatalog(BoundCatalog):
    @staticmethod
    def index_name(name):
        encoded = text(name)
        require(
            0 < len(encoded) <= 128 and b"\0" not in encoded, "BAD_DUCKLAKE_INDEX_NAME"
        )
        return name

    @staticmethod
    def registration(c, table_uuid):
        return c.execute(
            "SELECT b.*,a.index_name,a.identity FROM bound_tables b JOIN attached_tables a USING(table_uuid) "
            "WHERE b.table_uuid=%s",
            (canonical_uuid(table_uuid),),
        ).fetchone()

    def target(self, c, name, table_uuid, schema_hash, epoch=None):
        self.metadata.catalog(c)
        table = self.registration(c, table_uuid)
        require(table and table["index_name"] == name, "UNBOUND_DUCKLAKE_INDEX")
        require(bytes(table["schema_hash"]).hex() == schema_hash, "STALE_SCHEMA")
        require(epoch is None or epoch == 1, "BAD_DUCKLAKE_EPOCH")
        return table

    @staticmethod
    def stored_unit(c, unit, table_uuid):
        binding = BoundCatalog.stored_unit(c, unit, table_uuid)
        native_row_count(binding["identity"])
        return binding

    def unit(self, c, unit, table_uuid):
        # The native inventory is sealed at export. DuckLake can expire its own
        # history while the independently managed source and index are pinned.
        return self.stored_unit(c, unit, table_uuid)

    def register_attachment(self, capture, name, dimension, source_id, data, token):
        self.index_name(name)
        self.label(source_id)
        identity = source_identity(capture, dimension)
        require(
            len(data) == identity["native_file"]["size"],
            "DUCKLAKE_SOURCE_SIZE_MISMATCH",
        )
        parsed = canonical_uuid(identity["table_uuid"])
        schema_hash = bytes.fromhex(identity["schema_hash"])
        with self.metadata._write_transaction(token) as (c, _):
            self.metadata.catalog(c)
            registered = self.registration(c, identity["table_uuid"])
            if registered is None:
                c.execute(
                    "INSERT INTO bound_tables VALUES(%s,%s,%s,%s)",
                    (parsed, identity["table_id"], schema_hash, dimension),
                )
                c.execute(
                    "INSERT INTO attached_tables VALUES(%s,%s,%s)",
                    (parsed, name, Jsonb(capture["table"])),
                )
                c.execute("INSERT INTO bound_heads VALUES(%s,0,NULL)", (parsed,))
            else:
                require(
                    registered["index_name"] == name
                    and registered["identity"] == capture["table"]
                    and bytes(registered["schema_hash"]) == schema_hash,
                    "DUCKLAKE_TABLE_BINDING_CHANGED",
                )
            unit = f"source:{identity['table_uuid']}:{source_id}"
            previous = c.execute(
                """
                SELECT u.state,b.identity,o.size,o.sha,EXISTS(
                    SELECT 1 FROM refs r WHERE r.unit=u.id AND r.kind IN ('build','native','named')
                ) AS retained
                FROM units u LEFT JOIN bound_units b ON b.unit=u.id
                LEFT JOIN objects o ON o.unit=u.id AND o.role='source'
                WHERE u.id=%s
                """,
                (unit,),
            ).fetchone()
            if previous is not None:
                require(
                    previous["state"] in ("allocated", "ready")
                    and previous["retained"]
                    and previous["identity"] == identity
                    and previous["size"] == len(data)
                    and previous["sha"] == sha(data),
                    "DUCKLAKE_SOURCE_REPLAY_CONFLICT",
                )
                return unit
            return self._allocate_source(c, identity, source_id, data, token)

    def unpublish(self, name, table_uuid, schema_hash, expected, token):
        integer(expected, 1, MAX_ID - 1, "BAD_REVISION")
        with self.metadata._write_transaction(token) as (c, _):
            table = self.target(c, name, table_uuid, schema_hash)
            table_id = table["table_uuid"]
            head = c.execute(
                "SELECT revision,request FROM bound_heads WHERE table_uuid=%s",
                (table_id,),
            ).fetchone()
            receipt = {
                "table_uuid": table_uuid,
                "revision": expected + 1,
                "unpublished": True,
            }
            if head["request"] is None and head["revision"] == receipt["revision"]:
                return receipt
            require(
                head["request"] is not None and head["revision"] == expected,
                "REVISION_CONFLICT",
            )
            c.execute(
                "DELETE FROM refs WHERE kind='named' AND holder=%s",
                ("bound:" + table_uuid,),
            )
            c.execute(
                "UPDATE units SET state='retired' WHERE id=%s AND state='ready'",
                ("generation:" + head["request"],),
            )
            c.execute(
                "UPDATE bound_heads SET revision=%s,request=NULL WHERE table_uuid=%s",
                (receipt["revision"], table_id),
            )
            return receipt

    @staticmethod
    def _parameterized_native_schema(identity):
        # psycopg parses percent placeholders after Composed/Identifier
        # rendering, including inside quoted names. Escape a literal percent
        # in this identifier only; the file identity values remain bound.
        return sql.Identifier(identity["metadata_schema"].replace("%", "%%"))

    @staticmethod
    def _native_metadata_row(c, query, parameters):
        # An absent row is only evidence of native retirement when the
        # broker has the complete inventory. PostgreSQL's fail-closed
        # maintenance setting rejects a row policy instead of filtering.
        settings = c.execute(
            "SELECT current_setting('row_security') AS row_security, "
            "setting::integer AS lock_timeout_ms FROM pg_catalog.pg_settings "
            "WHERE name='lock_timeout'"
        ).fetchone()
        original_timeout = settings["lock_timeout_ms"]
        # PostgreSQL expresses lock_timeout in milliseconds; zero means
        # unlimited. Cap native waits without relaxing a shorter role budget.
        native_timeout = min(original_timeout or 250, 250)
        try:
            c.execute(
                "SELECT set_config('row_security', 'off', true), "
                "set_config('lock_timeout', %s, true)",
                (f"{native_timeout}ms",),
            )
            row = c.execute(query, parameters).fetchone()
        except LockNotAvailable as error:
            raise ContractError("DUCKLAKE_NATIVE_METADATA_BUSY") from error
        except InsufficientPrivilege as error:
            raise ContractError("DUCKLAKE_NATIVE_METADATA_INCOMPLETE") from error
        except (InvalidSchemaName, UndefinedTable) as error:
            raise ContractError("DUCKLAKE_NATIVE_METADATA_CHANGED") from error
        # Scope these settings to the native query, not a later R6 lock or
        # mutation. On error the entire private transaction is discarded.
        c.execute(
            "SELECT set_config('row_security', %s, true), "
            "set_config('lock_timeout', %s, true)",
            (settings["row_security"], f"{original_timeout}ms"),
        )
        return row

    def _native_bound_row(self, c, identity, query, parameters):
        # The export seals the PostgreSQL database, namespace and both
        # retention-table OIDs. Never interpret absence in a replacement
        # schema (or replaced relation) as the original catalog's cleanup.
        expected = identity.get("metadata_identity")
        require(
            type(expected) is dict and set(expected) == NATIVE_IDENTITY_FIELDS
            and all(type(oid) is int and 1 <= oid <= MAX_OID for oid in expected.values()),
            "DUCKLAKE_NATIVE_METADATA_CHANGED",
        )
        row = self._native_metadata_row(
            c,
            sql.SQL(
                """
                WITH native_result AS MATERIALIZED ({}),
                native_namespace AS MATERIALIZED (
                    SELECT oid FROM pg_catalog.pg_namespace WHERE nspname=%s
                )
                SELECT native_result.*,
                    (SELECT d.oid::bigint FROM pg_catalog.pg_database d
                     WHERE d.datname=pg_catalog.current_database()) AS database_oid,
                    (SELECT oid::bigint FROM native_namespace) AS namespace_oid,
                    (SELECT c.oid::bigint FROM pg_catalog.pg_class c JOIN native_namespace n ON n.oid=c.relnamespace
                     WHERE c.relname='ducklake_data_file' AND c.relkind='r') AS data_file_oid,
                    (SELECT c.oid::bigint FROM pg_catalog.pg_class c JOIN native_namespace n ON n.oid=c.relnamespace
                     WHERE c.relname='ducklake_files_scheduled_for_deletion' AND c.relkind='r') AS cleanup_queue_oid
                FROM native_result
                """
            ).format(query),
            (*parameters, identity["metadata_schema"]),
        )
        require(
            row and all(row[field] == oid for field, oid in expected.items()),
            "DUCKLAKE_NATIVE_METADATA_CHANGED",
        )
        return row

    def check_publication_source(self, c, source, table_uuid):
        super().check_publication_source(c, source, table_uuid)
        identity = self.stored_unit(c, source, table_uuid)["identity"]
        file = identity["native_file"]
        # Native compaction updates the source row. Hold it until the R6 head
        # commits so a prepared generation cannot replace the head after its
        # native file has left the current DuckLake snapshot.
        live = self._native_bound_row(
            c,
            identity,
            sql.SQL(
                "SELECT EXISTS(SELECT 1 FROM {}.ducklake_data_file "
                "WHERE data_file_id=%s AND table_id=%s AND begin_snapshot=%s "
                "AND record_count=%s AND file_size_bytes=%s AND file_format='vortex' "
                "AND end_snapshot IS NULL FOR SHARE) AS live"
            ).format(self._parameterized_native_schema(identity)),
            (
                file["id"],
                identity["table_id"],
                file["begin_snapshot"],
                file["rows"],
                file["size"],
            ),
        )
        require(live["live"], "DUCKLAKE_BASE_REPLACED")

    def expire_native(self, table_uuid, source, token):
        token = integer(token, 1, MAX_ID, "BAD_OWNER")
        with closing(self.backend.connect()) as c, self.backend._transaction(c):
            # The native cleanup queue is catalog-wide and need not have
            # an index on data_file_id. Do its potentially slow scan without
            # locking the R6 control row used by range and delivery admission.
            self.backend._control(c, token, lock=False)
            self.metadata.catalog(c)
            binding = self.stored_unit(c, source, table_uuid)
            require(binding["kind"] == "source", "UNIT_BINDING_MISMATCH")
            identity = binding["identity"]
            schema = self._parameterized_native_schema(identity)
            file_id = identity["native_file"]["id"]
            retained = self._native_bound_row(
                c,
                identity,
                sql.SQL(
                    "SELECT EXISTS(SELECT 1 FROM {}.ducklake_data_file WHERE data_file_id=%s) "
                    "OR EXISTS(SELECT 1 FROM {}.ducklake_files_scheduled_for_deletion "
                    "WHERE data_file_id=%s) AS retained"
                ).format(schema, schema),
                (file_id, file_id),
            )["retained"]
            require(not retained, "DUCKLAKE_NATIVE_SOURCE_RETAINED")
            # DuckLake assigns committed file IDs monotonically and moves a
            # removed file into its cleanup queue in the same native commit.
            # Absence from both relations in one statement is thus monotone.
            # Keep the native relation locks until commit, acquire R6 control
            # and revalidate owner, layout and the immutable source binding
            # before checking pins and releasing the reference.
            self.backend._control(c, token)
            self.metadata.catalog(c)
            current = self.stored_unit(c, source, table_uuid)
            require(
                current["kind"] == "source" and current["identity"] == identity,
                "UNIT_BINDING_MISMATCH",
            )
            # Do not report retirement while the allocation can still
            # convert its own build reference into a first native pin.
            require(
                not c.execute(
                    "SELECT 1 FROM refs WHERE kind='build' AND holder=%s AND unit=%s",
                    (source, source),
                ).fetchone(),
                "DUCKLAKE_SOURCE_BUILD_IN_PROGRESS",
            )
            self.backend.release_native_ref(c, source)

    def capture_attachment(self, session, name, capture, reader, opened_files):
        self.index_name(name)
        files = query_inventory(capture)
        require(
            type(opened_files) is list
            and len(opened_files) <= len(files)
            and all(
                type(file_id) is int and file_id in files for file_id in opened_files
            )
            and all(a < b for a, b in pairwise(opened_files)),
            "BAD_DUCKLAKE_OPEN_FILES",
        )
        table = capture["table"]
        table_uuid = table["table_uuid"]
        with session.operation(self.backend, self.metadata) as (c, _):
            registered = self.registration(c, table_uuid)
            require(
                registered and registered["index_name"] == name,
                "UNBOUND_DUCKLAKE_INDEX",
            )
            require(registered["identity"] == table, "DUCKLAKE_TABLE_BINDING_CHANGED")
            # The control row is already locked. Read just the head and
            # source key so the manifest and receipt stay in PostgreSQL.
            head = c.execute(
                "SELECT h.revision,h.request,r.source FROM bound_heads h "
                "LEFT JOIN requests r ON r.id=h.request WHERE h.table_uuid=%s",
                (registered["table_uuid"],),
            ).fetchone()
            require(head["request"] is not None, "EMPTY_INDEX")
            require(head["source"] is not None, "UNKNOWN_REQUEST")
            source = self.stored_unit(c, head["source"], table_uuid)["identity"]
            _take_base(files, source, capture["snapshot_id"])
            f_rows = sum(entry["file"]["rows"] for entry in files.values())
            f_size = sum(entry["file"]["size"] for entry in files.values())
            require(
                f_rows <= MAX_F_ROWS
                and f_size <= LIMITS["source"]
                and f_rows * source["dimension"] * 4 <= 16 * 1024**2,
                "DUCKLAKE_F_BUDGET",
            )
            require(set(files).issubset(opened_files), "DUCKLAKE_F_UNAVAILABLE")
            identity = {
                "query": capture,
                "source": source,
                "root": head["request"],
                "revision": head["revision"],
            }
            units = sorted([head["source"], "generation:" + head["request"]])
            self._pin_view(
                c, session, reader, "attached_b", table_uuid, units, identity
            )
