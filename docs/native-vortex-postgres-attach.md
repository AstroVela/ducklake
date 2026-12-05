# DuckLake PostgreSQL attachment for remote static B

`ducklake_vortex_search` and its diagnostics variant accept an ordinary PostgreSQL-backed DuckLake attachment. DuckLake resolves the catalog alias, schema, table, field IDs and snapshot in the caller's transaction. It supplies the snapshot's Vortex file identity and any visible inlined file-deletion offsets. The R6 broker matches those identities against the named publication and retains the source and generation pins through SQL chunk delivery. The caller supplies SQL names, the query vector, and the result limit.

```sql
LOAD '/absolute/path/to/postgres_scanner.duckdb_extension';

ATTACH 'ducklake:postgres:dbname=metadata' AS lake
  (DATA_PATH '/absolute/local/data/', METADATA_SCHEMA 'lake_catalog',
   DATA_INLINING_ROW_LIMIT 0);

SELECT *
FROM ducklake_vortex_search('lake', 'main', 'items', 'knn',
                          [1.0, 0.0]::FLOAT[], 10, category := 'blue');
```

The published base covers one committed, unencrypted Vortex data file, with its original field IDs and physical row positions. Visibility changes from DuckLake's inlined file deletions apply to the same base. Historical attachments can use the generation when their snapshot includes the same published file and is at least as recent as its build snapshot. Extra files, inlined data rows, external deletion files, remapped fields, and versions that require a row-level snapshot filter fail before reading the remote objects. The attachment route requires external access, autocommit, and a PostgreSQL metadata transaction at repeatable read or serializable isolation. The metadata role must have a complete view of the inventory. The attachment preflights only the known schema-cache relations; dynamic inline and file inventory reads verify exact relations under PostgreSQL read locks. Capture does not change row-security settings on the shared metadata connection. Verified attachment schemas are cached separately from ordinary queries and reused only while the effective PostgreSQL column-grant signature is unchanged.

Ordinary DuckLake Vortex writes work with PostgreSQL metadata and a local data path. The SQL-batched metadata writer records the actual file format. On read, static B bounds the file inventory to two metadata records and reads inlined delete offsets only for the selected file. The attachment role needs SELECT on its inlined deletion table when present. Metadata access errors abort the search before the broker opens a view.

The native Vortex build uses the Vane PostgreSQL scanner built against libpq 18. Load that scanner before attaching PostgreSQL metadata. DuckLake links its internal metadata connection to the caller's interrupt state before binding or starting a snapshot. The scanner cancels the original PostgreSQL command through libpq, releases the interrupted session and its pool slot, and reports interruption to SQL. The cancel request uses the original session's native protocol key and does not log in as another PostgreSQL user. [PostgreSQL libpq cancellation](https://www.postgresql.org/docs/18/libpq-cancel.html)

An interrupted caller can stop waiting during RDS IAM credential resolution, DNS resolution, or authentication. A connection-opening worker retains one of eight opening slots until its work finishes. Credential preparation has four separate slots, including time spent waiting for a shared token, and may use an opening slot on the same worker for a non-RDS PostgreSQL secret store. Recursive RDS credential dependencies are rejected. An abandoned worker retains its own admission slots until it finishes. Credential resolution retains its own database and token cache state, uses a private connection with immediate transactions disabled, and shares the caller-abandonment signal with nested PostgreSQL secret-store operations. An abandoned worker skips opening a connection after token resolution. The scanner lets libpq resolve the connection string, service profile, and environment defaults. Interruptible opens use a five-second per-address handshake timeout when the resolved configuration specifies no positive time limit. The native libpq multi-host behavior applies.

The scanner attempts to record the PostgreSQL transaction ID in a savepoint before sending a DuckLake metadata write commit. This lets a write proceed when the server limits access to transaction IDs. A commit acknowledgement is sufficient to settle the outcome. The first server response or a caller interruption starts a five-second wait for the remaining acknowledgement. Transactions on `READ_ONLY` attachments remain interruptible throughout commit. After an error response with the session still available, a bounded status check can confirm the recorded outcome even after the caller has interrupted. DuckLake reclaims staged files when PostgreSQL confirms a rollback or the scanner confirms that the commit never reached dispatch. Confirmed rollback with SQLSTATE `40001` or `40P01` can trigger DuckLake's conflict retry policy. If the commit was dispatched and its outcome is unknown, DuckLake retains the files for reconciliation. [PostgreSQL transaction status functions](https://www.postgresql.org/docs/18/functions-info.html#FUNCTIONS-PG-SNAPSHOT)

When an interruption races with an explicit `COMMIT`, the SQL error preserves PostgreSQL's rejection or DuckLake's unknown-outcome message. If the commit succeeds while SQL is handling the interruption, the message confirms that the metadata committed. A failed commit spanning PostgreSQL-backed attachments identifies any attachment that committed before the failure.

Automatic conflict retries replay staged file changes. A transaction that already issued metadata writes reports the conflict so the caller can retry the entire transaction. PostgreSQL table DDL resolves the logical schema under a complete metadata view before creating any transaction-local overlay. Each admitted schema version has one transaction-owned catalog copy, reused only after a fresh complete metadata read. `SET NOT NULL` also resolves committed file mappings in that scope and validates actual rows; transaction-local mappings remain visible, and DDL commit/retry checks use the same unfiltered scope. Row-dependent `SET NOT NULL` validation conflicts with later appends; row-independent schema changes need not reject an append that committed first. Compaction and inline deletion are mutually exclusive on retry for the same table because inline masks address the replaced physical files. PostgreSQL loads mutable options for the current scope in the metadata snapshot and refreshes them each SQL statement at read committed isolation. Option writers serialize through the catalog version row so a new option has one value per scope; scope expansion checks the configuration generation. A flush acquires its exclusive lease at execution, before reading rows or staging file masks; EXPLAIN and preparation do not stage files or acquire the write lease. Flushes reject a layout with pending transaction-local inline row deletes: those deletes must commit before the physical rewrite can preserve their historical row identities and deletion snapshots. Conversely, logical deletes or table drops cannot discard an uncommitted flush output containing historical row versions: commit the flush first. A flush moves empty superseded inline registrations to a separate retirement ledger in the same commit as the new files. PostgreSQL retains the physical tables until snapshot cleanup removes their logical table, so a reader with an older MVCC registry snapshot can still resolve those relations. At read committed isolation, ordinary data scans and exact counts take a transaction-scoped shared lease on the inline representation; flushes take its exclusive counterpart before changing the representation. Incompatible leases return a transaction conflict that the caller can retry, including when two aliases of the same PostgreSQL catalog are used in one DuckDB transaction. Exact counts read the physical file snapshot ranges; a count whose representation spans the pinned logical snapshot is evaluated by scanning the rows. Unversioned global column bounds and cardinality estimates are not used at read committed isolation; ordinary scans and exact counts remain snapshot-filtered. Repeatable-read PostgreSQL stats caches also distinguish logical snapshots, including inline-only commits. Repeatable-read and serializable readers use PostgreSQL MVCC directly. A pre-ledger catalog needs schema-owner creation of the retirement ledger only when a layout is actually superseded. PostgreSQL-backed DuckLake loads inline table metadata only for the table being read or changed. Attached Vortex capture admits up to 64 registered inline tables per logical table through a bounded PostgreSQL query.

PostgreSQL file cleanup requires autocommit when removing files. Maintenance checks its inventory with unfiltered PostgreSQL metadata, including when previewing cleanup or snapshot expiration. File rewrites and flushes load their schema and statistics independently of the ordinary metadata caches, including each retry. Rewrites compare the admitted fields with the current recompute snapshot before publishing exact bounds; a concurrent field-layout change retains conservative existing bounds. A compaction also resolves its file mappings under the guarded bind and retains those complete mappings for execution. Compacted files always store the source row IDs explicitly, including after a sort key is reset. Synthetic physical column names are disjoint from user fields, while Parquet retains the reserved field IDs. A rewrite does not replace logical extrema with aggregates of text or binary inline representations. Use `cleanup_all` when writes to the data path are stopped.

Merged positional deletion files preserve the historical snapshot of each
prior position. New positions refer to the publication snapshot using a
reserved marker in the physical snapshot column; the metadata commit
resolves the file's partial maximum to the actual snapshot. Readers and
subsequent physical flushes resolve the marker before applying a time-travel
range. This layout is used by the current deployment; mixed old-version
readers are not supported. Retrying a commit does not rewrite an immutable delete file or move
new deletions into an earlier snapshot. A staged inline flush retains the
original rows and masks as the sole SQL-visible representation until the
metadata commit atomically publishes their replacement files. Ordinary,
historical and change-feed scans therefore observe the same logical rows
before and after a physical flush. Table
renames move the full staged DDL chain to the final name, preserving earlier
constraint validation and its conflict fence.
Partition publication records the last active definition and preserves any
intermediate definition used by a staged physical file. Bucket pruning only
interprets files whose partition ID matches the logical snapshot's partition
definition; older layouts and historical inline flush files remain visible.

## Publication

1. From a trusted DuckLake client, call `SELECT attachment FROM ducklake_vortex_remote_source('lake','main','items')`. This reads snapshot metadata and returns the committed source file descriptor, schema and table UUIDs, metadata schema, physical field IDs, and delete offsets.
2. Read the immutable Vortex bytes at the descriptor's absolute local URI. Use `source_identity(capture, dimension)` from `scripts/vortex_attached_catalog.py` with `pack_binding` from `scripts/vortex_bound_catalog.py` to produce the packer input. Build the SPFresh bundle from those exact bytes.
3. Use `AttachedCatalog.register_attachment` with the capture, index name, dimension and source bytes. Upload and seal the source and publish the bundle with the [R6 publication sequence](native-vortex-remote-static-b.md#publish-and-serve). Use a fresh R6 schema. The registered inventory binds one named index per native table and reserves its table UUID.

R6 owns a versioned copy of the original native Vortex file under its S3 prefix. The object pin therefore controls the bytes the query reads even when the DuckLake catalog expires snapshots or cleans its own files. The attached path stores the native file descriptor and publication binding in R6; DuckLake remains responsible for row visibility, and R6 stores the pins and object seals.

Retry source registration with the same source ID, capture, and bytes to recover its existing allocation. Use `AttachedCatalog.unpublish(name, table_uuid, schema_hash, expected_revision, owner_token)` to withdraw the named head. Existing queries retain their pins. Once the source's native reference is expired, use the normal budgeted R6 collection operations.

## Verification

Build the native `ducklake_vortex_static_b_driver` and the packer from the Vane runtime. In the pinned PostgreSQL scanner checkout, initialize the `database-connector` submodule and run `prepare_vane_postgres_scanner.sh` with the scanner directory. Build `postgres_scanner_loadable_extension` against the same DuckDB engine and libpq 18 development package. The workflow records the source revisions and build configuration. It retains the exact test-signed scanner used for qualification. A deployed scanner needs a signature trusted by its target engine. [Preparation script](../scripts/prepare_vane_postgres_scanner.sh) · [Vane native Vortex workflow](../.github/workflows/VaneNativeVortex.yml)

```bash
OMP_NUM_THREADS=1 RAYON_NUM_THREADS=2 GOMAXPROCS=2 \
  python -I test/vane/test_vane_vortex_postgres_attach_sql.py \
  --driver /absolute/path/to/ducklake_vortex_static_b_driver \
  --pack /absolute/path/to/ducklake-vortex-static-b-pack \
  --postgres-extension /absolute/path/to/postgres_scanner.duckdb_extension \
  --pg-bin /absolute/path/to/postgresql/bin --minio /absolute/path/to/minio \
  --output-dir /absolute/path/to/report --object-data-dir /absolute/path/to/objects
```

The fixture uses disposable PostgreSQL and versioned MinIO processes. It compares remote results to an independent SQL scan, commits an inlined deletion while the remote query holds its pins, and tests a historical attachment. It interrupts queries under PostgreSQL roles limited to one session, including locks during binding and inventory capture and during COPY reads and writes. It also interrupts clients waiting for the scanner catalog cache or a pooled connection reset, and covers a saturated pool, service-profile startup timeouts, and a large COPY read over TLS. Successful writes followed by a partial COPY read still commit.
