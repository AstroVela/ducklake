# DuckLake PostgreSQL attachment for B/F/T search

`ducklake_vortex_search` and its diagnostics variant accept an ordinary PostgreSQL-backed DuckLake attachment. DuckLake resolves the catalog alias, schema, table, field IDs and snapshot in the caller's transaction. The R6 broker binds the published SPFresh base to that snapshot and keeps the index and source pins through SQL chunk delivery. The caller supplies SQL names, the query vector, and the result limit.

```sql
LOAD '/absolute/path/to/postgres_scanner.duckdb_extension';

ATTACH 'ducklake:postgres:dbname=metadata' AS lake
  (DATA_PATH '/absolute/local/data/', METADATA_SCHEMA 'lake_catalog',
   DATA_INLINING_ROW_LIMIT 16);

SELECT *
FROM ducklake_vortex_search('lake', 'main', 'items', 'knn',
                          [1.0, 0.0]::FLOAT[], 10, category := 'blue');
```

## Query path

- **B.** SPFresh searches the version-pinned base in S3 and Vortex reranks its candidates from the embedding column. The node checks the same snapshot's inlined file-deletion mask and category predicate. One published base file must be present with the same identity in the DuckLake snapshot.
- **F.** For a mixed file inventory, the node opens the available local file descriptors before connecting to the broker. The broker admits the ReadView only if every file outside B has an open descriptor. The node reserves the entire mixed inventory from a process-wide 32-descriptor budget before opening any file (with a five-second admission limit). The reservation remains with the descriptors, including any queued close after materialization or cancellation. Local opens, range reads and closes use two bounded filesystem workers, separate from broker control requests. Cancelling SQL stops waiting even if the operating system cannot complete a local operation yet; that operation retains its worker slot until it returns. A one-file attachment (B or B+T) does not open any local file. Vortex applies visible row positions and the category predicate, then reads the eligible vector ranges once under a shared byte limit. It checks list lengths before materializing components and reuses the scored vectors for result rows. The descriptors stay open through ranking and native row materialization, so removing an already opened path leaves the query's input intact. The materialized query does not retain F descriptors while waiting for other SQL operators; the remote broker pins remain through SQL delivery. F uses the same node's local DuckLake data path and respects DuckDB's filesystem restrictions.
- **T.** PostgreSQL checks the inline row and projected byte budgets before returning the committed row addresses, embeddings, and category values. The ReadView records the count and digest of this input. After ranking, DuckLake queries the same PostgreSQL snapshot for the `id` and `payload` of the selected inline addresses.

A shared squared-L2 scorer and top-k heap merge the candidates. Equal distances use physical file ID and offset, then inline source and row ID. Vortex reads the remaining business columns for the final B and F hits. The diagnostics variant reports eligible and selected rows by route.

The native route requires external access, autocommit, and a PostgreSQL metadata transaction at repeatable read or serializable isolation. The metadata role must have a complete view of the inventory. The attachment preflights only the known schema-cache relations; dynamic inline and file inventory reads use exact names in the pinned unfiltered metadata transaction. Verified attachment schemas are cached separately from ordinary queries. It admits up to 16 F files, 8,192 physical F rows, 64 MiB of F file bytes, 16 MiB each of F vector range reads and decoded vector bytes, and 1,024 visible T rows within a 4 MiB candidate budget. T checks those budgets across all inline relations before returning candidate values. Ranked B and F category and payload strings share a 16 MiB decoded-text budget. Vortex projects the ranked byte lengths before decoding those strings. Each selected T payload has a 1 MiB limit. Historical attachments use their own visible files and deletion offsets. Unavailable bases, external deletion files, field mappings and partial snapshot files fail during admission. A fresh publication is required when DuckLake replaces the B file.

Ordinary DuckLake Vortex writes work with PostgreSQL metadata and a local data path. The SQL-batched metadata writer records the actual file format. DuckLake bounds the snapshot file inventory before opening the F files and queries inlined file-delete offsets only for that inventory. The attachment role needs SELECT on its inlined deletion table when present. Metadata access errors abort the search before the broker opens a view.

The native Vortex build uses the Vane PostgreSQL scanner built against libpq 18. Load that scanner before attaching PostgreSQL metadata. DuckLake links its internal metadata connection to the caller's interrupt state before binding or starting a snapshot. The scanner cancels the original PostgreSQL command through libpq, releases the interrupted session and its pool slot, and reports interruption to SQL. The cancel request uses the original session's native protocol key and does not log in as another PostgreSQL user. [PostgreSQL libpq cancellation](https://www.postgresql.org/docs/18/libpq-cancel.html)

An interrupted caller can stop waiting during RDS IAM credential resolution, DNS resolution, or authentication. A connection-opening worker retains one of eight opening slots until its work finishes. Credential preparation has four separate slots, including time spent waiting for a shared token, and may use an opening slot on the same worker for a non-RDS PostgreSQL secret store. Recursive RDS credential dependencies are rejected. An abandoned worker retains its own admission slots until it finishes. Credential resolution retains its own database and token cache state, uses a private connection with immediate transactions disabled, and an abandoned worker skips opening a connection after token resolution. The scanner lets libpq resolve the connection string, service profile, and environment defaults. Interruptible opens use a five-second per-address handshake timeout when the resolved configuration specifies no positive time limit. The native libpq multi-host behavior applies.

The scanner attempts to record the PostgreSQL transaction ID in a savepoint before sending a DuckLake metadata write commit. This lets a write proceed when the server limits access to transaction IDs. A commit acknowledgement is sufficient to settle the outcome. The first server response or a caller interruption starts a five-second wait for the remaining acknowledgement. Transactions on `READ_ONLY` attachments remain interruptible throughout commit. After an error response with the session still available, a bounded status check can confirm the recorded outcome even after the caller has interrupted. DuckLake reclaims staged files when PostgreSQL confirms a rollback or the scanner confirms that the commit never reached dispatch. Confirmed rollback with SQLSTATE `40001` or `40P01` can trigger DuckLake's conflict retry policy. If the commit was dispatched and its outcome is unknown, DuckLake retains the files for reconciliation. [PostgreSQL transaction status functions](https://www.postgresql.org/docs/18/functions-info.html#FUNCTIONS-PG-SNAPSHOT)

When an interruption races with an explicit `COMMIT`, the SQL error preserves PostgreSQL's rejection or DuckLake's unknown-outcome message. If the commit succeeds while SQL is handling the interruption, the message confirms that the metadata committed. A failed commit spanning PostgreSQL-backed attachments identifies any attachment that committed before the failure.

Automatic conflict retries replay staged file changes. A transaction that already issued metadata writes reports the conflict so the caller can retry the entire transaction. PostgreSQL loads mutable options together in the metadata snapshot and refreshes them each SQL statement at read committed isolation. Option writers serialize through the catalog version row so a new option has one value per scope. PostgreSQL keeps empty superseded inline tables until snapshot cleanup removes their logical table, so a reader with an older registry snapshot can still resolve those relations. PostgreSQL-backed DuckLake loads inline table metadata only for the table being read or changed. Attached Vortex capture admits up to 64 registered inline tables per logical table through a bounded PostgreSQL query.

PostgreSQL file cleanup requires autocommit when removing files. Maintenance checks its inventory with unfiltered PostgreSQL metadata, including when previewing cleanup or snapshot expiration. File rewrites and flushes load their schema and statistics independently of the ordinary metadata caches, including each retry. A rewrite does not replace logical extrema with aggregates of text or binary inline representations. Use `cleanup_all` when writes to the data path are stopped.

## Publication

1. From a trusted DuckLake client, call `SELECT attachment FROM ducklake_vortex_remote_source('lake','main','items')`. This reads snapshot metadata and returns the committed source file descriptor, schema and table UUIDs, metadata schema, physical field IDs, and delete offsets.
2. Read the immutable Vortex bytes at the descriptor's absolute local URI. Use `source_identity(capture, dimension)` from `scripts/vortex_attached_catalog.py` with `pack_binding` from `scripts/vortex_bound_catalog.py` to produce the packer input. Build the SPFresh bundle from those exact bytes.
3. Use `AttachedCatalog.register_attachment` with the capture, index name, dimension and source bytes. Upload and seal the source and publish the bundle with the [R6 publication sequence](native-vortex-remote-static-b.md#publish-and-serve). Use a fresh R6 schema. The registered inventory binds one named index per native table and reserves its table UUID.

R6 owns a versioned copy of the original native Vortex file under its S3 prefix. The object pin therefore controls the bytes the query reads even when the DuckLake catalog expires snapshots or cleans its own files. The attached path stores the native file descriptor and publication binding in R6; DuckLake remains responsible for row visibility, and R6 stores the pins and object seals.

Retry source registration with the same source ID, capture, and bytes to recover its existing allocation. Use `AttachedCatalog.unpublish(name, table_uuid, schema_hash, expected_revision, owner_token)` to withdraw the named head. Existing queries retain their pins. Once the source's native reference is expired, use the normal budgeted R6 collection operations.

## Base replacement and cleanup

DuckLake compaction can replace the base and fresh files with one committed Vortex file. Export it through `ducklake_vortex_remote_source`, seal a new source and bundle, and publish using the current R6 revision as the expected revision. The broker uses the same PostgreSQL database as DuckLake metadata, with its own schema. Publication locks the matching live native file row until the R6 head commits. A prepared request whose file has already been replaced fails with `DUCKLAKE_BASE_REPLACED`.

Until the replacement is published, a query snapshot that lacks the named base fails with `DUCKLAKE_BASE_OUTSIDE_SNAPSHOT`. An in-flight query continues with its original S3 source and index versions and its open local F descriptors. A new query after publication captures the replacement revision and its own native snapshot.

Run DuckLake snapshot expiry and file cleanup under the table's retention policy. `AttachedCatalog.expire_native` releases the old R6 source reference only after its DuckLake file record and cleanup queue entry are gone. An active R6 reader still blocks collection of both its old source and generation. After the reader closes, R6 reclaims the old payload versions with its normal version-specific GC.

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

The fixture uses disposable PostgreSQL and versioned MinIO processes. It compares mixed results with an independent SQL scan, including ties across F and T. It commits a T update and an F delete while a query holds its original snapshot and temporarily removes an open F path. The historical attachment and the next current query verify the two snapshots. Oversized unranked T payloads exercise ranked projection. The fixture also checks catalog identity, the F budget, and zero extra S3 requests on a warm repeat.

The fixture interrupts queries under PostgreSQL roles limited to one session. It covers locks during binding and inventory capture, the scanner catalog cache, pool admission and reset, health checks, service-profile startup timeouts, and COPY reads and writes, including a large read over TLS. Successful writes followed by a partial COPY read still commit.

Run the base replacement fixture with the same flags and separate output and object-data directories. It parks a SQL reader during an index range read, then runs native compaction, publishes the replacement and executes DuckLake expiry and cleanup from another process. A new reader returns the replacement result before the old reader resumes. The old reader then reads its original S3 versions and returns a row from a physically removed F path. The fixture checks the rejection of stale publication and early source release, the reader pin on remote GC, and exact-version reclamation after the old reader closes. [Base replacement fixture](../test/vane/test_vane_vortex_postgres_rollover_sql.py)

The same attachment path has a five-trial restart fixture that distinguishes cold, NVMe-backed and same-process cache reads. [SQL worker restart](native-vortex-remote-static-b.md#sql-worker-restart)
