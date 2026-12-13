# Native remote static B search

The explicit R6 SQL function queries one published SPFresh generation and one Vortex source under a PostgreSQL ReadView. PostgreSQL-backed DuckLake attachments also use the static B path when they combine B, F, and T with `ducklake_vortex_search`. [Native PostgreSQL attachment](native-vortex-postgres-attach.md) · [Native tiered reads design](https://github.com/AstroVela/ducklake/pull/117)

## Read path

1. The broker captures the table UUID, schema hash, published generation, query snapshot, and visible physical row IDs in one reader session. PostgreSQL supplies the metadata and visibility. The captured visible rows must all appear in the sealed source binding. A delete can reduce the visible set. A newly inserted or updated physical row fails with `UNCOVERED_STATIC_B_ROWS` until publication catches up.
2. Vortex opens the sealed source by version and range. A category predicate projects row offsets using the captured visibility mask. SPFresh opens its sealed metadata and searches the raw posting pages required by the eligible offsets. Vortex then takes only the ranked rows and restores the SPFresh order.
3. The Vortex read layer owns the RAM and local disk cache. Put the cache directory on NVMe. The block cache uses a 16 MiB RAM budget, a 64 MiB disk budget, 4 KiB verification blocks, and at most two concurrent origin reads per process. The broker serves signed range requests to the pinned S3 version. The source and bundle metadata use SHA-256 hashes sealed in PostgreSQL. SPFresh validates posting pages using the index's sealed page table.
4. The broker retains the session and source and generation pins through SQL chunk delivery, including pauses between requests on a connected socket. DuckLake reauthorizes immediately before exposing each chunk. SQL interruption shuts down the socket and releases queued work. A dispatched read keeps its pins and its per-process origin slot until it settles. End of scan, early exit and disconnect remove the private session and ReadView with their pins in one metadata transaction. PostgreSQL lifetime connection loss wakes an idle broker and allows the reader reclaimer to take over.

Each successful broker query opens three PostgreSQL connections. The operation connection registers the private reader and captures its pins in two separate transactions. It then takes the operation lock for range access. Each check still starts a fresh READ COMMITTED transaction and rolls it back. The broker closes this connection before opening the cleanup connection, even if capture or range access fails. The independent lifetime connection stays open through cleanup. An operation failure terminates the query. A later query creates a new session and gets no connection or authorization from the previous one.

Registration obtains the lifetime advisory lock and its backend identity together. The broker checks the PID and backend start time against the exact database and advisory key. Capture checks the layout, active session and lock after acquiring the control row. Once all units are validated, one data-modifying CTE records the reader, pins, binding and session ownership. The pins come from the unit list returned by the reader insert. The transaction checks the lifetime lock again before commit.

After the initial identity check the operation connection prepares a control-row lock and a pin query for that view. For each authorization it sends one PostgreSQL message containing `BEGIN ISOLATION LEVEL READ COMMITTED`, the two `EXECUTE` statements in order, and `ROLLBACK`. Keeping the lock and the pin query separate gives the pin query a fresh snapshot after a lock wait. A concurrent revocation committed by the previous lock holder must be visible. The broker validates the control row, lifetime lock, session owner, fence, reader binding and full pin set on every response. It checks that rollback completed and the connection is idle before returning. No database transaction spans an S3 GET.

The connection owns these plans only until the view ends. Driver-managed preparation is disabled during that interval because rollback can evict server-side plans. On success the broker deallocates both plans. If a statement fails, it discards the private connection and fails the query without replay. See the [authorization measurements](native-vortex-s3-cache-workload.md#单次往返完成读视图重检).

The static B broker can reuse one HTTP/1.1 connection for the source and index ranges of a single ReadView. The first origin read opens it. The view lock serializes requests. Every GET still gets a fresh signature, exact version, byte range, live authorization before and after the read, and a check of the 206 status, version, ETag, Content-Range and length. Only a fully consumed response with unambiguous framing can leave a connection idle. The next request checks the origin and cancellation guard, refreshes its timeout and discards a socket with a pending close, error or unexpected input before sending. When a request guard is installed, its socket registration stays live across GETs. The workload uses this guard for its absolute deadline. In the production broker, SQL cancellation closes the local peer and an already dispatched GET holds its origin slot and pins until it settles. The view closes it on release, including failure of the final authorization.

The broker and the S3 cache workload accept `--s3-range-mss-bytes 1460` to test an MSS limit on high-MTU links. Omit the flag to keep the operating system's policy. The adapter accepts 88 to 32,767 bytes. It sets `TCP_MAXSEG` before connecting each new reusable range socket. On Linux this also affects the [MSS advertised to the peer](https://manpages.debian.org/bookworm/manpages/tcp.7.en.html#TCP_MAXSEG). The effective MSS may differ from the requested value. The option leaves receive buffer autotuning, one-shot requests, SDK clients and interface MTUs alone.

Smaller segments can increase packet processing costs. Compare both body stalls and full SQL latency on the target network before enabling this option. See [isolated MinIO measurements](native-vortex-s3-cache-workload.md#大-mtu-下的-s3-get-正文长尾).

There is no retry. A peer can still disconnect between the idle check and the response. That read fails the query. The broker keeps at most one such transport per active static B view, with the existing per-process limit on in-flight reads. A read served entirely from cache opens no range connection. Standalone operations and writes keep their single-use transport. See the [paired cold reads](native-vortex-s3-cache-workload.md#单个读视图内复用-s3-连接).

For the source file and bundle metadata, DuckLake constructs the tiered scope and its private origin from the same broker connection. The scope supplies one live ReadView check at each Vortex authorization boundary. Cache hits check the current reader before access and again before returning bytes. A fill checks before dispatch, and the broker checks on both sides of the versioned GET. The exported reader forwards the live check to file, layout and scan consumers. The cache never stores a successful authorization. The posting extent can be used independently by the index store, so it exposes its own live check and keeps its range bounds. See the [B rescore measurements](native-vortex-s3-cache-workload.md#b-候选复算与缓存读者校验).

The posting reader and its tiered cache share the same live callback. Vortex checks a forwarded copy of that callback once at each boundary. Distinct callbacks remain independent. Only the posting scope opts into joining two missing runs across a gap of up to 32 KiB. The extra bytes cannot exceed half the actual missing bytes. The entire span counts against the in-flight and single-GET limits. Every page must verify before any requested page from the response enters the cache. Gap pages are discarded and never reach scoring. A query whose requested pages are all cached needs no origin read. See the [search and rescore measurements](native-vortex-s3-cache-workload.md#spfresh-搜索范围合并和候选复算慢读).

The packed index uses `DLSPB001`, a little-endian manifest length, the native manifest and small native artifacts, and a 4 KiB-aligned posting extent at the end. SPFresh's raw format is v3. The outer R6 publication protocol seals the source, index, and publication manifest together.

On a generation miss, the reader gets the header and manifest in 4 KiB cache entries. It reads the first block once and keeps any fixed-file bytes after the manifest in its last block. The fixed-file reader starts at the next block boundary and ends at the first posting page. Its identity includes the object version, sharing domain, byte extent, sealed block hashes and entry size.

This reader uses one cache entry per 1 MiB staging window, with up to 256 independent 4 KiB verification blocks. Each entry fits a single broker request. Cache fills and hits both verify every block against its sealed SHA-256. The final entry may contain padding up to the posting boundary. Only file bytes reach the per-file hash and staging directory. Source reads, manifest blocks and on-demand posting pages keep their original granularity. See the [cold query comparison](native-vortex-s3-cache-workload.md#固定元数据读取和快照准入的冷读对照).

### Reusing a verified SPFresh router

The node keeps one raw v3 generation. On a miss, DuckLake reads the header and manifest through the authorized block cache. It checks the source snapshot, field, coverage, artifact paths, offsets and bundle size before creating files. The reader hashes the fixed artifacts as it streams them into a single private directory under the node workspace. Each SHA-256 must match the sealed manifest. Each completed file becomes read-only. A short read, cancellation or bad digest discards the unfinished directory.

The query's read-only store transfers this directory to SPFresh once, after checking the requested inventory, scratch root and byte budget. This removes the intermediate manifest file and second file copy. SPFresh verifies the row map, head files and posting page manifest, opens the native router and binds a new posting reader. Only a successful authorized open can publish the generation. The posting extent stays remote and queries fetch its pages on demand.

For reuse, DuckLake compares the catalog and table domain, index revision and complete sealed index object (role, key, version, ETag, size, SHA-256 and block hashes). It pins a matching entry, releases the slot lock and asks the current broker for authorization before returning the parsed manifest. Denial fails the query. The query revalidates the snapshot, field, coverage and layout. Vortex checks the root, domain, posting identity, metadata, inventory, limits and posting length. Each query supplies its own ReadView and posting reader. No broker, permission, posting reader, visibility mask or search plan is retained.

The retention budget covers at most 16 MiB of fixed files and 100,000 mapped rows. Larger eligible bundles use a query-lifetime lease. The persistent block cache has its own budget. The sealed index descriptor (from a response capped at 4 MiB), parsed metadata (manifest up to 1 MiB), native allocations, simultaneous opens and leases pinned by active readers are outside the fixed-file limit. Concurrent misses may prepare independent leases. Replacing the retained entry leaves active readers on their selected generation.

Each lease lives in a private `.vortex-index-*` directory beneath the node's `query-work/query-<six random characters>` workspace. Orderly shutdown drops the retained entry and workspace before releasing the cache lock. The next process cleans abandoned workspaces under that lock and rebuilds the router on first use, potentially from NVMe alone. See the [paired measurements](native-vortex-s3-cache-workload.md#复用已校验的索引元数据).

Existing local SPFresh v1 indexes require a full rebuild before search or incremental publication. Run [`ducklake_build_vortex_index`](native-vortex-build-proof.md#sql-contract) for the same table and index name with a new reference path, the existing vector dimension, and the current ready revision. The replacement builds from the committed Vortex source files and publishes a v3 generation.

### Migrate an existing R6 publication

Initialize a fresh R6 PostgreSQL schema (for example, `r6_catalog_v4`) with storage layout 2, typed layout 4 and `bound-manifest-v2`. Give it a new, non-overlapping S3 prefix. Object keys omit the PostgreSQL schema name. Reusing a table UUID, owner token and source ID under the old prefix can make a conditional upload fail with HTTP 412, even after garbage collection leaves only the [STOP barrier](native-vortex-postgres-s3-backend.md).

Do not change an existing layout marker in place. Layout 3 belonged to an earlier reader-session experiment. For [DuckLake attachments](native-vortex-postgres-attach.md#migrate-a-published-attachment), DuckLake remains the authority for rows. For explicit typed tables, the two PostgreSQL schemas have independent rows, snapshots and request receipts. Use an offline cutover for those tables.

1. Pause business writes and publication jobs on the old schema. Drain in-flight mutations, publications and retries. Resolve uncertain outcomes against the old catalog and prevent queued clients from retrying old requests against the new one. Keep the old writers stopped throughout the copy and validation.
2. Use the matching old `TypedMetadata.read` to export the final live rows of each active table. An older sealed Vortex source can still contain deleted rows. Create each destination table with a fresh UUID, the same dimension and the same field IDs. Import all eight business fields through `TypedMetadata.mutate` in bounded batches with fresh request IDs. Omit `physical_row_id`. The destination allocates its own physical IDs, snapshots and request epochs.
3. Compare the live business rows by ID, including the absence of deleted rows. For each published table, check the publication limits, [rebuild and publish](#publish-and-serve) from the destination snapshot and verify queries through the new broker. A table with fewer than 65 live rows after deletes can still use its old B but cannot publish a new B from those rows. This procedure does not support cutting over that publication. If a required publication or check fails, keep the old catalog authoritative.
4. Stop new queries to the old broker and drain active readers. Route writers, publishers and readers together to the new schema, prefix and broker with the new table identities and owner configuration. Resume traffic only after all routes have switched. Use the matching old broker to retire old publications in their original schema and prefix.

## Publish and serve

The native build requires Linux x86-64 and a qualified SPFresh SDK.

- Use a trusted publisher. Call `BoundCatalog.snapshot` for the build snapshot and export the returned business rows to one Vortex file in the exact order of the binding's `row_ids`. Name the Vortex columns `__ducklake_vortex_v1_field_<id>` with IDs from that binding. The SQL result uses `id`, `embedding`, `category`, and `payload`.
- Build `ducklake-vortex-static-b-pack` from `src/vortex_query` with the qualified SPFresh SDK. Use `pack_binding` for the binding JSON, then pass it with the source Vortex path and new output bundle path. An explicit R6 export includes all eight field IDs in schema order and its PostgreSQL snapshot digests. The packer verifies the projected values and row order and binds the index to the source file SHA-256.
- Use `BoundCatalog.register_source`, `source_ticket`, and `seal_source` for the exported file. Use `prepare`, `payload_ticket`, `seal`, and `publish` for the bundle and the R6 publication manifest. The [native SQL integration test](../test/vane/test_vane_vortex_remote_static_b_sql.py) contains the complete sequence.
- Start `scripts/vortex_static_b_broker.py` under the DuckDB UID. Set `DUCKLAKE_VORTEX_PG_DSN` and configure S3 credentials for the broker. Pass `--socket`, `--pg-schema`, `--s3-endpoint`, `--s3-region`, `--bucket`, and `--prefix`. The region is the bucket's signing region, independent of ambient SDK defaults or a credential profile's acceleration/addressing settings. Use the locked botocore dependencies; the broker disables SDK region redirect/discovery, configured endpoint overrides, ambient client plugins and client-side monitoring. The socket, its lock, and its private staging directory use a directory owned by that UID with mode `0700`. The broker records ownership in staging before exposing the socket. Restart at the same path to reclaim it after a crash.
- Set `DUCKLAKE_VORTEX_BROKER_SOCKET` and `DUCKLAKE_VORTEX_CACHE_DIRECTORY` for the DuckDB process before its first query. Both paths are absolute. Give each DuckDB process an exclusively owned cache directory. External access and autocommit must be enabled. The broker authorizes the OS user, so SQL clients permitted to call the function share that broker's catalog access.

Point a new worker at an empty cache directory. The worker marks the directory before allocating the block device. It reserves `query-work` and the generated `query-<six random characters>` directories for private leases and the retained router. A worker reopening the cache clears abandoned workspaces after acquiring the cache lock. A failed initialization can be retried after the directory becomes usable.

```sql
SELECT id, embedding, category, payload, distance
FROM ducklake_vortex_remote_search('vectors', $table_uuid, $schema_hash,
                                   [1.0, 0.0]::FLOAT[], 10, category := 'blue');
```

The diagnostics variant returns one row with snapshot IDs, index revision and generation, visibility and take counts, and the typed hits. The search returns approximate top-k with squared L2 distance. This implementation bounds a published source to 100,000 rows and each origin object to 64 MiB.

## Validate

Build `ducklake_vortex_static_b_driver` in a native DuckLake build and run the integration test against isolated, versioned MinIO and PostgreSQL. Use a private output directory and a separate object data directory.

```bash
OMP_NUM_THREADS=1 RAYON_NUM_THREADS=2 GOMAXPROCS=2 \
  python -I test/vane/test_vane_vortex_remote_static_b_sql.py \
  --driver /absolute/path/to/ducklake_vortex_static_b_driver \
  --pack /absolute/path/to/ducklake-vortex-static-b-pack \
  --pg-bin /absolute/path/to/postgresql/bin --minio /absolute/path/to/minio \
  --output-dir /absolute/path/to/report --object-data-dir /absolute/path/to/objects
```

The test compares ranked SQL values with an independent distance calculation. It changes the latest S3 versions and deletes a hit during an active posting read. It checks snapshot visibility, 64-bit field bindings, bounded cold reads, cache hits, fail-closed admission, idle connections, and broker restart after SIGKILL or SIGTERM. It also interrupts SQL during a parked range, chunk authorization, and end-of-scan closure. The fixture verifies that cancelled reads retain both origin slots until they settle and the broker removes their pins and reader records.

The fixture inspects backend PIDs and advisory locks during an active query. It checks that registration and capture commit separately, that range checks roll back independently, and that the operation connection closes before cleanup. It also aborts after writing pins, disconnects before forwarding the capture commit, drops a successful commit response and terminates the operation backend. Each case must surface the failure and let a healthy cleanup retire the reader and its pins. See [connection measurements](native-vortex-s3-cache-workload.md#单次查询内复用-postgresql-连接).

The two-core fixture used 10,240 rows. Its cold search fetched 413,696 of 1,380,352 posting bytes in a total of 56 origin range requests across source and index. Repeating the query after the updated snapshot was warm issued zero origin requests.

## SQL worker restart

For an orderly worker stop, stop accepting queries and let existing SQL results close their ReadViews. Run `SELECT closed FROM ducklake_vortex_close_remote_cache()` (the equivalent native host call is `ducklake_vortex_remote_shutdown`) before exiting. This process-owned cache close waits for the Foyer write queue to finish while keeping the directory lease exclusive. It returns `DUCKLAKE_CACHE_IN_USE` without closing if a search or delivery still owns the node, or detached cache reads have not settled within five seconds. A later query can open the cache again. Unclean process death may require S3 refills: this cache is not the source of truth.

The [restart fixture](../test/vane/test_vane_vortex_postgres_cache_restart_sql.py) uses an ordinary PostgreSQL DuckLake attachment and one sealed B. Each trial starts a SQL process with an empty Vortex cache directory. The driver drains the cache on orderly EOF. The fixture syncs and evicts only the closed cache's `blocks` file, checking zero resident pages with Linux `mincore`. A new SQL process opens the same directory and queries the same snapshot. Every phase checks the full response, with the initial query in every trial checked against the snapshot, publication receipt and independent SQL oracle.

The fixture also runs a separate instrumented trial with `strace` restricted to logical reads of the Foyer device across all worker threads. The restart query must read the device, while the same-process RAM-hot query must have zero device reads as well as zero S3 requests. This distinguishes Vortex RAM from Linux page-cache hits. The reported latency samples exclude trace overhead. A same-process two-connection case verifies that an active admitted reader prevents close and that close/reopen works after the reader finishes.

Run on Linux with `strace` supporting `--kill-on-exit`, the native artifacts, and a cache output directory on the NVMe volume being measured. The fixture requires exactly two allowed CPUs and checks the inherited service affinities.

```bash
cpus="$(python -c 'import os; print(",".join(map(str, sorted(os.sched_getaffinity(0))[:2])))')"
OMP_NUM_THREADS=1 RAYON_NUM_THREADS=2 GOMAXPROCS=2 \
  taskset -c "$cpus" python -I test/vane/test_vane_vortex_postgres_cache_restart_sql.py \
  --driver /absolute/path/to/ducklake_vortex_static_b_driver \
  --pack /absolute/path/to/ducklake-vortex-static-b-pack \
  --postgres-extension /absolute/path/to/postgres_scanner.duckdb_extension \
  --pg-bin /absolute/path/to/postgresql/bin --minio /absolute/path/to/minio \
  --output-dir /absolute/nvme/path/to/report \
  --object-data-dir /absolute/path/to/objects --trials 5
```

Five serial uninstrumented trials used CPUs 6 and 7, a 10,240-row 16-dimensional source, versioned MinIO and an ext4 filesystem on NVMe. Cold queries issued 9–10 source reads for 2,345,376 bytes and 45 index reads for 872,448 bytes. Both warm phases sent zero S3 requests in every trial. In the separate instrumented trial, the restarted query issued 807 logical reads of the cache device (6,520,832 returned bytes including recovery). The RAM-hot query issued zero logical device reads and zero S3 requests. Logical device bytes are not unique object bytes or physical NVMe sector counters.

| Query phase | S3 range requests per query | S3 bytes per query | Median SQL latency |
| --- | ---: | ---: | ---: |
| Cold cache | 54–55 | 3,217,824 | 1,176.042 ms |
| First query after restart with NVMe cache | 0 | 0 | 698.611 ms |
| Repeat in the same process | 0 | 0 | 670.001 ms |

The report records CPU affinities, each uninstrumented query's latency and S3 counts and bytes by object role, and the instrumented device-read proof separately. Timings include cache startup and SQL, PostgreSQL and broker work during the query. Process launch and the preceding `ATTACH` are outside the measured interval. These measurements describe this fixed local fixture. The native validation workflow runs one uninstrumented and one instrumented trial as a regression; five uninstrumented trials are used for the local timing table.

## Roadmap

Native PostgreSQL compaction, replacement publication and file cleanup have a cross-process SQL fixture. [Base replacement and cleanup](native-vortex-postgres-attach.md#base-replacement-and-cleanup)

The shared MinIO/AWS S3 qualification exercises the native rollover with HTTPS and short-lived role credentials. MinIO passes locally; AWS has a separate opt-in entrypoint and is not yet qualified. [S3 qualification](native-vortex-s3-qualification.md)

A separate fixed SIFT-Small workload qualifies paired cold/NVMe/RAM query latency and serial trace throughput against real MinIO, with independent per-query tier proof. [R6 cache workload](native-vortex-s3-cache-workload.md)

Real AWS object version and permission behavior, production network/concurrency performance and distributed serving remain separate qualifications.
