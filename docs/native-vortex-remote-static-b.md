# Native remote static B search

The explicit DuckLake SQL function queries one published SPFresh generation and one Vortex source under an R6 PostgreSQL ReadView. R6 is the authoritative catalog for this function. Ordinary PostgreSQL-backed DuckLake attachments still require a catalog identity bridge. This milestone implements the static B stage of the [native tiered reads design](https://github.com/AstroVela/ducklake/pull/117).

## Read path

1. The broker captures the table UUID, schema hash, published generation, query snapshot, and visible physical row IDs in one reader session. PostgreSQL supplies the metadata and visibility. The captured visible rows must all appear in the sealed source binding. A delete can reduce the visible set. A newly inserted or updated physical row fails with `UNCOVERED_STATIC_B_ROWS` until publication catches up.
2. Vortex opens the sealed source by version and range. A category predicate projects row offsets using the captured visibility mask. SPFresh opens its sealed metadata and searches the raw posting pages required by the eligible offsets. Vortex then takes only the ranked rows and restores the SPFresh order.
3. The Vortex read layer owns the RAM and local disk cache. Put the cache directory on NVMe. The node uses a 16 MiB RAM budget, a 64 MiB disk budget, 4 KiB blocks, and at most two concurrent origin reads per process. The broker serves signed range requests to the pinned S3 version. The source and bundle metadata use SHA-256 hashes sealed in PostgreSQL. SPFresh validates posting pages using the index's sealed page table.
4. The broker retains the session and source and generation pins through SQL chunk delivery, including pauses between requests on a connected socket. DuckLake reauthorizes immediately before exposing each chunk. SQL interruption shuts down the socket and releases queued work. A dispatched read keeps its pins and its per-process origin slot until it settles. End of scan, early exit and disconnect remove the private session and ReadView with their pins in one metadata transaction. PostgreSQL lifetime connection loss wakes an idle broker and allows the reader reclaimer to take over.

The packed index uses `DLSPB001`, a little-endian manifest length, the native manifest and small native artifacts, and a 4 KiB-aligned posting extent at the end. SPFresh's raw format is v3. The outer R6 publication protocol seals the source, index, and publication manifest together. Initialize a fresh R6 schema for storage layout 2 and rebuild published indexes with per-block seals.

Existing local SPFresh v1 indexes require a full rebuild before search or incremental publication. Run [`ducklake_build_vortex_index`](native-vortex-build-proof.md#sql-contract) for the same table and index name with a new reference path, the existing vector dimension, and the current ready revision. The replacement builds from the committed Vortex source files and publishes a v3 generation.

## Publish and serve

The native build requires Linux x86-64 and a qualified SPFresh SDK.

- Use a trusted publisher. Call `BoundCatalog.snapshot` for the build snapshot and export the returned business rows to one Vortex file in the exact order of the binding's `row_ids`. Name the Vortex columns `__ducklake_vortex_v1_field_<id>` with IDs from that binding. The SQL result uses `id`, `embedding`, `category`, and `payload`.
- Build `ducklake-vortex-static-b-pack` from `src/vortex_query` with the qualified SPFresh SDK. Run it with the binding JSON, source Vortex path, and new output bundle path. The JSON contains `table_uuid`, `schema_hash`, `source_snapshot`, `source_rows`, `row_digest`, `projection_digest`, `field_ids` in schema order, and `dimension`. Use the digests from `BoundCatalog.snapshot`. The packer verifies the projected values and row order against that binding, then ties the index to the source file SHA-256.
- Use `BoundCatalog.register_source`, `source_ticket`, and `seal_source` for the exported file. Use `prepare`, `payload_ticket`, `seal`, and `publish` for the bundle and the R6 publication manifest. The [native SQL integration test](../test/vane/test_vane_vortex_remote_static_b_sql.py) contains the complete sequence.
- Start `scripts/vortex_static_b_broker.py` under the DuckDB UID. Set `DUCKLAKE_VORTEX_PG_DSN` and configure S3 credentials for the broker. Pass `--socket`, `--pg-schema`, `--s3-endpoint`, `--bucket`, and `--prefix`. The socket, its lock, and its private staging directory use a directory owned by that UID with mode `0700`. The broker records ownership in staging before exposing the socket. Restart at the same path to reclaim it after a crash.
- Set `DUCKLAKE_VORTEX_BROKER_SOCKET` and `DUCKLAKE_VORTEX_CACHE_DIRECTORY` for the DuckDB process before its first query. Both paths are absolute. Give each DuckDB process an exclusively owned cache directory. External access and autocommit must be enabled. The broker authorizes the OS user, so SQL clients permitted to call the function share that broker's catalog access.

Point a new worker at an empty cache directory. The worker marks the directory before allocating the block device. It reserves `query-work` and the generated `query-<six random characters>` directories for staging. A worker reopening the cache clears abandoned workspaces after acquiring the cache lock. A failed initialization can be retried after the directory becomes usable.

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

The two-core fixture used 10,240 rows. Its cold search fetched 413,696 of 1,380,352 posting bytes in a total of 56 origin range requests across source and index. Repeating the query after the updated snapshot was warm issued zero origin requests.

## Roadmap

1. Bind the regular PostgreSQL-backed DuckLake attachment to an R6 table and snapshot using authoritative table and field identities. Use that binding for the native SQL planner entry point.
2. Add F and T from the same ReadView for rows outside the static generation. Merge their bounded candidates with B before ranked take. Validate publication, concurrent deletes, and historical visibility at the mixed snapshot boundary.
3. Qualify disk-cache hits across worker restarts and measure cold, RAM, and NVMe latency and origin bytes independently.
