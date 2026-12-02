# DuckLake PostgreSQL attachment for remote static B

`ducklake_vortex_search` and its diagnostics variant accept an ordinary PostgreSQL-backed DuckLake attachment. DuckLake resolves the catalog alias, schema, table, field IDs and snapshot in the caller's transaction. It supplies the snapshot's Vortex file identity and any visible inlined file-deletion offsets. The R6 broker matches those identities against the named publication and retains the source and generation pins through SQL chunk delivery. The caller supplies SQL names, the query vector, and the result limit.

```sql
ATTACH 'ducklake:postgres:dbname=metadata' AS lake
  (DATA_PATH '/absolute/local/data/', METADATA_SCHEMA 'lake_catalog',
   DATA_INLINING_ROW_LIMIT 0);

SELECT *
FROM ducklake_vortex_search('lake', 'main', 'items', 'knn',
                          [1.0, 0.0]::FLOAT[], 10, category := 'blue');
```

The published base covers one committed, unencrypted Vortex data file, with its original field IDs and physical row positions. Visibility changes from DuckLake's inlined file deletions apply to the same base. Historical attachments can use the generation when their snapshot includes the same published file and is at least as recent as its build snapshot. Extra files, inlined data rows, external deletion files, remapped fields, and versions that require a row-level snapshot filter fail before reading the remote objects. The attachment route requires external access, autocommit, and a PostgreSQL metadata transaction at repeatable read or serializable isolation. The metadata role must have a complete view of the inventory.

Ordinary DuckLake Vortex writes work with PostgreSQL metadata and a local data path. The SQL-batched metadata writer records the actual file format. On read, static B bounds the file inventory to two metadata records and reads inlined delete offsets only for the selected file. The attachment role needs SELECT on its inlined deletion table when present. Metadata access errors abort the search before the broker opens a view.

## Publication

1. From a trusted DuckLake client, call `SELECT attachment FROM ducklake_vortex_remote_source('lake','main','items')`. This reads snapshot metadata and returns the committed source file descriptor, schema and table UUIDs, metadata schema, physical field IDs, and delete offsets.
2. Read the immutable Vortex bytes at the descriptor's absolute local URI. Use `source_identity(capture, dimension)` from `scripts/vortex_attached_catalog.py` with `pack_binding` from `scripts/vortex_bound_catalog.py` to produce the packer input. Build the SPFresh bundle from those exact bytes.
3. Use `AttachedCatalog.register_attachment` with the capture, index name, dimension and source bytes. Upload and seal the source and publish the bundle with the [R6 publication sequence](native-vortex-remote-static-b.md#publish-and-serve). Use a fresh R6 schema. The registered inventory binds one named index per native table and reserves its table UUID.

R6 owns a versioned copy of the original native Vortex file under its S3 prefix. The object pin therefore controls the bytes the query reads even when the DuckLake catalog expires snapshots or cleans its own files. The attached path stores the native file descriptor and publication binding in R6; DuckLake remains responsible for row visibility, and R6 stores the pins and object seals.

Retry source registration with the same source ID, capture, and bytes to recover its existing allocation. Use `AttachedCatalog.unpublish(name, table_uuid, schema_hash, expected_revision, owner_token)` to withdraw the named head. Existing queries retain their pins. Once the source's native reference is expired, use the normal budgeted R6 collection operations.

## Verification

Build the native `ducklake_vortex_static_b_driver` and the packer, and use a PostgreSQL scanner built for the same DuckDB engine. The test uses disposable PostgreSQL and versioned MinIO processes.

```bash
OMP_NUM_THREADS=1 RAYON_NUM_THREADS=2 GOMAXPROCS=2 \
  python -I test/vane/test_vane_vortex_postgres_attach_sql.py \
  --driver /absolute/path/to/ducklake_vortex_static_b_driver \
  --pack /absolute/path/to/ducklake-vortex-static-b-pack \
  --postgres-extension /absolute/path/to/postgres_scanner.duckdb_extension \
  --pg-bin /absolute/path/to/postgresql/bin --minio /absolute/path/to/minio \
  --output-dir /absolute/path/to/report --object-data-dir /absolute/path/to/objects
```

The fixture uses ordinary DuckLake writes to create the Vortex file. It compares remote results to an independent SQL scan, commits an inlined deletion while the remote query holds its pins, tests a historical attachment, and rejects a same-named table in another catalog and a new file outside B.
