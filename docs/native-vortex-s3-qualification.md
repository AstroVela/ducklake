# R6 S3 qualification: MinIO and AWS

R6 stores immutable Vortex sources, packed SPFresh indexes and publication manifests in a versioned object store. PostgreSQL owns publication, ReadViews and collection eligibility. The query worker uses its broker socket and the broker's bounded, version-pinned reads; it does not receive cloud SDK credentials. RAM and NVMe remain disposable caches, not authorities for object identity.

[Unified roadmap](ducklake-vortex-design-roadmap.md) · [Remote static B and cache restart](native-vortex-remote-static-b.md) · [PostgreSQL attachment and B rollover](native-vortex-postgres-attach.md)

## One contract, two explicit targets

The [qualification fixture](../test/vane/test_vane_vortex_s3_qualification.py) uses the same R6 object adapter and native SQL rollover with either target. It does not choose a provider by probing, retry a failed test with another provider, or add a second serving implementation.

- **MinIO (local CI and development):** start disposable PostgreSQL and hash-pinned MinIO `RELEASE.2025-09-07T16-13-09Z` on loopback. MinIO serves HTTPS with a fresh, fixture-private certificate trusted by the fixture. Root credentials are used only to prepare the bucket, issue a 15-minute STS session and independently inspect/clean up owned test objects. The broker uses the prefix-scoped temporary session for all protocol and native query operations.
- **AWS (explicit qualification):** use a pre-created general-purpose S3 bucket in a specified commercial AWS region, two distinct assumed-role profiles, verified HTTPS endpoints and local PostgreSQL. No buckets or roles are created or deleted. Verify the STS account and role identity, the expected bucket owner and region, and the bucket's TLS-deny policy before the run. No credential or custom endpoint fallback. This mode is not run in pull-request CI.

The production broker and qualification client use the same SigV4 SDK configuration: a single attempt, bounded connect/read timeouts, explicit path-style regional addressing and no implicit optional checksum headers. PUTs explicitly sign their body length, SHA-256 checksum and conditional header. Reads sign the exact version and range; deletes sign the exact version. The adapter rejects unexpected signed headers instead of sending a different request. Direct HTTPS dispatch verifies the certificate and hostname with TLS 1.2 or newer. Legacy isolated HTTP fixtures on loopback still exercise their original fault cases; the qualification target is HTTPS only.

| Contract | Check |
| --- | --- |
| Bucket | Versioning enabled, MFA Delete disabled, no enabled lifecycle rules |
| Transport | HTTPS, trusted certificate; MinIO negative controls reject an untrusted certificate and mismatched hostname |
| Authority | Temporary session token in presigned requests; broker cannot read, write or delete the fixture-owned control prefix; simple and null-version DELETE are denied |
| Conditional write | Absent-object PUT, same-ticket replay rejected, body checksum checked, ETag-conditional replacement and stale ETag rejection |
| Read | Full GET and first, cross-block and tail Range GET against a captured version; older exact version remains readable after replacement |
| Collection | Conditional STOP written first; two old versions removed precisely; late original PUT rejected; STOP and no delete marker independently confirmed |
| Native path | Real DuckLake PostgreSQL compaction and snapshot cleanup, B/F/T SQL, old query across replacement/cleanup, exact R6 version GC and warm query without S3 reads |
| Teardown | Independently enumerate and remove only the run's remaining exact versions; verify both owned run prefixes empty |

The fixed S3 protocol and native SQL checks are shared. Provider IAM behavior is **not** assumed to be identical:

- AWS distinguishes `s3:DeleteObjectVersion` from unversioned `s3:DeleteObject` and `s3:ListBucketVersions` from `s3:ListBucket`. The AWS broker contract permits version-only DELETE, not the unversioned action, and requires version listing to be denied. It has bucket ListBucket permission so an absent key can be distinguished from denied object access.
- This pinned MinIO release also checks `s3:DeleteObject` on the exact-version delete path; the MinIO session policy allows both actions only with a nonempty, non-NULL version ID condition. With ListBucket permission its version listing also succeeds. The local run records this distinction and verifies the actual versionless and null-version denials. It is not an AWS IAM equivalence claim.

References: [AWS conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html), [GetObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html), [DeleteObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html), [ListObjectVersions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html), [AWS S3 actions and condition keys](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html), [pinned MinIO authorization code](https://github.com/minio/minio/blob/RELEASE.2025-09-07T16-13-09Z/cmd/auth-handler.go#L430-L474).

## Run the local MinIO qualification

Use Linux, PostgreSQL executables, OpenSSL, the pinned MinIO binary, the [isolated Python dependencies](../test/vane/requirements-remote-backend.txt) and the native driver, packer and signed PostgreSQL scanner from the native workflow. The report and object-data directories must be new. In a Python environment with the fixture dependencies:

```bash
cpus="$(python -c 'import os; print(",".join(map(str, sorted(os.sched_getaffinity(0))[:2])))')"
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_qualification_unit.py

OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 RAYON_NUM_THREADS=2 GOMAXPROCS=2 \
  taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_qualification.py minio \
  --driver /absolute/path/to/ducklake_vortex_static_b_driver \
  --pack /absolute/path/to/ducklake-vortex-static-b-pack \
  --postgres-extension /absolute/path/to/postgres_scanner.duckdb_extension \
  --pg-bin /absolute/path/to/postgresql/bin --minio /absolute/path/to/minio \
  --output-dir /absolute/path/to/minio-report \
  --object-data-dir /absolute/path/to/minio-objects
```

The unit suite tests scope, exact bounded cleanup, fail-closed guards and offline AWS SigV4 construction using synthetic credentials. It is not a cloud service emulator. The native CI workflow runs the unit suite and real MinIO qualification serially with two allowed CPUs, together with the existing standalone and native SQL regressions.

## Opt-in AWS qualification

An operator must provide a **dedicated, disposable test bucket**, not a production or shared application bucket:

1. General-purpose S3 bucket named `vortex-r6-qualification-…`, in the same commercial AWS account as both roles, with versioning enabled, no active lifecycle, no MFA Delete or Object Lock retention, and S3-managed encryption (SSE-S3). Do not attach broader permissions or bucket-policy grants to the test identities.
2. Two distinct, already configured assumed-role profiles with temporary session credentials, and permission policies and TLS bucket statement generated by the following offline command. Attach the broker and auditor identity policies to their respective roles; apply the TLS statement to the dedicated bucket. The command does not contact AWS or apply policies itself. The operator supplies their approved role trust/credential setup separately.
3. Keep the bucket dedicated and run one fixture at a time. Allow sufficient time on each role session for the entire run and audit cleanup.

```bash
python -I test/vane/test_vane_vortex_s3_qualification.py aws-policies \
  --bucket vortex-r6-qualification-example
```

The broker can access objects only below the qualification broker root; the separate auditor inspects exact test versions, writes the control sentinel and removes remaining fixture versions. The qualification checks actual AWS permission behavior, not just local policy serialization. It never attempts insecure authenticated traffic to test the transport deny. The bucket must already contain the generated unconditional TLS-deny statement; identity/account/bucket checks fail closed. Use the same native artifacts as the MinIO run:

```bash
OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 RAYON_NUM_THREADS=2 GOMAXPROCS=2 \
  taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_qualification.py aws \
  --driver /absolute/path/to/ducklake_vortex_static_b_driver \
  --pack /absolute/path/to/ducklake-vortex-static-b-pack \
  --postgres-extension /absolute/path/to/postgres_scanner.duckdb_extension \
  --pg-bin /absolute/path/to/postgresql/bin \
  --output-dir /absolute/path/to/aws-report \
  --bucket YOUR_DEDICATED_TEST_BUCKET --region YOUR_REGION \
  --expected-account YOUR_12_DIGIT_ACCOUNT \
  --broker-profile YOUR_BROKER_PROFILE --audit-profile YOUR_AUDIT_PROFILE \
  --confirm-dedicated-bucket
```

Each invocation uses fresh random broker and control subprefixes, verifies both are empty before writing, and prints the non-secret scope. Cleanup is limited to those two subprefixes and at most 256 enumerated versions. It validates the entire inventory before deleting any entry, removes noncurrent versions first and uses explicit version IDs, with expected bucket ownership in AWS audit calls. It verifies an empty inventory after cleanup. If the initial prefix is occupied, a listing is incomplete, or cleanup fails, the run fails rather than adopting the existing prefix or sweeping the bucket. In that case the printed run identifiers let the operator identify the disposable test scope; there is no global cleanup command.

The report records provider, protocol observations, native results, cleanup and inherited CPU affinities. Neither the report nor CI artifacts contain credentials, presigned URLs or private TLS keys.

## Evidence and exit criteria

The pinned local MinIO run passed under CPUs 6 and 7, using HTTPS and a scoped STS session. Both certificate negative controls, scope and versionless-delete checks, the conditional write, checksum and exact Range GET contract passed. The native test collected three old DuckLake files and three old R6 object versions, retained all three newly published versions, and the old reader issued 17 ranges after native cleanup. A warm query of the replacement used zero origin ranges. Teardown removed the remaining 14 exact fixture versions (zero left).

**Local MinIO S3 qualification: passed. Real AWS: not yet run.** The AWS entrypoint and permission templates are ready for a dedicated environment; unit tests and MinIO results are not evidence of AWS role, TLS policy or service behavior. A successful AWS run and its native/cleanup report are still required for AWS qualification. Production credential rotation, cross-host deployment, database HA, representative cold/NVMe/RAM tail latency and throughput, and distributed serving remain separate roadmap items.
