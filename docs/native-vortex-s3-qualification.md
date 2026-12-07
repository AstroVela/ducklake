# R6 S3 qualification: MinIO and AWS

R6 stores immutable Vortex sources, packed SPFresh indexes and publication manifests in a versioned object store. PostgreSQL owns publication, ReadViews and collection eligibility. The query worker uses its broker socket and the broker's bounded, version-pinned reads; the fixture does not pass the broker's cloud SDK credentials or credential-provider configuration to it. Every native SQL worker gets a fresh private home before startup, and its actual DuckDB secret directory and absence of secrets are verified before the first caller query. Local same-UID processes are not an OS security-isolation deployment. RAM and NVMe remain disposable caches, not authorities for object identity.

[Unified roadmap](ducklake-vortex-design-roadmap.md) · [Remote static B and cache restart](native-vortex-remote-static-b.md) · [PostgreSQL attachment and B rollover](native-vortex-postgres-attach.md)

## One contract, two explicit targets

The [qualification fixture](../test/vane/test_vane_vortex_s3_qualification.py) uses the same R6 object adapter and native SQL rollover with either target. Both use a fresh PostgreSQL instance listening only on a Unix socket in an invoking-UID-owned `0700` directory. TCP listening is disabled and host authentication rejects connections. The fixture clears ambient libpq/cloud credential and TLS key-log settings for its process and children, then checks the actual server settings, socket and directory permissions and Unix-socket connection before object writes. Existing local fault tests that need a TCP proxy remain separate. It does not choose a provider by probing, retry a failed test with another provider, or add a second serving implementation.

- **MinIO (local CI and development):** start disposable private PostgreSQL and hash-pinned MinIO `RELEASE.2025-09-07T16-13-09Z` on loopback, with MinIO's external update check disabled. The fixture copies the binary into its private service directory, verifies that copy's SHA-256, executes only the copy across restarts, and rejects multi-drive endpoint expansion in the object-data path. MinIO serves HTTPS with a fresh, fixture-private certificate trusted by the fixture. Root credentials are used only to prepare the bucket, issue a 15-minute STS session and independently inspect/clean up owned test objects. The broker uses the prefix-scoped temporary session for all protocol and native query operations.
- **AWS (explicit qualification):** use a pre-created general-purpose S3 bucket in a specified commercial AWS region, two distinct already issued assumed-role sessions in an explicit private credential file, verified HTTPS endpoints and private local PostgreSQL. No buckets or roles are created or deleted. Verify both expected STS role identities, the expected bucket owner and region, TLS-deny policy, absence of Object Lock and SSE-S3 before writing. The fixture neither resolves nor refreshes credential providers and does not consult ambient endpoints. This mode is not run in pull-request CI.

The production broker and qualification client use the same pinned SigV4 SDK configuration: a single attempt, bounded connect/read timeouts, explicit path-style regional addressing (no acceleration, FIPS or dual-stack endpoint variants), standard SDK defaults rather than auto region discovery, and no implicit optional checksum headers. SDK requests use a fixed signed-payload profile independent of credential-profile preferences. In the locked botocore SDK, the S3 region redirector is independent of the ordinary retry counter. The adapter removes its retry, region discovery and cache registrations before use and fails closed if those registrations change. The production broker requires an explicit `--s3-region` for signing. Its SDK core and the fixture use only packaged service models, disable ambient optional client plugins and client-side monitoring, and ignore configured endpoint overrides. The fixture additionally disallows ambient credential providers and uses explicit sessions for both S3 and STS. PUTs explicitly sign their body length, SHA-256 checksum and conditional header. Reads sign the exact version and range; deletes sign the exact version. The adapter rejects unexpected signed headers instead of sending a different request. Direct HTTPS dispatch verifies the certificate and hostname with TLS 1.2 or newer, retaining any stricter default TLS policy. Legacy isolated HTTP fixtures on loopback still exercise their original fault cases; the qualification target is HTTPS only.

| Contract | Check |
| --- | --- |
| PostgreSQL metadata | Private Unix socket, verified directory/socket ownership and permissions, no TCP listener |
| Bucket | Versioning enabled, MFA Delete disabled, no enabled lifecycle rules |
| Transport | HTTPS, trusted certificate; MinIO negative controls reject an untrusted certificate and mismatched hostname |
| Authority | Temporary session token in presigned requests; broker cannot read, write or delete the fixture-owned control prefix; exact, simple and null-version control DELETE and simple/null-version broker DELETE are denied in both SDK header authentication and presigned query authentication; in AWS mode the distinct auditor is also denied current and versioned payload GET in both forms |
| Conditional write | Absent-object PUT, same-ticket replay rejected, body checksum checked against the provider's specific error code, ETag-conditional replacement and stale ETag rejection |
| Read | Full GET and first, cross-block and tail Range GET against a captured version; older exact version remains readable after replacement |
| Collection | Conditional STOP written first; two old versions removed precisely; late original PUT rejected; STOP and no delete marker independently confirmed |
| Native path | Real DuckLake PostgreSQL compaction and snapshot cleanup, B/F/T SQL, old query across replacement/cleanup, exact R6 version GC and warm query without S3 reads |
| Teardown | Independently enumerate and remove only the run's remaining exact versions; verify both owned run prefixes empty |

The fixed S3 protocol and native SQL checks are shared. Provider IAM behavior is **not** assumed to be identical:

- AWS distinguishes `s3:DeleteObjectVersion` from unversioned `s3:DeleteObject` and `s3:ListBucketVersions` from `s3:ListBucket`. The AWS broker contract permits version-only DELETE, not the unversioned action, and requires version listing to be denied in both SDK-header and presigned-query authentication on the exact run prefix with one already verified version. It has bucket ListBucket permission so an absent key can be distinguished from denied object access.
- This pinned MinIO release also checks `s3:DeleteObject` on the exact-version delete path; the MinIO session policy allows both actions only with a nonempty, non-NULL version ID condition. With ListBucket permission its version listing also succeeds; both authentication forms return the same independently verified fixture key and version. The local run records this distinction and verifies the actual versionless and null-version denials. It is not an AWS IAM equivalence claim.

The checksum check accepts the provider-specific digest error, not an arbitrary HTTP 400. Both forms of authentication are checked because AWS supports distinct authorization conditions for header and query signing. References: [AWS upload checksums](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html), [SigV4 policy conditions](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/bucket-policy-s3-sigv4-conditions.html), [pinned MinIO checksum error](https://github.com/minio/minio/blob/RELEASE.2025-09-07T16-13-09Z/cmd/api-errors.go#L1270-L1274), [AWS conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html), [GetObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html), [DeleteObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html), [ListObjectVersions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html), [AWS S3 actions and condition keys](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html), [pinned MinIO authorization code](https://github.com/minio/minio/blob/RELEASE.2025-09-07T16-13-09Z/cmd/auth-handler.go#L430-L474).

## Run the local MinIO qualification

Use Linux, PostgreSQL executables, OpenSSL, the pinned MinIO binary, the [isolated Python dependencies](../test/vane/requirements-remote-backend.txt) and the native driver, packer and signed PostgreSQL scanner from the native workflow. The report and object-data directories must be new. Choose a report path short enough for both the PostgreSQL and broker Unix socket paths; private PostgreSQL paths may not contain list-separator commas or quotes. Give MinIO a literal, non-expanded object-data directory. In a Python environment with the fixture dependencies:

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

The unit suite tests scope, exact bounded cleanup, fail-closed credential/bucket guards, SDK environment isolation, single-attempt region error handling and offline AWS SigV4 construction using synthetic credentials. It is not a cloud service emulator. The native CI workflow runs the unit suite and real MinIO qualification serially with two allowed CPUs, together with the existing standalone and native SQL regressions.

## Opt-in AWS qualification

An operator must provide a **dedicated, disposable test bucket**, not a production or shared application bucket:

1. General-purpose S3 bucket named `vortex-r6-qualification-…`, in the same commercial AWS account as both roles, with versioning enabled, no active lifecycle, no MFA Delete or Object Lock configuration, and S3-managed encryption (SSE-S3). Do not attach broader permissions or bucket-policy grants to the test identities.
2. Two distinct assumed roles with permission policies and TLS bucket statement generated by the following offline command. Attach the broker and auditor identity policies to their respective roles; apply the TLS statement to the dedicated bucket. The command does not contact AWS or apply policies itself. The operator supplies their approved role trust/credential issuance separately.
3. Provide an explicit credentials file owned by the invoking user, with mode `0600` (or stricter). It contains two named non-default INI sections, each with exactly `aws_access_key_id`, `aws_secret_access_key` and `aws_session_token` from an already issued role session. No role providers, credential process, SSO or profile fallback are resolved by this fixture. Do not copy the file into the checkout or report. The role names provided on the command line must match STS. Keep the bucket dedicated and run one fixture at a time. Allow sufficient time on each fixed role session for the entire run and audit cleanup.

```bash
python -I test/vane/test_vane_vortex_s3_qualification.py aws-policies \
  --bucket vortex-r6-qualification-example
```

The generated identity policies grant broker object operations only below the qualification broker root; the separate auditor reads bucket settings and version metadata, writes the control sentinel and removes remaining fixture versions, but has no payload GET permission. The runner verifies these behaviors on its owned run, not by inspecting all IAM attachments or probing any other bucket. Both SDK and presigned current/version GET are negatively checked on an owned broker payload against the actual AWS auditor role. The MinIO root auditor is deliberately privileged for disposable setup and cleanup; its restrictions are not AWS role evidence. The qualification checks actual AWS permission behavior, not just local policy serialization. It never attempts insecure authenticated traffic to test the transport deny. The bucket must already contain the generated unconditional TLS-deny statement; identity/account/bucket checks fail closed and reject any Object Lock configuration or default encryption other than SSE-S3. [Object Lock configuration](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/s3_example_s3_GetObjectLockConfiguration_section.html) · [Default bucket encryption](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketEncryption.html). Use the same native artifacts as the MinIO run:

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
  --credentials-file /absolute/private/path/to/temporary-credentials \
  --broker-profile YOUR_BROKER_PROFILE --audit-profile YOUR_AUDIT_PROFILE \
  --broker-role-name YOUR_BROKER_ROLE_NAME --audit-role-name YOUR_AUDIT_ROLE_NAME \
  --confirm-dedicated-bucket
```

Each invocation uses fresh random broker and control subprefixes, verifies both are empty before writing, and prints the non-secret scope. Cleanup is limited to those two subprefixes and at most 256 enumerated versions. It validates the entire inventory before deleting any entry, removes noncurrent versions first and uses explicit version IDs, with expected bucket ownership in AWS audit calls. It verifies an empty inventory after cleanup. If the initial prefix is occupied, a listing is incomplete, or cleanup fails, the run fails rather than adopting the existing prefix or sweeping the bucket. In that case the printed run identifiers let the operator identify the disposable test scope; there is no global cleanup command.

The report records provider, protocol observations, native results, cleanup and inherited CPU affinities. Neither the report nor CI artifacts contain credentials, presigned URLs or private TLS keys.

## Evidence and exit criteria

The pinned local MinIO run passed under CPUs 6 and 7, using HTTPS, a scoped STS session and PostgreSQL on a verified private Unix socket with no TCP listener. Both certificate negative controls, the scope and versionless-delete checks in both SDK and presigned authentication, the conditional write, the specific `XAmzContentChecksumMismatch` rejection and exact Range GET contract passed. Both the old and replacement native top-5 queries match independent SQL, with three ranked B rows, one F row and one PostgreSQL inline T row each. The same inline T row remains visible while the old adjacent B/F files are compacted and the replacement query also ranks a newly appended F. The native test collected three old DuckLake files and three old R6 object versions, retained all three newly published versions, and the old reader issued 17 ranges after native cleanup. A warm query of the replacement used zero origin ranges. Teardown removed the remaining 14 exact fixture versions (zero left).

**Local MinIO S3 qualification: passed. Real AWS: not yet run.** The AWS entrypoint and permission templates are ready for a dedicated environment; unit tests and MinIO results are not evidence of AWS role, TLS policy or service behavior. A successful AWS run and its native/cleanup report are still required for AWS qualification. Production credential rotation, cross-host deployment, database HA, representative cold/NVMe/RAM tail latency and throughput, and distributed serving remain separate roadmap items.
