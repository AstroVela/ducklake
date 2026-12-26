//! Native static B queries over an R6 reader session.

mod broker;
mod bundle;
mod decode_budget;
mod local;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::future::Future;
use std::io::{ErrorKind, Read};
use std::num::NonZeroUsize;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vortex::VortexSessionDefault;
use vortex::array::stream::ArrayStreamExt;
use vortex::array::{ArrayRef, VortexSessionExecute, arrays::PrimitiveArray};
use vortex::buffer::{Buffer, ByteBuffer};
use vortex::dtype::FieldNames;
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::expr::{eq, get_item, lit, root, select};
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::runtime::{single::block_on, tokio::TokioRuntime};
use vortex::io::session::RuntimeSessionExt;
use vortex::io::tiered_read_at::{
    EntryCount, ReinsertionPolicy, TieredReadCache, TieredReadOptions, TieredReadStats,
};
use vortex::layout::layouts::row_idx::row_idx;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;
use vortex_index::file::file_version;
use vortex_index::{
    IndexSource, RowAddress, RowFilter, SearchMode, Snapshot, SourceBatch, SourceFile,
    VectorSearchOptions,
};

use broker::{BLOCK, MAX_OBJECT, MAX_RANGE};
pub(crate) use broker::{Broker, MAX_OPEN_REQUEST};

use crate::build_generation;
use crate::mixed::{Candidate, MixedHit, RowRef, TopK};
use crate::source::{
    BusinessFields, BusinessRow, Capture, PhysicalSource, decode_vectors, physical_name,
    project_business, validate_vector_shapes,
};
use decode_budget::{DecodeBudget, guard_file};
use local::{FreshRead, FreshReservation, OpenFresh};

const SOURCE_FILE_ID: u64 = 1;
const MAX_SOURCE_ROWS: u32 = 100_000;
const MAX_RETAINED_ROUTING_BYTES: u64 = 16 * 1024 * 1024;
const MAX_RANKED_FILE_TEXT_BYTES: usize = 16 * 1024 * 1024;
const MAX_F_VECTOR_READ_BYTES: usize = 16 * 1024 * 1024;
const CACHE_MARKER: &str = ".ducklake-vortex-cache-v1";
const MEMORY_BYTES: usize = 16 * 1024 * 1024;
const DISK_BYTES: usize = 64 * 1024 * 1024;
const WORKSPACE_MARKER: &str = ".ducklake-vortex-workspace-v1";
const WORKSPACE_PREFIX: &str = "query-";
const WORKSPACE_RANDOM_BYTES: usize = 6;
const SEARCH_OPTIONS: &[u8] = b"{\"max_check\":4096,\"internal_results\":64,\"search_pages\":12}";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StaticBinding {
    table_uuid: String,
    schema_hash: String,
    source_snapshot: u64,
    source_rows: u64,
    row_digest: String,
    projection_digest: Option<String>,
    field_ids: Vec<u64>,
    dimension: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AttachedCapture {
    table: AttachedTable,
    snapshot_id: u64,
    files: Vec<VisibleFile>,
    tail_rows: usize,
    tail_sha: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct VisibleFile {
    file: AttachedFile,
    deleted_offsets: Vec<u64>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct NativeMetadataIdentity {
    database_oid: u32,
    namespace_oid: u32,
    data_file_oid: u32,
    cleanup_queue_oid: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AttachedTable {
    metadata_schema: String,
    metadata_identity: NativeMetadataIdentity,
    schema_uuid: String,
    table_uuid: String,
    table_id: u64,
    field_ids: [u64; 4],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AttachedFile {
    id: u64,
    uri: String,
    rows: u64,
    size: u64,
    begin_snapshot: u64,
}

const MAX_TAIL_CANDIDATE_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_TAIL_SERIALIZED_BYTES: usize = 8 * MAX_TAIL_CANDIDATE_BYTES;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TailCandidate {
    source: String,
    row_id: u64,
    embedding: Vec<f32>,
    category: Option<String>,
}

impl TailCandidate {
    fn row_ref(&self) -> RowRef {
        RowRef::Inline {
            source: self.source.clone(),
            row_id: self.row_id,
        }
    }
}

impl AttachedCapture {
    pub(crate) fn decode_tail(
        &self,
        bytes: &[u8],
        dimension: usize,
    ) -> VortexResult<Vec<TailCandidate>> {
        validate_digest(&self.tail_sha)?;
        vortex_ensure!(
            self.tail_rows <= 1024
                && file_version(bytes).strip_prefix("sha256:") == Some(self.tail_sha.as_str()),
            "DuckLake T does not match the ReadView"
        );
        let rows: Vec<TailCandidate> = serde_json::from_slice(bytes)
            .map_err(|error| vortex_err!("Invalid DuckLake T input: {error}"))?;
        vortex_ensure!(
            rows.len() == self.tail_rows,
            "DuckLake T count disagrees with the ReadView"
        );
        let mut addresses = BTreeSet::new();
        let mut decoded_bytes = 0;
        for row in &rows {
            vortex_ensure!(
                !row.source.is_empty()
                    && row.source.len() <= 128
                    && row.embedding.len() == dimension
                    && row.embedding.iter().all(|v| v.is_finite())
                    && addresses.insert(row.row_ref()),
                "DuckLake T contains an invalid or duplicate candidate"
            );
            decoded_bytes += 64
                + row.embedding.len() * std::mem::size_of::<f32>()
                + row.category.as_ref().map_or(0, String::len);
            vortex_ensure!(
                decoded_bytes <= MAX_TAIL_CANDIDATE_BYTES,
                "DuckLake T exceeds its decoded candidate byte budget"
            );
        }
        Ok(rows)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Target<'a> {
    Explicit {
        table_uuid: &'a str,
        schema_hash: &'a str,
    },
    Attached(&'a AttachedCapture),
}

fn canonical_uuid(value: &str) -> VortexResult<()> {
    vortex_ensure!(
        Uuid::parse_str(value).is_ok_and(|uuid| uuid.to_string() == value),
        "Static B requires a canonical UUID"
    );
    Ok(())
}

fn validate_digest(value: &str) -> VortexResult<()> {
    vortex_ensure!(
        value.len() == 64
            && value
                .bytes()
                .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v)),
        "Static B requires a SHA-256 digest"
    );
    Ok(())
}

fn address(row_offset: u64) -> RowAddress {
    RowAddress {
        file_id: SOURCE_FILE_ID,
        row_offset,
    }
}

impl StaticBinding {
    fn validate(&self) -> VortexResult<()> {
        canonical_uuid(&self.table_uuid)?;
        validate_digest(&self.schema_hash)?;
        validate_digest(&self.row_digest)?;
        let (field_count, min_field_id) = match &self.projection_digest {
            Some(projected) => {
                validate_digest(projected)?;
                (8, 1)
            }
            None => (4, 0),
        };
        vortex_ensure!(
            (65..=u64::from(MAX_SOURCE_ROWS)).contains(&self.source_rows)
                && (1..=4096).contains(&self.dimension)
                && self.source_rows * u64::from(self.dimension) * 4 <= MAX_OBJECT
                && self.field_ids.len() == field_count
                && self
                    .field_ids
                    .iter()
                    .all(|id| (min_field_id..=i64::MAX as u64).contains(id))
                && self
                    .field_ids
                    .iter()
                    .copied()
                    .collect::<BTreeSet<_>>()
                    .len()
                    == self.field_ids.len(),
            "Invalid Static B source or field binding"
        );
        Ok(())
    }

    fn snapshot(&self, sha: &str) -> Snapshot {
        let mut version = format!(
            "ducklake-static-b-v1:{}:{}",
            self.source_snapshot, self.row_digest
        );
        if let Some(projected) = &self.projection_digest {
            version.push(':');
            version.push_str(projected);
        }
        Snapshot {
            dataset_id: format!("ducklake-table:{}", self.table_uuid),
            version,
            schema_fingerprint: format!(
                "ducklake-r6:{}:{}:{}",
                self.schema_hash, self.field_ids[1], self.dimension
            ),
            files: vec![SourceFile {
                id: SOURCE_FILE_ID,
                uri: format!("ducklake-r6-source:{}", self.table_uuid),
                version: format!("sha256:{sha}"),
                row_count: self.source_rows,
            }],
        }
    }

    fn fields(&self) -> [String; 4] {
        [1, 0, 2, 3].map(|i| physical_name(self.field_ids[i]))
    }
}

// Drop native routing and its verified lease before removing the workspace.
// The entry owns no broker, ReadView, posting reader or block cache reference.
struct Routing {
    generations: bundle::Generations,
    workspace: tempfile::TempDir,
}

fn create_workspace(scratch: &Path) -> VortexResult<tempfile::TempDir> {
    Ok(tempfile::Builder::new()
        .prefix(WORKSPACE_PREFIX)
        .rand_bytes(WORKSPACE_RANDOM_BYTES)
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(scratch)?)
}

struct Node {
    routing: Routing,
    runtime: tokio::runtime::Runtime,
    cache: Arc<TieredReadCache>,
    socket: PathBuf,
}

fn private_directory(path: &Path) -> VortexResult<()> {
    let uid = rustix::process::geteuid().as_raw();
    let mut current = PathBuf::new();
    for component in path.components() {
        vortex_ensure!(
            matches!(component, Component::RootDir | Component::Normal(_)),
            "Static B cache path requires direct directory components"
        );
        current.push(component);
        let mut entry = fs::symlink_metadata(&current);
        if entry
            .as_ref()
            .is_err_and(|error| error.kind() == ErrorKind::NotFound)
        {
            match fs::DirBuilder::new().mode(0o700).create(&current) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
            }
            entry = fs::symlink_metadata(&current);
        }
        let entry = entry?;
        let mode = entry.permissions().mode();
        if current == path {
            vortex_ensure!(
                entry.is_dir() && entry.uid() == uid && mode & 0o077 == 0,
                "Static B cache directory must be private"
            );
        } else {
            vortex_ensure!(
                entry.is_dir()
                    && (entry.uid() == 0 || entry.uid() == uid)
                    && (mode & 0o022 == 0 || mode & 0o1000 != 0),
                "Static B cache path requires an owner-managed ancestor: {}",
                current.display()
            );
        }
    }
    Ok(())
}

fn claim_directory(path: &Path, marker: &str, description: &str) -> VortexResult<()> {
    let marker = path.join(marker);
    if !marker.try_exists()? {
        for entry in fs::read_dir(path)? {
            vortex_ensure!(
                entry?.path() == marker,
                "Static B {description} directory is unowned"
            );
        }
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&marker)
        {
            Ok(created) => {
                created.sync_all()?;
                File::open(path)?.sync_all()?;
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
    }
    let metadata = fs::symlink_metadata(&marker)?;
    vortex_ensure!(
        metadata.is_file() && metadata.len() == 0,
        "Invalid Static B {description} marker"
    );
    Ok(())
}

impl Node {
    fn open(collect_stats: bool, policy: Option<ReinsertionPolicy>) -> VortexResult<Self> {
        let required = |name| {
            std::env::var_os(name)
                .map(PathBuf::from)
                .ok_or_else(|| vortex_err!("Missing Static B configuration {name}"))
        };
        let socket = required("DUCKLAKE_VORTEX_BROKER_SOCKET")?;
        let directory = required("DUCKLAKE_VORTEX_CACHE_DIRECTORY")?;
        vortex_ensure!(
            socket.is_absolute() && directory.is_absolute(),
            "Static B node paths must be absolute"
        );
        private_directory(&directory)?;
        claim_directory(&directory, CACHE_MARKER, "cache")?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(4)
            .enable_all()
            .build()?;
        let options = TieredReadOptions {
            memory_bytes: MEMORY_BYTES,
            disk_bytes: DISK_BYTES,
            block_bytes: BLOCK,
            in_flight_bytes: 2 * MAX_RANGE,
            max_range_bytes: MAX_RANGE,
            concurrency: NonZeroUsize::new(2)
                .ok_or_else(|| vortex_err!("Invalid cache concurrency"))?,
        };
        let cache = if let Some(policy) = policy {
            runtime.block_on(TieredReadCache::open_with_reinsertion(
                &directory,
                options,
                policy,
                collect_stats,
            ))?
        } else if collect_stats {
            runtime.block_on(TieredReadCache::open_with_stats(&directory, options))?
        } else {
            runtime.block_on(TieredReadCache::open(&directory, options))?
        };
        // The cache lock also protects this private staging directory across restarts.
        let scratch = directory.join("query-work");
        let workspace =
            match Self::reset_workspace(&scratch).and_then(|()| create_workspace(&scratch)) {
                Ok(workspace) => workspace,
                Err(error) => {
                    runtime.block_on(cache.close())?;
                    return Err(error);
                }
            };
        Ok(Self {
            routing: Routing {
                generations: bundle::Generations::default(),
                workspace,
            },
            runtime,
            cache: Arc::new(cache),
            socket,
        })
    }

    fn reset_workspace(path: &Path) -> VortexResult<()> {
        match fs::DirBuilder::new().mode(0o700).create(path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let metadata = fs::symlink_metadata(path)?;
        vortex_ensure!(
            metadata.is_dir() && metadata.permissions().mode() & 0o077 == 0,
            "Static B staging directory must be private"
        );
        claim_directory(path, WORKSPACE_MARKER, "staging")?;
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let name = entry.file_name();
            let workspace = name
                .as_encoded_bytes()
                .strip_prefix(WORKSPACE_PREFIX.as_bytes())
                .is_some_and(|suffix| {
                    suffix.len() == WORKSPACE_RANDOM_BYTES
                        && suffix.iter().all(u8::is_ascii_alphanumeric)
                });
            if workspace && entry.file_type()?.is_dir() {
                fs::remove_dir_all(entry.path())?;
            }
        }
        Ok(())
    }
}

// The node holds the exclusive Foyer directory lease for this process.
// A query/result owns a reference until its ReadView is closed or dropped.
static NODE: Mutex<Option<Arc<Node>>> = Mutex::new(None);

fn acquire_node(collect_stats: bool) -> VortexResult<(Arc<Node>, bool)> {
    let mut slot = NODE
        .lock()
        .map_err(|_| vortex_err!("Static B node lock poisoned"))?;
    if let Some(node) = slot.as_ref() {
        return Ok((node.clone(), false));
    }
    let node = Arc::new(Node::open(collect_stats, None)?);
    *slot = Some(node.clone());
    Ok((node, true))
}

/// Open one arm of the native reinsertion experiment before its first SQL.
/// Regular SQL admission always uses the default disk policy.
pub(crate) fn open_test_cache(
    policy: Option<ReinsertionPolicy>,
    diagnostic: bool,
) -> VortexResult<serde_json::Value> {
    let mut slot = NODE
        .lock()
        .map_err(|_| vortex_err!("Static B node lock poisoned"))?;
    vortex_ensure!(slot.is_none(), "Test cache requires a fresh node");
    let node = Arc::new(Node::open(diagnostic, policy)?);
    let initial = node.cache.stats().map(|stats| cache_snapshot(stats, true));
    let policy = match node.cache.reinsertion_policy() {
        None => "off",
        Some(ReinsertionPolicy::Recent) => "recent",
        Some(ReinsertionPolicy::Deferred) => "deferred",
    };
    let result = serde_json::json!({
        "pid": std::process::id(),
        "budget": {"ram": MEMORY_BYTES, "disk": DISK_BYTES},
        "policy": policy,
        "initial": initial,
    });
    *slot = Some(node);
    Ok(result)
}

/// Called by the native test driver before the first query and between queries.
/// Never switch an existing SQL worker to diagnostic mode.
pub(crate) fn cache_stats() -> VortexResult<serde_json::Value> {
    let (node, opened) = acquire_node(true)?;
    let stats = node
        .cache
        .stats()
        .ok_or_else(|| vortex_err!("Cache statistics were not enabled at open"))?;
    Ok(cache_snapshot(stats, opened))
}

fn cache_snapshot(stats: TieredReadStats, opened: bool) -> serde_json::Value {
    let count = |n: EntryCount| serde_json::json!({"entries": n.entries, "bytes": n.bytes});
    serde_json::json!({
        "opened": opened,
        "pid": std::process::id(),
        "budget": {"ram": MEMORY_BYTES, "disk": DISK_BYTES},
        "memory_hits": count(stats.memory_hits),
        "disk_hits": count(stats.disk_hits),
        "disk_hit_aligned_bytes": stats.disk_hit_aligned_bytes,
        "source_fills": count(stats.source_fills),
        "memory_evictions": stats.memory_evictions,
        "memory_used_bytes": stats.memory_used_bytes,
        "device_read_request_bytes": stats.device_read_request_bytes,
        "device_write_request_bytes": stats.device_write_request_bytes,
        "reinsertion": stats.reinsertion.map(|s| serde_json::json!({
            "history_bytes": s.history_bytes,
            "credit_bytes": s.credit_bytes,
            "examined": s.examined,
            "selected": s.selected,
            "enqueue_attempts": s.enqueue_attempts,
            "selected_aligned_bytes": s.selected_aligned_bytes,
            "over_budget": s.over_budget,
            "reserved_skips": s.reserved_skips,
            "reserved_enqueues": s.reserved_enqueues,
            "reserved_aligned_bytes": s.reserved_aligned_bytes,
            "deferred": s.deferred,
            "eviction_enqueues": s.eviction_enqueues,
            "eviction_aligned_bytes": s.eviction_aligned_bytes,
            "eviction_rehits": s.eviction_rehits,
            "eviction_rehit_aligned_bytes": s.eviction_rehit_aligned_bytes,
            "enqueued_aligned_bytes": s.enqueued_aligned_bytes,
            "copy_read_requests": s.copy_read_requests,
            "copy_read_request_bytes": s.copy_read_request_bytes,
            "disk_rehits": s.disk_rehits,
            "rehit_aligned_bytes": s.rehit_aligned_bytes,
            "tracking_gaps": s.tracking_gaps,
        })),
    })
}

pub(crate) fn close_node() -> VortexResult<Option<serde_json::Value>> {
    let mut slot = NODE
        .lock()
        .map_err(|_| vortex_err!("Static B node lock poisoned"))?;
    let Some(node) = slot.as_ref() else {
        return Ok(None);
    };
    // Do not revoke an in-flight query or delivery. No new admission may
    // acquire the node until either this check or the actual close is done.
    vortex_ensure!(Arc::strong_count(node) == 1, "DUCKLAKE_CACHE_IN_USE");
    // A cancelled read can leave an already dispatched task on the runtime.
    // Let those references settle, without dropping a still-live cache.
    let deadline = Instant::now() + Duration::from_secs(5);
    while Arc::strong_count(&node.cache) > 1 {
        vortex_ensure!(Instant::now() < deadline, "DUCKLAKE_CACHE_IN_USE");
        std::thread::sleep(Duration::from_millis(10));
    }
    let node = slot
        .take()
        .ok_or_else(|| vortex_err!("Static B node is unavailable"))?;
    let node = match Arc::try_unwrap(node) {
        Ok(node) => node,
        Err(node) => {
            *slot = Some(node);
            return Err(vortex_err!("DUCKLAKE_CACHE_IN_USE"));
        }
    };
    let Node {
        routing,
        runtime,
        cache,
        socket,
    } = node;
    let cache = match Arc::try_unwrap(cache) {
        Ok(cache) => cache,
        Err(cache) => {
            *slot = Some(Arc::new(Node {
                routing,
                runtime,
                cache,
                socket,
            }));
            return Err(vortex_err!("DUCKLAKE_CACHE_IN_USE"));
        }
    };
    // Finish scratch cleanup while the node still owns the directory lock.
    drop(routing);
    // Foyer inserts enqueue writes. Its explicit close waits for their
    // completion and holds the directory lock through the final flush.
    // Keep the registry lock until this runtime has completed close.
    let stats = runtime.block_on(cache.close_with_stats())?;
    Ok(stats.map(|stats| cache_snapshot(stats, false)))
}

pub(crate) struct Search {
    pub hits: Vec<MixedHit>,
    pub diagnostics: serde_json::Value,
    pub lease: ReadLease,
}

pub(crate) struct ReadLease {
    broker: Arc<Broker>,
    node: Arc<Node>,
}

async fn interruptible<T>(
    broker: Option<&Broker>,
    check: &dyn Fn(&str) -> VortexResult<()>,
    query: impl Future<Output = VortexResult<T>>,
) -> VortexResult<T> {
    let interrupted = async {
        loop {
            check("remote_wait")?;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let result = tokio::select! {
        biased;
        result = interrupted => result,
        result = query => result,
    };
    if result.is_err()
        && let Some(broker) = broker
    {
        broker.abort();
    }
    result
}

pub(crate) fn finish(
    lease: &ReadLease,
    close: bool,
    check: &dyn Fn(&str) -> VortexResult<()>,
) -> VortexResult<()> {
    lease.node.runtime.block_on(interruptible(
        Some(&lease.broker),
        check,
        lease.broker.finish(close),
    ))
}

pub(crate) fn search(
    name: &str,
    target: Target<'_>,
    tail: &[TailCandidate],
    query: &[f32],
    k: usize,
    category: Option<&str>,
    check: &dyn Fn(&str) -> VortexResult<()>,
) -> VortexResult<Search> {
    vortex_ensure!(
        (1..=128).contains(&name.len())
            && (1..=64).contains(&k)
            && (1..=4096).contains(&query.len())
            && query.iter().all(|v| v.is_finite()),
        "Invalid Static B search arguments"
    );
    check("remote_open")?;
    let (node, opened) = acquire_node(false)?;
    // Report the observed path after releasing the registry lock. This
    // distinguishes recovery on the first query from a same-process hit.
    check(if opened {
        "remote_node_opened"
    } else {
        "remote_node_reused"
    })?;
    // Any candidate can be the remote B, whose native file may already be gone. Hold every
    // available local inode before asking the broker to admit the view. Prepare the files in
    // interruptible, bounded local work before taking a broker connection.
    let files = node.runtime.block_on(interruptible(None, check, async {
        let mut local = BTreeMap::new();
        if let Target::Attached(capture) = target {
            vortex_ensure!(
                (1..=17).contains(&capture.files.len())
                    && capture
                        .files
                        .windows(2)
                        .all(|pair| pair[0].file.id < pair[1].file.id),
                "Invalid DuckLake F file inventory"
            );
            // A single-file attachment can only be B; it never needs local filesystem work.
            if capture.files.len() == 1 {
                return Ok(local);
            }
            let reservation = FreshReservation::reserve(capture.files.len()).await?;
            for entry in &capture.files {
                check("remote_open_f")?;
                if let Ok(file) = OpenFresh::open(
                    PathBuf::from(&entry.file.uri),
                    entry.file.size,
                    reservation.clone(),
                )
                .await
                {
                    local.insert(entry.file.id, file);
                }
            }
        }
        Ok(local)
    }))?;
    check("remote_open")?;
    let broker = Broker::connect(&node.socket)?;
    let pending = async {
        let vector_bytes = Arc::new(AtomicUsize::new(MAX_F_VECTOR_READ_BYTES));
        let vector_segments = Arc::new(AtomicUsize::new(MAX_F_VECTOR_READ_BYTES));
        let vector_backing = Arc::new(AtomicUsize::new(MAX_F_VECTOR_READ_BYTES));
        let mut local: BTreeMap<_, _> = files
            .into_iter()
            .map(|(id, file)| {
                (
                    id,
                    Arc::new(FreshRead::new(
                        file,
                        broker.authorization(),
                        vector_bytes.clone(),
                        vector_segments.clone(),
                        vector_backing.clone(),
                    )),
                )
            })
            .collect();
        let opened_files: Vec<_> = local.keys().copied().collect();
        let descriptor = broker.open(name, target, &opened_files).await?;
        vortex_ensure!(
            query.len() == descriptor.binding.dimension as usize,
            "Static B query dimension mismatch"
        );
        // The pinned ReadView is admitted and no origin range is pending.
        check("remote_admitted")?;
        let base_id = descriptor.base_file_id.unwrap_or(SOURCE_FILE_ID);
        let attached = matches!(target, Target::Attached(_));
        let decode_budget = attached.then(|| Arc::new(DecodeBudget::new()));
        let mut fresh = Vec::new();
        if let Target::Attached(capture) = target {
            local.remove(&base_id);
            for entry in &capture.files {
                if entry.file.id == base_id {
                    continue;
                }
                let reader = local.remove(&entry.file.id).ok_or_else(|| {
                    vortex_err!(
                        "DUCKLAKE_F_UNAVAILABLE: local file was unavailable before admission"
                    )
                })?;
                fresh.push((entry, reader));
            }
        }
        let domain = descriptor.sharing_domain();
        let snapshot = descriptor.binding.snapshot(&descriptor.source.sha);
        let fields = descriptor.binding.fields();
        let session = VortexSession::default().with_handle(TokioRuntime::current());
        check("remote_source_open")?;
        let file_reader = descriptor
            .source
            .cached_reader(&broker, &node.cache, &domain)?;
        let base = session
            .open_options()
            .with_file_size(descriptor.source.size)
            .with_initial_read_size(16 * 1024)
            .open_read(file_reader)
            .await?;
        let base = match &decode_budget {
            Some(budget) => guard_file(base, budget.clone(), None)?,
            None => base,
        };
        vortex_ensure!(
            base.row_count() == descriptor.binding.source_rows,
            "Static B source row count mismatches the seal"
        );
        check("remote_bundle_open")?;
        let index = bundle::open(&descriptor, &broker, &node, &snapshot, &fields[0], check).await?;
        check("remote_predicate")?;
        let b_eligible = match category {
            Some(category) => {
                category_offsets(
                    &base,
                    &descriptor.visible_offsets,
                    &fields[2],
                    category,
                    &session,
                )
                .await?
            }
            None => descriptor.visible_offsets.clone(),
        };
        let allowed = b_eligible
            .iter()
            .copied()
            .map(address)
            .collect::<BTreeSet<_>>();
        let filter = RowFilter::try_new(snapshot, Some(allowed), BTreeSet::new())?;
        check("remote_ann")?;
        let ann = index
            .as_vector()
            .ok_or_else(|| vortex_err!("Static B requires the vector capability"))?
            .search(
                query,
                &VectorSearchOptions {
                    k: NonZeroUsize::new(k).ok_or_else(|| vortex_err!("Invalid Static B k"))?,
                    mode: SearchMode::Approximate,
                    backend_options: Bytes::from_static(SEARCH_OPTIONS),
                },
                &filter,
            )
            .await?;
        vortex_ensure!(
            ann.len() <= k
                && ann.iter().all(|hit| filter.includes(hit.row)
                    && hit.distance.is_finite()
                    && (!attached || hit.distance >= 0.0)),
            "Static B produced ineligible hits"
        );
        let mut top = TopK::new(k);
        let mut scoring = VectorScoring {
            field: &fields[0],
            query,
            session: &session,
            top: &mut top,
        };
        let b_scored = if attached {
            let mut offsets: Vec<_> = ann.iter().map(|hit| hit.row.row_offset).collect();
            offsets.sort_unstable();
            check("remote_b_vectors")?;
            let vectors = score_file(
                &base,
                base_id,
                &offsets,
                &mut scoring,
                ScorePass::Base(check),
            )
            .await?;
            Some(ScoredVectors { offsets, vectors })
        } else {
            None
        };
        let mut sources = BTreeMap::from([(
            base_id,
            RankedFile {
                file: base,
                scored: b_scored,
            },
        )]);
        let mut f_visible = 0;
        let mut f_eligible = 0;
        let mut f_backing_bytes = MAX_F_VECTOR_READ_BYTES;
        for (entry, reader) in &fresh {
            check("remote_f_filter")?;
            let source = session
                .open_options()
                .with_file_size(entry.file.size)
                .with_initial_read_size(16 * 1024)
                .open_read(reader.clone())
                .await?;
            let source = guard_file(
                source,
                decode_budget.as_ref().expect("attached F budget").clone(),
                Some(reader.clone()),
            )?;
            vortex_ensure!(
                source.row_count() == entry.file.rows,
                "DuckLake F row count changed"
            );
            let visible: Vec<_> = (0..entry.file.rows)
                .filter(|offset| entry.deleted_offsets.binary_search(offset).is_err())
                .collect();
            f_visible += visible.len();
            let eligible = match category {
                Some(category) => {
                    category_offsets(&source, &visible, &fields[2], category, &session).await?
                }
                None => visible,
            };
            f_eligible += eligible.len();
            let vectors = {
                let _reads = reader.vector_reads();
                check("remote_f_vectors")?;
                score_fresh_file(
                    &source,
                    entry.file.id,
                    &eligible,
                    &mut scoring,
                    &mut f_backing_bytes,
                )
                .await?
            };
            sources.insert(
                entry.file.id,
                RankedFile {
                    file: source,
                    scored: Some(ScoredVectors {
                        offsets: eligible,
                        vectors,
                    }),
                },
            );
        }
        check("remote_t_vectors")?;
        let mut t_eligible = 0;
        for row in tail {
            if category.is_none_or(|wanted| row.category.as_deref() == Some(wanted)) {
                t_eligible += 1;
                top.offer_vector(row.row_ref(), query, &row.embedding, false)?;
            }
        }
        check("remote_ranked_take")?;
        let ranked = if attached {
            top.into_sorted()
        } else {
            ann.iter()
                .map(|hit| Candidate {
                    row_ref: RowRef::File {
                        file_id: base_id,
                        row_offset: hit.row.row_offset,
                    },
                    distance: hit.distance,
                })
                .collect()
        };
        let hits = ranked_take(
            &sources,
            RankedProjection {
                fields: &fields,
                dimension: descriptor.binding.dimension,
                attached_base: attached.then_some(base_id),
            },
            ranked,
            tail,
            &session,
            check,
        )
        .await?;
        let mut diagnostics = serde_json::json!({
            "source_snapshot": descriptor.binding.source_snapshot,
            "snapshot_id": descriptor.query_snapshot,
            "index_revision": descriptor.index_revision,
            "generation": index.metadata().generation,
            "visible_rows": descriptor.visible_offsets.len() + f_visible + tail.len(),
            "eligible_rows": b_eligible.len() + f_eligible + t_eligible,
            "ranked_take_rows": hits.len(),
        });
        if let Target::Attached(capture) = target {
            let (mut b_ranked, mut f_ranked, mut t_ranked) = (0, 0, 0);
            for hit in &hits {
                match hit.row_ref {
                    RowRef::File { file_id, .. } if file_id == base_id => b_ranked += 1,
                    RowRef::File { .. } => f_ranked += 1,
                    RowRef::Inline { .. } => t_ranked += 1,
                }
            }
            diagnostics["ducklake_table_id"] = capture.table.table_id.into();
            diagnostics["ducklake_data_file_id"] = base_id.into();
            diagnostics["routes"] = serde_json::json!({
                "b_eligible_rows": b_eligible.len(),
                "b_candidates": ann.len(),
                "b_ranked_rows": b_ranked,
                "f_files": fresh.len(),
                "f_visible_rows": f_visible,
                "f_eligible_rows": f_eligible,
                "f_ranked_rows": f_ranked,
                "t_visible_rows": tail.len(),
                "t_eligible_rows": t_eligible,
                "t_ranked_rows": t_ranked,
            });
        }
        check("remote_delivery")?;
        broker.authorization()().await?;
        Ok(Search {
            diagnostics,
            hits,
            // All B/F values are materialized now; local descriptors no longer participate
            // in delivery. Keep the authorization, pins and their node runtime through SQL delivery.
            lease: ReadLease {
                broker: broker.clone(),
                node: node.clone(),
            },
        })
    };
    node.runtime
        .block_on(interruptible(Some(&broker), check, pending))
}

async fn category_offsets(
    file: &VortexFile,
    visible: &[u64],
    field: &str,
    category: &str,
    session: &VortexSession,
) -> VortexResult<Vec<u64>> {
    if visible.is_empty() {
        return Ok(Vec::new());
    }
    let projected = file
        .scan()?
        .with_projection(row_idx().bind(file.dtype())?)
        .with_filter(eq(get_item(field, root()), lit(category)).bind(file.dtype())?)
        .with_row_indices(StrictSortedBuffer::try_new(Buffer::copy_from(visible))?)
        .with_ordered(true)
        .with_concurrency(1)
        .into_array_stream()?
        .read_all()
        .await?;
    let mut context = session.create_execution_ctx();
    let offsets = projected.execute::<PrimitiveArray>(&mut context)?;
    let offsets = offsets.as_slice::<u64>();
    vortex_ensure!(
        offsets.windows(2).all(|pair| pair[0] < pair[1])
            && offsets
                .iter()
                .all(|offset| visible.binary_search(offset).is_ok()),
        "Static B predicate returned rows outside the ReadView"
    );
    Ok(offsets.to_vec())
}

async fn take_file(
    file: &VortexFile,
    fields: &[String],
    offsets: &[u64],
) -> VortexResult<ArrayRef> {
    let projection = select(
        FieldNames::from_iter(fields.iter().map(String::as_str)),
        root(),
    );
    let indices = StrictSortedBuffer::try_new(Buffer::copy_from(offsets))?;
    let array = file
        .scan()?
        .with_projection(projection.bind(file.dtype())?)
        .with_row_indices(indices)
        .with_ordered(true)
        .with_concurrency(1)
        .into_array_stream()?
        .read_all()
        .await?;
    vortex_ensure!(
        array.len() == offsets.len(),
        "Vortex projected take returned an unexpected row count"
    );
    Ok(array)
}

struct VectorScoring<'a> {
    field: &'a String,
    query: &'a [f32],
    session: &'a VortexSession,
    top: &'a mut TopK,
}

enum ScorePass<'a> {
    Base(&'a dyn Fn(&str) -> VortexResult<()>),
    Fresh(&'a mut usize),
}

async fn score_file(
    file: &VortexFile,
    file_id: u64,
    offsets: &[u64],
    scoring: &mut VectorScoring<'_>,
    pass: ScorePass<'_>,
) -> VortexResult<Vec<f32>> {
    if offsets.is_empty() {
        return Ok(Vec::new());
    }
    let query = scoring.query;
    let (trace, mut backing_bytes) = match pass {
        ScorePass::Base(check) => (Some(check), None),
        ScorePass::Fresh(remaining) => (None, Some(remaining)),
    };
    let projection = select(FieldNames::from_iter([scoring.field.as_str()]), root());
    let mut stream = file
        .scan()?
        .with_projection(projection.bind(file.dtype())?)
        .with_row_indices(StrictSortedBuffer::try_new(Buffer::copy_from(offsets))?)
        .with_ordered(true)
        .with_concurrency(1)
        .into_array_stream()?;
    let count = offsets
        .len()
        .checked_mul(query.len())
        .ok_or_else(|| vortex_err!("DuckLake vector result length overflow"))?;
    let mut vectors = Vec::with_capacity(count);
    let mut row = 0;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        // Each nonempty B batch reports its row count so the trace can
        // account for every ANN candidate across Vortex scan splits.
        let trace = trace.filter(|_| !batch.is_empty());
        if let Some(check) = trace {
            check(&format!("remote_b_decode_{}", batch.len()))?;
        }
        let decoded = decode_vectors(
            &batch,
            query.len() as u32,
            scoring.session,
            backing_bytes.as_deref_mut(),
        )?;
        if let Some(check) = trace {
            check("remote_b_distance")?;
        }
        for vector in decoded.chunks_exact(query.len()) {
            let offset = *offsets
                .get(row)
                .ok_or_else(|| vortex_err!("DuckLake file returned too many vectors"))?;
            scoring.top.offer_vector(
                RowRef::File {
                    file_id,
                    row_offset: offset,
                },
                query,
                vector,
                false,
            )?;
            row += 1;
        }
        vectors.extend(decoded);
        if let Some(check) = trace {
            check("remote_b_next")?;
        }
    }
    vortex_ensure!(
        row == offsets.len(),
        "DuckLake file returned an unexpected vector count"
    );
    Ok(vectors)
}

// F is not sealed by the base packer. Preflight the selected list widths before
// executing their vector data, then decode one bounded backing per scan batch.
async fn score_fresh_file(
    file: &VortexFile,
    file_id: u64,
    offsets: &[u64],
    scoring: &mut VectorScoring<'_>,
    backing_bytes: &mut usize,
) -> VortexResult<Vec<f32>> {
    if offsets.is_empty() {
        return Ok(Vec::new());
    }
    vortex_ensure!(
        file.row_count() <= 8192 && offsets.iter().all(|&offset| offset < file.row_count()),
        "DuckLake F vector projection exceeds its row budget"
    );
    // Keep the encoded list shape rather than asking the pinned list_length
    // executor to canonicalize a lazy Chunked<List> on the validation path.
    let shapes = take_file(file, std::slice::from_ref(scoring.field), offsets).await?;
    validate_vector_shapes(&shapes, scoring.query.len() as u32, scoring.session)?;
    drop(shapes);
    score_file(
        file,
        file_id,
        offsets,
        scoring,
        ScorePass::Fresh(backing_bytes),
    )
    .await
}

struct ScoredVectors {
    offsets: Vec<u64>,
    vectors: Vec<f32>,
}

impl ScoredVectors {
    fn take(&self, selected: &[u64], dimension: usize) -> VortexResult<Vec<f32>> {
        let mut vectors = Vec::with_capacity(selected.len() * dimension);
        for offset in selected {
            let row = self
                .offsets
                .binary_search(offset)
                .map_err(|_| vortex_err!("Ranked DuckLake file row was not scored"))?;
            let start = row * dimension;
            vectors.extend_from_slice(&self.vectors[start..start + dimension]);
        }
        Ok(vectors)
    }
}

struct RankedFile {
    file: VortexFile,
    scored: Option<ScoredVectors>,
}

struct RankedProjection<'a> {
    fields: &'a [String],
    dimension: u32,
    attached_base: Option<u64>,
}

async fn ranked_take(
    files: &BTreeMap<u64, RankedFile>,
    projection: RankedProjection<'_>,
    ranked: Vec<Candidate>,
    tail: &[TailCandidate],
    session: &VortexSession,
    check: &dyn Fn(&str) -> VortexResult<()>,
) -> VortexResult<Vec<MixedHit>> {
    let RankedProjection {
        fields,
        dimension,
        attached_base,
    } = projection;
    let base_id = attached_base.unwrap_or(SOURCE_FILE_ID);
    let mut text_budget = attached_base.map(|_| MAX_RANKED_FILE_TEXT_BYTES);
    let mut groups: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for candidate in &ranked {
        if let RowRef::File {
            file_id,
            row_offset,
        } = candidate.row_ref
        {
            groups.entry(file_id).or_default().push(row_offset);
        }
    }
    let mut rows = BTreeMap::new();
    for (file_id, mut offsets) in groups {
        let (read, decode) = if file_id == base_id {
            ("remote_take_b_read", "remote_take_b_decode")
        } else {
            ("remote_take_f_read", "remote_take_f_decode")
        };
        check(read)?;
        offsets.sort_unstable();
        let file = files
            .get(&file_id)
            .ok_or_else(|| vortex_err!("Ranked Vortex file is outside the ReadView"))?;
        let scored = file
            .scored
            .as_ref()
            .map(|scored| scored.take(&offsets, dimension as usize))
            .transpose()?;
        let projection = if scored.is_some() {
            &fields[1..]
        } else {
            fields
        };
        let array = take_file(&file.file, projection, &offsets).await?;
        check(decode)?;
        // One ordered scan per participating file. Distant offsets can span
        // multiple splits. The segment guard still admits each decode.
        let business = project_business(
            &array,
            dimension,
            session,
            text_budget.as_mut(),
            scored.as_deref(),
        )?;
        for (row_offset, row) in offsets.into_iter().zip(business) {
            rows.insert(
                RowRef::File {
                    file_id,
                    row_offset,
                },
                row,
            );
        }
    }
    // Only now is the combined text size known to fit the query budget.
    check("remote_take_restore")?;
    let inline: BTreeMap<_, _> = tail.iter().map(|row| (row.row_ref(), row)).collect();
    ranked
        .into_iter()
        .map(|candidate| {
            let row = match &candidate.row_ref {
                RowRef::File { .. } => rows
                    .remove(&candidate.row_ref)
                    .ok_or_else(|| vortex_err!("Missing ranked Vortex row"))?
                    .into_row()?,
                RowRef::Inline { .. } => {
                    let row = inline
                        .get(&candidate.row_ref)
                        .ok_or_else(|| vortex_err!("Missing ranked DuckLake T row"))?;
                    // DuckLake fetches id and payload for these refs using the
                    // same metadata snapshot while the lease remains held.
                    BusinessRow {
                        id: None,
                        embedding: row.embedding.clone(),
                        category: row.category.clone(),
                        payload: None,
                    }
                }
            };
            Ok(MixedHit {
                row_ref: candidate.row_ref,
                distance: candidate.distance,
                row,
            })
        })
        .collect()
}

struct PackedSource {
    physical: PhysicalSource,
    snapshot: Snapshot,
}

#[async_trait]
impl IndexSource for PackedSource {
    fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    fn scan(
        &self,
        files: &[u64],
        fields: &[String],
    ) -> VortexResult<BoxStream<'static, VortexResult<SourceBatch>>> {
        self.physical.scan(files, fields)
    }

    async fn take(&self, rows: &[RowAddress], fields: &[String]) -> VortexResult<SourceBatch> {
        self.physical.take(rows, fields).await
    }
}

async fn verify_projection(source: &PhysicalSource, expected: &str) -> VortexResult<()> {
    let mut digest = Context::new(&SHA256);
    for rows in source.capture.visible.chunks(512) {
        for row in source.take_business(rows).await? {
            let id = row
                .id
                .ok_or_else(|| vortex_err!("Static B source requires a non-null ID"))?;
            digest.update(&id.to_be_bytes());
            digest.update(&[1]);
            digest.update(&source.capture.dimension.to_be_bytes());
            for component in row.embedding {
                digest.update(&[1]);
                digest.update(&component.to_be_bytes());
            }
            for text in [row.category, row.payload] {
                if let Some(text) = text {
                    let length = u32::try_from(text.len())
                        .map_err(|_| vortex_err!("Static B source text exceeds its byte budget"))?;
                    digest.update(&[1]);
                    digest.update(&length.to_be_bytes());
                    digest.update(text.as_bytes());
                } else {
                    digest.update(&[0]);
                }
            }
            // R6's canonical encoding marks the four unexported fields null.
            digest.update(&[0; 4]);
        }
    }
    vortex_ensure!(
        base16ct::lower::encode_string(digest.finish().as_ref()) == expected,
        "Static B source rows differ from the captured R6 projection or order"
    );
    Ok(())
}

/// Build a raw SPFresh bundle from a Vortex file bound to an R6 export or a native attachment.
pub fn pack_static_b(binding: &Path, source: &Path, output: &Path) -> VortexResult<()> {
    let binding: StaticBinding = serde_json::from_slice(&read_pack_input(binding, 4096)?)
        .map_err(|error| vortex_err!("Invalid Static B source binding: {error}"))?;
    binding.validate()?;
    let source = ByteBuffer::from(read_pack_input(source, MAX_OBJECT)?);
    let hash = file_version(source.as_slice());
    let sha = hash
        .strip_prefix("sha256:")
        .ok_or_else(|| vortex_err!("Invalid Vortex source SHA-256"))?;
    let snapshot = binding.snapshot(sha);
    let capture = Capture {
        format_version: 1,
        table_uuid: binding.table_uuid,
        snapshot_id: binding.source_snapshot,
        schema_version: 0,
        field_id: binding.field_ids[1],
        dimension: binding.dimension,
        files: snapshot.files.clone(),
        visible: (0..binding.source_rows).map(address).collect(),
        business_fields: Some(BusinessFields {
            id: binding.field_ids[0],
            category: binding.field_ids[2],
            payload: binding.field_ids[3],
        }),
    };
    let bytes = serde_json::to_vec(&capture).map_err(|error| vortex_err!("{error}"))?;
    let temporary = tempfile::tempdir()?;
    let field = physical_name(capture.field_id);
    block_on(|handle| async {
        let session = VortexSession::default().with_handle(handle);
        let physical = PhysicalSource::open_buffers(
            &bytes,
            session.clone(),
            MAX_OBJECT as usize,
            BTreeMap::from([(SOURCE_FILE_ID, source)]),
        )
        .await?;
        if let Some(projected) = &binding.projection_digest {
            verify_projection(&physical, projected).await?;
        }
        let index_source = Arc::new(PackedSource {
            physical,
            snapshot: snapshot.clone(),
        });
        let (snapshot, generation) = build_generation(
            index_source,
            field.clone(),
            capture.dimension,
            temporary.path(),
            session,
        )
        .await?;
        let path = output
            .parent()
            .ok_or_else(|| vortex_err!("Static B pack needs an output directory"))?;
        let path = if path.as_os_str().is_empty() {
            Path::new(".")
        } else {
            path
        };
        let mut staged = tempfile::NamedTempFile::new_in(path)?;
        bundle::pack(
            temporary.path(),
            &generation,
            &snapshot,
            &field,
            staged.as_file_mut(),
        )
        .await?;
        staged.as_file().sync_all()?;
        staged
            .persist_noclobber(output)
            .map_err(|error| error.error)?;
        File::open(path)?.sync_all()?;
        Ok(())
    })
}

fn read_pack_input(path: &Path, limit: u64) -> VortexResult<Vec<u8>> {
    let mut file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32)
        .open(path)?;
    let metadata = file.metadata()?;
    vortex_ensure!(
        metadata.is_file() && (1..=limit).contains(&metadata.len()),
        "Static B pack input must be a regular file within its byte budget"
    );
    let mut bytes = vec![0; metadata.len() as usize];
    file.read_exact(&mut bytes)?;
    vortex_ensure!(
        file.read(&mut [0])? == 0,
        "Static B pack input grew while reading"
    );
    Ok(bytes)
}

#[cfg(test)]
mod ranked_tests {
    use super::*;
    use vortex::array::IntoArray;
    use vortex::array::arrays::{StructArray, VarBinViewArray};
    use vortex::buffer::ByteBufferMut;
    use vortex::file::WriteOptionsSessionExt;
    use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

    struct Reads {
        inner: Arc<dyn SegmentSource>,
        requests: Mutex<Vec<SegmentId>>,
    }

    impl SegmentSource for Reads {
        fn request(&self, id: SegmentId) -> SegmentFuture {
            self.requests.lock().unwrap().push(id);
            self.inner.request(id)
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn base_rescore_tracks_split_rows_in_file_order_and_ranks_by_distance() -> VortexResult<()>
    {
        use vortex::array::arrays::ListArray;
        use vortex::array::validity::Validity;

        let session = VortexSession::default().with_handle(TokioRuntime::current());
        let elements = PrimitiveArray::from_iter((0..60000).map(|i| i as f32)).into_array();
        let offsets = PrimitiveArray::from_iter(0_u32..=60000).into_array();
        let list = ListArray::new(elements, offsets, Validity::NonNullable).into_array();
        let data = StructArray::from_fields(&[("embedding", list)])?;
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut bytes, data.into_array().to_array_stream())
            .await?;
        let file = session.open_options().open_buffer(bytes)?;
        let mut top = TopK::new(2);
        let stages = Mutex::new(Vec::new());
        let mut scoring = VectorScoring {
            field: &String::from("embedding"),
            query: &[50000.0],
            session: &session,
            top: &mut top,
        };
        let vectors = score_file(
            &file,
            1,
            &[0, 50000],
            &mut scoring,
            ScorePass::Base(&|name| {
                stages.lock().unwrap().push(name.to_owned());
                Ok(())
            }),
        )
        .await?;
        assert_eq!(vectors, [0.0, 50000.0]);
        assert_eq!(
            stages.into_inner().unwrap(),
            [
                "remote_b_decode_1",
                "remote_b_distance",
                "remote_b_next",
                "remote_b_decode_1",
                "remote_b_distance",
                "remote_b_next",
            ]
        );
        let ranked = top.into_sorted();
        assert_eq!(
            ranked[0].row_ref,
            RowRef::File {
                file_id: 1,
                row_offset: 50000
            }
        );
        assert_eq!(ranked[0].distance, 0.0);
        assert_eq!(ranked[1].distance, 2_500_000_000.0);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn distant_hits_share_the_text_budget_across_scan_splits() -> VortexResult<()> {
        let session = VortexSession::default().with_handle(TokioRuntime::current());
        let data = StructArray::from_fields(&[
            ("id", PrimitiveArray::from_iter(0_i64..60000).into_array()),
            (
                "category",
                VarBinViewArray::from_iter_str(
                    (0..60000).map(|i| if i == 0 { "first" } else { "other" }),
                )
                .into_array(),
            ),
            (
                "payload",
                VarBinViewArray::from_iter_str(
                    (0..60000).map(|i| if i == 50000 { "selected" } else { "shared" }),
                )
                .into_array(),
            ),
        ])?;
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut bytes, data.into_array().to_array_stream())
            .await?;
        let file = session.open_options().open_buffer(bytes)?;
        let fields = ["id", "category", "payload"].map(String::from);
        let array = take_file(&file, &fields, &[0, 50000]).await?;
        assert!(array.as_opt::<vortex::array::arrays::Chunked>().is_some());
        let vectors = [1.0, 2.0];
        let size = "firstshared".len() + "otherselected".len();
        let mut budget = size;
        let rows = project_business(&array, 1, &session, Some(&mut budget), Some(&vectors))?;
        assert_eq!(budget, 0);
        let rows = rows
            .into_iter()
            .map(|row| row.into_row())
            .collect::<VortexResult<Vec<_>>>()?;
        assert_eq!(rows[0].id, Some(0));
        assert_eq!(rows[0].payload.as_deref(), Some("shared"));
        assert_eq!(rows[1].id, Some(50000));
        assert_eq!(rows[1].payload.as_deref(), Some("selected"));
        let mut short = size - 1;
        assert!(
            project_business(&array, 1, &session, Some(&mut short), Some(&vectors))
                .is_err_and(|e| e.to_string().contains("DUCKLAKE_RANKED_BUSINESS_BUDGET"))
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn single_split_reads_each_hit_segment_once_and_restores_rank() -> VortexResult<()> {
        let session = VortexSession::default().with_handle(TokioRuntime::current());
        let mut files = BTreeMap::new();
        let mut probes = BTreeMap::new();
        for file_id in 1..=3_u64 {
            let first = file_id as i64 * 10;
            let data = StructArray::from_fields(&[
                (
                    "id",
                    PrimitiveArray::from_iter(first..first + 3).into_array(),
                ),
                (
                    "category",
                    VarBinViewArray::from_iter_str(["red", "blue", "green"]).into_array(),
                ),
                (
                    "payload",
                    VarBinViewArray::from_iter_str(
                        (first..first + 3).map(|id| format!("file row {id}")),
                    )
                    .into_array(),
                ),
            ])?;
            let mut bytes = ByteBufferMut::empty();
            session
                .write_options()
                .write(&mut bytes, data.into_array().to_array_stream())
                .await?;
            let file = session.open_options().open_buffer(bytes)?;
            let probe = Arc::new(Reads {
                inner: file.segment_source(),
                requests: Mutex::default(),
            });
            files.insert(
                file_id,
                RankedFile {
                    file: file.with_segment_source(probe.clone()),
                    scored: Some(ScoredVectors {
                        offsets: vec![0, 1, 2],
                        vectors: (first..first + 3).map(|id| id as f32).collect(),
                    }),
                },
            );
            probes.insert(file_id, probe);
        }
        let ranked = [(2, 2), (1, 1), (2, 0)]
            .into_iter()
            .enumerate()
            .map(|(i, (file_id, row_offset))| Candidate {
                row_ref: RowRef::File {
                    file_id,
                    row_offset,
                },
                distance: i as f32,
            })
            .collect();
        let fields = ["embedding", "id", "category", "payload"].map(String::from);
        let hits = ranked_take(
            &files,
            RankedProjection {
                fields: &fields,
                dimension: 1,
                attached_base: Some(1),
            },
            ranked,
            &[],
            &session,
            &|_| Ok(()),
        )
        .await?;
        assert_eq!(hits.len(), 3);
        for (hit, (id, category)) in hits.iter().zip([(22, "green"), (11, "blue"), (20, "red")]) {
            assert_eq!(hit.row.id, Some(id));
            assert_eq!(hit.row.embedding, [id as f32]);
            assert_eq!(hit.row.category.as_deref(), Some(category));
            assert_eq!(hit.row.payload.as_ref().unwrap(), &format!("file row {id}"));
        }
        // Uncached layout readers make a second scan observable even when
        // the bytes come from a memory buffer. The third file has no hits.
        for (id, probe) in probes {
            let requests = probe.requests.lock().unwrap();
            assert_eq!(requests.is_empty(), id == 3);
            assert_eq!(
                requests.len(),
                requests
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
            );
        }
        Ok(())
    }
}
