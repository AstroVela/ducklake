use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use ring::digest::{Context, SHA256};

use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex::io::{ReadAuthorization, VortexReadAt, tiered_read_at::TieredReadScope};
use vortex_index::file::file_version;
use vortex_index::store::{LocalGeneration, LocalIndexStore};
use vortex_index::{
    Index, IndexArtifact, IndexMetadata, IndexProvider, IndexStore, LocalArtifactLease,
    LocalIndexFiles, Snapshot,
};
use vortex_index_spfresh::{SPFRESH_FORMAT_VERSION, SPFRESH_ID, SpFreshRoutingCache};

use super::broker::{BLOCK, Broker, Descriptor, MAX_OBJECT, MAX_RANGE, Object};
use super::{MAX_RETAINED_ROUTING_BYTES, MAX_SOURCE_ROWS, Node};
use crate::{LIMITS, provider};

const MAGIC: &[u8; 8] = b"DLSPB001";
const HEADER_BYTES: usize = 12;
const METADATA_ENTRY_BYTES: usize = 64 * 1024;
const POSTING: &str = "spfresh/native/postings.bin";

struct BundleLayout<'a> {
    metadata: Vec<(&'a IndexArtifact, u64)>,
    posting: &'a IndexArtifact,
    posting_start: u64,
    size: u64,
}

fn layout(metadata: &IndexMetadata, manifest_bytes: usize) -> VortexResult<BundleLayout<'_>> {
    vortex_ensure!(
        (1..=LIMITS.max_manifest_bytes).contains(&manifest_bytes),
        "Static B manifest exceeds its byte budget"
    );
    let mut cursor = (HEADER_BYTES + manifest_bytes) as u64;
    let mut fixed = Vec::new();
    let mut posting = None;
    for artifact in &metadata.artifacts {
        vortex_ensure!(
            (1..=LIMITS.max_artifact_bytes as u64).contains(&artifact.size),
            "Invalid Static B artifact length"
        );
        if artifact.path == POSTING {
            vortex_ensure!(
                posting.replace(artifact).is_none(),
                "Duplicate Static B posting"
            );
        } else {
            fixed.push((artifact, cursor));
            cursor = cursor
                .checked_add(artifact.size)
                .ok_or_else(|| vortex_err!("Static B artifact offset overflow"))?;
        }
    }
    let posting = posting.ok_or_else(|| vortex_err!("Missing Static B posting object"))?;
    vortex_ensure!(
        cursor <= MAX_OBJECT,
        "Static B metadata exceeds its byte budget"
    );
    let posting_start = cursor.next_multiple_of(BLOCK as u64);
    let size = posting_start + posting.size;
    vortex_ensure!(
        size <= MAX_OBJECT,
        "Static B bundle exceeds its byte budget"
    );
    Ok(BundleLayout {
        metadata: fixed,
        posting,
        posting_start,
        size,
    })
}

fn verify_metadata(metadata: &IndexMetadata, snapshot: &Snapshot, field: &str) -> VortexResult<()> {
    metadata.validate_for(snapshot)?;
    vortex_ensure!(
        metadata.backend == SPFRESH_ID
            && metadata.backend_version == SPFRESH_FORMAT_VERSION
            && metadata.name == field
            && metadata.fields == [field]
            && metadata.covered_files == [super::SOURCE_FILE_ID]
            && !metadata.generation.is_empty()
            && metadata.generation.len() <= 255
            && metadata.generation.starts_with("generation-")
            && metadata
                .generation
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || b"._-".contains(&v)),
        "Static B requires a sealed raw SPFresh generation covering the source"
    );
    Ok(())
}

async fn read(reader: &dyn VortexReadAt, offset: u64, len: usize) -> VortexResult<ByteBuffer> {
    reader
        .read_at(offset, len, Alignment::none())
        .await?
        .try_into_host()?
        .await
}

pub(super) async fn pack(
    root: &Path,
    generation: &LocalGeneration,
    snapshot: &Snapshot,
    field: &str,
    out: &mut impl Write,
) -> VortexResult<()> {
    let (store, metadata) = LocalIndexStore::open(root, generation, snapshot, LIMITS)?;
    verify_metadata(&metadata, snapshot, field)?;
    let manifest = fs::read(root.join(&generation.generation).join("manifest.json"))?;
    vortex_ensure!(
        file_version(&manifest) == generation.manifest.checksum,
        "Static B manifest changed during pack"
    );
    let layout = layout(&metadata, manifest.len())?;
    out.write_all(MAGIC)?;
    out.write_all(&(manifest.len() as u32).to_le_bytes())?;
    out.write_all(&manifest)?;
    let mut cursor = (HEADER_BYTES + manifest.len()) as u64;
    for (artifact, offset) in &layout.metadata {
        vortex_ensure!(cursor == *offset, "Static B metadata offset changed");
        out.write_all(&store.read(artifact).await?)?;
        cursor += artifact.size;
    }
    out.write_all(&[0; BLOCK][..(layout.posting_start - cursor) as usize])?;
    out.write_all(&store.read(layout.posting).await?)?;
    Ok(())
}

// The packer places all non-posting artifacts back-to-back. Keep a single
// bounded read in flight and split it across files, even when an artifact
// straddles windows. Each read still goes through the authorized cache.
async fn stage_metadata(
    reader: &dyn VortexReadAt,
    mut pending: ByteBuffer,
    artifacts: &Path,
    metadata: &[(&IndexArtifact, u64)],
    check: &dyn Fn(&str) -> VortexResult<()>,
) -> VortexResult<()> {
    let Some(&(last, offset)) = metadata.last() else {
        return Ok(());
    };
    // layout() checked every offset and size. Stop before the padding that
    // separates fixed metadata from the independently addressed posting.
    let end = offset + last.size;
    let mut next = 0u64;
    for (index, &(artifact, start)) in metadata.iter().enumerate() {
        // Several small files can share a window without another await.
        check("remote_wait")?;
        let file = artifacts.join(&artifact.path);
        fs::create_dir_all(
            file.parent()
                .ok_or_else(|| vortex_err!("Invalid Static B artifact path"))?,
        )?;
        let mut staged = File::create_new(file)?;
        let mut digest = Context::new(&SHA256);
        let mut written = 0u64;
        if index == 0 && !pending.is_empty() {
            check("remote_meta_prefix")?;
        }
        while written < artifact.size {
            if pending.is_empty() {
                let cursor = start + written;
                let len = (end - cursor).min(MAX_RANGE as u64) as usize;
                check("remote_meta_read")?;
                pending = read(reader, next, len).await?;
                next += len as u64;
                vortex_ensure!(pending.len() == len, "Short Static B metadata read");
            }
            let take = pending.len().min((artifact.size - written) as usize);
            let bytes = &pending.as_slice()[..take];
            check("remote_meta_hash")?;
            digest.update(bytes);
            check("remote_meta_write")?;
            staged.write_all(bytes)?;
            written += take as u64;
            pending = if take == pending.len() {
                ByteBuffer::empty()
            } else {
                pending.slice_unaligned(take..)
            };
        }
        let checksum = format!(
            "sha256:{:x}",
            base16ct::HexDisplay(digest.finish().as_ref())
        );
        vortex_ensure!(
            checksum == artifact.checksum,
            "Static B artifact checksum mismatch: {}",
            artifact.path
        );
        staged.set_permissions(fs::Permissions::from_mode(0o400))?;
    }
    Ok(())
}

// One immutable seal and its own Vortex routing slot are published together.
// Cloning the outer Arc pins both through a concurrent generation replacement.
// No cached object owns the query's broker, posting reader or authorization.
struct Generation {
    domain: String,
    revision: u64,
    object: Object,
    metadata: IndexMetadata,
    manifest_len: usize,
    routes: Arc<SpFreshRoutingCache>,
}

#[derive(Default)]
pub(super) struct Generations(Mutex<Option<Arc<Generation>>>);

impl Generations {
    async fn lookup(
        &self,
        domain: &str,
        revision: u64,
        object: &Object,
        authorize: &ReadAuthorization,
    ) -> VortexResult<Option<Arc<Generation>>> {
        let latest = self
            .0
            .lock()
            .map_err(|_| vortex_err!("Static B generation lock poisoned"))?
            .clone();
        let hit =
            latest.filter(|g| g.revision == revision && g.domain == domain && &g.object == object);
        if hit.is_some() {
            // No tiered read guards a retained manifest. Pin the selected
            // generation and release the slot lock before contacting the broker.
            authorize().await?;
        }
        Ok(hit)
    }

    fn publish(&self, generation: Arc<Generation>) -> VortexResult<()> {
        let old = self
            .0
            .lock()
            .map_err(|_| vortex_err!("Static B generation lock poisoned"))?
            .replace(generation);
        // Native teardown and scratch cleanup can block.
        drop(old);
        Ok(())
    }
}

#[derive(Debug)]
struct Lease(tempfile::TempDir);

impl LocalArtifactLease for Lease {
    fn path(&self) -> &Path {
        self.0.path()
    }
}

// A single open can transfer exactly one complete, already verified lease.
// On a routing hit Vortex validates the inventory without asking for files.
struct PinnedStore {
    generation: Arc<Generation>,
    posting: Arc<dyn VortexReadAt>,
    lease: Mutex<Option<Lease>>,
}

#[async_trait]
impl IndexStore for PinnedStore {
    async fn read(&self, _: &IndexArtifact) -> VortexResult<Bytes> {
        vortex_bail!("Static B supports only private files and bounded posting reads")
    }

    async fn write(&self, _: &str, _: Bytes) -> VortexResult<IndexArtifact> {
        vortex_bail!("Static B is read-only")
    }

    fn range_reader(
        &self,
        artifact: &IndexArtifact,
    ) -> VortexResult<Option<Arc<dyn VortexReadAt>>> {
        if artifact.path != POSTING {
            return Ok(None);
        }
        vortex_ensure!(
            self.generation.metadata.artifacts.contains(artifact),
            "Unsealed Static B posting"
        );
        Ok(Some(self.posting.clone()))
    }

    fn as_local_files(&self) -> Option<&dyn LocalIndexFiles> {
        Some(self)
    }
}

impl LocalIndexFiles for PinnedStore {
    fn import_file(&self, _: &str, _: &Path) -> VortexResult<IndexArtifact> {
        vortex_bail!("Static B is read-only")
    }

    fn validate_materialization(
        &self,
        files: &[IndexArtifact],
        max_bytes: u64,
    ) -> VortexResult<()> {
        // verify_metadata rejected duplicates and layout bounded every size
        // and their sum before this store was constructed.
        let fixed = self
            .generation
            .metadata
            .artifacts
            .iter()
            .filter(|a| a.path != POSTING);
        vortex_ensure!(fixed.eq(files), "Static B fixed inventory mismatch");
        vortex_ensure!(
            files.iter().map(|a| a.size).sum::<u64>() <= max_bytes,
            "Static B lease exceeds its byte budget"
        );
        Ok(())
    }

    fn materialize(
        &self,
        files: &[IndexArtifact],
        root: &Path,
        max_bytes: u64,
    ) -> VortexResult<Box<dyn LocalArtifactLease>> {
        self.validate_materialization(files, max_bytes)?;
        let lease = self
            .lease
            .lock()
            .map_err(|_| vortex_err!("Static B lease lock poisoned"))?
            .take()
            .ok_or_else(|| vortex_err!("Static B verified lease unavailable"))?;
        vortex_ensure!(
            lease.path().parent() == Some(root),
            "Static B lease root mismatch"
        );
        Ok(Box::new(lease))
    }
}

async fn prepare_lease(
    reader: &dyn VortexReadAt,
    prefix: ByteBuffer,
    root: &Path,
    metadata: &[(&IndexArtifact, u64)],
    check: &dyn Fn(&str) -> VortexResult<()>,
) -> VortexResult<Lease> {
    let directory = tempfile::Builder::new()
        .prefix(".vortex-index-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(root)?;
    stage_metadata(reader, prefix, directory.path(), metadata, check).await?;
    Ok(Lease(directory))
}

async fn read_manifest(
    reader: &dyn VortexReadAt,
    size: u64,
) -> VortexResult<(IndexMetadata, usize, ByteBuffer)> {
    vortex_ensure!(size >= BLOCK as u64, "Static B index object is too small");
    // The cache verifies whole blocks. Keep the fixed-file prefix in the
    // last manifest block so the next reader can start on a block boundary.
    let first = read(reader, 0, BLOCK).await?;
    vortex_ensure!(
        first.len() == BLOCK && &first[..8] == MAGIC,
        "Unsupported Static B bundle format"
    );
    let length = u32::from_le_bytes(
        first[8..HEADER_BYTES]
            .try_into()
            .map_err(|_| vortex_err!("Invalid Static B bundle header"))?,
    ) as usize;
    vortex_ensure!(
        (1..=LIMITS.max_manifest_bytes).contains(&length),
        "Invalid Static B manifest length"
    );
    let end = (HEADER_BYTES + length).next_multiple_of(BLOCK);
    vortex_ensure!(end as u64 <= size, "Truncated Static B manifest");
    let bytes = if end == BLOCK {
        first.slice_unaligned(HEADER_BYTES..)
    } else {
        let remaining = read(reader, BLOCK as u64, end - BLOCK).await?;
        vortex_ensure!(remaining.len() == end - BLOCK, "Short Static B manifest");
        let mut bytes = Vec::with_capacity(end - HEADER_BYTES);
        bytes.extend_from_slice(&first[HEADER_BYTES..]);
        bytes.extend_from_slice(remaining.as_slice());
        ByteBuffer::from(bytes)
    };
    let metadata = serde_json::from_slice(&bytes[..length])
        .map_err(|error| vortex_err!("Invalid Static B manifest: {error}"))?;
    Ok((metadata, length, bytes.slice_unaligned(length..)))
}

pub(super) async fn open(
    descriptor: &Descriptor,
    broker: &Arc<Broker>,
    node: &Node,
    snapshot: &Snapshot,
    field: &str,
    check: &dyn Fn(&str) -> VortexResult<()>,
) -> VortexResult<Arc<dyn Index>> {
    let domain = descriptor.sharing_domain();
    let object = &descriptor.index;
    let routing = &node.routing;
    let authorize = broker.authorization();
    let cached = routing
        .generations
        .lookup(
            &domain,
            descriptor.index_revision,
            object,
            authorize.as_ref(),
        )
        .await?;
    let (generation, prefix) = if let Some(generation) = cached {
        (generation, None)
    } else {
        let reader = object.cached_reader(broker, &node.cache, &domain)?;
        let (metadata, manifest_len, prefix) = read_manifest(reader.as_ref(), object.size).await?;
        let generation = Arc::new(Generation {
            domain: domain.clone(),
            revision: descriptor.index_revision,
            object: object.clone(),
            metadata,
            manifest_len,
            routes: Arc::new(SpFreshRoutingCache::new(
                MAX_RETAINED_ROUTING_BYTES,
                MAX_SOURCE_ROWS,
            )),
        });
        (generation, Some(prefix))
    };
    let metadata = &generation.metadata;
    verify_metadata(metadata, snapshot, field)?;
    let layout = layout(metadata, generation.manifest_len)?;
    vortex_ensure!(
        layout.size == object.size,
        "Static B bundle length mismatch"
    );

    let root = routing.workspace.path();
    let lease = if let Some(prefix) = prefix {
        check("remote_metadata_stage")?;
        let start = (HEADER_BYTES + generation.manifest_len + prefix.len()) as u64;
        // Even the last full cache entry may only read through the padding.
        // Posting pages stay on their own reader with the node's default granularity.
        let fixed = object.cached_range(
            broker,
            &node.cache,
            &domain,
            start..layout.posting_start,
            METADATA_ENTRY_BYTES,
        )?;
        Some(prepare_lease(fixed.as_ref(), prefix, root, &layout.metadata, check).await?)
    } else {
        check("remote_metadata_reuse")?;
        None
    };
    check("remote_store_open")?;
    let publish = lease.is_some()
        && layout
            .metadata
            .iter()
            .map(|(artifact, _)| artifact.size)
            .sum::<u64>()
            <= MAX_RETAINED_ROUTING_BYTES;
    let posting =
        object.posting_reader(broker, &domain, layout.posting_start, layout.posting.size)?;
    let store = Arc::new(PinnedStore {
        generation: generation.clone(),
        posting,
        lease: Mutex::new(lease),
    });
    check("remote_provider_open")?;
    let scope = TieredReadScope::new(domain.into(), authorize)?;
    let index = provider(root)?
        .with_posting_cache(node.cache.clone(), scope)
        .with_routing_cache(generation.routes.clone())
        .open(metadata, store)
        .await?;
    // The source binding bounds rows by MAX_SOURCE_ROWS and the raw provider
    // verifies complete row coverage before publishing its routing slot.
    if publish {
        routing.generations.publish(generation)?;
    }
    Ok(index)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::{FutureExt, future::BoxFuture};
    use vortex::array::buffer::BufferHandle;

    use super::*;

    struct RecordingReader {
        data: ByteBuffer,
        calls: Mutex<Vec<(u64, usize)>>,
        short_at: Option<u64>,
    }

    impl VortexReadAt for RecordingReader {
        fn concurrency(&self) -> usize {
            1
        }

        fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
            self.data.size()
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            alignment: Alignment,
        ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
            self.calls.lock().unwrap().push((offset, length));
            let short = usize::from(self.short_at == Some(offset));
            self.data.read_at(offset, length - short, alignment)
        }
    }

    fn artifact(path: &str, size: usize) -> IndexArtifact {
        IndexArtifact {
            path: path.to_owned(),
            size: size as u64,
            checksum: file_version(&vec![0u8; size]),
        }
    }

    #[tokio::test]
    async fn staging_spans_files_and_windows_without_fetching_postings() -> VortexResult<()> {
        let scratch = tempfile::tempdir()?;
        let start = BLOCK - 37;
        let files = [
            artifact("spfresh/head", 5),
            artifact("spfresh/native/body", 2 * MAX_RANGE),
            artifact("spfresh/rows", 7),
        ];
        let mut end = start;
        let metadata = files.map(|mut a| {
            let offset = end;
            end += a.size as usize;
            a.checksum = file_version(&(offset..end).map(|i| (i % 251) as u8).collect::<Vec<_>>());
            (a, offset as u64)
        });
        let entries = metadata
            .iter()
            .map(|(a, pos)| (a, *pos))
            .collect::<Vec<_>>();
        let data = ByteBuffer::from(
            (0..end + 2 * BLOCK)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let source = RecordingReader {
            data: data.slice_unaligned(BLOCK..),
            calls: Mutex::default(),
            short_at: None,
        };
        stage_metadata(
            &source,
            data.slice_unaligned(start..BLOCK),
            scratch.path(),
            &entries,
            &|_| Ok(()),
        )
        .await?;
        assert_eq!(
            *source.calls.lock().unwrap(),
            [(0, MAX_RANGE), (MAX_RANGE as u64, end - BLOCK - MAX_RANGE)]
        );
        for (artifact, offset) in entries {
            let bytes = fs::read(scratch.path().join(&artifact.path))?;
            assert_eq!(
                bytes,
                &data.as_slice()[offset as usize..(offset + artifact.size) as usize]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn staging_observes_cancellation_between_files_in_one_window() -> VortexResult<()> {
        let scratch = tempfile::tempdir()?;
        let head = artifact("head", 3);
        let rows = artifact("rows", 2);
        let source = RecordingReader {
            data: ByteBuffer::from(vec![0u8; 5]),
            calls: Mutex::default(),
            short_at: None,
        };
        let interrupt = |stage: &str| {
            if stage == "remote_wait" {
                vortex_ensure!(!scratch.path().join("head").exists(), "cancelled");
            }
            Ok(())
        };
        let entries = [(&head, 0), (&rows, 3)];
        let error = stage_metadata(
            &source,
            ByteBuffer::empty(),
            scratch.path(),
            &entries,
            &interrupt,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("cancelled"));
        assert_eq!(*source.calls.lock().unwrap(), [(0, 5)]);
        assert_eq!(fs::read(scratch.path().join("head"))?, vec![0u8; 3]);
        assert!(!scratch.path().join("rows").exists());
        Ok(())
    }

    #[tokio::test]
    async fn staging_stops_on_a_short_or_failed_range() -> VortexResult<()> {
        let first = artifact("head", MAX_RANGE + 5);
        let last = artifact("rows", 1);
        let entries = [(&first, 0), (&last, first.size)];
        for short in [false, true] {
            let scratch = tempfile::tempdir()?;
            let source = RecordingReader {
                data: ByteBuffer::from(vec![0u8; if short { MAX_RANGE + 6 } else { MAX_RANGE }]),
                calls: Mutex::default(),
                short_at: short.then_some(MAX_RANGE as u64),
            };
            let result = stage_metadata(
                &source,
                ByteBuffer::empty(),
                scratch.path(),
                &entries,
                &|_| Ok(()),
            )
            .await;
            assert!(result.is_err());
            assert_eq!(
                *source.calls.lock().unwrap(),
                [(0, MAX_RANGE), (MAX_RANGE as u64, 6)]
            );
            assert!(!scratch.path().join("rows").exists());
        }
        Ok(())
    }

    fn seal() -> serde_json::Value {
        serde_json::json!({
            "role": "index", "key": "index.bin", "version": "v1", "etag": "e1",
            "size": BLOCK + 1, "sha": "0".repeat(64), "range_hashes": "1".repeat(128)
        })
    }

    fn generation(revision: u64) -> Arc<Generation> {
        let metadata = IndexMetadata {
            format_version: 1,
            name: "vector".into(),
            generation: "generation-a".into(),
            backend: SPFRESH_ID.into(),
            backend_version: SPFRESH_FORMAT_VERSION,
            snapshot: Snapshot {
                dataset_id: "table".into(),
                version: "1".into(),
                schema_fingerprint: "schema".into(),
                files: vec![vortex_index::SourceFile {
                    id: 1,
                    uri: "data".into(),
                    version: "v1".into(),
                    row_count: 128,
                }],
            },
            fields: vec!["vector".into()],
            covered_files: vec![1],
            artifacts: vec![artifact("rows", 5), artifact(POSTING, 1)],
        };
        Arc::new(Generation {
            domain: "table".into(),
            revision,
            object: serde_json::from_value(seal()).unwrap(),
            manifest_len: serde_json::to_vec(&metadata).unwrap().len(),
            metadata,
            routes: Arc::new(SpFreshRoutingCache::new(
                MAX_RETAINED_ROUTING_BYTES,
                MAX_SOURCE_ROWS,
            )),
        })
    }

    #[tokio::test]
    async fn manifest_keeps_only_the_last_block_suffix_without_rereading_the_header()
    -> VortexResult<()> {
        let generation = generation(1);
        let encoded = serde_json::to_vec(&generation.metadata).unwrap();
        for length in [
            encoded.len(),
            BLOCK - HEADER_BYTES,
            BLOCK + 17,
            LIMITS.max_manifest_bytes,
        ] {
            let end = HEADER_BYTES + length;
            let aligned = end.next_multiple_of(BLOCK);
            let mut data = Vec::from(MAGIC.as_slice());
            data.extend_from_slice(&(length as u32).to_le_bytes());
            data.extend_from_slice(&encoded);
            data.resize(end, b' ');
            data.resize(aligned, 7);
            data.resize(aligned + BLOCK, 9);
            let source = RecordingReader {
                data: ByteBuffer::from(data),
                calls: Mutex::default(),
                short_at: None,
            };
            let (manifest, read_len, prefix) =
                read_manifest(&source, source.data.len() as u64).await?;
            assert_eq!(serde_json::to_vec(&manifest).unwrap(), encoded);
            assert_eq!(read_len, length);
            assert_eq!(prefix.as_slice(), vec![7; aligned - end]);
            let mut calls = vec![(0, BLOCK)];
            if aligned > BLOCK {
                calls.push((BLOCK as u64, aligned - BLOCK));
            }
            assert_eq!(*source.calls.lock().unwrap(), calls);
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_or_short_manifest_stops_before_staging() -> VortexResult<()> {
        let mut data = vec![0; 2 * BLOCK];
        data[..8].copy_from_slice(MAGIC);
        data[8..HEADER_BYTES].copy_from_slice(&(BLOCK as u32).to_le_bytes());
        let mut source = RecordingReader {
            data: ByteBuffer::from(data.clone()),
            calls: Mutex::default(),
            short_at: None,
        };
        let err = |result: VortexResult<(IndexMetadata, usize, ByteBuffer)>, msg: &str| {
            assert!(result.is_err_and(|e| e.to_string().contains(msg)), "{msg}");
        };
        err(read_manifest(&source, 11).await, "too small");
        assert!(source.calls.lock().unwrap().is_empty());
        err(read_manifest(&source, BLOCK as u64).await, "Truncated");
        assert_eq!(*source.calls.lock().unwrap(), [(0, BLOCK)]);
        source.short_at = Some(0);
        err(
            read_manifest(&source, (2 * BLOCK) as u64).await,
            "bundle format",
        );
        source.short_at = Some(BLOCK as u64);
        err(read_manifest(&source, (2 * BLOCK) as u64).await, "Short");
        source.short_at = None;
        for length in [0, LIMITS.max_manifest_bytes + 1] {
            data[8..HEADER_BYTES].copy_from_slice(&(length as u32).to_le_bytes());
            source.data = ByteBuffer::from(data.clone());
            err(
                read_manifest(&source, (2 * BLOCK) as u64).await,
                "manifest length",
            );
        }
        Ok(())
    }

    fn allow() -> BoxFuture<'static, VortexResult<()>> {
        futures::future::ready(Ok(())).boxed()
    }

    #[tokio::test]
    async fn reuse_requires_an_exact_seal_and_pins_the_selected_generation() -> VortexResult<()> {
        let cache = Generations::default();
        let first = generation(1);
        let object = first.object.clone();
        cache.publish(first.clone())?;
        assert!(cache.lookup("other", 1, &object, &allow).await?.is_none());
        assert!(cache.lookup("table", 2, &object, &allow).await?.is_none());
        for (key, value) in [
            ("role", "source".into()),
            ("key", "other".into()),
            ("version", "v2".into()),
            ("etag", "e2".into()),
            ("size", (BLOCK + 2).into()),
            ("sha", "1".repeat(64).into()),
            ("range_hashes", "0".repeat(128).into()),
        ] {
            let mut changed = seal();
            changed[key] = value;
            let changed = serde_json::from_value(changed).unwrap();
            assert!(
                cache.lookup("table", 1, &changed, &allow).await?.is_none(),
                "{key}"
            );
        }
        let pinned = cache.lookup("table", 1, &object, &allow).await?.unwrap();
        assert!(Arc::ptr_eq(&pinned, &first));
        drop(first);
        cache.publish(generation(2))?;
        assert!(cache.lookup("table", 1, &object, &allow).await?.is_none());
        let second = cache.lookup("table", 2, &object, &allow).await?.unwrap();
        assert!(!Arc::ptr_eq(&pinned.routes, &second.routes));
        let mut snapshot = pinned.metadata.snapshot.clone();
        verify_metadata(&pinned.metadata, &snapshot, "vector")?;
        assert!(verify_metadata(&pinned.metadata, &snapshot, "other").is_err());
        snapshot.version = "2".into();
        assert!(verify_metadata(&pinned.metadata, &snapshot, "vector").is_err());
        Ok(())
    }

    #[tokio::test]
    async fn a_denied_hit_cannot_return_the_pinned_manifest_or_turn_into_a_miss() -> VortexResult<()>
    {
        let cache = Arc::new(Generations::default());
        let first = generation(1);
        cache.publish(first.clone())?;
        let slot = cache.clone();
        let deny = move || {
            assert!(slot.0.try_lock().is_ok());
            futures::future::ready(Err(vortex_err!("revoked"))).boxed()
        };
        let denied = cache.lookup("table", 1, &first.object, &deny).await;
        assert!(matches!(denied, Err(e) if e.to_string().contains("revoked")));
        let next = cache
            .lookup("table", 1, &first.object, &allow)
            .await?
            .unwrap();
        assert!(Arc::ptr_eq(&next, &first));
        Ok(())
    }

    #[tokio::test]
    async fn lease_is_verified_and_transferred_only_once() -> VortexResult<()> {
        let root = tempfile::tempdir()?;
        let generation = generation(1);
        let files = &generation.metadata.artifacts;
        let fixed = &files[..1];
        let entries = [(&fixed[0], 0)];
        let corrupt = ByteBuffer::from(vec![1u8; 5]);
        let error = prepare_lease(
            &corrupt,
            ByteBuffer::empty(),
            root.path(),
            &entries,
            &|_| Ok(()),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));
        assert!(root.path().read_dir()?.next().is_none());

        let source = ByteBuffer::from(vec![0u8; 5]);
        let lease = prepare_lease(&source, ByteBuffer::empty(), root.path(), &entries, &|_| {
            Ok(())
        })
        .await?;
        let path = lease.path().to_owned();
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o700);
        assert_eq!(
            fs::metadata(path.join("rows"))?.permissions().mode() & 0o777,
            0o400
        );
        let store = PinnedStore {
            generation: generation.clone(),
            posting: Arc::new(ByteBuffer::from(vec![0u8; 1])),
            lease: Mutex::new(Some(lease)),
        };
        assert!(store.range_reader(&fixed[0])?.is_none());
        assert!(store.range_reader(&artifact(POSTING, 2)).is_err());
        assert!(store.range_reader(&files[1])?.is_some());
        assert!(store.materialize(fixed, root.path(), 4).is_err());
        assert!(store.materialize(files, root.path(), 6).is_err());
        assert!(store.materialize(&[], root.path(), 5).is_err());
        let transferred = store.materialize(fixed, root.path(), 5)?;
        assert_eq!(transferred.path(), path);
        store.validate_materialization(fixed, 5)?;
        assert!(store.materialize(fixed, root.path(), 5).is_err());
        drop(store);
        assert_eq!(fs::read(path.join("rows"))?, [0u8; 5]);
        drop(transferred);
        assert!(!path.exists());
        Ok(())
    }
}
