use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::io::{VortexReadAt, tiered_read_at::TieredReadScope};
use vortex_index::file::file_version;
use vortex_index::store::{LocalGeneration, LocalIndexStore};
use vortex_index::{Index, IndexArtifact, IndexMetadata, IndexProvider, IndexStore, Snapshot};
use vortex_index_spfresh::{SPFRESH_FORMAT_VERSION, SPFRESH_ID};

use super::Node;
use super::broker::{BLOCK, Broker, Descriptor, MAX_OBJECT, MAX_RANGE};
use crate::{LIMITS, provider};

const MAGIC: &[u8; 8] = b"DLSPB001";
const HEADER_BYTES: usize = 12;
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
    let mut pending = ByteBuffer::empty();
    for &(artifact, start) in metadata {
        // Several small files can share a window without another await.
        check("remote_wait")?;
        let file = artifacts.join(&artifact.path);
        fs::create_dir_all(
            file.parent()
                .ok_or_else(|| vortex_err!("Invalid Static B artifact path"))?,
        )?;
        let mut staged = File::create_new(file)?;
        let mut written = 0u64;
        while written < artifact.size {
            if pending.is_empty() {
                let cursor = start + written;
                // End non-final windows on cache block boundaries.
                let limit = MAX_RANGE as u64 - cursor % BLOCK as u64;
                let len = (end - cursor).min(limit) as usize;
                pending = read(reader, cursor, len).await?;
                vortex_ensure!(pending.len() == len, "Short Static B metadata read");
            }
            let take = pending.len().min((artifact.size - written) as usize);
            staged.write_all(&pending.as_slice()[..take])?;
            written += take as u64;
            pending = if take == pending.len() {
                ByteBuffer::empty()
            } else {
                pending.slice_unaligned(take..)
            };
        }
    }
    Ok(())
}

pub(super) async fn open(
    descriptor: &Descriptor,
    broker: &Arc<Broker>,
    node: &Node,
    scratch: &Path,
    (snapshot, field): (&Snapshot, &str),
    check: &dyn Fn(&str) -> VortexResult<()>,
) -> VortexResult<Arc<dyn Index>> {
    let domain = descriptor.sharing_domain();
    let reader = descriptor
        .index
        .cached_reader(broker, &node.cache, &domain)?;
    vortex_ensure!(
        descriptor.index.size >= HEADER_BYTES as u64,
        "Static B index object is too small"
    );
    let header = read(reader.as_ref(), 0, HEADER_BYTES).await?;
    vortex_ensure!(&header[..8] == MAGIC, "Unsupported Static B bundle format");
    let length = u32::from_le_bytes(
        header[8..12]
            .try_into()
            .map_err(|_| vortex_err!("Invalid Static B bundle header"))?,
    ) as usize;
    vortex_ensure!(
        (1..=LIMITS.max_manifest_bytes).contains(&length)
            && (HEADER_BYTES + length) as u64 <= descriptor.index.size,
        "Invalid Static B manifest length"
    );
    let manifest = read(reader.as_ref(), HEADER_BYTES as u64, length).await?;
    let metadata: IndexMetadata = serde_json::from_slice(manifest.as_slice())
        .map_err(|error| vortex_err!("Invalid Static B manifest: {error}"))?;
    verify_metadata(&metadata, snapshot, field)?;
    let layout = layout(&metadata, length)?;
    vortex_ensure!(
        layout.size == descriptor.index.size,
        "Static B bundle length mismatch"
    );

    check("remote_metadata_stage")?;
    let generation = LocalGeneration {
        generation: metadata.generation.clone(),
        manifest: IndexArtifact {
            path: "manifest.json".into(),
            size: length as u64,
            checksum: file_version(manifest.as_slice()),
        },
    };
    let generation_path = scratch.join(&generation.generation);
    let artifacts = generation_path.join("artifacts");
    fs::create_dir_all(&artifacts)?;
    fs::write(generation_path.join("manifest.json"), manifest.as_slice())?;
    stage_metadata(reader.as_ref(), &artifacts, &layout.metadata, check).await?;
    check("remote_store_open")?;
    let posting = descriptor.index.posting_reader(
        broker,
        &domain,
        layout.posting_start,
        layout.posting.size,
    )?;
    let (store, metadata) = LocalIndexStore::prepare_open(scratch, &generation, snapshot, LIMITS)?
        .with_external_artifact(layout.posting, posting)?;
    check("remote_provider_open")?;
    let scope = TieredReadScope::new(domain.into(), broker.authorization())?;
    provider(node.routing.workspace.path())?
        .with_posting_cache(node.cache.clone(), scope)
        .with_routing_cache(node.routing.cache.clone())
        .open(&metadata, store)
        .await
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::future::BoxFuture;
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
            checksum: String::new(),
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
        let metadata = files.map(|a| {
            let offset = end;
            end += a.size as usize;
            (a, offset as u64)
        });
        let entries = metadata
            .iter()
            .map(|(a, pos)| (a, *pos))
            .collect::<Vec<_>>();
        let source = RecordingReader {
            data: ByteBuffer::from(
                (0..end + 2 * BLOCK)
                    .map(|i| (i % 251) as u8)
                    .collect::<Vec<_>>(),
            ),
            calls: Mutex::default(),
            short_at: None,
        };
        stage_metadata(&source, scratch.path(), &entries, &|_| Ok(())).await?;
        assert_eq!(
            *source.calls.lock().unwrap(),
            [
                (start as u64, MAX_RANGE - start),
                (MAX_RANGE as u64, MAX_RANGE),
                (2 * MAX_RANGE as u64, end - 2 * MAX_RANGE),
            ]
        );
        for (artifact, offset) in entries {
            let bytes = fs::read(scratch.path().join(&artifact.path))?;
            assert_eq!(
                bytes,
                &source.data.as_slice()[offset as usize..(offset + artifact.size) as usize]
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
            assert_eq!(stage, "remote_wait");
            vortex_ensure!(!scratch.path().join("head").exists(), "cancelled");
            Ok(())
        };
        let entries = [(&head, 0), (&rows, 3)];
        let error = stage_metadata(&source, scratch.path(), &entries, &interrupt)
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
            let result = stage_metadata(&source, scratch.path(), &entries, &|_| Ok(())).await;
            assert!(result.is_err());
            assert_eq!(
                *source.calls.lock().unwrap(),
                [(0, MAX_RANGE), (MAX_RANGE as u64, 6)]
            );
            assert!(!scratch.path().join("rows").exists());
        }
        Ok(())
    }
}
