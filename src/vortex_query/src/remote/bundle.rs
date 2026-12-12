use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::io::{
    VortexReadAt,
    tiered_read_at::{TieredReadCache, TieredReadScope},
};
use vortex_index::file::file_version;
use vortex_index::store::{LocalGeneration, LocalIndexStore};
use vortex_index::{Index, IndexArtifact, IndexMetadata, IndexProvider, IndexStore, Snapshot};
use vortex_index_spfresh::{SPFRESH_FORMAT_VERSION, SPFRESH_ID};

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

pub(super) async fn open(
    descriptor: &Descriptor,
    scope: TieredReadScope,
    broker: &Arc<Broker>,
    cache: &Arc<TieredReadCache>,
    scratch: &Path,
    (snapshot, field): (&Snapshot, &str),
    check: &dyn Fn(&str) -> VortexResult<()>,
) -> VortexResult<Arc<dyn Index>> {
    let domain = descriptor.sharing_domain();
    let reader = descriptor
        .index
        .cached_reader(broker, cache, scope.clone(), &domain)?;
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
    for (artifact, offset) in &layout.metadata {
        let file = artifacts.join(&artifact.path);
        fs::create_dir_all(
            file.parent()
                .ok_or_else(|| vortex_err!("Invalid Static B artifact path"))?,
        )?;
        let mut staged = File::create_new(file)?;
        let mut written = 0u64;
        while written < artifact.size {
            let len = (artifact.size - written).min(MAX_RANGE as u64) as usize;
            let data = read(reader.as_ref(), offset + written, len).await?;
            staged.write_all(data.as_slice())?;
            written += len as u64;
        }
    }
    check("remote_store_open")?;
    let posting =
        descriptor
            .index
            .reader(broker, &domain, layout.posting_start, layout.posting.size)?;
    let (store, metadata) = LocalIndexStore::prepare_open(scratch, &generation, snapshot, LIMITS)?
        .with_external_artifact(layout.posting, posting)?;
    check("remote_provider_open")?;
    provider(scratch)?
        .with_posting_cache(cache.clone(), scope)
        .open(&metadata, store)
        .await
}
