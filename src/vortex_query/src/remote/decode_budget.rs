//! Bound compressed-array decompression before a layout executes a projection.
//!
//! A byte_length projection alone does not bound working memory: Zstd may decode
//! entire frames even when only a few strings are selected. The flat segment
//! contains the serialized encoding tree, so admission can check the declared
//! frame sizes before Vortex's decoder sees the array.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message;
use vortex::array::serde::SerializedArray;
use vortex::encodings::zstd::{ZstdBuffersMetadata, ZstdMetadata};
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::file::VortexFile;
use vortex::layout::layouts::flat::{Flat, FlatLayout};
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex::session::registry::ReadContext;

// The final ranked text budget is separate. A touched compressed segment may not
// expand beyond 16 MiB, and repeated reads share the query's 64 MiB decode-work
// budget. Checking the complete touched segment is conservative even if only a
// subset of its frames will be decoded; no admission depends on canonicalizing it.
const MAX_SEGMENT_DECODE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_QUERY_DECODE_BYTES: u64 = 64 * 1024 * 1024;

pub(super) struct DecodeBudget {
    remaining: AtomicU64,
}

impl DecodeBudget {
    pub fn new() -> Self {
        Self {
            remaining: AtomicU64::new(MAX_QUERY_DECODE_BYTES),
        }
    }

    fn charge(&self, bytes: u64) -> VortexResult<()> {
        vortex_ensure!(
            bytes <= MAX_SEGMENT_DECODE_BYTES,
            "DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed segment exceeds its decode limit"
        );
        if bytes != 0 {
            self.remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                    remaining.checked_sub(bytes)
                })
                .map_err(|_| {
                    vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: query exceeds its compressed decode-work limit")
                })?;
        }
        Ok(())
    }
}

fn compressed_bytes(encoding: &str, metadata: &[u8]) -> VortexResult<u64> {
    let sizes: Box<dyn Iterator<Item = u64>> = match encoding {
        "vortex.zstd" => Box::new(
            ZstdMetadata::decode(metadata)
                .map_err(|error| vortex_err!("Invalid Vortex Zstd metadata: {error}"))?
                .frames
                .into_iter()
                .map(|frame| frame.uncompressed_size),
        ),
        "vortex.zstd_buffers" => Box::new(
            ZstdBuffersMetadata::decode(metadata)
                .map_err(|error| vortex_err!("Invalid Vortex Zstd buffer metadata: {error}"))?
                .uncompressed_sizes
                .into_iter(),
        ),
        _ => return Ok(0),
    };
    sizes.into_iter().try_fold(0_u64, |sum, size| {
        sum.checked_add(size).ok_or_else(|| {
            vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed frame sizes overflow")
        })
    })
}

fn declared_decode_bytes(array: SerializedArray, context: &ReadContext) -> VortexResult<u64> {
    let mut stack = vec![array];
    let mut bytes = 0_u64;
    while let Some(array) = stack.pop() {
        let encoding = context
            .resolve(array.encoding_id())
            .ok_or_else(|| vortex_err!("Unknown Vortex array encoding"))?;
        bytes = bytes
            .checked_add(compressed_bytes(encoding.as_ref(), array.metadata())?)
            .ok_or_else(|| {
                vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed sizes overflow")
            })?;
        vortex_ensure!(
            bytes <= MAX_SEGMENT_DECODE_BYTES,
            "DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed segment exceeds its decode limit"
        );
        stack.extend((0..array.nchildren()).map(|index| array.child(index)));
    }
    Ok(bytes)
}

struct BoundedSegments {
    inner: Arc<dyn SegmentSource>,
    layouts: Arc<BTreeMap<SegmentId, Vec<FlatLayout>>>,
    budget: Arc<DecodeBudget>,
}

impl SegmentSource for BoundedSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let Some(layouts) = self.layouts.get(&id).cloned() else {
            return Box::pin(async move {
                Err(vortex_err!(
                    "Unsupported Vortex array segment for bounded decoding"
                ))
            });
        };
        let segment = self.inner.request(id);
        let budget = self.budget.clone();
        Box::pin(async move {
            let segment = segment.await?;
            let mut bytes = 0;
            for flat in layouts {
                let array = match flat.array_tree() {
                    Some(tree) => {
                        SerializedArray::from_flatbuffer_and_segment(tree.clone(), segment.clone())?
                    }
                    None => SerializedArray::try_from(segment.clone())?,
                };
                // A segment can appear in multiple layout references. Check every
                // reference, but charge the maximum expansion of this one read.
                bytes = bytes.max(declared_decode_bytes(array, flat.array_ctx())?);
            }
            budget.charge(bytes)?;
            Ok(segment)
        })
    }
}

pub(super) fn guard_file(file: VortexFile, budget: Arc<DecodeBudget>) -> VortexResult<VortexFile> {
    let mut stack = vec![file.footer().layout().clone()];
    let mut layouts = BTreeMap::<SegmentId, Vec<FlatLayout>>::new();
    while let Some(layout) = stack.pop() {
        if let Some(flat) = layout.as_opt::<Flat>() {
            layouts
                .entry(flat.segment_id())
                .or_default()
                .push(flat.clone());
        } else {
            stack.extend(layout.children()?);
        }
    }
    let inner = file.segment_source();
    Ok(file
        .with_segment_source(Arc::new(BoundedSegments {
            inner,
            layouts: Arc::new(layouts),
            budget,
        }))
        .with_caching())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::encodings::zstd::ZstdFrameMetadata;

    #[test]
    fn frame_metadata_is_admitted_before_decompression() -> VortexResult<()> {
        let metadata = ZstdMetadata {
            dictionary_size: 0,
            frames: vec![
                ZstdFrameMetadata {
                    uncompressed_size: MAX_SEGMENT_DECODE_BYTES,
                    n_values: 10,
                },
                ZstdFrameMetadata {
                    uncompressed_size: 1,
                    n_values: 1,
                },
            ],
        };
        // Only the small metadata is constructed; no string or decompression buffer is allocated.
        let bytes = compressed_bytes("vortex.zstd", &metadata.encode_to_vec())?;
        let budget = DecodeBudget::new();
        assert!(budget.charge(bytes).is_err());
        for _ in 0..4 {
            budget.charge(MAX_SEGMENT_DECODE_BYTES)?;
        }
        assert!(budget.charge(1).is_err());
        Ok(())
    }
}
