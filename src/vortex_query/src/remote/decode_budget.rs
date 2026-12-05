//! Bound compressed-array decompression before a layout executes a projection.
//!
//! A byte_length projection alone does not bound working memory: compressed
//! frames, numeric pages and shared text dictionaries can be decoded in full
//! even when only a few values are selected. Admit the complete touched segment
//! before handing it to Vortex's projection executor.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message;
use vortex::array::arrays::constant::Constant;
use vortex::array::serde::SerializedArray;
use vortex::array::{ArrayRef, VortexSessionExecute, arrays::PrimitiveArray};
use vortex::dtype::{DType, PType};
use vortex::encodings::fsst::{FSST, FSSTArraySlotsExt};
use vortex::encodings::pco::PcoMetadata;
use vortex::encodings::zstd::ZstdMetadata;
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::file::VortexFile;
use vortex::layout::layouts::flat::{Flat, FlatLayout};
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex::session::{VortexSession, registry::ReadContext};
use vortex_onpair::{OnPair, OnPairArraySlotsExt};

use super::local::FreshRead;

// The final ranked text budget is separate. A touched compressed segment may not
// expand beyond 16 MiB, and repeated reads share the query's 64 MiB decode-work
// budget. Checking the complete touched segment is conservative even if only a
// subset of its frames or dictionary entries will be decoded. Text admission
// may execute only the bounded numeric length arrays, never the compressed text.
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
    match encoding {
        "vortex.zstd" => ZstdMetadata::decode(metadata)
            .map_err(|error| vortex_err!("Invalid Vortex Zstd metadata: {error}"))?
            .frames
            .into_iter()
            .try_fold(0_u64, |sum, frame| {
                sum.checked_add(frame.uncompressed_size).ok_or_else(|| {
                    vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed frame sizes overflow")
                })
            }),
        // Pco may decode a complete page even for a small slice. Every supported
        // Pco primitive occupies at most eight bytes; use that conservative width
        // before the array is deserialized (including Pco-encoded length children).
        "vortex.pco" => PcoMetadata::decode(metadata)
            .map_err(|error| vortex_err!("Invalid Vortex Pco metadata: {error}"))?
            .chunks
            .into_iter()
            .flat_map(|chunk| chunk.pages)
            .try_fold(0_u64, |sum, page| {
                sum.checked_add(u64::from(page.n_values) * 8)
                    .ok_or_else(|| {
                        vortex_err!(
                            "DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed page sizes overflow"
                        )
                    })
            }),
        // The pinned production Vortex build does not register this experimental
        // wrapper, and an opaque inner encoding has no bounded-decoding contract.
        "vortex.zstd_buffers" => Err(vortex_err!(
            "Unsupported experimental Vortex compressed-buffer encoding"
        )),
        _ => Ok(0),
    }
}

fn add_decode_bytes(current: u64, additional: u64) -> VortexResult<u64> {
    let bytes = current
        .checked_add(additional)
        .ok_or_else(|| vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed sizes overflow"))?;
    vortex_ensure!(
        bytes <= MAX_SEGMENT_DECODE_BYTES,
        "DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed segment exceeds its decode limit"
    );
    Ok(bytes)
}

fn sum_text_lengths(lengths: &ArrayRef, session: &VortexSession) -> VortexResult<u64> {
    // A full dictionary has at most the attachment's physical row limit.
    // Do not materialize larger intermediate length arrays in this route.
    vortex_ensure!(
        lengths.len() <= 100_000,
        "DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed text length inventory exceeds its row limit"
    );
    let values = lengths
        .clone()
        .execute::<PrimitiveArray>(&mut session.create_execution_ctx())?;
    vortex::array::match_each_integer_ptype!(values.ptype(), |P| {
        values
            .as_slice::<P>()
            .iter()
            .try_fold(0_u64, |sum, &length| {
                let length = u64::try_from(length)
                    .map_err(|_| vortex_err!("Invalid compressed Vortex text length"))?;
                add_decode_bytes(sum, length)
            })
    })
}

fn text_decode_bytes(
    array: ArrayRef,
    session: &VortexSession,
    mut bytes: u64,
) -> VortexResult<u64> {
    let mut stack = vec![array];
    while let Some(array) = stack.pop() {
        // Dict execution can decode all dictionary values before selecting codes.
        // Traverse every child, including the shared compressed text dictionary.
        let lengths = if let Some(fsst) = array.as_opt::<FSST>() {
            Some(fsst.uncompressed_lengths().clone())
        } else {
            array
                .as_opt::<OnPair>()
                .map(|onpair| onpair.uncompressed_lengths().clone())
        };
        if let Some(lengths) = lengths {
            bytes = add_decode_bytes(bytes, sum_text_lengths(&lengths, session)?)?;
        }
        stack.extend(array.children_iter().cloned());
    }
    Ok(bytes)
}

// Inspect the original, unfiltered array tree. A List filter can hide a large
// backing in its logical length while retaining the full child for execution.
// Include nullable slots and the complete original float backing, not only the
// valid Pco values or the rows matched by the category predicate.
fn vector_backing_bytes(array: &ArrayRef) -> VortexResult<usize> {
    let float = |dtype: &DType| matches!(dtype, DType::Primitive(PType::F32, _));
    let own = match array.dtype() {
        dtype if float(dtype) => array.len(),
        DType::List(element, _) if float(element) => array
            .as_opt::<Constant>()
            .map_or(0, |constant| constant.scalar().as_list().len()),
        DType::FixedSizeList(element, size, _) if float(element) => array
            .len()
            .checked_mul(*size as usize)
            .ok_or_else(|| vortex_err!("DuckLake F vector backing length overflow"))?,
        _ => 0,
    };
    let own = own
        .checked_mul(std::mem::size_of::<f32>())
        .ok_or_else(|| vortex_err!("DuckLake F vector backing byte overflow"))?;
    let children = array.children_iter().try_fold(0_usize, |sum, child| {
        sum.checked_add(vector_backing_bytes(child)?)
            .ok_or_else(|| vortex_err!("DuckLake F vector backing byte overflow"))
    })?;
    // For a primitive encoding, the parent and its children describe the same
    // logical values. Take their maximum; sibling fields are distinct work.
    let bytes = own.max(children);
    vortex_ensure!(
        bytes <= super::MAX_F_VECTOR_READ_BYTES,
        "DUCKLAKE_F_VECTOR_BYTES: original vector backing exceeds its decoded byte budget"
    );
    Ok(bytes)
}

fn declared_decode_bytes(
    array: SerializedArray,
    flat: &FlatLayout,
    session: &VortexSession,
    budget: &DecodeBudget,
    inspect_vector: bool,
) -> VortexResult<(u64, usize)> {
    let context: &ReadContext = flat.array_ctx();
    let mut stack = vec![array.clone()];
    let mut bytes = 0_u64;
    let mut compressed_text = false;
    while let Some(array) = stack.pop() {
        let encoding = context
            .resolve(array.encoding_id())
            .ok_or_else(|| vortex_err!("Unknown Vortex array encoding"))?;
        bytes = add_decode_bytes(
            bytes,
            compressed_bytes(encoding.as_ref(), array.metadata())?,
        )?;
        compressed_text |= matches!(encoding.as_ref(), "vortex.fsst" | "vortex.onpair");
        stack.extend((0..array.nchildren()).map(|index| array.child(index)));
    }
    let mut backing = 0;
    // Deserialization may execute numeric offset children, and text inspection
    // executes the length children. Reserve that work before doing it, separately
    // from admission of the eventual projection (which deserializes again).
    if compressed_text || inspect_vector {
        budget.charge(bytes)?;
        let length = usize::try_from(flat.row_count())
            .map_err(|_| vortex_err!("Invalid Vortex flat segment length"))?;
        let decoded = array.decode(flat.dtype(), length, context, session)?;
        if inspect_vector {
            backing = vector_backing_bytes(&decoded)?;
        }
        if compressed_text {
            bytes = text_decode_bytes(decoded, session, bytes)?;
        }
    }
    Ok((bytes, backing))
}

struct BoundedSegments {
    inner: Arc<dyn SegmentSource>,
    layouts: Arc<BTreeMap<SegmentId, Vec<FlatLayout>>>,
    lengths: Arc<BTreeMap<SegmentId, usize>>,
    budget: Arc<DecodeBudget>,
    fresh: Option<Arc<FreshRead>>,
    session: VortexSession,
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
        let budget = self.budget.clone();
        let fresh = self.fresh.clone();
        if let Some(reader) = &fresh {
            match reader.cached_vector_segment(id) {
                Ok(Some((buffer, decode_bytes))) => {
                    let authorize = reader.authorize_cached_segment();
                    return Box::pin(async move {
                        authorize.await?;
                        budget.charge(decode_bytes)?;
                        Ok(buffer)
                    });
                }
                Err(error) => return Box::pin(async move { Err(error) }),
                Ok(None) => {}
            }
        }
        let inspect_vector = if let Some(reader) = &fresh {
            let Some(&length) = self.lengths.get(&id) else {
                return Box::pin(async { Err(vortex_err!("Missing Vortex segment length")) });
            };
            match reader.admit_vector_segment(id, length) {
                Ok(active) => active,
                Err(error) => return Box::pin(async move { Err(error) }),
            }
        } else {
            false
        };
        let segment = self.inner.request(id);
        let session = self.session.clone();
        Box::pin(async move {
            let segment = segment.await?;
            let mut bytes = 0;
            let mut backing = 0;
            for flat in layouts {
                let array = match flat.array_tree() {
                    Some(tree) => {
                        SerializedArray::from_flatbuffer_and_segment(tree.clone(), segment.clone())?
                    }
                    None => SerializedArray::try_from(segment.clone())?,
                };
                // A segment can appear in multiple layout references. Check every
                // reference, but charge the maximum expansion of this one read.
                let (compressed, vector) =
                    declared_decode_bytes(array, &flat, &session, &budget, inspect_vector)?;
                bytes = bytes.max(compressed);
                backing = backing.max(vector);
            }
            budget.charge(bytes)?;
            if let Some(reader) = fresh {
                reader.remember_vector_segment(id, segment.clone(), bytes, backing)?;
            }
            Ok(segment)
        })
    }
}

pub(super) fn guard_file(
    file: VortexFile,
    budget: Arc<DecodeBudget>,
    fresh: Option<Arc<FreshRead>>,
) -> VortexResult<VortexFile> {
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
    let lengths = layouts
        .keys()
        .map(|&id| {
            let spec = file
                .footer()
                .segment_map()
                .get(*id as usize)
                .ok_or_else(|| vortex_err!("Missing Vortex segment length"))?;
            Ok((id, spec.length as usize))
        })
        .collect::<VortexResult<BTreeMap<_, _>>>()?;
    let inner = file.segment_source();
    let session = file.session().clone();
    Ok(file
        .with_segment_source(Arc::new(BoundedSegments {
            inner,
            layouts: Arc::new(layouts),
            lengths: Arc::new(lengths),
            budget,
            fresh,
            session,
        }))
        .with_caching())
}

#[cfg(test)]
mod tests {
    use super::super::local::{FreshReservation, OpenFresh};
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use vortex::VortexSessionDefault;
    use vortex::array::{
        ArrayContext, IntoArray, arrays::PrimitiveArray, buffer::BufferHandle,
        serde::SerializeOptions,
    };
    use vortex::buffer::ByteBufferMut;
    use vortex::encodings::zstd::ZstdFrameMetadata;
    use vortex::io::ReadAuthorization;

    struct CountingSource {
        buffer: BufferHandle,
        calls: Arc<AtomicUsize>,
    }

    impl SegmentSource for CountingSource {
        fn request(&self, _id: SegmentId) -> SegmentFuture {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let buffer = self.buffer.clone();
            Box::pin(async move { Ok(buffer) })
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fresh_vector_preflight_and_scoring_share_one_segment_read() -> VortexResult<()> {
        let session = VortexSession::default();
        let array_context = ArrayContext::empty();
        let array = PrimitiveArray::from_iter([1_i32, 2, 3, 4]).into_array();
        let mut bytes = ByteBufferMut::empty();
        for buffer in array.serialize(&array_context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let segment = BufferHandle::new_host(bytes.freeze());
        let id = SegmentId::from(1_u32);
        let flat = FlatLayout::new(
            4,
            array.dtype().clone(),
            id,
            ReadContext::new(array_context.to_ids()),
        );
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("fresh");
        std::fs::write(&path, [0_u8; 16])?;
        let reservation = FreshReservation::reserve(1).await?;
        let auths = Arc::new(AtomicUsize::new(0));
        let auth_marker = auths.clone();
        let authorize: Arc<ReadAuthorization> = Arc::new(move || {
            auth_marker.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        });
        let cache = Arc::new(AtomicUsize::new(segment.len()));
        let reader = Arc::new(FreshRead::new(
            OpenFresh::open(path, 16, reservation).await?,
            authorize,
            Arc::new(AtomicUsize::new(segment.len())),
            cache.clone(),
            Arc::new(AtomicUsize::new(16)),
        ));
        let calls = Arc::new(AtomicUsize::new(0));
        let source = BoundedSegments {
            inner: Arc::new(CountingSource {
                buffer: segment.clone(),
                calls: calls.clone(),
            }),
            layouts: Arc::new(BTreeMap::from([
                (id, vec![flat.clone()]),
                (SegmentId::from(2_u32), vec![flat]),
            ])),
            lengths: Arc::new(BTreeMap::from([
                (id, segment.len()),
                (SegmentId::from(2_u32), segment.len()),
            ])),
            budget: Arc::new(DecodeBudget::new()),
            fresh: Some(reader.clone()),
            session,
        };
        {
            let _reads = reader.vector_reads();
            source.request(id).await?;
            source.request(id).await?;
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            assert_eq!(auths.load(Ordering::Relaxed), 1);
            assert_eq!(cache.load(Ordering::Relaxed), 0);
            // No source request or allocation is permitted for another segment
            // when its declared length cannot be admitted.
            assert!(source.request(SegmentId::from(2_u32)).await.is_err());
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }
        assert_eq!(cache.load(Ordering::Relaxed), 0);
        source.request(id).await?;
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        Ok(())
    }

    #[test]
    fn compressed_dictionary_admits_all_text_values() -> VortexResult<()> {
        use vortex::array::arrays::{DictArray, VarBinViewArray};
        use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};
        use vortex_onpair::{DEFAULT_CONFIG, onpair_compress};
        let session = VortexSession::default();
        let input = [
            "small common text",
            "another compact dictionary value",
            "third value",
        ];
        let expected = input.iter().map(|value| value.len() as u64).sum::<u64>();
        let strings = VarBinViewArray::from_iter_str(input).into_array();
        let mut context = session.create_execution_ctx();
        let compressor = fsst_train_compressor(&strings, &mut context)?;
        let fsst = fsst_compress(&strings, &compressor, &mut context)?.into_array();
        let onpair = onpair_compress(&strings, DEFAULT_CONFIG, &mut context)?;
        for values in [fsst, onpair] {
            let codes = PrimitiveArray::from_iter([0_u32]).into_array();
            let dictionary = DictArray::try_new(codes, values)?.into_array();
            let array_context = ArrayContext::empty();
            let mut bytes = ByteBufferMut::empty();
            for buffer in
                dictionary.serialize(&array_context, &session, &SerializeOptions::default())?
            {
                bytes.extend_from_slice(buffer.as_ref());
            }
            let flat = FlatLayout::new(
                1,
                dictionary.dtype().clone(),
                SegmentId::from(0_u32),
                ReadContext::new(array_context.to_ids()),
            );
            let array = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
            assert_eq!(
                declared_decode_bytes(array, &flat, &session, &DecodeBudget::new(), false)?.0,
                expected
            );
        }
        Ok(())
    }

    #[test]
    fn original_list_backing_counts_nullable_and_unselected_values() -> VortexResult<()> {
        use vortex::array::arrays::ListArray;
        use vortex::array::validity::Validity;
        let session = VortexSession::default();
        let array_context = ArrayContext::empty();
        let elements =
            PrimitiveArray::from_option_iter([Some(1_f32), None, None, Some(2_f32)]).into_array();
        let offsets = PrimitiveArray::from_iter([0_u32, 1, 3, 4]).into_array();
        let list = ListArray::new(elements, offsets, Validity::NonNullable).into_array();
        let mut bytes = ByteBufferMut::empty();
        for buffer in list.serialize(&array_context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            3,
            list.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(array_context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let (_, backing) =
            declared_decode_bytes(serialized, &flat, &session, &DecodeBudget::new(), true)?;
        assert_eq!(backing, 16);
        Ok(())
    }

    #[test]
    fn numeric_pages_count_toward_segment_expansion() -> VortexResult<()> {
        use vortex::encodings::pco::{PcoChunkInfo, PcoPageInfo};
        let metadata = PcoMetadata {
            header: vec![],
            chunks: vec![PcoChunkInfo {
                pages: vec![PcoPageInfo { n_values: 10 }, PcoPageInfo { n_values: 20 }],
            }],
        };
        assert_eq!(
            compressed_bytes("vortex.pco", &metadata.encode_to_vec())?,
            240
        );
        Ok(())
    }

    #[test]
    fn experimental_compressed_wrapper_is_not_admitted() {
        assert!(compressed_bytes("vortex.zstd_buffers", &[]).is_err());
    }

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
