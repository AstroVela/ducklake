//! Bound compressed-array decompression before a layout executes a projection.
//!
//! A selected text budget alone does not bound working memory: compressed
//! frames, numeric pages and shared text dictionaries can be decoded in full
//! even when only a few values are selected. Admit the complete touched segment
//! before handing it to Vortex's projection executor.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message;
use vortex::array::arrays::chunked::ChunkedArrayExt;
use vortex::array::arrays::constant::Constant;
use vortex::array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
use vortex::array::arrays::list::ListArraySlotsExt;
use vortex::array::arrays::listview::ListViewArraySlotsExt;
use vortex::array::arrays::varbin::VarBin;
use vortex::array::arrays::varbinview::BinaryView;
use vortex::array::arrays::{BoolArray, Chunked, FixedSizeList, List, ListView};
use vortex::array::serde::{ArrayChildren, SerializedArray};
use vortex::array::session::ArraySessionExt;
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, IntoArray, VTable, VortexSessionExecute, arrays::PrimitiveArray};
use vortex::dtype::{DType, PType};
use vortex::encodings::alp::{ALP, ALPArrayExt, ALPRD, ALPRDArrayExt};
use vortex::encodings::fastlanes::{
    BitPacked, BitPackedArrayExt, Delta, DeltaArraySlotsExt, RLE, RLEArraySlotsExt, TransposedBool,
    TransposedBoolArrayExt,
};
use vortex::encodings::fsst::{FSST, FSSTArraySlotsExt};
use vortex::encodings::pco::{Pco, PcoMetadata};
use vortex::encodings::sparse::{Sparse, SparseExt};
use vortex::encodings::zstd::{Zstd, ZstdMetadata};
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::file::VortexFile;
use vortex::layout::LayoutRef;
use vortex::layout::layouts::flat::{Flat, FlatLayout};
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex::scalar::{Scalar, ScalarValue};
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
            "DUCKLAKE_SEGMENT_DECODE_BUDGET: segment exceeds its bounded decode/projection limit"
        );
        if bytes != 0 {
            self.remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                    remaining.checked_sub(bytes)
                })
                .map_err(|_| {
                    vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: query exceeds its decode/projection-work limit")
                })?;
        }
        Ok(())
    }
}

fn zstd_frame_bytes(metadata: &ZstdMetadata) -> VortexResult<u64> {
    metadata.frames.iter().try_fold(0_u64, |sum, frame| {
        sum.checked_add(frame.uncompressed_size).ok_or_else(|| {
            vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed frame sizes overflow")
        })
    })
}

fn compressed_bytes(encoding: &str, metadata: &[u8], dtype: Option<&DType>) -> VortexResult<u64> {
    match encoding {
        "vortex.zstd" => zstd_frame_bytes(
            &ZstdMetadata::decode(metadata)
                .map_err(|error| vortex_err!("Invalid Vortex Zstd metadata: {error}"))?,
        ),
        // Pco may decode a complete page even for a small slice. The
        // metadata-only pass uses a lower bound for unknown child types; the
        // array plugin supplies the exact dtype when requesting each child.
        "vortex.pco" => {
            let width = match dtype {
                Some(DType::Primitive(ptype, _)) => ptype.byte_width() as u64,
                _ => 2,
            };
            PcoMetadata::decode(metadata)
                .map_err(|error| vortex_err!("Invalid Vortex Pco metadata: {error}"))?
                .chunks
                .into_iter()
                .flat_map(|chunk| chunk.pages)
                .try_fold(0_u64, |sum, page| {
                    sum.checked_add(u64::from(page.n_values) * width)
                        .ok_or_else(|| {
                            vortex_err!(
                                "DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed page sizes overflow"
                            )
                        })
                })
        }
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
        "DUCKLAKE_SEGMENT_DECODE_BUDGET: segment exceeds its bounded decode/projection limit"
    );
    Ok(bytes)
}

fn sum_integer_lengths<T: Copy + TryInto<u64>>(lengths: &[T]) -> VortexResult<u64> {
    lengths.iter().try_fold(0_u64, |sum, &length| {
        let length = length
            .try_into()
            .map_err(|_| vortex_err!("Invalid compressed Vortex text length"))?;
        add_decode_bytes(sum, length)
    })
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
        sum_integer_lengths(values.as_slice::<P>())
    })
}

// OnPair's compressed-domain filter and canonical decoder widen integer slots
// before processing the text. Other numeric encodings (e.g. FastLanes) are not
// accounted for by frame/page metadata alone. The typed numeric tree below
// already admits canonicalization at the actual slot width; charge a separate
// widened buffer only when its width differs.
fn widened_slot_bytes(slot: &ArrayRef, width: usize) -> VortexResult<u64> {
    let ptype = slot.dtype().as_ptype();
    if ptype.byte_width() == width {
        return Ok(0);
    }
    (slot.len() as u64)
        .checked_mul(width as u64)
        .ok_or_else(|| {
            vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: text intermediate size overflow")
        })
}

fn onpair_work_bytes(array: &ArrayRef) -> VortexResult<u64> {
    let Some(onpair) = array.as_opt::<OnPair>() else {
        return Ok(0);
    };
    let codes = widened_slot_bytes(onpair.codes(), 2)?;
    let dictionary = widened_slot_bytes(onpair.dict_offsets(), 4)?;
    let offsets = widened_slot_bytes(onpair.codes_offsets(), 8)?;
    add_decode_bytes(add_decode_bytes(codes, dictionary)?, offsets)
}

fn text_decode_bytes(
    array: ArrayRef,
    session: &VortexSession,
    mut bytes: u64,
    budget: &DecodeBudget,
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
            bytes = add_decode_bytes(bytes, onpair_work_bytes(&array)?)?;
            // The guard itself performs this operation once. Its complete
            // encoded numeric backing is reserved before the first execute.
            budget.charge(typed_decode_bytes(&lengths, session)?)?;
            bytes = add_decode_bytes(bytes, sum_text_lengths(&lengths, session)?)?;
        }
        stack.extend(array.children_iter().cloned());
    }
    Ok(bytes)
}

fn row_buffer_bytes(rows: u64, width: usize) -> VortexResult<u64> {
    rows.checked_mul(width as u64).ok_or_else(|| {
        vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: decoded row buffer size overflow")
    })
}

// BufferMut grows geometrically: a partial slice or variable-size builder
// can allocate twice the old capacity while the old backing is still live.
// The geometrically increasing capacities sum to at most four times the
// final used payload. Like the other bounds, this counts buffer payload work,
// not the allocator's fixed alignment overhead.
fn growing_buffer_bytes(payload: u64) -> VortexResult<u64> {
    row_buffer_bytes(payload, 4)
}

fn bitmap_bytes(rows: usize) -> u64 {
    (rows as u64).div_ceil(8)
}

// Row masks can cache both indices and contiguous ranges; range vectors
// collected without an exact size hint can reserve up to twice their length.
fn row_mask_workspace(rows: usize) -> VortexResult<u64> {
    row_buffer_bytes(
        rows as u64,
        size_of::<usize>() + 2 * size_of::<(usize, usize)>(),
    )
}

// The Constant plugin decodes a protobuf from buffer zero, then constructs
// the typed scalar. Text has two owned copies; tuple-backed values also own
// protobuf and typed element slots. Reserve these before running the plugin,
// including when it is nested underneath a structural array.
fn constant_deserialize_bytes(dtype: &DType, serialized_len: usize) -> VortexResult<u64> {
    let width = match dtype {
        DType::Null
        | DType::Bool(_)
        | DType::Primitive(..)
        | DType::Decimal(..)
        | DType::Utf8(_)
        | DType::Binary(_) => 2,
        _ => {
            // Each serialized byte can conservatively contribute one nested
            // scalar slot. Include protobuf Vec growth and the typed tuple.
            2 + 2
                * (size_of::<vortex::proto::scalar::ScalarValue>()
                    + size_of::<Option<ScalarValue>>())
        }
    };
    row_buffer_bytes(serialized_len as u64, width)
}

fn leaf_slot_bytes(dtype: &DType, rows: usize) -> VortexResult<u64> {
    match dtype {
        DType::Primitive(ptype, _) => row_buffer_bytes(rows as u64, ptype.byte_width()),
        DType::Decimal(..) => row_buffer_bytes(rows as u64, 32),
        DType::Bool(_) => Ok(bitmap_bytes(rows)),
        DType::Utf8(_) | DType::Binary(_) => row_buffer_bytes(rows as u64, size_of::<BinaryView>()),
        _ => Ok(0),
    }
}

fn scalar_tuple(value: Option<&ScalarValue>) -> &[Option<ScalarValue>] {
    match value {
        Some(ScalarValue::Tuple(values)) => values,
        _ => &[],
    }
}

// A Constant has no array children for the ordinary tree walk, but its
// canonical implementation can still build child slots. ListView shares one
// scalar's components; FixedSizeList replicates them for every logical row.
fn constant_array_bytes(
    dtype: &DType,
    value: Option<&ScalarValue>,
    rows: usize,
) -> VortexResult<u64> {
    let mut bytes = leaf_slot_bytes(dtype, rows)?;
    match dtype {
        DType::Utf8(_) | DType::Binary(_) => {
            let len = match value {
                Some(ScalarValue::Utf8(s)) => s.len(),
                Some(ScalarValue::Binary(b)) => b.len(),
                _ => 0,
            };
            if len >= BinaryView::MAX_INLINED_SIZE {
                bytes = add_decode_bytes(bytes, len as u64)?;
            }
        }
        DType::List(element, _) => {
            let values = scalar_tuple(value);
            bytes = add_decode_bytes(
                bytes,
                row_buffer_bytes(rows as u64, 2 * size_of::<u64>() + 3 * size_of::<usize>())?,
            )?;
            bytes = add_decode_bytes(
                bytes,
                row_buffer_bytes(values.len() as u64, size_of::<Scalar>())?,
            )?;
            for value in values {
                bytes = add_decode_bytes(bytes, constant_array_bytes(element, value.as_ref(), 1)?)?;
            }
        }
        DType::FixedSizeList(element, size, _) => {
            let values = scalar_tuple(value);
            bytes = add_decode_bytes(
                bytes,
                row_buffer_bytes(values.len() as u64, size_of::<Scalar>())?,
            )?;
            let mut one = 0;
            if values.is_empty() {
                one = constant_array_bytes(element, None, *size as usize)?;
            } else {
                for value in values {
                    one = add_decode_bytes(one, constant_array_bytes(element, value.as_ref(), 1)?)?;
                }
            }
            let repeated = one.checked_mul(rows as u64).ok_or_else(|| {
                vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: constant list size overflow")
            })?;
            bytes = add_decode_bytes(bytes, repeated)?;
        }
        DType::Struct(fields, _) => {
            let values = scalar_tuple(value);
            for (index, field) in fields.fields().enumerate() {
                let child = values.get(index).and_then(Option::as_ref);
                bytes = add_decode_bytes(bytes, constant_array_bytes(&field, child, rows)?)?;
            }
        }
        DType::Map(map, nullability) => {
            let dtype = DType::List(Arc::new(map.entries_dtype()), *nullability);
            bytes = add_decode_bytes(bytes, constant_array_bytes(&dtype, value, rows)?)?;
        }
        DType::Extension(ext) => {
            bytes = add_decode_bytes(
                bytes,
                constant_array_bytes(ext.storage_dtype(), value, rows)?,
            )?;
        }
        DType::Union(variants, _) => {
            // Union canonicalization creates tags/offsets and the selected
            // child values. Charge a conservative full-size selected child.
            bytes = add_decode_bytes(bytes, row_buffer_bytes(rows as u64, size_of::<u64>() + 1)?)?;
            if let Some(ScalarValue::Union(union)) = value {
                let field = variants
                    .tag_to_child_index(union.type_id())
                    .and_then(|index| variants.variant_by_index(index))
                    .ok_or_else(|| vortex_err!("Invalid constant union type ID"))?;
                bytes = add_decode_bytes(
                    bytes,
                    constant_array_bytes(&field, union.child_value(), rows)?,
                )?;
            }
        }
        DType::Variant(_) => {
            if let Some(ScalarValue::Variant(scalar)) = value {
                bytes = add_decode_bytes(
                    bytes,
                    constant_array_bytes(scalar.dtype(), scalar.value(), rows)?,
                )?;
            }
        }
        _ => {}
    }
    // When a tuple-backed constant is reconstructed by an element builder,
    // nullable component slots can allocate a bitmap before normalization.
    if dtype.is_nullable() && !matches!(dtype, DType::Null) {
        bytes = add_decode_bytes(bytes, bitmap_bytes(rows))?;
    }
    Ok(bytes)
}

// A copying List or FixedSizeList filter expands the row mask across the
// *original* element backing before Vortex gathers the selected components.
// Reserve both the expanded bitmap and the possible gather. The pinned
// fixed-width filter may also cache selected indices in its sparse branch.
fn component_filter_bytes(elements: &ArrayRef, list_rows: usize) -> VortexResult<u64> {
    let rows = elements.len();
    let mut bytes = bitmap_bytes(rows);
    let gathered = leaf_slot_bytes(elements.dtype(), rows)?;
    let mut selection = 0;
    if let DType::Primitive(ptype, _) = elements.dtype() {
        let width = ptype.byte_width();
        // 2/4-byte records use byte-compress at density >= 1/2. Larger
        // records use the generic indices branch below 4/5 density.
        let sparse = match width {
            0 | 1 => 0,
            2 | 4 => rows.div_ceil(2),
            _ => rows - rows / 5,
        };
        selection = row_buffer_bytes(sparse as u64, width + size_of::<usize>())?;
    }
    // Dense masks gather at most the full element slots. Sparse masks can
    // allocate an index for every selected slot as well as its copied value.
    bytes = add_decode_bytes(bytes, gathered.max(selection))?;
    bytes = add_decode_bytes(
        bytes,
        row_buffer_bytes(list_rows as u64, 2 * size_of::<(usize, usize)>())?,
    )?;
    if matches!(elements.validity()?, Validity::Array(_)) {
        bytes = add_decode_bytes(bytes, bitmap_bytes(rows))?;
        // Nullable component filtering can also request the mask's indices.
        bytes = add_decode_bytes(
            bytes,
            row_buffer_bytes(rows.div_ceil(20) as u64, size_of::<usize>())?,
        )?;
    }
    Ok(bytes)
}

fn chunked_filter_work_bytes(array: &ArrayRef) -> VortexResult<u64> {
    let Some(chunked) = array.as_opt::<Chunked>() else {
        return Ok(0);
    };
    let rows = array.len();
    let chunks = chunked.nchunks();
    // Chunked dispatches before its primitive children. Below 80% density,
    // it materializes a global usize index per selected component and one
    // reusable u64 scratch array. The pinned clone copies its *capacity*,
    // not its length, for every touched chunk; clear retains the high-water
    // mark even when later chunks select only a handful of rows.
    let selected = rows - rows / 5;
    let largest_chunk = chunked
        .iter_chunks()
        .map(|chunk| chunk.len())
        .max()
        .unwrap_or(0);
    let nonempty_chunks = chunked.non_empty_chunks().count();
    let scratch_slots = largest_chunk.min(selected);
    // Scratch grows in physical chunk order. A large late chunk cannot
    // retroactively grow clones made for earlier small chunks. Each touched
    // chunk contributes at most one clone; the largest possible subset of
    // these monotone prefix bounds is the suffix of min(nonempty, selected).
    let first_charged = nonempty_chunks.saturating_sub(selected);
    let mut high_water = chunks as u64;
    let mut clone_slots = 0_u64;
    for (index, chunk) in chunked.non_empty_chunks().enumerate() {
        let chunk_slots = chunk.len().min(selected);
        high_water = high_water.max(row_buffer_bytes(chunk_slots as u64, 2)?);
        if index >= first_charged {
            clone_slots = clone_slots.checked_add(high_water).ok_or_else(|| {
                vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: chunk clone capacity overflow")
            })?;
        }
    }
    let scratch = growing_buffer_bytes(row_buffer_bytes(
        chunks.max(scratch_slots) as u64,
        size_of::<u64>(),
    )?)?;
    let sparse = add_decode_bytes(
        row_buffer_bytes(selected as u64, size_of::<usize>())?,
        row_buffer_bytes(clone_slots, size_of::<u64>())?,
    )?;
    let sparse = add_decode_bytes(sparse, scratch)?;
    // At >=80% density, there can be at most one range per excluded slot
    // plus the last range; splits at chunk boundaries add at most one per
    // chunk. Both the original and per-chunk vectors can grow geometrically.
    let ranges = rows
        .div_ceil(5)
        .checked_add(chunks)
        .and_then(|v| v.checked_add(1))
        .ok_or_else(|| {
            vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: chunk selection size overflow")
        })?;
    let dense = add_decode_bytes(
        row_buffer_bytes(ranges as u64, 4 * size_of::<(usize, usize)>())?,
        bitmap_bytes(rows),
    )?;
    let descriptors = row_buffer_bytes(
        chunks as u64,
        size_of::<ArrayRef>() + 5 * size_of::<usize>(),
    )?;
    add_decode_bytes(sparse.max(dense), descriptors)
}

fn list_projection_bytes(array: &ArrayRef) -> VortexResult<u64> {
    let rows = array.len();
    let rows_u64 = rows as u64;
    let row_indices = size_of::<usize>() + 2 * size_of::<(usize, usize)>();
    let mut bytes = if let Some(list) = array.as_opt::<List>() {
        // Filter allocates new offsets; converting the result to a ListView
        // can reset offsets and construct the sizes separately. The selected
        // vector decoder also collects usize offsets and ordered ranges.
        let width = list.offsets().dtype().as_ptype().byte_width();
        let offsets = rows_u64
            .checked_add(1)
            .ok_or_else(|| vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: list offsets overflow"))?;
        let mut bytes = row_buffer_bytes(offsets, 2 * width)?;
        bytes = add_decode_bytes(
            bytes,
            row_buffer_bytes(rows_u64, width + row_indices + 3 * size_of::<usize>())?,
        )?;
        add_decode_bytes(bytes, component_filter_bytes(list.elements(), rows)?)?
    } else if let Some(view) = array.as_opt::<ListView>() {
        // A ListView filter shares elements, but it copies the filtered
        // offset and size slots. The same direct selected decoder consumes them.
        row_buffer_bytes(
            rows_u64,
            view.offsets().dtype().as_ptype().byte_width()
                + view.sizes().dtype().as_ptype().byte_width()
                + row_indices
                + 3 * size_of::<usize>(),
        )?
    } else if let Some(list) = array.as_opt::<FixedSizeList>() {
        add_decode_bytes(
            row_buffer_bytes(rows_u64, row_indices)?,
            component_filter_bytes(list.elements(), rows)?,
        )?
    } else {
        return Ok(0);
    };
    if matches!(array.validity()?, Validity::Array(_)) {
        bytes = add_decode_bytes(bytes, bitmap_bytes(rows))?;
    }
    Ok(bytes)
}

// Offset-backed filters can copy text before the ranked views are available.
// They copy the selected values, offsets and validity rather than sharing
// views of their backing. Admit those buffers for raw text and codec slots.
fn offset_copy_bytes(array: &ArrayRef, payload: u64, offset_width: usize) -> VortexResult<u64> {
    let rows = array.len() as u64;
    let offsets = rows
        .checked_add(1)
        .ok_or_else(|| vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: text offset count overflow"))?;
    let mut bytes = add_decode_bytes(
        growing_buffer_bytes(payload)?,
        row_buffer_bytes(offsets, offset_width)?,
    )?;
    bytes = add_decode_bytes(bytes, row_mask_workspace(array.len())?)?;
    if matches!(array.validity()?, Validity::Array(_)) {
        bytes = add_decode_bytes(bytes, bitmap_bytes(array.len()))?;
    }
    Ok(bytes)
}

fn varbin_projection_bytes(array: &ArrayRef) -> VortexResult<u64> {
    let Some(varbin) = array.as_opt::<VarBin>() else {
        return Ok(0);
    };
    let bytes = offset_copy_bytes(array, varbin.bytes().len() as u64, size_of::<u64>())?;
    add_decode_bytes(
        bytes,
        row_buffer_bytes(array.len() as u64, size_of::<BinaryView>())?,
    )
}

fn text_codec_filter_bytes(array: &ArrayRef) -> VortexResult<u64> {
    use vortex::array::arrays::Dict;
    use vortex::array::arrays::dict::DictArraySlotsExt;

    if let Some(dict) = array.as_opt::<Dict>()
        && dict.values().as_opt::<FSST>().is_some()
    {
        // A ranked FSST gather sorts (code, row) pairs and builds compact
        // u32 indices. Its unique indices and ranges fit the FSST child's
        // existing row-mask workspace. Reserve both selection bitmaps here.
        let rows = array.len();
        let slots = row_buffer_bytes(rows as u64, size_of::<(usize, usize)>() + size_of::<u32>())?;
        return add_decode_bytes(
            add_decode_bytes(slots, bitmap_bytes(rows))?,
            bitmap_bytes(dict.values().len()),
        );
    }
    if let Some(fsst) = array.as_opt::<FSST>() {
        // FSST reconstructs a VarBin over its raw codes buffer (not a child)
        // and filters that before producing the decoded text views.
        let bytes = offset_copy_bytes(array, fsst.codes_bytes().len() as u64, size_of::<u64>())?;
        return add_decode_bytes(
            bytes,
            row_buffer_bytes(
                array.len() as u64,
                fsst.uncompressed_lengths().dtype().as_ptype().byte_width(),
            )?,
        );
    }
    if let Some(onpair) = array.as_opt::<OnPair>() {
        // OnPair constructs a temporary List over its codes. Use the same
        // expansion, gather and sparse component-index accounting as vectors.
        let codes = onpair.codes();
        let mut bytes = offset_copy_bytes(
            array,
            0,
            onpair.codes_offsets().dtype().as_ptype().byte_width(),
        )?;
        bytes = add_decode_bytes(bytes, component_filter_bytes(codes, array.len())?)?;
        return add_decode_bytes(
            bytes,
            row_buffer_bytes(
                array.len() as u64,
                onpair
                    .uncompressed_lengths()
                    .dtype()
                    .as_ptype()
                    .byte_width(),
            )?,
        );
    }
    Ok(0)
}

fn patch_filter_work_bytes(array: &ArrayRef) -> VortexResult<u64> {
    // These codecs share Patches::filter. Even a sparse patch array can
    // reserve mask indices and two result index vectors for the complete
    // selected component mask, independently of its number of patches.
    let patches = if let Some(alp) = array.as_opt::<ALP>() {
        alp.patches()
    } else if let Some(alprd) = array.as_opt::<ALPRD>() {
        alprd.left_parts_patches()
    } else if let Some(packed) = array.as_opt::<BitPacked>() {
        packed.patches()
    } else {
        array.as_opt::<Sparse>().map(|sparse| sparse.patches())
    };
    let Some(patches) = patches else {
        return Ok(0);
    };
    let mut bytes = row_buffer_bytes(
        array.len() as u64,
        size_of::<u64>() + 2 * size_of::<usize>(),
    )?;
    // The selected patch values themselves are gathered through a second
    // mask. Reserve their bitmap and result slots separately.
    let values = patches.values();
    bytes = add_decode_bytes(bytes, bitmap_bytes(values.len()))?;
    let slots = match values.dtype() {
        DType::Primitive(ptype, _) => row_buffer_bytes(values.len() as u64, ptype.byte_width())?,
        DType::Bool(_) => bitmap_bytes(values.len()),
        DType::Utf8(_) | DType::Binary(_) => {
            row_buffer_bytes(values.len() as u64, size_of::<BinaryView>())?
        }
        _ => 0,
    };
    bytes = add_decode_bytes(bytes, slots)?;
    if matches!(values.validity()?, Validity::Array(_)) {
        bytes = add_decode_bytes(bytes, bitmap_bytes(values.len()))?;
    }
    Ok(bytes)
}

// Zstd's text frames contain length-prefixed bytes, not canonical views.
// Reconstructing the complete touched frames creates one view per valid
// value. Mixed validity also constructs dense views and valid-row indices.
fn zstd_text_row_bytes(array: &ArrayRef, metadata: &ZstdMetadata) -> VortexResult<u64> {
    let frame_rows = metadata.frames.iter().try_fold(0_u64, |sum, frame| {
        // When no count is declared, each stored value occupies at least one
        // u32 length prefix. Bound the complete frame without decoding it.
        let rows = if frame.n_values == 0 {
            frame.uncompressed_size / size_of::<u32>() as u64
        } else {
            frame.n_values
        };
        sum.checked_add(rows).ok_or_else(|| {
            vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: compressed text row count overflow")
        })
    })?;
    // walk_views starts with an empty BufferMut and appends each frame's
    // string views; reserve cumulative growth, separately from dense validity.
    let mut bytes = growing_buffer_bytes(row_buffer_bytes(frame_rows, size_of::<BinaryView>())?)?;
    let rows = array.len() as u64;
    let validity = array.validity()?;
    if matches!(validity, Validity::Array(_) | Validity::AllInvalid) {
        bytes = add_decode_bytes(bytes, row_buffer_bytes(rows, size_of::<BinaryView>())?)?;
    }
    if matches!(validity, Validity::Array(_)) {
        bytes = add_decode_bytes(
            bytes,
            row_buffer_bytes(frame_rows.min(rows), size_of::<usize>())?,
        )?;
    }
    Ok(bytes)
}

// Encoded children may be materialized in full (e.g. a dictionary's values
// before take). Admit numeric output and compressed text row buffers as well
// as the codec payload. Plain primitive/view buffers reside in the segment.
fn typed_decode_bytes(array: &ArrayRef, session: &VortexSession) -> VortexResult<u64> {
    if let Some(constant) = array.as_opt::<Constant>() {
        let scalar = constant.scalar();
        return constant_array_bytes(scalar.dtype(), scalar.value(), array.len());
    }
    let mut bytes = 0;
    let encoding = array.encoding_id();
    let is_text = matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_));
    if let Some(zstd) = array.as_opt::<Zstd>() {
        let metadata = <Zstd as VTable>::serialize(zstd, session)?
            .ok_or_else(|| vortex_err!("Missing Vortex Zstd frame metadata"))?;
        let metadata = ZstdMetadata::decode(metadata.as_slice())
            .map_err(|error| vortex_err!("Invalid Vortex Zstd metadata: {error}"))?;
        bytes = add_decode_bytes(bytes, zstd_frame_bytes(&metadata)?)?;
        if is_text {
            bytes = add_decode_bytes(bytes, zstd_text_row_bytes(array, &metadata)?)?;
        }
    } else if is_text && !matches!(encoding.as_ref(), "vortex.varbin" | "vortex.varbinview") {
        // FSST and OnPair canonicalize through build_views; encoded wrappers
        // such as Dict can also materialize their own result views.
        bytes = add_decode_bytes(
            bytes,
            row_buffer_bytes(array.len() as u64, size_of::<BinaryView>())?,
        )?;
    }
    if matches!(array.dtype(), DType::Bool(_)) && encoding.as_ref() != "vortex.bool" {
        // Encoded validity is itself data. TransposedBool writes the whole
        // padded backing bitmap before returning its logical slice.
        let rows = array
            .as_opt::<TransposedBool>()
            .map_or(array.len(), |bits| bits.transposed().len());
        bytes = add_decode_bytes(bytes, bitmap_bytes(rows))?;
    }
    if matches!(encoding.as_ref(), "vortex.runend" | "fastlanes.bitpacked")
        && matches!(array.dtype(), DType::Primitive(..) | DType::Bool(_))
        && matches!(array.validity()?, Validity::Array(_))
    {
        // Mixed-null RunEnd expands its run validity and BitPacked copies its
        // input mask into the result builder. Both allocate a distinct bitmap.
        bytes = add_decode_bytes(bytes, bitmap_bytes(array.len()))?;
    }
    bytes = add_decode_bytes(bytes, varbin_projection_bytes(array)?)?;
    bytes = add_decode_bytes(bytes, text_codec_filter_bytes(array)?)?;
    bytes = add_decode_bytes(bytes, patch_filter_work_bytes(array)?)?;
    bytes = add_decode_bytes(bytes, chunked_filter_work_bytes(array)?)?;
    bytes = add_decode_bytes(bytes, list_projection_bytes(array)?)?;
    if let DType::Primitive(ptype, _) = array.dtype() {
        let logical = (array.len() as u64)
            .checked_mul(ptype.byte_width() as u64)
            .ok_or_else(|| {
                vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: numeric buffer size overflow")
            })?;
        // Pco and Zstd encode only valid primitive values. A nullable decoder
        // can retain those values while also constructing the dense row slots.
        let nullable_expansion = matches!(encoding.as_ref(), "vortex.pco" | "vortex.zstd")
            && matches!(array.validity()?, Validity::AllInvalid | Validity::Array(_));
        if encoding.as_ref() == "vortex.zstd" {
            if nullable_expansion {
                bytes = add_decode_bytes(bytes, logical)?;
            }
        } else if encoding.as_ref() != "vortex.primitive" {
            let own = if let Some(pco) = array.as_opt::<Pco>() {
                let metadata = <Pco as VTable>::serialize(pco, session)?
                    .ok_or_else(|| vortex_err!("Missing Vortex Pco page metadata"))?;
                let pages = compressed_bytes("vortex.pco", &metadata, Some(array.dtype()))?;
                // The pinned page decoder starts with the logical slice's
                // capacity and appends complete boundary pages. Reserve
                // growth for reader-generated slices as well as serialized ones.
                let page_work = growing_buffer_bytes(pages)?;
                if nullable_expansion {
                    add_decode_bytes(logical, page_work)?
                } else {
                    logical.max(page_work)
                }
            } else if let Some(rle) = array.as_opt::<RLE>() {
                // FastLanes RLE writes complete 1024-value chunks and
                // collects their offsets into a new u64 vector.
                let padded =
                    row_buffer_bytes(rle.indices().len() as u64, ptype.byte_width())?.max(logical);
                let offsets =
                    row_buffer_bytes(rle.values_idx_offsets().len() as u64, size_of::<u64>())?;
                add_decode_bytes(padded, offsets)?
            } else if let Some(delta) = array.as_opt::<Delta>() {
                // Delta likewise decodes its full padded deltas backing.
                row_buffer_bytes(delta.deltas().len() as u64, ptype.byte_width())?.max(logical)
            } else {
                logical
            };
            bytes = add_decode_bytes(bytes, own)?;
        }
    }
    for child in array.children_iter() {
        bytes = add_decode_bytes(bytes, typed_decode_bytes(child, session)?)?;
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

// These are the child slots that the pinned Vortex deserializers may
// execute while reconstructing an array. A value payload is only admitted
// for the subsequent projection; shape validation is actual preflight work.
fn validation_child(
    encoding: &str,
    buffers: usize,
    index: usize,
    parent_dtype: &DType,
    dtype: &DType,
) -> bool {
    let patch_conversion = vortex::array::arrays::patched::use_experimental_patches();
    match encoding {
        "vortex.list" => index == 1,
        "vortex.listview" => index == 1 || index == 2,
        "vortex.varbin" => {
            index == 0
                || (index == 1
                    && matches!(parent_dtype, DType::Utf8(_))
                    && matches!(dtype, DType::Bool(_)))
        }
        "vortex.chunked" | "vortex.runend" | "vortex.sparse" => index == 0,
        "vortex.fsst" => (buffers == 3 && index == 1) || (buffers == 2 && index == 0),
        "vortex.alp" => index == 1 || (patch_conversion && index == 2),
        "vortex.alprd" => index == 2,
        "fastlanes.bitpacked" => {
            // A patchless BitPacked node may instead have a boolean validity child.
            matches!(dtype, DType::Primitive(_, _))
                && (index == 0 || (patch_conversion && index == 1))
        }
        _ => false,
    }
}

// The real FlatReader deserializes the original encoded segment again.
// Account for its validators independently of the projection executor, which
// still holds the encoded children. List checks sortedness and extrema;
// FSST checks its last offset in both deserialize and validate; RunEnd may
// inspect both endpoints. Upper bounds allow complete numeric page decoding.
fn reader_validation_passes(encoding: &str, parent_dtype: &DType, index: usize) -> u64 {
    match encoding {
        "vortex.list" | "vortex.fsst" | "vortex.runend" => 2,
        // Binary VarBin itself has no UTF-8 validation; legacy FSST's
        // enclosing validator accounts for its original offsets separately.
        "vortex.varbin" if !matches!(parent_dtype, DType::Utf8(_)) => 0,
        "vortex.alp"
            if index == 1 && vortex::array::arrays::patched::use_experimental_patches() =>
        {
            2
        }
        "fastlanes.bitpacked"
            if index == 0 && vortex::array::arrays::patched::use_experimental_patches() =>
        {
            2
        }
        _ => 1,
    }
}

// Projection also retains the original encoded shapes. A scalar boundary
// lookup can decompress a whole numeric page just like a full execute. Bound
// the largest attached B/F projection path, including range slicing, rather
// than charging only one canonicalization of each original child.
fn boundary_search_passes(child_len: usize) -> u64 {
    if child_len == 0 {
        return 1;
    }
    let log = usize::BITS - (child_len - 1).leading_zeros();
    // Two boundary searches, each with a possible exact-hit refinement,
    // plus the full shape execution used by filter/take.
    4 * (u64::from(log) + 1) + 1
}

fn reader_projection_passes(
    encoding: &str,
    buffers: usize,
    index: usize,
    dtype: &DType,
    child_len: usize,
) -> u64 {
    let externalized_patches = vortex::array::arrays::patched::use_experimental_patches();
    match encoding {
        // F's width preflight and the shared B/F selected-vector path read
        // the original List shape for filtering, range slicing and decoding.
        // Allow the complete original shape on each such operation.
        "vortex.list" if index == 1 => 9,
        // B/F validate sizes and referenced bounds, then decode selected
        // ranges directly using the retained ListView shape.
        "vortex.listview" if index == 1 || index == 2 => 4,
        // Both endpoints of the codes' sliced_bytes are independent reads.
        "vortex.fsst" if (buffers == 3 && index == 1) || (buffers == 2 && index == 0) => 2,
        // OnPair canonicalization looks up both boundaries. Its List filter
        // can first materialize all offsets and then read those endpoints.
        "vortex.onpair" if index == 2 => 3,
        // Locate frames/pages using the original validity, reconstruct the
        // dense output with its slice, and consume that retained mask once
        // more during materialization.
        "vortex.pco" | "vortex.zstd" if index == 0 && matches!(dtype, DType::Bool(_)) => 3,
        // Both run ends and ordinary patch indices resolve range boundaries
        // by point lookup. The optional per-chunk patch offsets have a fixed
        // number of boundary reads plus one bulk execution.
        "vortex.runend" | "vortex.sparse" if index == 0 => boundary_search_passes(child_len),
        "vortex.alp" if index == 1 && !externalized_patches => boundary_search_passes(child_len),
        "vortex.alp" if index == 3 && !externalized_patches => 9,
        "vortex.alprd" if index == 2 => boundary_search_passes(child_len),
        "fastlanes.bitpacked"
            if !externalized_patches && matches!(dtype, DType::Primitive(..)) && index == 0 =>
        {
            boundary_search_passes(child_len)
        }
        "fastlanes.bitpacked"
            if !externalized_patches && matches!(dtype, DType::Primitive(..)) && index == 2 =>
        {
            9
        }
        // A transposed Patched scalar locates its lane with two offsets;
        // the patch indices within that lane are materialized once.
        "vortex.patched" if index == 1 => 3,
        _ => 1,
    }
}

// Vortex's serialized nodes don't store their own lengths or dtypes. Its
// public ArrayChildren interface carries both, exactly as selected by the
// encoding plugin. Interpose there rather than guessing metadata slot widths
// or charging after a parent has already executed its children.
struct InspectionDecoder<'a> {
    context: &'a ReadContext,
    session: &'a VortexSession,
    budget: &'a DecodeBudget,
    validation_bytes: Cell<u64>,
    declared_bytes: Cell<u64>,
    replaced_bytes: Cell<u64>,
    reader_validation_bytes: Cell<u64>,
    reader_projection_bytes: Cell<u64>,
}

impl InspectionDecoder<'_> {
    fn decode(&self, array: &SerializedArray, dtype: &DType, len: usize) -> VortexResult<ArrayRef> {
        let encoding = self
            .context
            .resolve(array.encoding_id())
            .ok_or_else(|| vortex_err!("Unknown Vortex array encoding"))?;
        let declared = compressed_bytes(encoding.as_ref(), array.metadata(), Some(dtype))?;
        self.declared_bytes
            .set(add_decode_bytes(self.declared_bytes.get(), declared)?);
        if encoding.as_ref() == "vortex.constant" {
            vortex_ensure!(
                array.nbuffers() == 1,
                "Invalid Vortex constant scalar buffer"
            );
            let bytes = constant_deserialize_bytes(dtype, array.buffer(0)?.len())?;
            self.reserve_validation_bytes(bytes)?;
            self.reader_validation_bytes
                .set(add_decode_bytes(self.reader_validation_bytes.get(), bytes)?);
        }
        if encoding.as_ref() == "vortex.chunked" {
            // Both deserializers collect a new usize boundary vector even
            // when the serialized offsets are already primitive. Searches
            // then reuse this vector rather than repeatedly decoding it.
            let bytes = row_buffer_bytes(array.nchildren() as u64, size_of::<usize>())?;
            self.reserve_validation_bytes(bytes)?;
            self.reader_validation_bytes
                .set(add_decode_bytes(self.reader_validation_bytes.get(), bytes)?);
        }
        let plugin = self
            .session
            .arrays()
            .registry()
            .get(&encoding)
            .ok_or_else(|| vortex_err!("Unknown Vortex array encoding {encoding}"))?;
        let buffers = (0..array.nbuffers())
            .map(|index| array.buffer(index))
            .collect::<VortexResult<Vec<_>>>()?;
        let children = InspectionChildren {
            parent: array,
            parent_dtype: dtype,
            encoding: encoding.as_ref(),
            decoder: self,
        };
        // This is a throwaway typed tree for admission, not the query's data
        // result. The real Vortex reader populates its own serialized stats.
        let decoded = plugin.deserialize(
            dtype,
            len,
            array.metadata(),
            &buffers,
            &children,
            self.session,
        )?;
        vortex_ensure!(
            decoded.dtype() == dtype
                && decoded.len() == len
                && plugin.is_supported_encoding(&decoded.encoding_id()),
            "Invalid typed Vortex inspection array"
        );
        Ok(decoded)
    }

    fn reserve_validation(&self, array: &ArrayRef) -> VortexResult<u64> {
        let bytes = typed_decode_bytes(array, self.session)?;
        self.reserve_validation_bytes(bytes)?;
        Ok(bytes)
    }

    fn reserve_validation_bytes(&self, bytes: u64) -> VortexResult<()> {
        let total = add_decode_bytes(self.validation_bytes.get(), bytes)?;
        self.budget.charge(bytes)?;
        self.validation_bytes.set(total);
        Ok(())
    }
}

struct InspectionChildren<'a, 'b> {
    parent: &'a SerializedArray,
    parent_dtype: &'a DType,
    encoding: &'a str,
    decoder: &'a InspectionDecoder<'b>,
}

impl ArrayChildren for InspectionChildren<'_, '_> {
    fn get(&self, index: usize, dtype: &DType, len: usize) -> VortexResult<ArrayRef> {
        vortex_ensure!(index < self.len(), "Invalid Vortex array child index");
        let replaced_before = self.decoder.replaced_bytes.get();
        let projection_before = self.decoder.reader_projection_bytes.get();
        let child = self.decoder.decode(&self.parent.child(index), dtype, len)?;
        let validates = validation_child(
            self.encoding,
            self.parent.nbuffers(),
            index,
            self.parent_dtype,
            dtype,
        );
        let projection_passes =
            reader_projection_passes(self.encoding, self.parent.nbuffers(), index, dtype, len);
        if validates || projection_passes > 1 {
            // The parent has not received the child yet and thus cannot run
            // its validator until the complete numeric backing is admitted.
            let bytes = if validates {
                self.decoder.reserve_validation(&child)?
            } else {
                typed_decode_bytes(&child, self.decoder.session)?
            };
            // A child can contain a shape already canonicalized by its own
            // decoder (e.g. the VarBin codes in legacy FSST). The real reader
            // receives that original encoded subtree, not our primitive view.
            let original =
                add_decode_bytes(bytes, self.decoder.replaced_bytes.get() - replaced_before)?;
            // A parent scalar read of a cascaded shape can trigger the
            // child's own searches (e.g. RunEnd-valued List offsets).
            let original_work = add_decode_bytes(
                original,
                self.decoder.reader_projection_bytes.get() - projection_before,
            )?;
            if validates {
                let real_work = original_work
                    .checked_mul(reader_validation_passes(
                        self.encoding,
                        self.parent_dtype,
                        index,
                    ))
                    .ok_or_else(|| {
                        vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: validation sizes overflow")
                    })?;
                self.decoder.reader_validation_bytes.set(add_decode_bytes(
                    self.decoder.reader_validation_bytes.get(),
                    real_work,
                )?);
            }
            let extra_work = original_work
                .checked_mul(projection_passes - 1)
                .ok_or_else(|| {
                    vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: projection sizes overflow")
                })?;
            self.decoder.reader_projection_bytes.set(add_decode_bytes(
                self.decoder.reader_projection_bytes.get(),
                extra_work,
            )?);
            if validates && bytes != 0 && matches!(dtype, DType::Primitive(_, _) | DType::Bool(_)) {
                // Reuse one admitted primitive shape for all inspection
                // validation operations, including repeated scalar reads of
                // compressed offsets. Retain its original projection charge.
                self.decoder
                    .replaced_bytes
                    .set(add_decode_bytes(self.decoder.replaced_bytes.get(), bytes)?);
                let mut ctx = self.decoder.session.create_execution_ctx();
                return if matches!(dtype, DType::Bool(_)) {
                    Ok(child.execute::<BoolArray>(&mut ctx)?.into_array())
                } else {
                    Ok(child.execute::<PrimitiveArray>(&mut ctx)?.into_array())
                };
            }
        }
        Ok(child)
    }

    fn len(&self) -> usize {
        self.parent.nchildren()
    }
}

fn declared_decode_bytes(
    array: SerializedArray,
    flat: &FlatLayout,
    session: &VortexSession,
    budget: &DecodeBudget,
    inspect_vector: bool,
) -> VortexResult<(u64, usize)> {
    let context: &ReadContext = flat.array_ctx();
    let mut stack = vec![(array.clone(), true)];
    let mut lower = 0_u64;
    let mut compressed_text = false;
    let mut needs_typed = inspect_vector;
    while let Some((array, root)) = stack.pop() {
        let dtype = root.then(|| flat.dtype());
        let encoding = context
            .resolve(array.encoding_id())
            .ok_or_else(|| vortex_err!("Unknown Vortex array encoding"))?;
        let declared = compressed_bytes(encoding.as_ref(), array.metadata(), dtype)?;
        lower = add_decode_bytes(lower, declared)?;
        compressed_text |= matches!(encoding.as_ref(), "vortex.fsst" | "vortex.onpair");
        // Flat primitive/view buffers need no additional pass on their own.
        // List shapes are different: ordinary filters can allocate new
        // components even when every child is uncompressed.
        // Even a top-level Zstd text segment needs its typed row/validity
        // inventory, in addition to the frame's declared byte size.
        needs_typed |= encoding.as_ref() == "vortex.zstd";
        needs_typed |= !matches!(
            encoding.as_ref(),
            "vortex.primitive"
                | "vortex.bool"
                | "vortex.null"
                | "vortex.struct"
                | "vortex.varbinview"
                | "vortex.zstd"
        );
        for index in 0..array.nchildren() {
            stack.push((array.child(index), false));
        }
    }
    if !needs_typed {
        return Ok((lower, 0));
    }
    let length = usize::try_from(flat.row_count())
        .map_err(|_| vortex_err!("Invalid Vortex flat segment length"))?;
    let decoder = InspectionDecoder {
        context,
        session,
        budget,
        validation_bytes: Cell::new(0),
        declared_bytes: Cell::new(0),
        replaced_bytes: Cell::new(0),
        reader_validation_bytes: Cell::new(0),
        reader_projection_bytes: Cell::new(0),
    };
    let decoded = decoder.decode(&array, flat.dtype(), length)?;
    // The plugin gave every child its actual dtype/length. All projection
    // payloads are admitted at that width before returning the segment, plus
    // the extra original shape work performed by the real pinned reader.
    let mut bytes = add_decode_bytes(
        typed_decode_bytes(&decoded, session)?,
        decoder.replaced_bytes.get(),
    )?
    .max(decoder.declared_bytes.get())
    .max(lower);
    bytes = add_decode_bytes(bytes, decoder.reader_validation_bytes.get())?;
    bytes = add_decode_bytes(bytes, decoder.reader_projection_bytes.get())?;
    let backing = if inspect_vector {
        vector_backing_bytes(&decoded)?
    } else {
        0
    };
    if compressed_text {
        bytes = text_decode_bytes(decoded, session, bytes, budget)?;
    }
    Ok((bytes, backing))
}

// The layout reader can copy even uncompressed slots and produce expression
// results outside an array encoding. Keep the conservative u64 length
// allowance for text. A decomposed Dict reconstructs its result from
// independent values and codes leaves. Bill this work in the same admission
// as the corresponding flat array, before the reader receives the segment.
fn layout_projection_slots(dtype: &DType, rows: usize) -> VortexResult<u64> {
    let mut bytes = leaf_slot_bytes(dtype, rows)?;
    match dtype {
        DType::Utf8(_) | DType::Binary(_) => {
            bytes = add_decode_bytes(bytes, row_buffer_bytes(rows as u64, size_of::<u64>())?)?;
        }
        DType::List(..) | DType::Map(..) => {
            // Filter/take shape slots plus the list-length projection.
            bytes = add_decode_bytes(bytes, row_buffer_bytes(rows as u64, 3 * size_of::<u64>())?)?;
        }
        DType::FixedSizeList(element, size, _) => {
            let components = rows.checked_mul(*size as usize).ok_or_else(|| {
                vortex_err!("DUCKLAKE_SEGMENT_DECODE_BUDGET: fixed list projection overflow")
            })?;
            bytes = add_decode_bytes(bytes, layout_projection_slots(element, components)?)?;
        }
        DType::Struct(fields, _) => {
            for field in fields.fields() {
                bytes = add_decode_bytes(bytes, layout_projection_slots(&field, rows)?)?;
            }
        }
        DType::Extension(ext) => {
            bytes = add_decode_bytes(bytes, layout_projection_slots(ext.storage_dtype(), rows)?)?;
        }
        DType::Union(..) => {
            bytes = add_decode_bytes(bytes, row_buffer_bytes(rows as u64, size_of::<u64>() + 1)?)?;
        }
        _ => {}
    }
    if dtype.is_nullable() && !matches!(dtype, DType::Null) {
        bytes = add_decode_bytes(bytes, bitmap_bytes(rows))?;
    }
    Ok(bytes)
}

fn layout_projection_bytes(dtype: &DType, rows: usize) -> VortexResult<u64> {
    let bytes = add_decode_bytes(
        layout_projection_slots(dtype, rows)?,
        row_mask_workspace(rows)?,
    )?;
    add_decode_bytes(bytes, 3 * bitmap_bytes(rows))
}

#[derive(Clone)]
struct FlatAdmission {
    flat: FlatLayout,
    projection_bytes: u64,
}

fn collect_flat_admissions(
    root: &LayoutRef,
) -> VortexResult<BTreeMap<SegmentId, Vec<FlatAdmission>>> {
    // Dictionary result work follows the codes' row-aligned subtree. The
    // values subtree also has its own complete per-leaf projection budget:
    // DictReader evaluates pushed-down text expressions on *all* values.
    let mut stack = vec![(root.clone(), Vec::<DType>::new())];
    let mut layouts = BTreeMap::<SegmentId, Vec<FlatAdmission>>::new();
    while let Some((layout, mut dict_outputs)) = stack.pop() {
        let encoding = layout.encoding_id();
        if encoding.as_ref() == "vortex.list" {
            // The experimental decomposed list layout builds an array and
            // filters components across independent leaves. The supported
            // bounded format keeps the complete list shape in a flat segment.
            return Err(vortex_err!(
                "Unsupported experimental decomposed Vortex list layout for bounded decoding"
            ));
        }
        if let Some(flat) = layout.as_opt::<Flat>() {
            let rows = usize::try_from(flat.row_count())
                .map_err(|_| vortex_err!("Invalid Vortex flat segment length"))?;
            let mut projection_bytes = layout_projection_bytes(flat.dtype(), rows)?;
            for dtype in dict_outputs {
                // A codes gather can build the output view/primitive slots
                // and code-range masks even if dictionary values are cached.
                projection_bytes =
                    add_decode_bytes(projection_bytes, layout_projection_bytes(&dtype, rows)?)?;
            }
            layouts
                .entry(flat.segment_id())
                .or_default()
                .push(FlatAdmission {
                    flat: flat.clone(),
                    projection_bytes,
                });
        } else if encoding.as_ref() == "vortex.dict" {
            let values = layout
                .slot(0)?
                .ok_or_else(|| vortex_err!("Missing Vortex dictionary values layout"))?;
            let codes = layout
                .slot(1)?
                .ok_or_else(|| vortex_err!("Missing Vortex dictionary codes layout"))?;
            // A single pushed expression can run across the assembled values
            // relation. Bound its row work even if it is split into leaves.
            let value_rows = usize::try_from(values.row_count())
                .map_err(|_| vortex_err!("Invalid Vortex dictionary values length"))?;
            layout_projection_bytes(values.dtype(), value_rows)?;
            stack.push((values, Vec::new()));
            dict_outputs.push(layout.dtype().clone());
            stack.push((codes, dict_outputs));
        } else {
            for slot in 0..layout.nslots() {
                if let Some(child) = layout.slot(slot)? {
                    let aligned = layout
                        .slot_type(slot)
                        .and_then(|ty| ty.row_offset())
                        .is_some();
                    stack.push((
                        child,
                        if aligned {
                            dict_outputs.clone()
                        } else {
                            Vec::new()
                        },
                    ));
                }
            }
        }
    }
    Ok(layouts)
}

struct BoundedSegments {
    inner: Arc<dyn SegmentSource>,
    layouts: Arc<BTreeMap<SegmentId, Vec<FlatAdmission>>>,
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
            for admission in layouts {
                let flat = &admission.flat;
                let array = match flat.array_tree() {
                    Some(tree) => {
                        SerializedArray::from_flatbuffer_and_segment(tree.clone(), segment.clone())?
                    }
                    None => SerializedArray::try_from(segment.clone())?,
                };
                // A segment can appear in multiple layout references. Check every
                // reference, but charge the maximum expansion of this one read.
                let (compressed, vector) =
                    declared_decode_bytes(array, flat, &session, &budget, inspect_vector)?;
                let work = add_decode_bytes(compressed, admission.projection_bytes)?;
                bytes = bytes.max(work);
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
    let layouts = collect_flat_admissions(file.footer().layout())?;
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

    #[test]
    fn checked_integer_lengths_keep_signed_and_budget_checks() -> VortexResult<()> {
        assert_eq!(sum_integer_lengths(&[2_u8, 3])?, 5);
        assert_eq!(
            sum_integer_lengths(&[MAX_SEGMENT_DECODE_BYTES])?,
            MAX_SEGMENT_DECODE_BYTES
        );
        assert!(sum_integer_lengths(&[-1_i64]).is_err());
        assert!(sum_integer_lengths(&[MAX_SEGMENT_DECODE_BYTES, 1]).is_err());
        assert!(sum_integer_lengths(&[1, u64::MAX]).is_err());
        Ok(())
    }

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
        let projection_bytes = layout_projection_bytes(flat.dtype(), 4)?;
        let admission = FlatAdmission {
            flat,
            projection_bytes,
        };
        let source = BoundedSegments {
            inner: Arc::new(CountingSource {
                buffer: segment.clone(),
                calls: calls.clone(),
            }),
            layouts: Arc::new(BTreeMap::from([
                (id, vec![admission.clone()]),
                (SegmentId::from(2_u32), vec![admission]),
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
            assert_eq!(
                source.budget.remaining.load(Ordering::Relaxed),
                MAX_QUERY_DECODE_BYTES - 2 * projection_bytes
            );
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
    fn experimental_decomposed_list_is_not_admitted() -> VortexResult<()> {
        use vortex::dtype::Nullability;
        use vortex::layout::layouts::list::ListLayout;
        let context = ArrayContext::empty();
        let element_dtype = DType::Primitive(PType::F32, Nullability::NonNullable);
        let elements = FlatLayout::new(
            6,
            element_dtype.clone(),
            SegmentId::from(0_u32),
            ReadContext::new(context.to_ids()),
        )
        .into_layout();
        let offsets = FlatLayout::new(
            4,
            DType::Primitive(PType::U32, Nullability::NonNullable),
            SegmentId::from(1_u32),
            ReadContext::new(context.to_ids()),
        )
        .into_layout();
        let list = ListLayout::new(
            DType::List(Arc::new(element_dtype), Nullability::NonNullable),
            elements,
            offsets,
            None,
        )
        .into_layout();
        let error = collect_flat_admissions(&list).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("experimental decomposed Vortex list layout")
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn default_dictionary_layout_admits_values_and_code_projection() -> VortexResult<()> {
        use vortex::array::arrays::VarBinArray;
        use vortex::file::WriteOptionsSessionExt;
        let session = VortexSession::default();
        let values: Vec<&str> = (0..8192)
            .map(|i| ["alpha", "beta", "gamma"][i % 3])
            .collect();
        let text = VarBinArray::from(values).into_array();
        let mut buffer = ByteBufferMut::empty();
        let summary = session
            .write_options()
            .write(&mut buffer, text.to_array_stream())
            .await?;
        let root = summary.footer().layout();
        let layouts = collect_flat_admissions(root)?;
        let mut stack = vec![root.clone()];
        let dict = loop {
            let layout = stack
                .pop()
                .expect("normal repeated text uses the default dictionary layout");
            if layout.encoding_id().as_ref() == "vortex.dict" {
                break layout;
            }
            stack.extend(layout.children()?);
        };
        for (slot, codes) in [(0, false), (1, true)] {
            let mut stack = vec![dict.slot(slot)?.unwrap()];
            let mut count = 0;
            while let Some(layout) = stack.pop() {
                if let Some(flat) = layout.as_opt::<Flat>() {
                    let rows = usize::try_from(flat.row_count()).unwrap();
                    let work = layouts[&flat.segment_id()]
                        .iter()
                        .map(|a| a.projection_bytes)
                        .max()
                        .unwrap();
                    if codes {
                        assert!(
                            work >= layout_projection_bytes(flat.dtype(), rows)?
                                + layout_projection_bytes(dict.dtype(), rows)?
                        );
                    } else if matches!(flat.dtype(), DType::Utf8(_) | DType::Binary(_)) {
                        assert!(work >= rows as u64 * size_of::<u64>() as u64);
                    }
                    count += 1;
                } else {
                    // Only row-aligned children of a code layout carry its output.
                    for slot in 0..layout.nslots() {
                        if let Some(child) = layout.slot(slot)?
                            && (!codes
                                || layout
                                    .slot_type(slot)
                                    .and_then(|ty| ty.row_offset())
                                    .is_some())
                        {
                            stack.push(child);
                        }
                    }
                }
            }
            assert!(count > 0);
        }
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
            let work = onpair_work_bytes(&values)? + typed_decode_bytes(&values, &session)?;
            let gather = if values.as_opt::<FSST>().is_some() {
                (size_of::<(usize, usize)>() + size_of::<u32>()) as u64 + 2
            } else {
                0
            };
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
                expected + work + size_of::<BinaryView>() as u64 + gather
            );
        }
        Ok(())
    }

    #[test]
    fn zstd_text_frame_views_and_valid_indices_are_admitted() -> VortexResult<()> {
        use vortex::array::arrays::VarBinViewArray;
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let values = ["alpha", "", "omega"];
        let inputs = [
            (VarBinViewArray::from_iter_str(values), false),
            (
                VarBinViewArray::from_iter_nullable_str([
                    Some(values[0]),
                    None,
                    Some(values[1]),
                    Some(values[2]),
                    None,
                ]),
                true,
            ),
        ];
        let frame_bytes = values
            .iter()
            .map(|value| (value.len() + size_of::<u32>()) as u64)
            .sum::<u64>();
        let frame_views = growing_buffer_bytes((values.len() * size_of::<BinaryView>()) as u64)?;
        for (input, mixed) in inputs {
            let source = Zstd::from_var_bin_view_without_dict(&input, 1, 2, &mut ctx)?.into_array();
            let dense_work = if mixed {
                (input.len() * size_of::<BinaryView>() + values.len() * size_of::<usize>()) as u64
            } else {
                0
            };
            let expected = frame_bytes + frame_views + dense_work;
            let array_context = ArrayContext::empty();
            let mut segment = ByteBufferMut::empty();
            for buffer in
                source.serialize(&array_context, &session, &SerializeOptions::default())?
            {
                segment.extend_from_slice(buffer.as_ref());
            }
            let flat = FlatLayout::new(
                source.len() as u64,
                source.dtype().clone(),
                SegmentId::from(0_u32),
                ReadContext::new(array_context.to_ids()),
            );
            let serialized = SerializedArray::try_from(BufferHandle::new_host(segment.freeze()))?;
            let budget = DecodeBudget::new();
            let (bytes, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
            assert_eq!(bytes, expected);
            assert_eq!(
                budget.remaining.load(Ordering::Relaxed),
                MAX_QUERY_DECODE_BYTES
            );
            let narrow = DecodeBudget {
                remaining: AtomicU64::new(expected - 1),
            };
            assert!(narrow.charge(bytes).is_err());
            budget.charge(bytes)?;
            assert_eq!(
                budget.remaining.load(Ordering::Relaxed),
                MAX_QUERY_DECODE_BYTES - expected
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
    fn constant_text_reserves_scalar_copies_before_inspection() -> VortexResult<()> {
        use vortex::array::arrays::ConstantArray;
        let text = "a regular document with shared constant contents";
        let session = VortexSession::default();
        let array_context = ArrayContext::empty();
        let array = ConstantArray::new(Scalar::from(text), 3).into_array();
        let mut bytes = ByteBufferMut::empty();
        for buffer in array.serialize(&array_context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            3,
            array.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(array_context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let scalar_copies = 2 * serialized.buffer(0)?.len() as u64;
        let narrow = DecodeBudget {
            remaining: AtomicU64::new(scalar_copies - 1),
        };
        assert!(
            declared_decode_bytes(serialized.clone(), &flat, &session, &narrow, false).is_err()
        );
        assert_eq!(narrow.remaining.load(Ordering::Relaxed), scalar_copies - 1);
        let budget = DecodeBudget::new();
        let (work, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
        assert_eq!(
            work,
            scalar_copies + text.len() as u64 + 3 * size_of::<BinaryView>() as u64
        );
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES - scalar_copies
        );
        budget.charge(work)?;
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES - scalar_copies - work
        );
        Ok(())
    }

    #[test]
    fn raw_float_lists_admit_component_filter_workspace() -> VortexResult<()> {
        use vortex::array::arrays::ListArray;
        use vortex::mask::Mask;
        let session = VortexSession::default();
        let array_context = ArrayContext::empty();
        let elements = PrimitiveArray::from_iter((0..12).map(|row| row as f32)).into_array();
        let offsets = PrimitiveArray::from_iter([0_u32, 4, 8, 12]).into_array();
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
        let budget = DecodeBudget::new();
        let (work, backing) =
            declared_decode_bytes(serialized.clone(), &flat, &session, &budget, true)?;
        assert_eq!(backing, 12 * size_of::<f32>());
        assert_eq!(work, list_projection_bytes(&list)?);
        assert!(work >= bitmap_bytes(12) + 12 * size_of::<f32>() as u64);
        // Static B uses the same segment guard, even with inspect_vector off.
        assert_eq!(
            declared_decode_bytes(serialized, &flat, &session, &DecodeBudget::new(), false)?.0,
            work,
        );
        let narrow = DecodeBudget {
            remaining: AtomicU64::new(work - 1),
        };
        assert!(narrow.charge(work).is_err());
        budget.charge(work)?;
        let filtered = list
            .filter(Mask::from_iter([true, false, true]))?
            .execute::<vortex::array::arrays::ListViewArray>(
            &mut session.create_execution_ctx(),
        )?;
        let values = filtered
            .elements()
            .clone()
            .execute::<PrimitiveArray>(&mut session.create_execution_ctx())?;
        assert_eq!(
            values.as_slice::<f32>(),
            &[0., 1., 2., 3., 8., 9., 10., 11.]
        );
        Ok(())
    }

    #[test]
    fn chunked_float_components_admit_chunk_filter_indices() -> VortexResult<()> {
        use vortex::array::arrays::{ChunkedArray, ListArray};
        use vortex::mask::Mask;
        let session = VortexSession::default();
        let elements = ChunkedArray::from_iter([
            PrimitiveArray::from_iter((0..8).map(|i| i as f32)).into_array(),
            PrimitiveArray::from_iter((8..16).map(|i| i as f32)).into_array(),
        ])
        .into_array();
        let work = chunked_filter_work_bytes(&elements)?;
        // The 75%-selected path needs both global and chunk-local indices.
        assert!(work >= 12 * (size_of::<usize>() + size_of::<u64>()) as u64);
        let offsets = PrimitiveArray::from_iter([0_u32, 4, 8, 12, 16]).into_array();
        let list = ListArray::new(elements, offsets, Validity::NonNullable).into_array();
        let array_context = ArrayContext::empty();
        let mut bytes = ByteBufferMut::empty();
        for buffer in list.serialize(&array_context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            4,
            list.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(array_context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let (charged, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
        assert!(charged >= work + list_projection_bytes(&list)? + 16 * 4);
        budget.charge(charged)?;
        let selected = list
            .filter(Mask::from_iter([true, false, true, true]))?
            .execute::<vortex::array::arrays::ListViewArray>(
            &mut session.create_execution_ctx(),
        )?;
        let values = selected
            .elements()
            .clone()
            .execute::<PrimitiveArray>(&mut session.create_execution_ctx())?;
        assert_eq!(
            values.as_slice::<f32>(),
            &[0., 1., 2., 3., 8., 9., 10., 11., 12., 13., 14., 15.]
        );
        Ok(())
    }

    #[test]
    fn uneven_chunk_filters_reserve_the_high_water_clone_capacity() -> VortexResult<()> {
        use vortex::array::arrays::ChunkedArray;
        use vortex::mask::Mask;
        let session = VortexSession::default();
        let source = ChunkedArray::from_iter([
            PrimitiveArray::from_iter(0_u32..8).into_array(),
            PrimitiveArray::from_iter(8_u32..10).into_array(),
            PrimitiveArray::from_iter(10_u32..12).into_array(),
            PrimitiveArray::from_iter(12_u32..14).into_array(),
        ])
        .into_array();
        let work = chunked_filter_work_bytes(&source)?;
        // The first chunk may grow scratch to 16 slots. Each of the four
        // take buffers clones that capacity, not just used rows.
        assert!(work >= 16 * 4 * size_of::<u64>() as u64);
        let retain = [
            true, true, true, true, true, false, true, false, true, false, true, false, true, false,
        ];
        let selected = source
            .filter(Mask::from_iter(retain))?
            .execute::<PrimitiveArray>(&mut session.create_execution_ctx())?;
        let expected: Vec<_> = retain
            .iter()
            .enumerate()
            .filter_map(|(i, keep)| keep.then_some(i as u32))
            .collect();
        assert_eq!(selected.as_slice::<u32>(), expected);
        Ok(())
    }

    #[test]
    fn a_large_late_chunk_does_not_inflate_earlier_filter_clones() -> VortexResult<()> {
        use vortex::array::arrays::ChunkedArray;
        use vortex::mask::Mask;
        let session = VortexSession::default();
        let mut chunks: Vec<ArrayRef> = (0_u32..64)
            .map(|i| PrimitiveArray::from_iter(i * 64..(i + 1) * 64).into_array())
            .collect();
        let rows = 64_u32 * 64 + 32768;
        chunks.push(PrimitiveArray::from_iter(64 * 64..rows).into_array());
        let source = ChunkedArray::from_iter(chunks).into_array();
        // A late large chunk may grow its own clone, but the first 64
        // chunks can only clone the much smaller initial scratch capacity.
        assert!(chunked_filter_work_bytes(&source)? < 2 * 1024 * 1024);
        let selected = source
            .filter(Mask::from_iter((0..rows).map(|value| value % 3 != 0)))?
            .execute::<PrimitiveArray>(&mut session.create_execution_ctx())?;
        let expected: Vec<_> = (0..rows).filter(|value| value % 3 != 0).collect();
        assert_eq!(selected.as_slice::<u32>(), expected);
        Ok(())
    }

    #[test]
    fn sliced_pco_admits_full_page_growth() -> VortexResult<()> {
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let primitive = PrimitiveArray::from_iter((0..64).map(|i| i as f32));
        let encoded = Pco::from_primitive(primitive.as_view(), 1, 16, &mut ctx)?.into_array();
        // Ordinary unaligned slice touches complete first/last Pco pages.
        let sliced = encoded.slice(1..63)?;
        let pco = sliced.as_opt::<Pco>().unwrap();
        let metadata = <Pco as VTable>::serialize(pco, &session)?.unwrap();
        let pages = compressed_bytes("vortex.pco", &metadata, Some(sliced.dtype()))?;
        assert!(typed_decode_bytes(&sliced, &session)? >= growing_buffer_bytes(pages)?);
        let decoded = sliced.execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(
            decoded.as_slice::<f32>(),
            &primitive.as_slice::<f32>()[1..63]
        );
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
            compressed_bytes("vortex.pco", &metadata.encode_to_vec(), None)?,
            60
        );
        Ok(())
    }

    #[test]
    fn numeric_dictionary_admits_its_full_encoded_backing() -> VortexResult<()> {
        use vortex::array::arrays::{ConstantArray, DictArray};
        use vortex::scalar::Scalar;
        let session = VortexSession::default();
        let values = ConstantArray::new(Scalar::from(6_u32), 64).into_array();
        let codes = PrimitiveArray::from_iter([0_u32, 63]).into_array();
        let dictionary = DictArray::try_new(codes, values)?.into_array();
        // Two selected values and the complete encoded dictionary are admitted.
        assert_eq!(typed_decode_bytes(&dictionary, &session)?, (64 + 2) * 4);
        Ok(())
    }

    #[test]
    fn encoded_shape_slots_are_reserved_before_their_parent() -> VortexResult<()> {
        use vortex::array::arrays::ListViewArray;
        use vortex::encodings::fastlanes::bitpack_compress::bitpack_encode;
        let session = VortexSession::default();
        let array_context = ArrayContext::empty();
        let mut ctx = session.create_execution_ctx();
        let offsets = bitpack_encode(&PrimitiveArray::from_iter([0_u32, 2, 4]), 3, None, &mut ctx)?
            .into_array();
        let sizes = bitpack_encode(&PrimitiveArray::from_iter([2_u32, 2, 2]), 2, None, &mut ctx)?
            .into_array();
        let elements = PrimitiveArray::from_iter([1_f32, 2., 3., 4., 5., 6.]).into_array();
        let list =
            ListViewArray::try_new(elements, offsets, sizes, Validity::NonNullable)?.into_array();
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
        let budget = DecodeBudget::new();
        let (bytes, _) =
            declared_decode_bytes(serialized.clone(), &flat, &session, &budget, false)?;
        // Both 3-element U32 shape arrays are admitted before inspection.
        // The real reader validates them once more and admits the largest
        // supported projection (four original shape passes).
        assert_eq!(bytes, 24 * 5 + list_projection_bytes(&list)?);
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES - 24
        );
        let depleted = DecodeBudget {
            remaining: AtomicU64::new(11),
        };
        let decoder = InspectionDecoder {
            context: flat.array_ctx(),
            session: &session,
            budget: &depleted,
            validation_bytes: Cell::new(0),
            declared_bytes: Cell::new(0),
            replaced_bytes: Cell::new(0),
            reader_validation_bytes: Cell::new(0),
            reader_projection_bytes: Cell::new(0),
        };
        let children = InspectionChildren {
            parent: &serialized,
            parent_dtype: flat.dtype(),
            encoding: "vortex.listview",
            decoder: &decoder,
        };
        // The parent can't obtain the first encoded shape child on an
        // insufficient remaining budget, so cannot execute it for validation.
        assert!(
            children
                .get(
                    1,
                    &DType::Primitive(PType::U32, vortex::dtype::Nullability::NonNullable),
                    3
                )
                .is_err()
        );
        assert_eq!(decoder.validation_bytes.get(), 0);
        assert_eq!(depleted.remaining.load(Ordering::Relaxed), 11);
        Ok(())
    }

    #[test]
    fn list_validation_reuses_a_single_decoded_offsets_buffer() -> VortexResult<()> {
        use vortex::array::arrays::ListArray;
        use vortex::encodings::fastlanes::bitpack_compress::bitpack_encode;
        let session = VortexSession::default();
        let array_context = ArrayContext::empty();
        let offsets = bitpack_encode(
            &PrimitiveArray::from_iter([0_u32, 2, 4]),
            3,
            None,
            &mut session.create_execution_ctx(),
        )?
        .into_array();
        let elements = PrimitiveArray::from_iter([1_f32, 2., 3., 4.]).into_array();
        let list = ListArray::new(elements, offsets, Validity::NonNullable).into_array();
        let mut bytes = ByteBufferMut::empty();
        for buffer in list.serialize(&array_context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            2,
            list.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(array_context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget {
            remaining: AtomicU64::new(12),
        };
        let decoder = InspectionDecoder {
            context: flat.array_ctx(),
            session: &session,
            budget: &budget,
            validation_bytes: Cell::new(0),
            declared_bytes: Cell::new(0),
            replaced_bytes: Cell::new(0),
            reader_validation_bytes: Cell::new(0),
            reader_projection_bytes: Cell::new(0),
        };
        let inspected = decoder.decode(&serialized, flat.dtype(), 2)?;
        assert_eq!(decoder.validation_bytes.get(), 12);
        assert_eq!(budget.remaining.load(Ordering::Relaxed), 0);
        assert_eq!(decoder.replaced_bytes.get(), 12);
        assert_eq!(decoder.reader_validation_bytes.get(), 24);
        assert_eq!(decoder.reader_projection_bytes.get(), 12 * 8);
        assert!(inspected.children_iter().any(|child| {
            child.encoding_id().as_ref() == "vortex.primitive" && child.dtype().is_int()
        }));
        assert_eq!(
            declared_decode_bytes(serialized, &flat, &session, &DecodeBudget::new(), false)?.0,
            12 * (2 + 9) + list_projection_bytes(&list)?
        );
        Ok(())
    }

    #[test]
    fn fsst_validation_reuses_offsets_and_reserves_real_reader_work() -> VortexResult<()> {
        use vortex::array::arrays::varbin::VarBinArraySlotsExt;
        use vortex::array::arrays::{VarBinArray, VarBinViewArray};
        use vortex::encodings::fsst::{FSSTArrayExt, fsst_compress, fsst_train_compressor};
        let session = VortexSession::default();
        let array_context = ArrayContext::empty();
        let mut ctx = session.create_execution_ctx();
        let strings = VarBinViewArray::from_iter_str(["alpha", "beta", "gamma"]).into_array();
        let compressor = fsst_train_compressor(&strings, &mut ctx)?;
        let fsst = fsst_compress(&strings, &compressor, &mut ctx)?;
        let original_codes = fsst.codes();
        let offsets = original_codes
            .offsets()
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let pco = Pco::from_primitive(offsets.as_view(), 1, 16, &mut ctx)?.into_array();
        let work = typed_decode_bytes(&pco, &session)?;
        assert!(work > 0);
        let codes = VarBinArray::try_new(
            pco,
            original_codes.bytes_handle().clone().try_to_host_sync()?,
            original_codes.dtype().clone(),
            original_codes.validity()?,
        )?;
        let source = FSST::try_new_with_symbol_table(
            fsst.dtype().clone(),
            fsst.symbol_table(),
            codes,
            fsst.uncompressed_lengths().clone(),
            &mut ctx,
        )?
        .into_array();
        let mut bytes = ByteBufferMut::empty();
        for buffer in source.serialize(&array_context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            source.len() as u64,
            source.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(array_context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let decoder = InspectionDecoder {
            context: flat.array_ctx(),
            session: &session,
            budget: &budget,
            validation_bytes: Cell::new(0),
            declared_bytes: Cell::new(0),
            replaced_bytes: Cell::new(0),
            reader_validation_bytes: Cell::new(0),
            reader_projection_bytes: Cell::new(0),
        };
        let inspected = decoder.decode(&serialized, flat.dtype(), source.len())?;
        let inspected_fsst = inspected.as_opt::<FSST>().unwrap();
        assert_eq!(
            inspected_fsst.codes_offsets().encoding_id().as_ref(),
            "vortex.primitive"
        );
        assert_eq!(decoder.replaced_bytes.get(), work);
        assert_eq!(decoder.validation_bytes.get(), work);
        assert_eq!(decoder.reader_validation_bytes.get(), work * 2);
        assert_eq!(decoder.reader_projection_bytes.get(), work);
        let expected = typed_decode_bytes(&source, &session)? + work * 3 + 14;
        assert_eq!(
            declared_decode_bytes(serialized, &flat, &session, &DecodeBudget::new(), false)?.0,
            expected
        );
        Ok(())
    }

    #[test]
    fn onpair_projection_admits_repeated_encoded_code_boundaries() -> VortexResult<()> {
        use vortex::array::arrays::VarBinViewArray;
        use vortex_onpair::{DEFAULT_CONFIG, onpair_compress};
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let strings = VarBinViewArray::from_iter_str(["alpha", "beta", "gamma"]).into_array();
        let compressed = onpair_compress(&strings, DEFAULT_CONFIG, &mut ctx)?;
        let onpair = compressed.as_opt::<OnPair>().unwrap();
        let offsets = onpair
            .codes_offsets()
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let encoded = Pco::from_primitive(offsets.as_view(), 1, 16, &mut ctx)?.into_array();
        let shape = typed_decode_bytes(&encoded, &session)?;
        assert!(shape > 0);
        let source = OnPair::try_new_with_data(
            compressed.dtype().clone(),
            onpair.data().clone(),
            onpair.dict_offsets().clone(),
            onpair.codes().clone(),
            encoded,
            onpair.uncompressed_lengths().clone(),
            compressed.validity()?,
        )?
        .into_array();
        let context = ArrayContext::empty();
        let mut bytes = ByteBufferMut::empty();
        for buffer in source.serialize(&context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            source.len() as u64,
            source.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let decoder = InspectionDecoder {
            context: flat.array_ctx(),
            session: &session,
            budget: &budget,
            validation_bytes: Cell::new(0),
            declared_bytes: Cell::new(0),
            replaced_bytes: Cell::new(0),
            reader_validation_bytes: Cell::new(0),
            reader_projection_bytes: Cell::new(0),
        };
        decoder.decode(&serialized, flat.dtype(), source.len())?;
        // OnPair does not execute these slots while deserializing. The
        // repeated boundary work belongs to the projection, not inspection.
        assert_eq!(decoder.validation_bytes.get(), 0);
        assert_eq!(decoder.reader_projection_bytes.get(), shape * 2);
        let total = declared_decode_bytes(serialized, &flat, &session, &budget, false)?.0;
        assert_eq!(
            total,
            typed_decode_bytes(&source, &session)? + onpair_work_bytes(&source)? + shape * 2 + 14
        );
        Ok(())
    }

    #[test]
    fn sparse_range_boundaries_admit_their_encoded_indices() -> VortexResult<()> {
        use vortex::encodings::sparse::Sparse;
        use vortex::scalar::Scalar;
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let raw_indices = PrimitiveArray::from_iter([1_u32, 4, 7]);
        let indices = Pco::from_primitive(raw_indices.as_view(), 1, 16, &mut ctx)?.into_array();
        let index_bytes = typed_decode_bytes(&indices, &session)?;
        let source = Sparse::try_new(
            indices,
            PrimitiveArray::from_iter([10_i64, 20, 30]).into_array(),
            10,
            Scalar::from(0_i64),
        )?
        .into_array();
        let context = ArrayContext::empty();
        let mut bytes = ByteBufferMut::empty();
        for buffer in source.serialize(&context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            10,
            source.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let (bytes, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES - index_bytes
        );
        assert_eq!(
            bytes,
            10 * 8
                + index_bytes * (1 + boundary_search_passes(3))
                + patch_filter_work_bytes(&source)?
        );
        let values = source.slice(2..8)?.execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(values.as_slice::<i64>(), &[0, 0, 20, 0, 0, 30]);
        Ok(())
    }

    #[test]
    fn chunked_deserialization_admits_its_cached_boundaries() -> VortexResult<()> {
        use vortex::array::arrays::ChunkedArray;
        let session = VortexSession::default();
        let first = PrimitiveArray::from_iter([1_u32, 2]).into_array();
        let second = PrimitiveArray::from_iter([3_u32, 4, 5]).into_array();
        let dtype = first.dtype().clone();
        let source = ChunkedArray::try_new([first, second], dtype)?.into_array();
        let context = ArrayContext::empty();
        let mut bytes = ByteBufferMut::empty();
        for buffer in source.serialize(&context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            5,
            source.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let (bytes, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
        let shape = (3 * size_of::<usize>()) as u64;
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES - shape
        );
        assert_eq!(bytes, 5 * 4 + shape + chunked_filter_work_bytes(&source)?);
        Ok(())
    }

    #[test]
    fn padded_fastlanes_numeric_outputs_are_admitted() -> VortexResult<()> {
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let floats = PrimitiveArray::from_iter((0..1025).map(|i| (i / 128) as f32));
        let rle = RLE::encode(floats.as_view(), &mut ctx)?;
        assert_eq!(rle.indices().len(), 2048);
        assert_eq!(rle.values_idx_offsets().len(), 2);
        assert_eq!(
            typed_decode_bytes(&rle.into_array(), &session)?,
            2048 * 4 + 2 * 8
        );
        let integers = PrimitiveArray::from_iter(0_i32..1025);
        let delta = Delta::try_from_primitive_array(&integers, &mut ctx)?;
        assert_eq!(delta.deltas().len(), 2048);
        assert_eq!(typed_decode_bytes(&delta.into_array(), &session)?, 2048 * 4);
        Ok(())
    }

    #[test]
    fn nullable_bitpacked_output_validity_is_admitted() -> VortexResult<()> {
        use vortex::encodings::fastlanes::BitPackedData;
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let values = PrimitiveArray::from_option_iter(
            (0..19).map(|value| (value % 3 != 1).then_some(value as i64)),
        )
        .into_array();
        let bitpacked = BitPackedData::encode(&values, 5, &mut ctx)?.into_array();
        assert_eq!(
            typed_decode_bytes(&bitpacked, &session)?,
            19 * 8 + bitmap_bytes(19)
        );
        let decoded = bitpacked.execute::<PrimitiveArray>(&mut ctx)?;
        let validity = decoded.validity()?.execute_mask(decoded.len(), &mut ctx)?;
        assert_eq!(validity.true_count(), 13);
        Ok(())
    }

    #[test]
    fn offset_backed_ranked_text_admits_noncontiguous_filter_copy() -> VortexResult<()> {
        use vortex::array::arrays::{VarBinArray, VarBinViewArray};
        use vortex::dtype::Nullability;
        use vortex::mask::Mask;
        let session = VortexSession::default();
        let text = VarBinArray::from_vec(
            vec!["north", "middle", "south"],
            DType::Utf8(Nullability::NonNullable),
        )
        .into_array();
        let context = ArrayContext::empty();
        let mut serialized_bytes = ByteBufferMut::empty();
        for buffer in text.serialize(&context, &session, &SerializeOptions::default())? {
            serialized_bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            3,
            text.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(context.to_ids()),
        );
        let serialized =
            SerializedArray::try_from(BufferHandle::new_host(serialized_bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let (bytes, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
        // Reserve the text backing and result structures before the same
        // noncontiguous filter used by the ranked business projection.
        assert_eq!(
            bytes,
            growing_buffer_bytes(16)?
                + 4 * 8
                + 3 * size_of::<BinaryView>() as u64
                + row_mask_workspace(3)?
        );
        budget.charge(bytes)?;
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES - bytes
        );
        let selected: Mask = [true, false, true].into_iter().collect();
        let filtered = text
            .filter(selected)?
            .execute::<VarBinViewArray>(&mut session.create_execution_ctx())?;
        assert_eq!(filtered.len(), 2);
        Ok(())
    }

    #[test]
    fn compressed_text_filters_admit_their_rebuilt_code_slots() -> VortexResult<()> {
        use vortex::array::arrays::VarBinViewArray;
        use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};
        use vortex::mask::Mask;
        use vortex_onpair::{DEFAULT_CONFIG, onpair_compress};
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let strings = ["north station", "middle station", "south station"];
        let text = VarBinViewArray::from_iter_str(strings).into_array();
        let compressor = fsst_train_compressor(&text, &mut ctx)?;
        let fsst = fsst_compress(&text, &compressor, &mut ctx)?.into_array();
        let onpair = onpair_compress(&text, DEFAULT_CONFIG, &mut ctx)?;
        for array in [fsst, onpair] {
            let copied = text_codec_filter_bytes(&array)?;
            assert!(copied > 0);
            if let Some(onpair) = array.as_opt::<OnPair>() {
                let components = component_filter_bytes(onpair.codes(), array.len())?;
                let offsets = offset_copy_bytes(
                    &array,
                    0,
                    onpair.codes_offsets().dtype().as_ptype().byte_width(),
                )?;
                assert!(copied >= components + offsets);
            }
            let full_work = typed_decode_bytes(&array, &session)?;
            assert!(full_work >= copied + 3 * size_of::<BinaryView>() as u64);
            let context = ArrayContext::empty();
            let mut bytes = ByteBufferMut::empty();
            for buffer in array.serialize(&context, &session, &SerializeOptions::default())? {
                bytes.extend_from_slice(buffer.as_ref());
            }
            let flat = FlatLayout::new(
                3,
                array.dtype().clone(),
                SegmentId::from(0_u32),
                ReadContext::new(context.to_ids()),
            );
            let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
            let budget = DecodeBudget::new();
            let (bytes, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
            assert!(bytes >= full_work + strings.iter().map(|s| s.len() as u64).sum::<u64>());
            budget.charge(bytes)?;
            let selected: Mask = [true, false, true].into_iter().collect();
            let filtered = array
                .filter(selected)?
                .execute::<VarBinViewArray>(&mut ctx)?;
            assert_eq!(filtered.len(), 2);
        }
        Ok(())
    }

    #[test]
    fn compressed_nullable_numeric_pages_admit_repeated_encoded_validity() -> VortexResult<()> {
        use vortex::buffer::Buffer;
        use vortex::encodings::runend::RunEnd;
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let validity = RunEnd::try_new(
            PrimitiveArray::from_iter([3_u32, 7, 10]).into_array(),
            BoolArray::from_iter([true, false, true]).into_array(),
            &mut ctx,
        )?
        .into_array();
        let mask_work = typed_decode_bytes(&validity, &session)?;
        let primitive =
            PrimitiveArray::new(Buffer::from_iter(0_i64..10), Validity::Array(validity));
        let pco = Pco::from_primitive(primitive.as_view(), 1, 8, &mut ctx)?.into_array();
        let zstd = Zstd::from_primitive(&primitive, 1, 8, &mut ctx)?.into_array();
        for array in [pco, zstd] {
            let full_work = typed_decode_bytes(&array, &session)?;
            let context = ArrayContext::empty();
            let mut bytes = ByteBufferMut::empty();
            for buffer in array.serialize(&context, &session, &SerializeOptions::default())? {
                bytes.extend_from_slice(buffer.as_ref());
            }
            let flat = FlatLayout::new(
                10,
                array.dtype().clone(),
                SegmentId::from(0_u32),
                ReadContext::new(context.to_ids()),
            );
            let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
            let budget = DecodeBudget::new();
            let (bytes, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
            assert_eq!(bytes, full_work + 2 * mask_work);
            let decoded = array.execute::<PrimitiveArray>(&mut ctx)?;
            assert_eq!(
                decoded
                    .validity()?
                    .execute_mask(decoded.len(), &mut ctx)?
                    .true_count(),
                6
            );
        }
        Ok(())
    }

    #[test]
    fn patched_numeric_filter_admits_component_index_workspace() -> VortexResult<()> {
        use vortex::encodings::alp::alp_encode;
        use vortex::mask::Mask;
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let values = PrimitiveArray::from_iter((0..100).map(|row| {
            if row % 4 == 3 {
                std::f64::consts::PI
            } else {
                1.0
            }
        }));
        let alp = alp_encode(values.as_view(), None, &mut ctx)?.into_array();
        let work = patch_filter_work_bytes(&alp)?;
        assert!(work >= 100 * (size_of::<u64>() + 2 * size_of::<usize>()) as u64);
        if !vortex::array::arrays::patched::use_experimental_patches() {
            let context = ArrayContext::empty();
            let mut bytes = ByteBufferMut::empty();
            for buffer in alp.serialize(&context, &session, &SerializeOptions::default())? {
                bytes.extend_from_slice(buffer.as_ref());
            }
            let flat = FlatLayout::new(
                100,
                alp.dtype().clone(),
                SegmentId::from(0_u32),
                ReadContext::new(context.to_ids()),
            );
            let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
            let budget = DecodeBudget::new();
            let (bytes, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
            assert!(bytes >= work + 100 * 8);
            budget.charge(bytes)?;
        }
        let selected: Mask = (0..100).map(|row| row % 3 != 0).collect();
        let decoded = alp.filter(selected)?.execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(decoded.len(), 66);
        Ok(())
    }

    #[test]
    fn runend_bitmap_outputs_and_utf8_validation_are_admitted() -> VortexResult<()> {
        use vortex::array::arrays::VarBinArray;
        use vortex::buffer::ByteBuffer;
        use vortex::dtype::Nullability;
        use vortex::encodings::runend::RunEnd;
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let ends = PrimitiveArray::from_iter([3_u32, 7, 10]).into_array();
        let primitive = RunEnd::try_new(
            ends.clone(),
            PrimitiveArray::from_option_iter([Some(1_i32), None, Some(2)]).into_array(),
            &mut ctx,
        )?
        .into_array();
        assert_eq!(typed_decode_bytes(&primitive, &session)?, 10 * 4 + 2);
        let nullable_bool = RunEnd::try_new(
            ends.clone(),
            BoolArray::from_iter([Some(true), None, Some(false)]).into_array(),
            &mut ctx,
        )?
        .into_array();
        assert_eq!(typed_decode_bytes(&nullable_bool, &session)?, 4);
        let validity = RunEnd::try_new(
            ends,
            BoolArray::from_iter([true, false, true]).into_array(),
            &mut ctx,
        )?
        .into_array();
        assert_eq!(typed_decode_bytes(&validity, &session)?, 2);
        let text = VarBinArray::try_new(
            PrimitiveArray::from_iter(0_u32..=10).into_array(),
            ByteBuffer::from(b"abcdefghij".to_vec()),
            DType::Utf8(Nullability::Nullable),
            Validity::Array(validity),
        )?
        .into_array();
        let context = ArrayContext::empty();
        let mut bytes = ByteBufferMut::empty();
        for buffer in text.serialize(&context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            10,
            text.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let (bytes, _) = declared_decode_bytes(serialized, &flat, &session, &budget, false)?;
        // The inspection validates UTF-8 using the admitted bitmap. The
        // real reader validates again, then projection can decode it once.
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES - 2
        );
        assert_eq!(bytes, 4 + varbin_projection_bytes(&text)?);
        Ok(())
    }

    #[test]
    fn cascaded_runend_endpoint_searches_are_admitted_per_shape_read() -> VortexResult<()> {
        use vortex::array::arrays::ListArray;
        use vortex::encodings::runend::RunEnd;
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let raw_ends = PrimitiveArray::from_iter([1_u32, 2, 3]);
        let ends = Pco::from_primitive(raw_ends.as_view(), 1, 16, &mut ctx)?.into_array();
        let endpoint_bytes = typed_decode_bytes(&ends, &session)?;
        let offsets = RunEnd::try_new(
            ends,
            PrimitiveArray::from_iter([0_u32, 2, 4]).into_array(),
            &mut ctx,
        )?
        .into_array();
        let list = ListArray::new(
            PrimitiveArray::from_iter([1_f32, 2., 3., 4.]).into_array(),
            offsets,
            Validity::NonNullable,
        )
        .into_array();
        let context = ArrayContext::empty();
        let mut bytes = ByteBufferMut::empty();
        for buffer in list.serialize(&context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            2,
            list.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let decoder = InspectionDecoder {
            context: flat.array_ctx(),
            session: &session,
            budget: &budget,
            validation_bytes: Cell::new(0),
            declared_bytes: Cell::new(0),
            replaced_bytes: Cell::new(0),
            reader_validation_bytes: Cell::new(0),
            reader_projection_bytes: Cell::new(0),
        };
        decoder.decode(&serialized, flat.dtype(), 2)?;
        let endpoint_extra = endpoint_bytes * 12; // two right searches, three comparisons each bound twice
        let original_offsets = 3 * 4 + endpoint_bytes + endpoint_extra;
        assert_eq!(decoder.validation_bytes.get(), 3 * 4 + endpoint_bytes);
        assert_eq!(
            decoder.reader_projection_bytes.get(),
            endpoint_extra + 8 * original_offsets
        );
        assert_eq!(
            decoder.reader_validation_bytes.get(),
            2 * endpoint_bytes + 2 * original_offsets
        );
        Ok(())
    }

    #[test]
    fn pco_list_pages_use_the_actual_float_width() -> VortexResult<()> {
        use vortex::array::arrays::{ListArray, Primitive};
        use vortex::array::validity::Validity;
        use vortex::encodings::pco::Pco;
        let session = VortexSession::default();
        let array_context = ArrayContext::empty();
        let primitive = PrimitiveArray::from_iter((0..64).map(|value| value as f32)).into_array();
        let pco = Pco::from_primitive(
            primitive.as_opt::<Primitive>().unwrap(),
            1,
            16,
            &mut session.create_execution_ctx(),
        )?
        .into_array();
        let offsets = PrimitiveArray::from_iter([0_u32, 32, 64]).into_array();
        let list = ListArray::new(pco, offsets, Validity::NonNullable).into_array();
        let mut bytes = ByteBufferMut::empty();
        for buffer in list.serialize(&array_context, &session, &SerializeOptions::default())? {
            bytes.extend_from_slice(buffer.as_ref());
        }
        let flat = FlatLayout::new(
            2,
            list.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(array_context.to_ids()),
        );
        let serialized = SerializedArray::try_from(BufferHandle::new_host(bytes.freeze()))?;
        let budget = DecodeBudget::new();
        let (compressed, backing) =
            declared_decode_bytes(serialized, &flat, &session, &budget, true)?;
        assert_eq!(
            compressed,
            growing_buffer_bytes(64 * 4)? + list_projection_bytes(&list)?
        );
        assert_eq!(backing, 64 * 4);
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES
        );
        budget.charge(compressed)?;
        assert_eq!(
            budget.remaining.load(Ordering::Relaxed),
            MAX_QUERY_DECODE_BYTES - compressed
        );
        Ok(())
    }

    #[test]
    fn onpair_widened_slots_are_admitted() -> VortexResult<()> {
        let narrow = PrimitiveArray::from_iter([1_u8, 2, 3]).into_array();
        assert_eq!(widened_slot_bytes(&narrow, 2)?, 6);
        assert_eq!(widened_slot_bytes(&narrow, 8)?, 24);
        let canonical = PrimitiveArray::from_iter([1_u16, 2, 3]).into_array();
        assert_eq!(widened_slot_bytes(&canonical, 2)?, 0);
        Ok(())
    }

    #[test]
    fn experimental_compressed_wrapper_is_not_admitted() {
        assert!(compressed_bytes("vortex.zstd_buffers", &[], None).is_err());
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
        let bytes = compressed_bytes("vortex.zstd", &metadata.encode_to_vec(), None)?;
        let budget = DecodeBudget::new();
        assert!(budget.charge(bytes).is_err());
        for _ in 0..4 {
            budget.charge(MAX_SEGMENT_DECODE_BYTES)?;
        }
        assert!(budget.charge(1).is_err());
        Ok(())
    }
}
