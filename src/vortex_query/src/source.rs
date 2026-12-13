//! Bounded physical-file adapter for native DuckLake read views.
//! The provider indexes complete physical files. A mandatory query RowFilter
//! applies DuckLake visibility, which is bound by the immutable capture digest.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use serde::Deserialize;
use serde::Serialize;
use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::array::IntoArray;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::FixedSizeListArray;
use vortex::array::arrays::ListViewArray;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::VarBinViewArray;
use vortex::array::arrays::chunked::ChunkedArrayExt;
use vortex::array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
use vortex::array::arrays::listview::ListViewArraySlotsExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::{Chunked, List, ListView, Struct};
use vortex::array::matcher::Matcher;
use vortex::array::validity::Validity;
use vortex::buffer::Buffer;
use vortex::buffer::ByteBuffer;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_err;
use vortex::session::VortexSession;
use vortex_index::IndexSource;
use vortex_index::RowAddress;
use vortex_index::Snapshot;
use vortex_index::SourceBatch;
use vortex_index::SourceFile;
use vortex_index::file::LocalFileSource;
use vortex_index::file::VerifiedFile;
use vortex_index::file::file_version;
use vortex_index::file::schema_fingerprint;

const MAX_SOURCE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Capture {
    pub format_version: u32,
    pub table_uuid: String,
    pub snapshot_id: u64,
    pub schema_version: u64,
    pub field_id: u64,
    pub dimension: u32,
    pub files: Vec<SourceFile>,
    pub visible: Vec<RowAddress>,
    #[serde(default)]
    pub business_fields: Option<BusinessFields>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BusinessFields {
    pub id: u64,
    pub category: u64,
    pub payload: u64,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BusinessRow {
    pub id: Option<i64>,
    pub embedding: Vec<f32>,
    pub category: Option<String>,
    pub payload: Option<String>,
}

pub(crate) fn physical_name(field: u64) -> String {
    format!("__ducklake_vortex_v1_field_{field}")
}

pub struct PhysicalSource {
    pub capture: Capture,
    pub field: String,
    pub digest: String,
    snapshot: Snapshot,
    files: BTreeMap<u64, Arc<LocalFileSource>>,
    session: VortexSession,
    category_rows: AtomicU64,
    business_rows: AtomicU64,
    vector_rows: AtomicU64,
}

#[derive(Clone)]
struct VectorAdapter {
    dimension: u32,
    field: String,
    snapshot: Snapshot,
    session: VortexSession,
}

enum SourceInput<'a> {
    Paths(Option<&'a BTreeMap<u64, String>>),
    Buffers(BTreeMap<u64, ByteBuffer>),
}

impl PhysicalSource {
    pub async fn open(bytes: &[u8], session: VortexSession) -> VortexResult<Self> {
        Self::open_with_budget(bytes, session, MAX_SOURCE_BYTES).await
    }

    pub async fn open_with_budget(
        bytes: &[u8],
        session: VortexSession,
        budget: usize,
    ) -> VortexResult<Self> {
        Self::open_sources(bytes, session, budget, SourceInput::Paths(None)).await
    }

    pub async fn open_pinned(
        bytes: &[u8],
        session: VortexSession,
        budget: usize,
        pins: &BTreeMap<u64, String>,
    ) -> VortexResult<Self> {
        Self::open_sources(bytes, session, budget, SourceInput::Paths(Some(pins))).await
    }

    pub async fn open_buffers(
        bytes: &[u8],
        session: VortexSession,
        budget: usize,
        buffers: BTreeMap<u64, ByteBuffer>,
    ) -> VortexResult<Self> {
        Self::open_sources(bytes, session, budget, SourceInput::Buffers(buffers)).await
    }

    async fn open_sources(
        bytes: &[u8],
        session: VortexSession,
        budget: usize,
        mut input: SourceInput<'_>,
    ) -> VortexResult<Self> {
        let capture: Capture =
            serde_json::from_slice(bytes).map_err(|error| vortex_err!("{error}"))?;
        if capture.format_version != 1
            || capture.table_uuid.is_empty()
            || !(1..=4096).contains(&capture.dimension)
        {
            vortex_bail!("Invalid DuckLake capture or vector dimension");
        }
        let digest = file_version(bytes);
        let field = physical_name(capture.field_id);
        let snapshot = Snapshot {
            dataset_id: format!("ducklake-table:{}", capture.table_uuid),
            version: format!("ducklake-snapshot:{}:{digest}", capture.snapshot_id),
            schema_fingerprint: format!(
                "ducklake-vector-v1:{}:{}:{}",
                capture.schema_version, capture.field_id, capture.dimension
            ),
            files: capture.files.clone(),
        };
        snapshot.validate()?;
        let count = match &input {
            SourceInput::Paths(pins) => pins.map(BTreeMap::len),
            SourceInput::Buffers(buffers) => Some(buffers.len()),
        };
        if count.is_some_and(|count| count != snapshot.files.len()) {
            vortex_bail!("Admitted source inventory must match every captured file");
        }
        let mut visible = BTreeSet::new();
        for row in &capture.visible {
            snapshot.validate_row(*row)?;
            if !visible.insert(*row) {
                vortex_bail!("Duplicate visible DuckLake row address");
            }
        }
        if let Some(business) = &capture.business_fields
            && [
                capture.field_id,
                business.id,
                business.category,
                business.payload,
            ]
            .into_iter()
            .collect::<BTreeSet<_>>()
            .len()
                != 4
        {
            vortex_bail!("Business projection requires distinct field IDs");
        }
        let mut files = BTreeMap::new();
        let mut remaining = budget.min(MAX_SOURCE_BYTES);
        for file in &snapshot.files {
            let bytes = match &mut input {
                SourceInput::Buffers(buffers) => buffers
                    .remove(&file.id)
                    .ok_or_else(|| vortex_err!("Missing admitted source buffer"))?,
                SourceInput::Paths(pins) => {
                    let path = match pins {
                        Some(pins) => pins
                            .get(&file.id)
                            .ok_or_else(|| vortex_err!("Missing admitted source file"))?,
                        None => &file.uri,
                    };
                    let metadata = fs::metadata(path)?;
                    if !metadata.is_file() || metadata.len() > remaining as u64 {
                        vortex_bail!("Physical source exceeds its local byte budget");
                    }
                    ByteBuffer::from(fs::read(path)?)
                }
            };
            let verified =
                VerifiedFile::from_buffer(file.clone(), bytes, remaining, session.clone())?;
            let size = verified.pinned_bytes();
            remaining -= size;
            let dtype = verified.dtype().clone();
            let DType::Struct(fields, Nullability::NonNullable) = &dtype else {
                vortex_bail!("DuckLake physical file requires a struct schema");
            };
            if !matches!(fields.field(&field), Some(DType::List(element, _))
                if matches!(element.as_ref(), DType::Primitive(PType::F32, _)))
            {
                vortex_bail!("DuckLake indexed field requires FLOAT[]");
            }
            if let Some(business) = &capture.business_fields
                && (!matches!(
                    fields.field(physical_name(business.id)),
                    Some(DType::Primitive(PType::I64, _))
                ) || !matches!(
                    fields.field(physical_name(business.category)),
                    Some(DType::Utf8(_))
                ) || !matches!(
                    fields.field(physical_name(business.payload)),
                    Some(DType::Utf8(_))
                ))
            {
                vortex_bail!("Business projection schema does not match the capture");
            }
            let mut physical_snapshot = snapshot.clone();
            physical_snapshot.schema_fingerprint = schema_fingerprint(&dtype)?;
            physical_snapshot.files = vec![file.clone()];
            let source = LocalFileSource::from_verified(
                physical_snapshot,
                dtype,
                BTreeMap::from([(file.id, verified)]),
                size,
            )?;
            files.insert(file.id, Arc::new(source));
        }
        Ok(Self {
            capture,
            field,
            digest,
            snapshot,
            files,
            session,
            category_rows: AtomicU64::new(0),
            business_rows: AtomicU64::new(0),
            vector_rows: AtomicU64::new(0),
        })
    }

    fn validate_projection(&self, fields: &[String]) -> VortexResult<()> {
        if fields != [self.field.clone()] {
            vortex_bail!("The validation source projects its indexed field only");
        }
        Ok(())
    }

    pub fn pinned_bytes(&self) -> usize {
        self.files
            .values()
            .map(|source| source.pinned_bytes())
            .sum()
    }

    pub fn projection_counts(&self) -> serde_json::Value {
        serde_json::json!({"category_rows":self.category_rows.load(Ordering::Relaxed),
            "business_rows":self.business_rows.load(Ordering::Relaxed),
            "vector_rows":self.vector_rows.load(Ordering::Relaxed)})
    }

    pub async fn take_categories(&self, rows: &[RowAddress]) -> VortexResult<Vec<Option<String>>> {
        let business = self
            .capture
            .business_fields
            .as_ref()
            .ok_or_else(|| vortex_err!("Category projection requires captured field IDs"))?;
        let fields = [physical_name(business.category)];
        let mut groups: BTreeMap<u64, Vec<(usize, RowAddress)>> = BTreeMap::new();
        for (rank, row) in rows.iter().enumerate() {
            self.snapshot.validate_row(*row)?;
            groups.entry(row.file_id).or_default().push((rank, *row));
        }
        let mut result = vec![None; rows.len()];
        let mut context = self.session.create_execution_ctx();
        for (id, group) in groups {
            let selected: Vec<_> = group.iter().map(|(_, row)| *row).collect();
            let source = self
                .files
                .get(&id)
                .ok_or_else(|| vortex_err!("Unknown physical file ID"))?;
            let taken = source.take(&selected, &fields).await?;
            if taken.rows != selected {
                vortex_bail!("Category take changed row order");
            }
            let data = taken.data.execute::<StructArray>(&mut context)?;
            let categories = text_views(data.unmasked_field(0).clone(), &mut context, None)?;
            for ((rank, _), category) in group.into_iter().zip(categories) {
                result[rank] = owned_text(category)?;
            }
        }
        self.category_rows
            .fetch_add(rows.len() as u64, Ordering::Relaxed);
        Ok(result)
    }

    pub async fn take_vectors(&self, rows: &[RowAddress]) -> VortexResult<Vec<f32>> {
        let taken = self.take(rows, std::slice::from_ref(&self.field)).await?;
        let mut context = self.session.create_execution_ctx();
        let data = taken.data.execute::<StructArray>(&mut context)?;
        let vectors = data
            .unmasked_field(0)
            .clone()
            .execute::<FixedSizeListArray>(&mut context)?;
        let elements = vectors
            .elements()
            .clone()
            .execute::<PrimitiveArray>(&mut context)?;
        Ok(elements.as_slice::<f32>().to_vec())
    }

    pub async fn take_business(&self, rows: &[RowAddress]) -> VortexResult<Vec<BusinessRow>> {
        let business = self
            .capture
            .business_fields
            .as_ref()
            .ok_or_else(|| vortex_err!("Retained views require captured business field IDs"))?;
        let fields = [
            self.field.clone(),
            physical_name(business.id),
            physical_name(business.category),
            physical_name(business.payload),
        ];
        let mut groups: BTreeMap<u64, Vec<(usize, RowAddress)>> = BTreeMap::new();
        for (rank, row) in rows.iter().enumerate() {
            self.snapshot.validate_row(*row)?;
            groups.entry(row.file_id).or_default().push((rank, *row));
        }
        let mut result = vec![None; rows.len()];
        for (id, group) in groups {
            let selected: Vec<_> = group.iter().map(|(_, row)| *row).collect();
            let source = self
                .files
                .get(&id)
                .ok_or_else(|| vortex_err!("Unknown physical file ID"))?;
            let taken = source.take(&selected, &fields).await?;
            if taken.rows != selected {
                vortex_bail!("Business take changed row order");
            }
            let decoded = project_business(
                &taken.data,
                self.capture.dimension,
                &self.session,
                None,
                None,
            )?;
            for ((rank, _), row) in group.into_iter().zip(decoded) {
                result[rank] = Some(row.into_row()?);
            }
        }
        self.business_rows
            .fetch_add(rows.len() as u64, Ordering::Relaxed);
        result
            .into_iter()
            .map(|row| row.ok_or_else(|| vortex_err!("Missing business row")))
            .collect()
    }

    fn adapter(&self) -> VectorAdapter {
        VectorAdapter {
            dimension: self.capture.dimension,
            field: self.field.clone(),
            snapshot: self.snapshot.clone(),
            session: self.session.clone(),
        }
    }
}

// These views keep the selected Vortex buffers alive without copying the
// strings. In a ranked take, admit the entire B/F selection before converting
// any of the views into owned SQL result strings.
pub(crate) struct BusinessView {
    id: Option<i64>,
    embedding: Vec<f32>,
    category: Option<ByteBuffer>,
    payload: Option<ByteBuffer>,
}

fn owned_text(bytes: Option<ByteBuffer>) -> VortexResult<Option<String>> {
    bytes
        .map(|bytes| {
            std::str::from_utf8(&bytes)
                .map(str::to_owned)
                .map_err(|error| vortex_err!("Invalid business UTF-8: {error}"))
        })
        .transpose()
}

impl BusinessView {
    pub(crate) fn into_row(self) -> VortexResult<BusinessRow> {
        Ok(BusinessRow {
            id: self.id,
            embedding: self.embedding,
            category: owned_text(self.category)?,
            payload: owned_text(self.payload)?,
        })
    }
}

fn ranked_dictionary_positions<T: Copy + TryInto<usize>>(
    codes: &[T],
    valid: &vortex::mask::Mask,
    value_count: usize,
) -> VortexResult<Vec<(usize, usize)>> {
    let mut positions = Vec::with_capacity(codes.len());
    for (row, (&code, present)) in codes.iter().zip(valid.iter()).enumerate() {
        if present {
            let index = code
                .try_into()
                .ok()
                .filter(|&i| i < value_count)
                .ok_or_else(|| vortex_err!("Ranked dictionary index out of range"))?;
            positions.push((index, row));
        }
    }
    Ok(positions)
}

// A normal FSST take gathers compressed bytes by code. Decompressing that
// result would allocate one copy per occurrence before the text budget is
// checked. Filter to the distinct referenced values and gather views.
fn take_fsst_views(
    values: &ArrayRef,
    parent: &ArrayRef,
    slot: usize,
    context: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    use vortex::array::arrays::Dict;
    use vortex::array::arrays::dict::DictArraySlotsExt;

    let Some(dict) = parent.as_opt::<Dict>() else {
        return Ok(None);
    };
    if slot != 1 {
        return Ok(None);
    }
    // Both the view gather and its lazy validity gather use the indices.
    // Share one admitted decode of the codes and their own validity.
    let codes = dict.codes().clone().execute::<PrimitiveArray>(context)?;
    let valid = codes.validity()?.execute_mask(codes.len(), context)?;
    let mut positions = vortex::array::match_each_integer_ptype!(codes.ptype(), |P| {
        ranked_dictionary_positions(codes.as_slice::<P>(), &valid, values.len())?
    });
    if positions.is_empty() {
        if codes.is_empty() {
            return Ok(Some(
                vortex::array::Canonical::empty(parent.dtype()).into_array(),
            ));
        }
        let null = vortex::scalar::Scalar::null(parent.dtype().clone());
        return Ok(Some(
            vortex::array::arrays::ConstantArray::new(null, codes.len()).into_array(),
        ));
    }
    // A sorted, unique mask lets the FSST filter select compressed bytes
    // before decompression. Remap the positions to the compact dictionary.
    positions.sort_unstable();
    let mut selected = Vec::with_capacity(positions.len().min(values.len()));
    let mut remapped = vortex::buffer::BufferMut::<u32>::zeroed(codes.len());
    for (code, row) in positions {
        if selected.last() != Some(&code) {
            selected.push(code);
        }
        remapped[row] = u32::try_from(selected.len() - 1)
            .map_err(|_| vortex_err!("Ranked dictionary exceeds the index range"))?;
    }
    let validity = Validity::from_mask(valid, codes.dtype().nullability());
    let indices = PrimitiveArray::new(remapped.freeze(), validity);
    let mask = vortex::mask::Mask::from_indices(values.len(), selected);
    let views = values.filter(mask)?.execute::<VarBinViewArray>(context)?;
    Ok(Some(views.take(indices.into_array())?))
}

fn ranked_context() -> ExecutionCtx {
    use std::sync::LazyLock;
    use vortex::array::ArrayVTable;
    use vortex::array::arrays::Dict;
    use vortex::array::optimizer::kernels::ArrayKernelsExt;
    use vortex::encodings::fsst::FSST;

    // Kernels run in registration order. Give this single pair precedence
    // while keeping all file encodings, compressed filters and numeric takes.
    // The registry is shared. Every projection gets a fresh execution context.
    static SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
        let session = vortex::array::array_session();
        session
            .kernels()
            .register_execute_parent(Dict.id(), FSST.id(), &[take_fsst_views]);
        vortex::file::register_default_encodings(&session);
        session
    });
    SESSION.create_execution_ctx()
}

pub(crate) fn project_business(
    data: &ArrayRef,
    dimension: u32,
    session: &VortexSession,
    mut text_budget: Option<&mut usize>,
    scored_vectors: Option<&[f32]>,
) -> VortexResult<Vec<BusinessView>> {
    if dimension == 0 {
        vortex_bail!("Business projection requires a positive vector dimension");
    }
    let vectors = match scored_vectors {
        Some(vectors) => Cow::Borrowed(vectors),
        None => Cow::Owned(decode_vectors(data, dimension, session, None)?),
    };
    if data.len().checked_mul(dimension as usize) != Some(vectors.len()) {
        vortex_bail!("Business projection does not match the selected vectors");
    }
    let id_field = usize::from(scored_vectors.is_none());
    let mut context = if text_budget.is_some() {
        ranked_context()
    } else {
        session.create_execution_ctx()
    };
    let data = data.clone().execute::<StructArray>(&mut context)?;
    let ids = data
        .unmasked_field(id_field)
        .clone()
        .execute::<PrimitiveArray>(&mut context)?;
    if ids.ptype() != PType::I64 {
        vortex_bail!("Business id requires BIGINT");
    }
    let validity = ids.validity()?.execute_mask(ids.len(), &mut context)?;
    let categories = text_views(
        data.unmasked_field(id_field + 1).clone(),
        &mut context,
        text_budget.as_deref_mut(),
    )?;
    let payloads = text_views(
        data.unmasked_field(id_field + 2).clone(),
        &mut context,
        text_budget,
    )?;
    Ok(vectors
        .chunks_exact(dimension as usize)
        .zip(categories)
        .zip(payloads)
        .enumerate()
        .map(|(offset, ((embedding, category), payload))| BusinessView {
            id: validity
                .value(offset)
                .then(|| ids.as_slice::<i64>()[offset]),
            embedding: embedding.to_vec(),
            category,
            payload,
        })
        .collect())
}

fn text_views(
    array: ArrayRef,
    context: &mut ExecutionCtx,
    mut text_budget: Option<&mut usize>,
) -> VortexResult<Vec<Option<ByteBuffer>>> {
    let values = array.execute::<VarBinViewArray>(context)?;
    let validity = values.validity()?.execute_mask(values.len(), context)?;
    validity
        .iter()
        .enumerate()
        .map(|(index, valid)| {
            if valid {
                // bytes_at returns a slice, even for an inline BinaryView.
                // Count every selected occurrence of shared dictionary data.
                let bytes = values.bytes_at(index);
                if let Some(remaining) = text_budget.as_deref_mut() {
                    *remaining = remaining.checked_sub(bytes.len()).ok_or_else(|| {
                        vortex_err!(
                            "DUCKLAKE_RANKED_BUSINESS_BUDGET: selected text exceeds its byte budget"
                        )
                    })?;
                }
                Ok(Some(bytes))
            } else {
                Ok(None)
            }
        })
        .collect()
}

impl VectorAdapter {
    fn vectors(&self, batch: &SourceBatch) -> VortexResult<Vec<f32>> {
        decode_vectors(&batch.data, self.dimension, &self.session, None)
    }
}

// Do not ask the executor to canonicalize a Chunked<List>. Its canonical
// swizzle makes every child ListView exact, potentially allocating an index
// for the entire original component backing before a selected row is read.
struct VectorShape;
impl Matcher for VectorShape {
    type Match<'a> = ();

    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        (array.as_opt::<Chunked>().is_some()
            || array.as_opt::<Struct>().is_some()
            || array.as_opt::<List>().is_some()
            || array.as_opt::<ListView>().is_some())
        .then_some(())
    }
}

// Resolve lazy filters/takes only until a physical shape is available.
// Traverse chunked structs and list fields in source order, retaining each
// ListView's original backing instead of rebuilding or concatenating lists.
fn visit_vector_views(
    data: &ArrayRef,
    context: &mut ExecutionCtx,
    mut visit: impl FnMut(&ListViewArray, &mut ExecutionCtx) -> VortexResult<()>,
) -> VortexResult<()> {
    let mut pending = vec![data.clone()];
    let mut rows = 0usize;
    while let Some(array) = pending.pop() {
        let array = array.execute_until::<VectorShape>(context)?;
        if let Some(chunked) = array.as_opt::<Chunked>() {
            pending.extend(chunked.chunks().into_iter().rev());
            continue;
        }
        if let Some(batch) = array.as_opt::<Struct>() {
            pending.push(batch.unmasked_field(0).clone());
            continue;
        }
        // List -> ListView derives only offsets/sizes. A physical ListView
        // is already canonical; neither operation rebuilds its elements.
        let view = array.execute::<ListViewArray>(context)?;
        rows = rows
            .checked_add(view.len())
            .ok_or_else(|| vortex_err!("DuckLake vector row count overflow"))?;
        visit(&view, context)?;
    }
    if rows != data.len() {
        vortex_bail!("DuckLake vector projection returned an unexpected row count");
    }
    Ok(())
}

fn validate_vector_view(
    view: &ListViewArray,
    dimension: u32,
    context: &mut ExecutionCtx,
) -> VortexResult<()> {
    if !view
        .validity()?
        .execute_mask(view.len(), context)?
        .all_true()
    {
        vortex_bail!("Index vectors cannot contain NULL lists");
    }
    let sizes = view.sizes().clone().execute::<PrimitiveArray>(context)?;
    let valid_sizes = vortex::array::match_each_integer_ptype!(sizes.ptype(), |O| {
        sizes
            .as_slice::<O>()
            .iter()
            .all(|size| i128::from(*size) == i128::from(dimension))
    });
    if !valid_sizes || dimension == 0 {
        vortex_bail!("Index vector dimension mismatch");
    }
    if !matches!(view.elements().dtype(), DType::Primitive(PType::F32, _)) {
        vortex_bail!("Index vectors must have FLOAT components");
    }
    Ok(())
}

// F preflight uses the same chunk-aware shape traversal as scoring. No
// component array is materialized merely to validate list widths/validity.
pub(crate) fn validate_vector_shapes(
    data: &ArrayRef,
    dimension: u32,
    session: &VortexSession,
) -> VortexResult<()> {
    let mut context = session.create_execution_ctx();
    visit_vector_views(data, &mut context, |view, context| {
        validate_vector_view(view, dimension, context)
    })
}

fn vector_offsets<T: Copy + TryInto<usize>>(offsets: &[T]) -> VortexResult<Vec<usize>> {
    offsets
        .iter()
        .map(|&offset| {
            offset
                .try_into()
                .map_err(|_| vortex_err!("Invalid DuckLake list offset"))
        })
        .collect()
}

// Both B and F decode each retained list backing once per chunk and copy
// selected ranges directly; F shares an independent backing-byte limit.
pub(crate) fn decode_vectors(
    data: &ArrayRef,
    dimension: u32,
    session: &VortexSession,
    mut backing_bytes: Option<&mut usize>,
) -> VortexResult<Vec<f32>> {
    let width = dimension as usize;
    if width == 0 {
        vortex_bail!("Index vector dimension mismatch");
    }
    let count = data
        .len()
        .checked_mul(width)
        .ok_or_else(|| vortex_err!("DuckLake vector length overflow"))?;
    if backing_bytes.is_some() && count > 16 * 1024 * 1024 / std::mem::size_of::<f32>() {
        vortex_bail!("DUCKLAKE_F_VECTOR_BYTES: vector projection exceeds its decoded byte budget");
    }
    let mut values = Vec::with_capacity(count);
    let mut context = session.create_execution_ctx();
    visit_vector_views(data, &mut context, |view, context| {
        validate_vector_view(view, dimension, context)?;
        let offsets = view.offsets().clone().execute::<PrimitiveArray>(context)?;
        let offsets = vortex::array::match_each_integer_ptype!(offsets.ptype(), |O| {
            vector_offsets(offsets.as_slice::<O>())
        })?;
        if offsets.len() != view.len() {
            vortex_bail!("DuckLake vector projection returned unexpected list offsets");
        }
        let elements = view.elements();
        if let Some(remaining) = backing_bytes.as_deref_mut() {
            let bytes = elements
                .len()
                .checked_mul(std::mem::size_of::<f32>())
                .ok_or_else(|| vortex_err!("DuckLake F vector backing length overflow"))?;
            *remaining = remaining.checked_sub(bytes).ok_or_else(|| {
                vortex_err!(
                    "DUCKLAKE_F_VECTOR_BYTES: vector backing exceeds its decoded byte budget"
                )
            })?;
        }
        for &start in &offsets {
            if start
                .checked_add(width)
                .is_none_or(|end| end > elements.len())
            {
                vortex_bail!("DuckLake list offset exceeds its elements");
            }
        }
        let elements = elements.clone().execute::<PrimitiveArray>(context)?;
        if elements.ptype() != PType::F32 {
            vortex_bail!("Index vectors must have FLOAT components");
        }
        let valid_components = elements.validity()?.execute_mask(elements.len(), context)?;
        let elements = elements.as_slice::<f32>();
        for start in offsets {
            let range = start..start + width;
            if range.clone().any(|offset| !valid_components.value(offset)) {
                vortex_bail!("Index vectors cannot contain NULL components");
            }
            let selected = &elements[range];
            if selected.iter().any(|value| !value.is_finite()) {
                vortex_bail!("Index vectors must have finite components");
            }
            values.extend_from_slice(selected);
        }
        Ok(())
    })?;
    if values.len() != count {
        vortex_bail!("DuckLake vector projection returned an unexpected element count");
    }
    Ok(values)
}

impl VectorAdapter {
    fn batch(&self, rows: Vec<RowAddress>, values: Vec<f32>) -> VortexResult<SourceBatch> {
        let vectors = FixedSizeListArray::new(
            PrimitiveArray::new(Buffer::from(values), Validity::NonNullable).into_array(),
            self.dimension,
            Validity::NonNullable,
            rows.len(),
        );
        SourceBatch::try_new(
            &self.snapshot,
            rows,
            StructArray::try_from_iter([(self.field.as_str(), vectors.into_array())])?.into_array(),
        )
    }
}

#[async_trait]
impl IndexSource for PhysicalSource {
    fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    fn scan(
        &self,
        files: &[u64],
        fields: &[String],
    ) -> VortexResult<BoxStream<'static, VortexResult<SourceBatch>>> {
        self.validate_projection(fields)?;
        let mut streams = Vec::new();
        for id in files {
            let source = self
                .files
                .get(id)
                .ok_or_else(|| vortex_err!("Unknown physical file ID"))?;
            let adapter = self.adapter();
            let stream = source.scan(&[*id], fields)?.map(move |batch| {
                let batch = batch?;
                let values = adapter.vectors(&batch)?;
                adapter.batch(batch.rows, values)
            });
            streams.push(Box::pin(stream) as BoxStream<'static, VortexResult<SourceBatch>>);
        }
        Ok(Box::pin(futures::stream::iter(streams).flatten()))
    }

    async fn take(&self, rows: &[RowAddress], fields: &[String]) -> VortexResult<SourceBatch> {
        self.validate_projection(fields)?;
        let dimension = self.capture.dimension as usize;
        let mut groups: BTreeMap<u64, Vec<(usize, RowAddress)>> = BTreeMap::new();
        for (rank, row) in rows.iter().enumerate() {
            self.snapshot.validate_row(*row)?;
            groups.entry(row.file_id).or_default().push((rank, *row));
        }
        let mut values = vec![0.0; rows.len() * dimension];
        for (id, group) in groups {
            let selected: Vec<_> = group.iter().map(|(_, row)| *row).collect();
            let source = self
                .files
                .get(&id)
                .ok_or_else(|| vortex_err!("Unknown physical file ID"))?;
            let taken = source.take(&selected, fields).await?;
            if taken.rows != selected {
                vortex_bail!("Physical take changed row order");
            }
            let vectors = self.adapter().vectors(&taken)?;
            for (offset, (rank, _)) in group.iter().enumerate() {
                values[rank * dimension..(rank + 1) * dimension]
                    .copy_from_slice(&vectors[offset * dimension..(offset + 1) * dimension]);
            }
        }
        self.vector_rows
            .fetch_add(rows.len() as u64, Ordering::Relaxed);
        self.adapter().batch(rows.to_vec(), values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::VortexSessionDefault;
    use vortex::array::arrays::ConstantArray;
    use vortex::scalar::Scalar;

    #[test]
    fn checked_integer_offsets_preserve_order_and_reject_negative_values() -> VortexResult<()> {
        assert_eq!(vector_offsets(&[9_u16, 0, 9])?, [9, 0, 9]);
        assert!(vector_offsets(&[0_i64, -1]).is_err());
        Ok(())
    }

    #[test]
    fn ranked_views_charge_selected_bytes_and_own_results_after_admission() -> VortexResult<()> {
        use vortex::mask::Mask;
        let session = VortexSession::default();
        let payload = "selected payload beyond inline length";
        let data = StructArray::from_fields(&[
            ("id", PrimitiveArray::from_iter([7_i64, 8, 9]).into_array()),
            (
                "category",
                VarBinViewArray::from_iter_nullable_str([Some("红"), Some("omitted"), None])
                    .into_array(),
            ),
            (
                "payload",
                VarBinViewArray::from_iter_nullable_str([Some(payload), Some("omitted"), Some("")])
                    .into_array(),
            ),
        ])?
        .into_array()
        .filter(Mask::from_iter([true, false, true]))?;
        let mut remaining = "红".len() + payload.len();
        let views = project_business(&data, 1, &session, Some(&mut remaining), Some(&[1.0, 3.0]))?;
        assert_eq!(remaining, 0);
        drop(data);
        let rows = views
            .into_iter()
            .map(BusinessView::into_row)
            .collect::<VortexResult<Vec<_>>>()?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].id, Some(7));
        assert_eq!(rows[0].category.as_deref(), Some("红"));
        assert_eq!(rows[0].payload.as_deref(), Some(payload));
        assert_eq!(rows[1].id, Some(9));
        assert_eq!(rows[1].embedding, [3.0]);
        assert_eq!(rows[1].category, None);
        assert_eq!(rows[1].payload.as_deref(), Some(""));
        Ok(())
    }

    #[test]
    fn ranked_views_keep_numeric_take_kernels_for_encoded_validity() {
        use vortex::array::ArrayVTable;
        use vortex::array::arrays::Dict;
        use vortex::array::optimizer::kernels::ArrayKernelsExt;
        use vortex::encodings::runend::RunEnd;
        use vortex::encodings::sequence::Sequence;

        let context = ranked_context();
        let kernels = context.session().kernels();
        assert!(kernels.has_execute_parent(Dict.id(), RunEnd.id()));
        assert!(kernels.has_execute_parent(Dict.id(), Sequence.id()));
    }

    #[test]
    fn ranked_views_filter_sparse_compressed_columns_before_decoding() -> VortexResult<()> {
        use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};
        use vortex::mask::Mask;
        use vortex_onpair::{DEFAULT_CONFIG, onpair_compress};

        let session = VortexSession::default();
        let mut context = session.create_execution_ctx();
        let strings = VarBinViewArray::from_iter_str(
            (0..128).map(|i| format!("sparse compressed row {i:03}")),
        )
        .into_array();
        let compressor = fsst_train_compressor(&strings, &mut context)?;
        let fsst = fsst_compress(&strings, &compressor, &mut context)?.into_array();
        let onpair = onpair_compress(&strings, DEFAULT_CONFIG, &mut context)?;
        for column in [fsst, onpair] {
            let mask = Mask::from_iter((0..128).map(|i| i == 0 || i == 127));
            let selected = column
                .filter(mask)?
                .execute::<VarBinViewArray>(&mut ranked_context())?;
            assert_eq!(selected.bytes_at(0).as_ref(), b"sparse compressed row 000");
            assert_eq!(selected.bytes_at(1).as_ref(), b"sparse compressed row 127");
            assert_eq!(
                selected.buffer(0).len(),
                2 * "sparse compressed row 000".len()
            );
        }
        Ok(())
    }

    #[test]
    fn ranked_views_decode_fsst_dictionary_values_before_gathering_codes() -> VortexResult<()> {
        use vortex::array::arrays::DictArray;
        use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};
        let session = VortexSession::default();
        let mut context = session.create_execution_ctx();
        let long = "compressed dictionary payload".repeat(256);
        let strings = VarBinViewArray::from_iter_str([long.as_str(), "short"]).into_array();
        let compressor = fsst_train_compressor(&strings, &mut context)?;
        let values = fsst_compress(&strings, &compressor, &mut context)?.into_array();
        let codes = PrimitiveArray::from_iter([0_u32, 1, 0, 0]).into_array();
        let data = StructArray::from_fields(&[
            ("id", PrimitiveArray::from_iter(0_i64..4).into_array()),
            (
                "category",
                ConstantArray::new(Scalar::from("x"), 4).into_array(),
            ),
            ("payload", DictArray::try_new(codes, values)?.into_array()),
        ])?
        .into_array();
        let size = 4 + 3 * long.len() + "short".len();
        let mut remaining = size;
        let vectors = [1.0; 4];
        let rows = project_business(&data, 1, &session, Some(&mut remaining), Some(&vectors))?;
        assert_eq!(remaining, 0);
        let bytes = |i: usize| rows[i].payload.as_deref().unwrap();
        assert_eq!(bytes(0), long.as_bytes());
        assert_eq!(bytes(1), b"short");
        // Repeated codes must share the decoded bytes, not just compare equal.
        assert_eq!(bytes(0).as_ptr(), bytes(2).as_ptr());
        assert_eq!(bytes(0).as_ptr(), bytes(3).as_ptr());
        let mut short = size - 1;
        assert!(
            project_business(&data, 1, &session, Some(&mut short), Some(&vectors))
                .is_err_and(|e| e.to_string().contains("DUCKLAKE_RANKED_BUSINESS_BUDGET"))
        );
        Ok(())
    }

    #[test]
    fn ranked_views_only_decode_distinct_referenced_fsst_values() -> VortexResult<()> {
        use vortex::array::arrays::DictArray;
        use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};

        let mut context = ranked_context();
        let skipped = "unused dictionary payload".repeat(512);
        let first = "first selected dictionary payload";
        let last = "last selected dictionary payload";
        let strings = VarBinViewArray::from_iter_str([first, skipped.as_str(), last]).into_array();
        let compressor = fsst_train_compressor(&strings, &mut context)?;
        let values = fsst_compress(&strings, &compressor, &mut context)?.into_array();
        let indices = PrimitiveArray::from_option_iter([Some(2_i32), None, Some(0), Some(2)]);
        let dict = DictArray::try_new(indices.into_array(), values.clone())?.into_array();
        let views = dict.execute::<VarBinViewArray>(&mut context)?;
        assert_eq!(views.buffer(0).len(), first.len() + last.len());
        assert_eq!(views.bytes_at(0).as_ref(), last.as_bytes());
        assert_eq!(views.bytes_at(2).as_ref(), first.as_bytes());
        assert_eq!(views.bytes_at(3).as_ptr(), views.bytes_at(0).as_ptr());
        let nulls = PrimitiveArray::from_option_iter([None::<i32>; 4]).into_array();
        let dict = DictArray::try_new(nulls, values.clone())?.into_array();
        let only_nulls = take_fsst_views(&values, &dict, 1, &mut context)?.unwrap();
        assert!(only_nulls.validity()?.definitely_all_null());
        assert!(
            only_nulls
                .as_opt::<vortex::array::arrays::Constant>()
                .is_some()
        );
        Ok(())
    }

    #[test]
    fn ranked_views_share_decoded_indices_with_nullable_dictionary_validity() -> VortexResult<()> {
        use vortex::array::arrays::DictArray;
        use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};
        use vortex::encodings::zstd::Zstd;

        let mut context = ranked_context();
        let strings = VarBinViewArray::from_iter_nullable_str([
            Some("one long dictionary value"),
            None,
            Some("tail"),
        ])
        .into_array();
        let compressor = fsst_train_compressor(&strings, &mut context)?;
        let values = fsst_compress(&strings, &compressor, &mut context)?.into_array();
        let indices =
            PrimitiveArray::from_option_iter([Some(0_u32), Some(1), None, Some(2), Some(0)]);
        let codes = Zstd::from_primitive(&indices, 1, 5, &mut context)?.into_array();
        let dict = DictArray::try_new(codes, values.clone())?.into_array();
        let pending = take_fsst_views(&values, &dict, 1, &mut context)?.unwrap();
        // The pending gather (including its validity) may only reference
        // the decoded indices. No second execution of the Zstd input.
        let mut stack = vec![pending];
        while let Some(array) = stack.pop() {
            assert!(array.as_opt::<Zstd>().is_none());
            stack.extend(array.children_iter().cloned());
        }
        let mut remaining = 2 * "one long dictionary value".len() + "tail".len();
        let views = text_views(dict, &mut context, Some(&mut remaining))?;
        assert_eq!(remaining, 0);
        assert_eq!(
            views[0].as_deref(),
            Some("one long dictionary value".as_bytes())
        );
        assert_eq!(views[1], None);
        assert_eq!(views[2], None);
        assert_eq!(views[3].as_deref(), Some("tail".as_bytes()));
        assert_eq!(views[4], views[0]);
        Ok(())
    }

    #[test]
    fn ranked_views_share_one_budget_across_files_and_repeated_values() -> VortexResult<()> {
        let session = VortexSession::default();
        let value = "shared long dictionary value";
        let data = StructArray::from_fields(&[
            ("id", PrimitiveArray::from_iter([1_i64, 2]).into_array()),
            (
                "category",
                ConstantArray::new(Scalar::from("x"), 2).into_array(),
            ),
            (
                "payload",
                ConstantArray::new(Scalar::from(value), 2).into_array(),
            ),
        ])?
        .into_array();
        let vectors = [1.0, 2.0];
        let file_bytes = 2 * (value.len() + 1);
        let mut remaining = 2 * file_bytes - 1;
        let first = project_business(&data, 1, &session, Some(&mut remaining), Some(&vectors))?;
        assert_eq!(first.len(), 2);
        assert_eq!(remaining, file_bytes - 1);
        assert!(
            project_business(&data, 1, &session, Some(&mut remaining), Some(&vectors))
                .is_err_and(|e| e.to_string().contains("DUCKLAKE_RANKED_BUSINESS_BUDGET"))
        );
        assert!(project_business(&data, 1, &session, None, Some(&vectors[..1])).is_err());
        Ok(())
    }

    #[test]
    fn chunked_selected_lists_preserve_backing_and_source_order() -> VortexResult<()> {
        use vortex::array::arrays::ChunkedArray;
        use vortex::mask::Mask;
        let make_view = |value| {
            let backing = ConstantArray::new(Scalar::from(value), 1000).into_array();
            let offsets = PrimitiveArray::from_iter([0_u64, 984]).into_array();
            let sizes = PrimitiveArray::from_iter([16_u64, 16]).into_array();
            ListViewArray::new(backing, offsets, sizes, Validity::NonNullable).into_array()
        };
        let field = ChunkedArray::from_iter([make_view(2.0_f32), make_view(3.0_f32)]).into_array();
        // Exercise a lazy noncontiguous selection before the chunk-aware matcher.
        let selected = field.filter(Mask::from_iter([true, false, true, true]))?;
        let data = StructArray::from_fields(&[("embedding", selected)])?.into_array();
        let session = VortexSession::default();
        validate_vector_shapes(&data, 16, &session)?;
        assert!(validate_vector_shapes(&data, 15, &session).is_err());
        let mut budget = 8000;
        let values = decode_vectors(&data, 16, &session, Some(&mut budget))?;
        let mut expected = vec![2.0_f32; 16];
        expected.extend(vec![3.0_f32; 32]);
        assert_eq!(values, expected);
        assert_eq!(budget, 0);
        assert_eq!(decode_vectors(&data, 16, &session, None)?, expected);
        let mut insufficient = 7999;
        assert!(decode_vectors(&data, 16, &session, Some(&mut insufficient)).is_err());

        // A chunked batch itself must also preserve the physical list views.
        let first = StructArray::from_fields(&[("embedding", make_view(2.0_f32))])?.into_array();
        let second = StructArray::from_fields(&[("embedding", make_view(3.0_f32))])?.into_array();
        let data = ChunkedArray::from_iter([first, second]).into_array();
        let mut budget = 8000;
        assert_eq!(
            decode_vectors(&data, 16, &session, Some(&mut budget))?,
            [vec![2.0_f32; 32], vec![3.0_f32; 32]].concat()
        );
        assert_eq!(budget, 0);
        Ok(())
    }

    #[test]
    fn sparse_list_views_share_one_bounded_backing_decode() -> VortexResult<()> {
        let backing = ConstantArray::new(Scalar::from(2.0_f32), 1000).into_array();
        let offsets = PrimitiveArray::from_iter([0_u64, 984]).into_array();
        let sizes = PrimitiveArray::from_iter([16_u64, 16]).into_array();
        let views = ListViewArray::new(backing, offsets, sizes, Validity::NonNullable).into_array();
        let data = StructArray::from_fields(&[("embedding", views)])?.into_array();
        let session = VortexSession::default();
        let mut budget = 4000;
        let values = decode_vectors(&data, 16, &session, Some(&mut budget))?;
        assert_eq!(decode_vectors(&data, 16, &session, None)?, values);
        assert_eq!(values, vec![2.0_f32; 32]);
        assert_eq!(budget, 0);
        assert!(decode_vectors(&data, 16, &session, Some(&mut budget)).is_err());
        Ok(())
    }
}
