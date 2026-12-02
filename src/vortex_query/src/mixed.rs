//! Explicit B (ANN files), F (scan files), T (inlined rows) query plan.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::BinaryHeap;
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use serde::Deserialize;
use serde::Serialize;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::FixedSizeListArray;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::buffer::ByteBuffer;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_err;
use vortex::session::VortexSession;
use vortex_index::DistanceMetric;
use vortex_index::IndexSource;
use vortex_index::RowAddress;
use vortex_index::RowFilter;
use vortex_index::SearchMode;
use vortex_index::VectorSearchOptions;
use vortex_index::file::file_version;
use vortex_index_spfresh::SPFRESH_ID;

use crate::admission;
use crate::file_index;
use crate::lease::IndexLease;
use crate::lease::ViewBudget;
use crate::source::BusinessRow;
use crate::source::Capture;
use crate::source::PhysicalSource;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RowRef {
    File { file_id: u64, row_offset: u64 },
    Inline { source: String, row_id: u64 },
}

impl From<RowAddress> for RowRef {
    fn from(row: RowAddress) -> Self {
        Self::File {
            file_id: row.file_id,
            row_offset: row.row_offset,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct InlineRow {
    row_ref: RowRef,
    row: BusinessRow,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedCapture {
    pub format_version: u32,
    pub file_capture: Capture,
    inline_rows: Vec<InlineRow>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedRequest {
    query: Vec<f32>,
    k: usize,
    allow: Option<Vec<RowRef>>,
}

#[derive(Clone)]
pub(crate) struct Candidate {
    pub row_ref: RowRef,
    pub distance: f32,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Candidate {}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then_with(|| self.row_ref.cmp(&other.row_ref))
    }
}

pub(crate) struct TopK {
    k: usize,
    heap: BinaryHeap<Candidate>,
}

impl TopK {
    pub(crate) fn new(k: usize) -> Self {
        Self {
            k,
            heap: BinaryHeap::with_capacity(k),
        }
    }

    fn offer(&mut self, candidate: Candidate) {
        if self.heap.len() < self.k {
            self.heap.push(candidate);
        } else if self.heap.peek().is_some_and(|worst| &candidate < worst) {
            self.heap.pop();
            self.heap.push(candidate);
        }
    }

    pub(crate) fn offer_vector(
        &mut self,
        row_ref: RowRef,
        query: &[f32],
        vector: &[f32],
        skip_overflow: bool,
    ) -> VortexResult<()> {
        let distance = squared_l2(query, vector);
        if distance.is_finite() {
            self.offer(Candidate { row_ref, distance });
        } else if !skip_overflow || distance != f32::INFINITY {
            vortex_bail!("Squared L2 distance overflow");
        }
        Ok(())
    }

    pub(crate) fn into_sorted(self) -> Vec<Candidate> {
        self.heap.into_sorted_vec()
    }
}

fn squared_l2(query: &[f32], vector: &[f32]) -> f32 {
    query.iter().zip(vector).fold(0.0f64, |total, (a, b)| {
        let difference = f64::from(*a) - f64::from(*b);
        total + difference * difference
    }) as f32
}

#[derive(Serialize)]
pub struct MixedHit {
    pub row_ref: RowRef,
    pub distance: f32,
    pub row: BusinessRow,
}

#[derive(Serialize)]
pub struct Routes {
    indexed_files: Vec<u64>,
    scan_files: Vec<u64>,
    ann_calls: usize,
    ann_candidates: usize,
    scanned_rows: usize,
    scan_eligible_rows: usize,
    inline_rows: usize,
    inline_eligible_rows: usize,
    merge_candidates: usize,
}

#[derive(Serialize)]
pub struct MixedResult {
    pub hits: Vec<MixedHit>,
    pub routes: Routes,
}

pub struct DynamicCandidates {
    pub covered: BTreeSet<RowAddress>,
    pub hits: Vec<RowAddress>,
    pub searched: bool,
}

pub struct MixedView {
    pub leases: Vec<IndexLease>,
    pub source: Arc<PhysicalSource>,
    pub digest: String,
    pub inline_bytes: usize,
    inline: BTreeMap<RowRef, BusinessRow>,
    visible: BTreeSet<RowAddress>,
    indexed_files: Vec<u64>,
    scan_files: Vec<u64>,
    pub catalog_revision: Option<u64>,
}

pub enum ViewInput {
    Mixed { reference: PathBuf },
    Admitted { reference: PathBuf },
    Catalogued { index_name: String },
}

enum SourceTransport {
    Paths,
    Staged(admission::Pins),
    Buffers(BTreeMap<u64, ByteBuffer>),
}
struct PreparedView {
    captured: MixedCapture,
    transport: SourceTransport,
    catalog: Option<admission::CatalogIndex>,
    input: Option<ViewInput>,
    digest: String,
}

impl MixedView {
    pub async fn open(
        capture: &Path,
        input: ViewInput,
        leases: &Path,
        budget: ViewBudget,
        session: VortexSession,
    ) -> VortexResult<Self> {
        if !capture.is_absolute() {
            vortex_bail!("Retained view paths must be absolute");
        }
        let admitted = !matches!(&input, ViewInput::Mixed { .. });
        let max_bytes = if admitted { 160 } else { 64 } * 1024 * 1024;
        if fs::metadata(capture)?.len() > max_bytes {
            vortex_bail!("Mixed capture exceeds its byte budget");
        }
        let bytes = fs::read(capture)?;
        Self::from_bytes(&bytes, input, leases, budget, session, &|_| Ok(())).await
    }

    pub async fn from_bytes(
        bytes: &[u8],
        input: ViewInput,
        leases: &Path,
        budget: ViewBudget,
        session: VortexSession,
        check: &dyn Fn(&str) -> VortexResult<()>,
    ) -> VortexResult<Self> {
        check("before_open")?;
        let max_bytes = if matches!(&input, ViewInput::Mixed { .. }) {
            64
        } else {
            160
        } * 1024
            * 1024;
        if bytes.len() > max_bytes {
            vortex_bail!("Mixed capture exceeds its byte budget");
        }
        let admitted = !matches!(&input, ViewInput::Mixed { .. });
        let mut catalog = None;
        let (captured, pins) = if let ViewInput::Catalogued { index_name } = &input {
            let (prepared, index) =
                admission::prepare_catalogued(bytes, index_name, budget.source_bytes, leases)?;
            catalog = Some(index);
            (prepared.capture, Some(prepared.pins))
        } else if admitted {
            let prepared = admission::prepare(bytes, budget.source_bytes, leases)?;
            (prepared.capture, Some(prepared.pins))
        } else {
            (
                serde_json::from_slice::<MixedCapture>(bytes)
                    .map_err(|error| vortex_err!("{error}"))?,
                None,
            )
        };
        Self::from_prepared(
            PreparedView {
                captured,
                transport: match pins {
                    Some(pins) => SourceTransport::Staged(pins),
                    None => SourceTransport::Paths,
                },
                catalog,
                input: Some(input),
                digest: file_version(bytes),
            },
            leases,
            budget,
            session,
            check,
        )
        .await
    }

    pub async fn from_binary(
        bytes: &[u8],
        name: &str,
        dynamic: bool,
        buffers: BTreeMap<u64, ByteBuffer>,
        leases: &Path,
        budget: ViewBudget,
        session: VortexSession,
        check: &dyn Fn(&str) -> VortexResult<()>,
    ) -> VortexResult<Self> {
        check("before_open")?;
        let (captured, catalog) = admission::prepare_binary(bytes, name, dynamic)?;
        Self::from_prepared(
            PreparedView {
                captured,
                transport: SourceTransport::Buffers(buffers),
                catalog,
                input: (!dynamic).then(|| ViewInput::Catalogued {
                    index_name: name.to_owned(),
                }),
                digest: file_version(bytes),
            },
            leases,
            budget,
            session,
            check,
        )
        .await
    }

    async fn from_prepared(
        prepared: PreparedView,
        leases: &Path,
        budget: ViewBudget,
        session: VortexSession,
        check: &dyn Fn(&str) -> VortexResult<()>,
    ) -> VortexResult<Self> {
        let PreparedView {
            captured,
            transport,
            catalog,
            input,
            digest,
        } = prepared;
        if captured.format_version != 1 || captured.file_capture.business_fields.is_none() {
            vortex_bail!("Mixed capture requires version 1 and business field IDs");
        }
        if captured.inline_rows.len() > budget.inline_rows {
            vortex_bail!("Retained inline row budget exceeded");
        }
        let inline_bytes = if captured.inline_rows.is_empty() {
            0
        } else {
            serde_json::to_vec(&captured.inline_rows)
                .map_err(|error| vortex_err!("{error}"))?
                .len()
        };
        if inline_bytes > budget.inline_bytes {
            vortex_bail!("Retained inline byte budget exceeded");
        }
        let mut inline = BTreeMap::new();
        for value in captured.inline_rows {
            let RowRef::Inline { source, .. } = &value.row_ref else {
                vortex_bail!("Inlined rows require an inline address, never a file ID");
            };
            if !source.starts_with("ducklake_inlined_data_")
                || source.len() > 256
                || value.row.embedding.len() != captured.file_capture.dimension as usize
                || value
                    .row
                    .embedding
                    .iter()
                    .any(|component| !component.is_finite())
            {
                vortex_bail!("Invalid inline identity or vector dimension/components");
            }
            if inline.insert(value.row_ref, value.row).is_some() {
                vortex_bail!("Duplicate inline row address");
            }
        }
        check("sources_staged")?;
        let source_capture =
            serde_json::to_vec(&captured.file_capture).map_err(|error| vortex_err!("{error}"))?;
        let source = Arc::new(match transport {
            SourceTransport::Buffers(buffers) => {
                PhysicalSource::open_buffers(&source_capture, session, budget.source_bytes, buffers)
                    .await?
            }
            SourceTransport::Staged(pins) => {
                PhysicalSource::open_pinned(
                    &source_capture,
                    session,
                    budget.source_bytes,
                    &pins.files,
                )
                .await?
            }
            SourceTransport::Paths => {
                PhysicalSource::open_with_budget(&source_capture, session, budget.source_bytes)
                    .await?
            }
        });
        check("source_pinned")?;
        let catalog_revision = catalog.as_ref().map(|index| index.revision);
        let dynamic = input.is_none();
        let descriptors = match input {
            Some(ViewInput::Mixed { reference } | ViewInput::Admitted { reference }) => {
                if !reference.is_absolute() {
                    vortex_bail!("Retained view paths must be absolute");
                }
                let descriptor = file_index::reference_for(&source, &reference)?;
                let root = reference
                    .parent()
                    .ok_or_else(|| vortex_err!("Reference parent required"))?
                    .to_path_buf();
                vec![(descriptor, root)]
            }
            Some(ViewInput::Catalogued { .. }) => {
                let index =
                    catalog.ok_or_else(|| vortex_err!("Catalogued index record required"))?;
                index
                    .reference
                    .segments
                    .into_iter()
                    .map(|segment| (segment.reference, segment.root))
                    .collect()
            }
            None => Vec::new(),
        };
        let mut covered = BTreeSet::new();
        let mut generations = BTreeSet::new();
        let mut paths = BTreeSet::new();
        for (descriptor, _) in &descriptors {
            file_index::validate_reference(&source, descriptor)?;
            if !generations.insert(descriptor.generation.generation.clone()) {
                vortex_bail!("Duplicate index segment generation");
            }
            for file in &descriptor.snapshot.files {
                if !covered.insert(file.id) {
                    vortex_bail!("Index segment file coverage overlaps");
                }
                if !paths.insert(file.uri.clone()) {
                    vortex_bail!("Index segment source paths overlap");
                }
            }
        }
        let (indexed_files, scan_files) = if dynamic {
            (Vec::new(), Vec::new())
        } else {
            source
                .snapshot()
                .files
                .iter()
                .map(|file| file.id)
                .partition(|file_id| covered.contains(file_id))
        };
        let mut opened = Vec::with_capacity(descriptors.len());
        let mut remaining = budget.artifact_bytes;
        for (descriptor, root) in descriptors {
            let lease = IndexLease::open_root(
                &root,
                &descriptor.generation,
                &descriptor.snapshot,
                leases,
                remaining,
            )
            .await?;
            remaining -= lease.artifact_bytes;
            let metadata = lease.index.metadata();
            let vector = lease
                .index
                .as_vector()
                .ok_or_else(|| vortex_err!("Vector capability required"))?;
            if metadata.backend != SPFRESH_ID
                || metadata.fields != [source.field.clone()]
                || metadata.covered_files
                    != descriptor
                        .snapshot
                        .files
                        .iter()
                        .map(|file| file.id)
                        .collect::<Vec<_>>()
                || vector.spec().dimension.get() != source.capture.dimension as usize
                || vector.spec().metric != DistanceMetric::SquaredL2
                || !vector.supports_filter()
            {
                vortex_bail!("File index coverage, field, metric or prefilter capability mismatch");
            }
            opened.push(lease);
            check("segment_opened")?;
        }
        check("after_open")?;
        let visible = source.capture.visible.iter().copied().collect();
        Ok(Self {
            leases: opened,
            source,
            digest,
            inline_bytes,
            inline,
            visible,
            indexed_files,
            scan_files,
            catalog_revision,
        })
    }

    pub fn artifact_bytes(&self) -> u64 {
        self.leases.iter().map(|lease| lease.artifact_bytes).sum()
    }

    pub fn generation(&self) -> Option<&str> {
        self.leases
            .last()
            .map(|lease| lease.index.metadata().generation.as_str())
    }

    pub fn generations(&self) -> Vec<&str> {
        self.leases
            .iter()
            .map(|lease| lease.index.metadata().generation.as_str())
            .collect()
    }

    pub fn inline_rows(&self) -> usize {
        self.inline.len()
    }

    pub fn check_digest(&self, digest: &str) -> VortexResult<()> {
        if self.digest != digest {
            vortex_bail!("Read view capture mismatch");
        }
        Ok(())
    }

    fn contains(&self, row: &RowRef) -> bool {
        match row {
            RowRef::File {
                file_id,
                row_offset,
            } => self.visible.contains(&RowAddress {
                file_id: *file_id,
                row_offset: *row_offset,
            }),
            RowRef::Inline { .. } => self.inline.contains_key(row),
        }
    }

    pub async fn fetch(&self, rows: &[RowRef]) -> VortexResult<Vec<BusinessRow>> {
        if rows.len() > 4096 {
            vortex_bail!("Retained fetch exceeds its row budget");
        }
        if rows.iter().any(|row| !self.contains(row)) {
            vortex_bail!("Retained fetch requires visible addresses from this read view");
        }
        let files: Vec<_> = rows
            .iter()
            .filter_map(|row| match row {
                RowRef::File {
                    file_id,
                    row_offset,
                } => Some(RowAddress {
                    file_id: *file_id,
                    row_offset: *row_offset,
                }),
                RowRef::Inline { .. } => None,
            })
            .collect();
        let mut fetched = self.source.take_business(&files).await?.into_iter();
        let result = rows
            .iter()
            .map(|row| match row {
                RowRef::File { .. } => fetched
                    .next()
                    .ok_or_else(|| vortex_err!("Missing file business row")),
                RowRef::Inline { .. } => self
                    .inline
                    .get(row)
                    .cloned()
                    .ok_or_else(|| vortex_err!("Missing inline business row")),
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let mut remaining = 64 * 1024 * 1024;
        for row in &result {
            let bytes = row.embedding.len() * std::mem::size_of::<f32>()
                + 64
                + row.category.as_ref().map_or(0, String::len)
                + row.payload.as_ref().map_or(0, String::len);
            if bytes > remaining {
                vortex_bail!("Ranked business take exceeds its byte budget");
            }
            remaining -= bytes;
        }
        Ok(result)
    }

    fn validate_query(&self, query: &[f32], k: usize) -> VortexResult<()> {
        if !(1..=64).contains(&k) {
            vortex_bail!("Mixed k must be between 1 and 64");
        }
        let dimension = self.source.capture.dimension as usize;
        if query.len() != dimension || query.iter().any(|value| !value.is_finite()) {
            vortex_bail!("Query dimension or finite components mismatch");
        }
        Ok(())
    }

    pub async fn search_category(
        &self,
        query: Vec<f32>,
        k: usize,
        category: Option<&str>,
        session: VortexSession,
        check: &dyn Fn(&str) -> VortexResult<()>,
        dynamic: Option<&DynamicCandidates>,
    ) -> VortexResult<MixedResult> {
        self.validate_query(&query, k)?;
        let allow = if let Some(category) = category {
            let rows: Vec<_> = self.visible.iter().copied().collect();
            let mut allowed = Vec::new();
            for chunk in rows.chunks(1024) {
                check("category_filter")?;
                for (address, value) in chunk.iter().zip(self.source.take_categories(chunk).await?)
                {
                    if value.as_deref() == Some(category) {
                        allowed.push(RowRef::from(*address));
                    }
                }
            }
            for (address, row) in &self.inline {
                if row.category.as_deref() == Some(category) {
                    allowed.push(address.clone());
                }
            }
            Some(allowed)
        } else {
            None
        };
        self.search_plan(MixedRequest { query, k, allow }, session, check, dynamic)
            .await
    }

    pub async fn search(
        &self,
        request: MixedRequest,
        session: VortexSession,
    ) -> VortexResult<MixedResult> {
        self.search_checked(request, session, &|_| Ok(())).await
    }

    pub async fn search_checked(
        &self,
        request: MixedRequest,
        session: VortexSession,
        check: &dyn Fn(&str) -> VortexResult<()>,
    ) -> VortexResult<MixedResult> {
        self.search_plan(request, session, check, None).await
    }

    async fn rerank(
        &self,
        query: &[f32],
        rows: &[RowAddress],
        top: &mut TopK,
        skip_overflow: bool,
    ) -> VortexResult<()> {
        let vectors = self.source.take_vectors(rows).await?;
        for (row, vector) in rows.iter().zip(vectors.chunks_exact(query.len())) {
            top.offer_vector((*row).into(), query, vector, skip_overflow)?;
        }
        Ok(())
    }

    async fn search_plan(
        &self,
        request: MixedRequest,
        session: VortexSession,
        check: &dyn Fn(&str) -> VortexResult<()>,
        dynamic: Option<&DynamicCandidates>,
    ) -> VortexResult<MixedResult> {
        self.validate_query(&request.query, request.k)?;
        let dimension = self.source.capture.dimension as usize;
        let allow = request
            .allow
            .map(|rows| rows.into_iter().collect::<BTreeSet<_>>());
        if allow.iter().flatten().any(|row| !self.contains(row)) {
            vortex_bail!("Prefilter requires visible addresses from this read view");
        }
        let allowed = |row: &RowRef| allow.as_ref().is_none_or(|rows| rows.contains(row));
        let mut b = TopK::new(request.k);
        let mut ann_candidates = 0;
        for lease in &self.leases {
            let indexed = &lease.index.metadata().snapshot;
            let b_allow = allow.as_ref().map(|rows| {
                rows.iter()
                    .filter_map(|row| match row {
                        RowRef::File {
                            file_id,
                            row_offset,
                        } if indexed.file(*file_id).is_some() => Some(RowAddress {
                            file_id: *file_id,
                            row_offset: *row_offset,
                        }),
                        _ => None,
                    })
                    .collect()
            });
            let excluded = indexed
                .files
                .iter()
                .flat_map(|file| {
                    (0..file.row_count).map(move |row_offset| RowAddress {
                        file_id: file.id,
                        row_offset,
                    })
                })
                .filter(|row| !self.visible.contains(row))
                .collect();
            let filter = RowFilter::try_new(indexed.clone(), b_allow, excluded)?;
            let vector = lease
                .index
                .as_vector()
                .ok_or_else(|| vortex_err!("Vector capability required"))?;
            check("before_ann")?;
            let hits = vector
                .search(
                    &request.query,
                    &VectorSearchOptions {
                        k: NonZeroUsize::new(request.k)
                            .ok_or_else(|| vortex_err!("k must be nonzero"))?,
                        mode: SearchMode::Approximate,
                        backend_options: Bytes::from_static(
                            b"{\"max_check\":4096,\"internal_results\":64,\"search_pages\":12}",
                        ),
                    },
                    &filter,
                )
                .await?;
            check("segment_searched")?;
            let b_rows: Vec<_> = hits.iter().map(|hit| hit.row).collect();
            if hits.len() > request.k
                || b_rows.iter().collect::<BTreeSet<_>>().len() != b_rows.len()
            {
                vortex_bail!("ANN returned duplicate or excess candidates");
            }
            for hit in &hits {
                indexed.validate_row(hit.row)?;
                if !self.visible.contains(&hit.row)
                    || !filter.includes(hit.row)
                    || !hit.distance.is_finite()
                    || hit.distance < 0.0
                {
                    vortex_bail!("ANN returned an invisible, disallowed or invalid candidate");
                }
            }
            ann_candidates += hits.len();
            self.rerank(&request.query, &b_rows, &mut b, false).await?;
            check("segment_reranked")?;
        }
        if let Some(dynamic) = dynamic {
            if !dynamic.covered.is_subset(&self.visible)
                || dynamic.hits.iter().collect::<BTreeSet<_>>().len() != dynamic.hits.len()
                || dynamic
                    .hits
                    .iter()
                    .any(|row| !dynamic.covered.contains(row) || !allowed(&RowRef::from(*row)))
            {
                vortex_bail!(
                    "Dynamic ANN returned invalid coverage or candidates for this read view"
                );
            }
            ann_candidates += dynamic.hits.len();
            if !dynamic.hits.is_empty() {
                check("before_rerank")?;
                self.rerank(&request.query, &dynamic.hits, &mut b, true)
                    .await?;
                check("segment_reranked")?;
            }
        }
        check("after_ann")?;
        let covered = |row: &RowAddress| dynamic.is_some_and(|plan| plan.covered.contains(row));
        let (indexed_files, scan_files) = if let Some(dynamic) = dynamic {
            let indexed_files: BTreeSet<_> =
                dynamic.covered.iter().map(|row| row.file_id).collect();
            let scan_files: BTreeSet<_> = self
                .visible
                .iter()
                .filter(|row| !covered(row))
                .map(|row| row.file_id)
                .collect();
            (
                indexed_files.into_iter().collect(),
                scan_files.into_iter().collect(),
            )
        } else {
            (self.indexed_files.clone(), self.scan_files.clone())
        };
        let mut routes = Routes {
            indexed_files,
            scan_files,
            ann_calls: self.leases.len() + usize::from(dynamic.is_some_and(|plan| plan.searched)),
            ann_candidates,
            scanned_rows: 0,
            scan_eligible_rows: 0,
            inline_rows: self.inline.len(),
            inline_eligible_rows: 0,
            merge_candidates: 0,
        };
        check("before_scan")?;
        let mut f = TopK::new(request.k);
        let mut stream = self
            .source
            .scan(&routes.scan_files, std::slice::from_ref(&self.source.field))?;
        let mut context = session.create_execution_ctx();
        while let Some(batch) = stream.next().await {
            check("scan_batch")?;
            let batch = batch?;
            routes.scanned_rows += batch.rows.len();
            let data = batch.data.execute::<StructArray>(&mut context)?;
            let lists = data
                .unmasked_field(0)
                .clone()
                .execute::<FixedSizeListArray>(&mut context)?;
            let elements = lists
                .elements()
                .clone()
                .execute::<PrimitiveArray>(&mut context)?;
            let values = elements.as_slice::<f32>();
            for (offset, row) in batch.rows.into_iter().enumerate() {
                let row_ref = RowRef::from(row);
                if self.visible.contains(&row) && !covered(&row) && allowed(&row_ref) {
                    routes.scan_eligible_rows += 1;
                    f.offer_vector(
                        row_ref,
                        &request.query,
                        &values[offset * dimension..(offset + 1) * dimension],
                        dynamic.is_some(),
                    )?;
                }
            }
        }
        let mut t = TopK::new(request.k);
        check("inline_top_k")?;
        for (row_ref, row) in &self.inline {
            if allowed(row_ref) {
                routes.inline_eligible_rows += 1;
                t.offer_vector(
                    row_ref.clone(),
                    &request.query,
                    &row.embedding,
                    dynamic.is_some(),
                )?;
            }
        }
        routes.merge_candidates = b.heap.len() + f.heap.len() + t.heap.len();
        let mut merged = TopK::new(request.k);
        for candidate in b.heap.into_iter().chain(f.heap).chain(t.heap) {
            merged.offer(candidate);
        }
        let ranked = merged.into_sorted();
        if dynamic.is_some() {
            let eligible_rows = allow
                .as_ref()
                .map_or_else(|| self.visible.len() + self.inline.len(), BTreeSet::len);
            if ranked.len() != request.k.min(eligible_rows) {
                vortex_bail!("Dynamic Vortex returned an incomplete finite top-k");
            }
        }
        let rows: Vec<_> = ranked.iter().map(|hit| hit.row_ref.clone()).collect();
        check("before_fetch")?;
        let business = self.fetch(&rows).await?;
        check("after_fetch")?;
        let hits = ranked
            .into_iter()
            .zip(business)
            .map(|(hit, row)| MixedHit {
                row_ref: hit.row_ref,
                distance: hit.distance,
                row,
            })
            .collect();
        Ok(MixedResult { hits, routes })
    }
}
