//! Synchronous, owned result boundary; no Rust unwind crosses C++.
use std::ffi::{CString, c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::ptr;
use std::slice;
use std::str;
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

use crate::{
    lease::ViewBudget,
    mixed::{DynamicCandidates, MixedHit, MixedView, RowRef},
    remote::{self, ReadLease},
};
use vortex::{
    VortexSessionDefault,
    buffer::ByteBuffer,
    error::{VortexResult, vortex_bail, vortex_err},
    io::{
        runtime::single::block_on, session::RuntimeSessionExt, tiered_read_at::ReinsertionPolicy,
    },
    session::VortexSession,
};
use vortex_index::RowAddress;

#[repr(C)]
pub struct Source {
    file_id: u64,
    data: *const u8,
    size: u64,
}

#[repr(C)]
pub struct QueryAddress {
    file_id: u64,
    row_offset: u64,
}

#[repr(C)]
pub struct DynamicInput {
    covered: *const QueryAddress,
    covered_count: u64,
    candidates: *const QueryAddress,
    candidate_count: u64,
    filter_us: u64,
    index_open_us: u64,
    ann_us: u64,
    searched: u8,
}

#[repr(C)]
pub struct Input {
    admission: *const u8,
    admission_len: u64,
    sources: *const Source,
    source_count: u64,
    data_path: *const u8,
    data_path_len: u64,
    index_name: *const u8,
    index_name_len: u64,
    query: *const f32,
    dimension: u64,
    k: u64,
    category: *const u8,
    category_len: u64,
    filter_category: u8,
    control: extern "C" fn(*mut c_void, *const u8, u64) -> u8,
    context: *mut c_void,
    dynamic: *const DynamicInput,
}

#[repr(C)]
pub struct RemoteInput {
    name: *const u8,
    name_len: u64,
    table_uuid: *const u8,
    table_uuid_len: u64,
    schema_hash: *const u8,
    schema_hash_len: u64,
    attachment: *const u8,
    attachment_len: u64,
    tail: *const u8,
    tail_len: u64,
    query: *const f32,
    dimension: u64,
    k: u64,
    category: *const u8,
    category_len: u64,
    filter_category: u8,
    control: RemoteControl,
    context: *mut c_void,
}

type RemoteControl = extern "C" fn(*mut c_void, *const u8, u64) -> u8;

#[repr(C)]
pub struct Row {
    id: i64,
    distance: f32,
    embedding: *const f32,
    dimension: u64,
    category: *const u8,
    category_len: u64,
    payload: *const u8,
    payload_len: u64,
    id_null: u8,
    category_null: u8,
    payload_null: u8,
}

pub struct Output {
    hits: Vec<MixedHit>,
    diagnostics: CString,
    error: Option<CString>,
    remote: Option<ReadLease>,
}

impl Output {
    fn error(error: String) -> Self {
        Self {
            hits: vec![],
            diagnostics: CString::default(),
            error: Some(Self::error_text(error)),
            remote: None,
        }
    }

    fn error_text(error: String) -> CString {
        CString::new(error.replace('\0', "\\0")).expect("NUL escaped")
    }
}

// Descriptor and data buffers are borrowed only while this bounded copy runs.
pub(crate) unsafe fn copy_sources(
    pointer: *const Source,
    count: u64,
) -> VortexResult<BTreeMap<u64, ByteBuffer>> {
    if count == 0 {
        return Ok(BTreeMap::new());
    }
    if pointer.is_null() || count > 100_000 {
        vortex_bail!("Invalid native binary source inventory");
    }
    let sources = unsafe { slice::from_raw_parts(pointer, count as usize) };
    let mut buffers = BTreeMap::new();
    let mut remaining = 64 * 1024 * 1024;
    for source in sources {
        if source.data.is_null()
            || source.size == 0
            || source.size > remaining as u64
            || buffers.contains_key(&source.file_id)
        {
            vortex_bail!("Invalid, duplicate or over-budget native source buffer");
        }
        let bytes = unsafe { slice::from_raw_parts(source.data, source.size as usize) };
        buffers.insert(source.file_id, ByteBuffer::copy_from(bytes));
        remaining -= bytes.len();
    }
    Ok(buffers)
}

unsafe fn copy_addresses(
    pointer: *const QueryAddress,
    count: u64,
    limit: u64,
) -> VortexResult<Vec<RowAddress>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    if pointer.is_null() || count > limit {
        vortex_bail!("Invalid dynamic ANN address inventory");
    }
    Ok(unsafe { slice::from_raw_parts(pointer, count as usize) }
        .iter()
        .map(|row| RowAddress {
            file_id: row.file_id,
            row_offset: row.row_offset,
        })
        .collect())
}

// The caller keeps metadata/callbacks alive until return and source bytes until source_pinned.
unsafe fn execute(input: &Input) -> VortexResult<Output> {
    if input.admission.is_null()
        || input.admission_len == 0
        || input.admission_len > 32 * 1024 * 1024
        || input.data_path.is_null()
        || !(1..=65536).contains(&input.data_path_len)
        || input.index_name.is_null()
        || !(1..=128).contains(&input.index_name_len)
        || input.query.is_null()
        || !(1..=4096).contains(&input.dimension)
        || !(1..=64).contains(&input.k)
        || input.filter_category > 1
        || input.category_len > 64 * 1024
        || (input.filter_category == 1 && input.category.is_null())
    {
        vortex_bail!("Invalid native Vortex SQL query input");
    }
    let dynamic_input = unsafe { input.dynamic.as_ref() };
    let dynamic_started = dynamic_input.map(|_| Instant::now());
    let dynamic = if let Some(plan) = dynamic_input {
        if input.dimension != 8
            || plan.searched > 1
            || (plan.searched == 0 && plan.candidate_count != 0)
        {
            vortex_bail!("Invalid dynamic ANN query plan");
        }
        let covered = unsafe { copy_addresses(plan.covered, plan.covered_count, 100_000) }?
            .into_iter()
            .collect::<BTreeSet<_>>();
        if covered.len() as u64 != plan.covered_count {
            vortex_bail!("Duplicate dynamic ANN coverage address");
        }
        Some(DynamicCandidates {
            covered,
            hits: unsafe { copy_addresses(plan.candidates, plan.candidate_count, input.k) }?,
            searched: plan.searched == 1,
        })
    } else {
        None
    };
    let bytes = unsafe { slice::from_raw_parts(input.admission, input.admission_len as usize) };
    let name = str::from_utf8(unsafe {
        slice::from_raw_parts(input.index_name, input.index_name_len as usize)
    })
    .map_err(|error| vortex_err!("Invalid UTF-8 index name: {error}"))?;
    let query = unsafe { slice::from_raw_parts(input.query, input.dimension as usize) }.to_vec();
    let category = if input.filter_category == 1 {
        Some(
            str::from_utf8(unsafe {
                slice::from_raw_parts(input.category, input.category_len as usize)
            })
            .map_err(|error| vortex_err!("Invalid UTF-8 category: {error}"))?,
        )
    } else {
        None
    };
    let started = dynamic_started.unwrap_or_else(Instant::now);
    let last = RefCell::new(started);
    let phases = RefCell::new(BTreeMap::<&str, u64>::new());
    let record_phase = |phase: &'static str| {
        let now = Instant::now();
        *phases.borrow_mut().entry(phase).or_default() +=
            now.duration_since(*last.borrow()).as_micros() as u64;
        *last.borrow_mut() = now;
    };
    let check = |stage: &str| {
        let phase = match stage {
            "before_open" => Some("setup_us"),
            "sources_staged" => Some("metadata_prepare_us"),
            "source_pinned" => Some("source_open_us"),
            "after_open" if dynamic.is_some() => Some("source_open_us"),
            "after_open" => Some("index_open_us"),
            "before_ann" | "before_rerank" => Some("filter_us"),
            "segment_searched" | "after_ann" if dynamic.is_none() => Some("ann_us"),
            "before_scan" if dynamic.is_some() => Some("filter_us"),
            "segment_reranked" | "before_scan" => Some("rerank_us"),
            "inline_top_k" => Some("file_scan_us"),
            "before_fetch" => Some("inline_merge_us"),
            "after_fetch" => Some("ranked_take_us"),
            _ => None,
        };
        if let Some(phase) = phase {
            record_phase(phase);
        }

        if (input.control)(input.context, stage.as_ptr(), stage.len() as u64) != 0 {
            vortex_bail!("Native Vortex SQL query interrupted");
        }
        Ok(())
    };
    check("start")?;
    let data_path = str::from_utf8(unsafe {
        slice::from_raw_parts(input.data_path, input.data_path_len as usize)
    })
    .map_err(|error| vortex_err!("Invalid UTF-8 data path: {error}"))?;
    let data_path = std::path::Path::new(data_path).canonicalize()?;
    let scratch_root = std::env::temp_dir().canonicalize()?;
    if scratch_root.starts_with(&data_path) {
        vortex_bail!("Vortex SQL scratch directory must be outside the managed data path");
    }
    let scratch = crate::scratch::OwnedScratch::create(&scratch_root, &data_path, &check)?;
    let root = scratch.root().to_path_buf();
    let result = (|| {
        check("scratch_registered")?;
        block_on(|handle| async {
            let session = VortexSession::default().with_handle(handle);
            if dynamic.is_some() {
                record_phase("setup_us");
            }
            let buffers = unsafe { copy_sources(input.sources, input.source_count) }?;
            if dynamic.is_some() {
                record_phase("source_open_us");
            }
            let handoff_bytes = buffers.values().map(|bytes| bytes.len()).sum::<usize>();
            let source_count = buffers.len();
            let view = MixedView::from_binary(
                bytes,
                dynamic.is_none().then_some(name),
                buffers,
                scratch.path(),
                ViewBudget {
                    source_bytes: 64 * 1024 * 1024,
                    artifact_bytes: 64 * 1024 * 1024,
                    inline_rows: 100_000,
                    inline_bytes: 4 * 1024 * 1024,
                },
                session.clone(),
                &check,
            )
            .await?;
            let result = view
                .search_category(
                    query,
                    input.k as usize,
                    category,
                    session,
                    &check,
                    dynamic.as_ref(),
                )
                .await?;
            let elapsed_us = started.elapsed().as_micros() as u64;
            let mut phase_times = phases.borrow_mut();
            if let Some(plan) = dynamic_input {
                *phase_times.entry("filter_us").or_default() += plan.filter_us;
                *phase_times.entry("index_open_us").or_default() += plan.index_open_us;
                *phase_times.entry("ann_us").or_default() += plan.ann_us;
                phase_times.entry("rerank_us").or_default();
            }
            let mut diagnostics = serde_json::json!({"routes":result.routes,
            "index_revision":view.catalog_revision,"generation":view.generation(),"generations":view.generations(),
            "snapshot_id":view.source.capture.snapshot_id, "scratch_root":root, "cost":{"phases_us":&*phase_times,
            "projection_rows":view.source.projection_counts(),"source_bytes":view.source.pinned_bytes(),
            "artifact_bytes":view.artifact_bytes(),"binary_handoff_bytes":handoff_bytes,"source_buffer_count":source_count,"source_staging_bytes":0,"elapsed_us":elapsed_us}});
            if dynamic.is_some() {
                diagnostics["row_refs"] = serde_json::json!(
                    result
                        .hits
                        .iter()
                        .map(|hit| &hit.row_ref)
                        .collect::<Vec<_>>()
                );
            }
            let diagnostics = serde_json::to_vec(&diagnostics).map_err(|e| vortex_err!("{e}"))?;
            Ok(Output {
                hits: result.hits,
                diagnostics: CString::new(diagnostics).map_err(|e| vortex_err!("{e}"))?,
                error: None,
                remote: None,
            })
        })
    })();
    let cleanup = scratch.close(&check);
    match (result, cleanup) {
        (Ok(result), Ok(())) => Ok(result),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Err(error), Err(cleanup)) => Err(vortex_err!(
            "Query failed: {error}; scratch close failed: {cleanup}"
        )),
    }
}

unsafe fn execute_remote(input: &RemoteInput) -> VortexResult<Output> {
    let read_text = |pointer: *const u8, len: u64, max: u64| {
        if pointer.is_null() || len > max {
            vortex_bail!("Invalid Static B SQL text argument");
        }
        str::from_utf8(unsafe { slice::from_raw_parts(pointer, len as usize) })
            .map_err(|error| vortex_err!("Invalid Static B SQL text: {error}"))
    };
    if input.query.is_null()
        || !(1..=4096).contains(&input.dimension)
        || !(1..=64).contains(&input.k)
        || input.filter_category > 1
    {
        vortex_bail!("Invalid Static B SQL query");
    }
    let category = (input.filter_category == 1)
        .then(|| read_text(input.category, input.category_len, 64 * 1024))
        .transpose()?;
    let check = |stage: &str| check_remote(input.control, input.context, stage);
    let attachment: remote::AttachedCapture;
    let (target, tail) = if input.attachment_len != 0 {
        if input.table_uuid_len != 0 || input.schema_hash_len != 0 {
            vortex_bail!("Static B SQL attachment must supply one table identity");
        }
        let capture = read_text(
            input.attachment,
            input.attachment_len,
            remote::MAX_OPEN_REQUEST as u64,
        )?;
        attachment = serde_json::from_str(capture)
            .map_err(|error| vortex_err!("Invalid DuckLake static B capture: {error}"))?;
        let tail = read_text(
            input.tail,
            input.tail_len,
            remote::MAX_TAIL_SERIALIZED_BYTES as u64,
        )?;
        let tail = attachment.decode_tail(tail.as_bytes(), input.dimension as usize)?;
        (remote::Target::Attached(&attachment), tail)
    } else {
        if input.tail_len != 0 {
            vortex_bail!("DuckLake T requires a native attachment");
        }
        (
            remote::Target::Explicit {
                table_uuid: read_text(input.table_uuid, input.table_uuid_len, 36)?,
                schema_hash: read_text(input.schema_hash, input.schema_hash_len, 64)?,
            },
            Vec::new(),
        )
    };
    let result = remote::search(
        read_text(input.name, input.name_len, 128)?,
        target,
        &tail,
        unsafe { slice::from_raw_parts(input.query, input.dimension as usize) },
        input.k as usize,
        category,
        &check,
    )?;
    Ok(Output {
        hits: result.hits,
        diagnostics: CString::new(result.diagnostics.to_string())
            .map_err(|e| vortex_err!("{e}"))?,
        error: None,
        remote: Some(result.lease),
    })
}

/// # Safety
/// Input buffers and callbacks must remain valid for the duration of this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_remote_query(input: &RemoteInput) -> *mut Output {
    let result = catch_unwind(AssertUnwindSafe(|| unsafe { execute_remote(input) }));
    Box::into_raw(Box::new(match result {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => Output::error(error.to_string()),
        Err(_) => Output::error("Static B SQL query panicked".to_owned()),
    }))
}

fn check_remote(control: RemoteControl, context: *mut c_void, stage: &str) -> VortexResult<()> {
    if control(context, stage.as_ptr(), stage.len() as u64) != 0 {
        vortex_bail!("Static B SQL query interrupted");
    }
    Ok(())
}

fn finish_remote(
    output: &mut Output,
    close: bool,
    control: RemoteControl,
    context: *mut c_void,
) -> u8 {
    let result = catch_unwind(AssertUnwindSafe(|| -> VortexResult<()> {
        let check = |stage: &str| check_remote(control, context, stage);
        if close {
            if let Some(lease) = output.remote.take() {
                remote::finish(&lease, true, &check)?;
            }
            Ok(())
        } else {
            let lease = output
                .remote
                .as_ref()
                .ok_or_else(|| vortex_err!("Static B ReadView is closed"))?;
            remote::finish(lease, false, &check)
        }
    }));
    let error = match result {
        Ok(Ok(())) => return 0,
        Ok(Err(error)) => error.to_string(),
        Err(_) => "Static B ReadView operation panicked".to_owned(),
    };
    output.error = Some(Output::error_text(error));
    1
}

/// # Safety
/// The caller owns the result exclusively and keeps it and the callback context alive.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_remote_authorize(
    output: &mut Output,
    control: RemoteControl,
    context: *mut c_void,
) -> u8 {
    finish_remote(output, false, control, context)
}

/// # Safety
/// The caller owns the result exclusively and keeps it and the callback context alive.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_remote_close(
    output: &mut Output,
    control: RemoteControl,
    context: *mut c_void,
) -> u8 {
    finish_remote(output, true, control, context)
}

fn cache_output(
    operation: impl FnOnce() -> VortexResult<Option<serde_json::Value>>,
) -> *mut Output {
    let result = catch_unwind(AssertUnwindSafe(|| -> VortexResult<Output> {
        let diagnostics = match operation()? {
            Some(value) => CString::new(value.to_string()).map_err(|e| vortex_err!("{e}"))?,
            None => CString::default(),
        };
        Ok(Output {
            hits: vec![],
            diagnostics,
            error: None,
            remote: None,
        })
    }));
    Box::into_raw(Box::new(match result {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => Output::error(error.to_string()),
        Err(_) => Output::error("Static B cache operation panicked".to_owned()),
    }))
}

/// Test driver only. Reject attempts to change a live node.
#[unsafe(no_mangle)]
pub extern "C" fn ducklake_vortex_remote_open_test_cache(
    policy: u8,
    diagnostic: u8,
) -> *mut Output {
    cache_output(|| {
        let policy = match policy {
            0 => None,
            1 => Some(ReinsertionPolicy::Recent),
            2 => Some(ReinsertionPolicy::Deferred),
            _ => vortex_bail!("Invalid test cache policy"),
        };
        if diagnostic > 1 {
            vortex_bail!("Invalid test cache configuration")
        }
        remote::open_test_cache(policy, diagnostic == 1).map(Some)
    })
}

/// Open a diagnostic cache or sample the existing diagnostic node between queries.
/// The native test driver owns the result and frees it with ducklake_vortex_query_free.
#[unsafe(no_mangle)]
pub extern "C" fn ducklake_vortex_remote_cache_stats() -> *mut Output {
    cache_output(|| remote::cache_stats().map(Some))
}

/// Close the process-owned remote cache after quiescing SQL work.
/// Diagnostics, if enabled, include the final flush.
#[unsafe(no_mangle)]
pub extern "C" fn ducklake_vortex_remote_shutdown() -> *mut Output {
    cache_output(remote::close_node)
}

#[repr(C)]
pub struct ScratchInput {
    data_path: *const u8,
    data_path_len: u64,
    root: *const u8,
    root_len: u64,
    max_objects: u64,
    max_bytes: u64,
    control: extern "C" fn(*mut c_void, *const u8, u64) -> u8,
    context: *mut c_void,
}

unsafe fn collect_scratch(input: &ScratchInput) -> VortexResult<Output> {
    if input.data_path.is_null()
        || input.root.is_null()
        || !(1..=65536).contains(&input.data_path_len)
        || !(1..=65536).contains(&input.root_len)
    {
        vortex_bail!("Invalid native scratch collection paths");
    }
    let data_path = str::from_utf8(unsafe {
        slice::from_raw_parts(input.data_path, input.data_path_len as usize)
    })
    .map_err(|e| vortex_err!("{e}"))?;
    let root =
        str::from_utf8(unsafe { slice::from_raw_parts(input.root, input.root_len as usize) })
            .map_err(|e| vortex_err!("{e}"))?;
    let check = |stage: &str| {
        if (input.control)(input.context, stage.as_ptr(), stage.len() as u64) != 0 {
            vortex_bail!("Native scratch collection interrupted");
        }
        Ok(())
    };
    let data_path = std::path::Path::new(data_path).canonicalize()?;
    let result = crate::scratch::collect(
        &data_path,
        std::path::Path::new(root),
        input.max_objects,
        input.max_bytes,
        &check,
    )?;
    let bytes = serde_json::to_vec(&result).map_err(|e| vortex_err!("{e}"))?;
    Ok(Output {
        hits: vec![],
        diagnostics: CString::new(bytes).map_err(|e| vortex_err!("{e}"))?,
        error: None,
        remote: None,
    })
}

/// # Safety
/// Input paths and callbacks must remain valid until this synchronous call returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_collect_query_scratch(
    input: &ScratchInput,
) -> *mut Output {
    let result = catch_unwind(AssertUnwindSafe(|| unsafe { collect_scratch(input) }));
    Box::into_raw(Box::new(match result {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => Output::error(error.to_string()),
        Err(_) => Output::error("Native scratch collection panicked".to_owned()),
    }))
}

/// Runs a native SQL action inside the same registered scratch lifetime as static search.
///
/// # Safety
/// Input paths and callbacks must remain valid until the synchronous action returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_with_query_scratch(
    input: *const ScratchInput,
    action: extern "C" fn(*mut c_void, *const u8, u64) -> u8,
) -> *mut Output {
    let result = catch_unwind(AssertUnwindSafe(|| -> VortexResult<Output> {
        let input =
            unsafe { input.as_ref() }.ok_or_else(|| vortex_err!("Missing scratch input"))?;
        if input.data_path.is_null()
            || input.root.is_null()
            || !(1..=65536).contains(&input.data_path_len)
            || !(1..=65536).contains(&input.root_len)
        {
            vortex_bail!("Invalid native query scratch data path");
        }
        let data = unsafe { slice::from_raw_parts(input.data_path, input.data_path_len as usize) };
        let data_path =
            Path::new(str::from_utf8(data).map_err(|e| vortex_err!("{e}"))?).canonicalize()?;
        let root = unsafe { slice::from_raw_parts(input.root, input.root_len as usize) };
        let parent = Path::new(str::from_utf8(root).map_err(|e| vortex_err!("{e}"))?);
        let check = |stage: &str| {
            if (input.control)(input.context, stage.as_ptr(), stage.len() as u64) != 0 {
                vortex_bail!("Native query scratch interrupted");
            }
            Ok(())
        };
        let scratch = crate::scratch::OwnedScratch::create(parent, &data_path, &check)?;
        let run = (|| {
            let private = tempfile::Builder::new()
                .prefix(".read-view-")
                .tempdir_in(scratch.path())?;
            let path = private.path().as_os_str().as_encoded_bytes();
            let status = action(input.context, path.as_ptr(), path.len() as u64);
            private.close()?;
            if status != 0 {
                vortex_bail!("Native query scratch action failed");
            }
            Ok(Output {
                hits: vec![],
                diagnostics: CString::default(),
                error: None,
                remote: None,
            })
        })();
        let cleanup = scratch.close(&check);
        cleanup?;
        run
    }));
    let output = match result {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => Output::error(error.to_string()),
        Err(_) => Output::error("Native query scratch action panicked".to_owned()),
    };
    Box::into_raw(Box::new(output))
}

/// # Safety
/// Metadata, descriptors and callbacks must remain valid until return. Source
/// bytes must be readable until the source_pinned callback or an earlier return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_query(input: &Input) -> *mut Output {
    let result = catch_unwind(AssertUnwindSafe(|| unsafe { execute(input) }));
    let output = match result {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => Output::error(error.to_string()),
        Err(_) => Output::error("Native Vortex query panicked".to_owned()),
    };
    Box::into_raw(Box::new(output))
}

/// # Safety
/// Handle must be a live result returned by ducklake_vortex_query.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_query_error(output: &Output) -> *const c_char {
    output
        .error
        .as_ref()
        .map_or(ptr::null(), |error| error.as_ptr())
}

/// # Safety
/// Handle must be a live result returned by ducklake_vortex_query.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_query_diagnostics(output: &Output) -> *const c_char {
    output.diagnostics.as_ptr()
}

/// # Safety
/// Handle must be a live result returned by ducklake_vortex_query.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_query_count(output: &Output) -> u64 {
    output.hits.len() as u64
}

/// # Safety
/// Handle and row pointer must be valid; returned buffers live until free.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_query_row(
    output: &Output,
    index: u64,
    row: &mut Row,
) -> u8 {
    let Some(hit) = output.hits.get(index as usize) else {
        return 1;
    };
    let business = &hit.row;
    let (category, category_len) = business
        .category
        .as_ref()
        .map_or((ptr::null(), 0), |s| (s.as_ptr(), s.len() as u64));
    let (payload, payload_len) = business
        .payload
        .as_ref()
        .map_or((ptr::null(), 0), |s| (s.as_ptr(), s.len() as u64));
    *row = Row {
        id: business.id.unwrap_or_default(),
        distance: hit.distance,
        embedding: business.embedding.as_ptr(),
        dimension: business.embedding.len() as u64,
        category,
        category_len,
        payload,
        payload_len,
        id_null: u8::from(business.id.is_none()),
        category_null: u8::from(business.category.is_none()),
        payload_null: u8::from(business.payload.is_none()),
    };
    0
}

#[repr(C)]
pub struct InlineRef {
    source: *const u8,
    source_len: u64,
    row_id: u64,
}

/// # Safety
/// The caller supplies a live result and writable ref. Returned bytes live until result free.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_remote_inline_ref(
    output: &Output,
    index: u64,
    address: &mut InlineRef,
) -> u8 {
    let Some(MixedHit {
        row_ref: RowRef::Inline { source, row_id },
        ..
    }) = output.hits.get(index as usize)
    else {
        return 0;
    };
    *address = InlineRef {
        source: source.as_ptr(),
        source_len: source.len() as u64,
        row_id: *row_id,
    };
    1
}

/// # Safety
/// Handle must be live and must be freed exactly once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ducklake_vortex_query_free(output: *mut Output) {
    unsafe {
        drop(Box::from_raw(output));
    }
}
