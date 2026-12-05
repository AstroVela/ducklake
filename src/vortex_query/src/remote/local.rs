use std::collections::BTreeMap;
use std::fs::File;
use std::num::NonZeroUsize;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::{FutureExt, future::BoxFuture};
use once_cell::sync::{Lazy, OnceCell};
use rustix::fs::{Mode, OFlags, open};
use tokio::runtime::Runtime;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBufferMut};
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::io::{CoalesceConfig, ReadAuthorization, VortexReadAt};
use vortex::layout::segments::SegmentId;

use super::broker::MAX_RANGE;

const LOCAL_IO_WORKERS: usize = 2;
const MAX_LOCAL_F_DESCRIPTORS: usize = 32;
static F_DESCRIPTORS: Lazy<Arc<Semaphore>> =
    Lazy::new(|| Arc::new(Semaphore::new(MAX_LOCAL_F_DESCRIPTORS)));

/// Reserve an entire mixed inventory before opening any descriptor. The lease is shared
/// with each held file and outstanding syscall, not with just the open operation.
pub(super) struct FreshReservation {
    _slots: OwnedSemaphorePermit,
}

impl FreshReservation {
    pub async fn reserve(count: usize) -> VortexResult<Arc<Self>> {
        // Local filesystem close can be delayed indefinitely by the operating system.
        // Bound admission even when other scans in the same SQL statement hold slots.
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            Self::acquire(F_DESCRIPTORS.clone(), count),
        )
        .await
        .map_err(|_| {
            vortex_err!("DUCKLAKE_F_ADMISSION_BUSY: local descriptor budget is occupied")
        })?
    }

    async fn acquire(slots: Arc<Semaphore>, count: usize) -> VortexResult<Arc<Self>> {
        vortex_ensure!(
            (1..=MAX_LOCAL_F_DESCRIPTORS).contains(&count),
            "Invalid DuckLake F descriptor budget"
        );
        let slots = slots
            .acquire_many_owned(count as u32)
            .await
            .map_err(|error| vortex_err!("DuckLake F descriptor admission failed: {error}"))?;
        Ok(Arc::new(Self { _slots: slots }))
    }
}

struct LocalIoPool {
    runtime: Runtime,
    slots: Arc<Semaphore>,
}

static LOCAL_IO: OnceCell<LocalIoPool> = OnceCell::new();

// The broker's blocking pool also carries authorization, delivery and close requests. Never
// let an unavailable local file occupy those workers. A cancelled syscall keeps its own slot
// until it returns, so repeated interruption cannot accumulate detached filesystem work.
async fn local_io<T: Send + 'static>(
    operation: impl FnOnce() -> VortexResult<T> + Send + 'static,
) -> VortexResult<T> {
    let pool = LOCAL_IO.get_or_try_init(|| {
        Ok::<_, std::io::Error>(LocalIoPool {
            runtime: tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(LOCAL_IO_WORKERS)
                .thread_name("ducklake-f-io")
                .build()?,
            slots: Arc::new(Semaphore::new(LOCAL_IO_WORKERS)),
        })
    })?;
    let slot = pool
        .slots
        .clone()
        .acquire_owned()
        .await
        .map_err(|error| vortex_err!("DuckLake F I/O slot failed: {error}"))?;
    pool.runtime
        .spawn_blocking(move || {
            let _slot = slot;
            operation()
        })
        .await
        .map_err(|error| vortex_err!("DuckLake F I/O task failed: {error}"))?
}

/// DuckLake creates a new local path for each committed file. Hold the open inode
/// before asking the broker to admit a view so removing a name cannot change its bytes.
pub(super) struct OpenFresh {
    file: Option<File>,
    size: u64,
    reservation: Arc<FreshReservation>,
}

impl OpenFresh {
    pub async fn open(
        path: PathBuf,
        size: u64,
        reservation: Arc<FreshReservation>,
    ) -> VortexResult<Self> {
        vortex_ensure!(
            path.is_absolute(),
            "DuckLake F requires an absolute local source"
        );
        local_io(move || {
            let fd = open(
                &path,
                OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
                Mode::empty(),
            )
            .map_err(std::io::Error::from)?;
            let file = File::from(fd);
            let metadata = file.metadata()?;
            vortex_ensure!(
                metadata.is_file() && metadata.len() == size,
                "DuckLake F file disagrees with the ReadView size or type"
            );
            Ok(Self {
                file: Some(file),
                size,
                reservation,
            })
        })
        .await
    }

    fn file(&self) -> &File {
        self.file.as_ref().expect("open F descriptor")
    }
}

impl Drop for OpenFresh {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            // The pool was initialized before opening this file. Closing a regular file can
            // itself block, so do not run it in Tokio's query future or on DuckDB's SQL thread.
            // Each queued close retains the descriptor reservation. At most 32 such jobs can
            // exist, even if both local workers are blocked and cannot consume the queue.
            let pool = LOCAL_IO.get().expect("F filesystem pool initialized");
            let reservation = self.reservation.clone();
            drop(pool.runtime.spawn_blocking(move || {
                drop(file);
                drop(reservation);
            }));
        }
    }
}

#[derive(Default)]
struct VectorSegments {
    admitted: BTreeMap<SegmentId, usize>,
    cached: BTreeMap<SegmentId, (BufferHandle, u64)>,
}

pub(super) struct FreshRead {
    opened: Arc<OpenFresh>,
    authorize: Arc<ReadAuthorization>,
    vector_reads: AtomicBool,
    vector_bytes_remaining: Arc<AtomicUsize>,
    vector_segment_remaining: Arc<AtomicUsize>,
    vector_backing_remaining: Arc<AtomicUsize>,
    vector_segments: Mutex<VectorSegments>,
}

pub(super) struct VectorReadGuard<'a>(&'a FreshRead);

impl Drop for VectorReadGuard<'_> {
    fn drop(&mut self) {
        self.0.vector_reads.store(false, Ordering::Release);
        // Release the cached buffers, not the cumulative query admission. A
        // physical segment and its original backing remain charged once read.
        let mut segments = self
            .0
            .vector_segments
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        segments.admitted.clear();
        segments.cached.clear();
    }
}

impl FreshRead {
    pub fn new(
        opened: OpenFresh,
        authorize: Arc<ReadAuthorization>,
        vector_bytes_remaining: Arc<AtomicUsize>,
        vector_segment_remaining: Arc<AtomicUsize>,
        vector_backing_remaining: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            opened: Arc::new(opened),
            authorize,
            vector_reads: AtomicBool::new(false),
            vector_bytes_remaining,
            vector_segment_remaining,
            vector_backing_remaining,
            vector_segments: Mutex::new(VectorSegments::default()),
        }
    }

    pub fn vector_reads(&self) -> VectorReadGuard<'_> {
        self.vector_reads.store(true, Ordering::Release);
        VectorReadGuard(self)
    }

    pub fn authorize_cached_segment(&self) -> BoxFuture<'static, VortexResult<()>> {
        (self.authorize)()
    }

    pub fn cached_vector_segment(
        &self,
        id: SegmentId,
    ) -> VortexResult<Option<(BufferHandle, u64)>> {
        if !self.vector_reads.load(Ordering::Acquire) {
            return Ok(None);
        }
        let segments = self
            .vector_segments
            .lock()
            .map_err(|_| vortex_err!("DuckLake F vector segment cache failed"))?;
        Ok(segments.cached.get(&id).cloned())
    }

    // Reserve logical segment bytes before the file source can allocate its
    // complete request buffer. The separate read_at accounting still charges
    // actual I/O (including any coalescing and alignment).
    pub fn admit_vector_segment(&self, id: SegmentId, length: usize) -> VortexResult<bool> {
        if !self.vector_reads.load(Ordering::Acquire) {
            return Ok(false);
        }
        let mut segments = self
            .vector_segments
            .lock()
            .map_err(|_| vortex_err!("DuckLake F vector segment cache failed"))?;
        if !self.vector_reads.load(Ordering::Acquire) {
            return Ok(false);
        }
        if let Some(&previous) = segments.admitted.get(&id) {
            vortex_ensure!(previous == length, "DuckLake F segment length changed");
            return Ok(true);
        }
        vortex_ensure!(
            length <= self.vector_bytes_remaining.load(Ordering::Relaxed),
            "DUCKLAKE_F_VECTOR_BYTES: vector segment exceeds remaining read budget"
        );
        self.vector_segment_remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(length)
            })
            .map_err(|_| {
                vortex_err!("DUCKLAKE_F_VECTOR_BYTES: vector segment exceeds its admission budget")
            })?;
        segments.admitted.insert(id, length);
        Ok(true)
    }

    pub fn remember_vector_segment(
        &self,
        id: SegmentId,
        buffer: BufferHandle,
        decode_bytes: u64,
        backing_bytes: usize,
    ) -> VortexResult<()> {
        if !self.vector_reads.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut segments = self
            .vector_segments
            .lock()
            .map_err(|_| vortex_err!("DuckLake F vector segment cache failed"))?;
        if !self.vector_reads.load(Ordering::Acquire) || segments.cached.contains_key(&id) {
            return Ok(());
        }
        vortex_ensure!(
            segments.admitted.get(&id) == Some(&buffer.len()),
            "DuckLake F vector segment was not admitted"
        );
        self.vector_backing_remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(backing_bytes)
            })
            .map_err(|_| {
                vortex_err!("DUCKLAKE_F_VECTOR_BYTES: original vector backing exceeds its decoded byte budget")
            })?;
        segments.cached.insert(id, (buffer, decode_bytes));
        Ok(())
    }
}

impl VortexReadAt for FreshRead {
    fn read_authorization(&self) -> Option<Arc<ReadAuthorization>> {
        Some(self.authorize.clone())
    }

    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        Some(CoalesceConfig::new(0, MAX_RANGE as u64))
    }

    fn max_read_size(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(MAX_RANGE)
    }

    fn concurrency(&self) -> usize {
        1
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let size = self.opened.size;
        let authorize = (self.authorize)();
        async move {
            authorize.await?;
            Ok(size)
        }
        .boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let opened = self.opened.clone();
        let size = opened.size;
        let authorize = self.authorize.clone();
        let vector_budget = self
            .vector_reads
            .load(Ordering::Acquire)
            .then(|| self.vector_bytes_remaining.clone());
        async move {
            vortex_ensure!(
                length <= MAX_RANGE
                    && offset
                        .checked_add(length as u64)
                        .is_some_and(|end| end <= size),
                "DuckLake F range exceeds the ReadView"
            );
            authorize().await?;
            if let Some(budget) = vector_budget {
                budget
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                        remaining.checked_sub(length)
                    })
                    .map_err(|_| {
                        vortex_err!(
                            "DUCKLAKE_F_VECTOR_BYTES: vector reads exceed their byte budget"
                        )
                    })?;
            }
            let buffer = local_io(move || {
                let mut buffer = ByteBufferMut::zeroed_aligned(length, alignment);
                opened.file().read_exact_at(buffer.as_mut_slice(), offset)?;
                Ok(buffer.freeze())
            })
            .await?;
            authorize().await?;
            Ok(BufferHandle::new_host(buffer))
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    async fn hold_local_slot_and_interrupt() -> mpsc::Sender<()> {
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, held) = mpsc::channel();
        let cancelled = AtomicBool::new(false);
        let check = |_: &str| {
            if cancelled.load(Ordering::Acquire) {
                Err(vortex_err!("test interruption"))
            } else {
                Ok(())
            }
        };
        let query = super::super::interruptible(
            None,
            &check,
            local_io(move || {
                let _ = entered.send(());
                held.recv_timeout(Duration::from_secs(10))
                    .map_err(|error| vortex_err!("held local work: {error}"))?;
                Ok(())
            }),
        );
        let stop = async {
            let ready = tokio::time::timeout(Duration::from_secs(3), ready).await;
            cancelled.store(true, Ordering::Release);
            ready
                .expect("local worker started")
                .expect("worker entered");
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(4), async { tokio::join!(query, stop) })
                .await
                .expect("interruption must not wait for a blocked local syscall");
        assert!(
            result
                .expect_err("interrupted")
                .to_string()
                .contains("test interruption")
        );
        release
    }

    #[tokio::test(flavor = "current_thread")]
    async fn interrupted_local_work_retains_bounded_slots_and_leaves_control_pool_free()
    -> VortexResult<()> {
        let descriptors = Arc::new(Semaphore::new(1));
        let reservation = FreshReservation::acquire(descriptors.clone(), 1).await?;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("close-after-interruption");
        std::fs::write(&path, [0; 16])?;
        let held_file = OpenFresh::open(path, 16, reservation).await?;
        let mut release = Vec::new();
        for _ in 0..LOCAL_IO_WORKERS {
            release.push(hold_local_slot_and_interrupt().await);
        }
        // Dropping the file must neither wait for a filesystem worker nor release the fd budget
        // before that worker actually closes it.
        drop(held_file);
        assert_eq!(descriptors.available_permits(), 0);
        // The main runtime's blocking pool remains available for broker control operations.
        tokio::time::timeout(Duration::from_secs(2), tokio::task::spawn_blocking(|| ()))
            .await
            .expect("control pool available")
            .expect("control job completed");

        let called = Arc::new(AtomicBool::new(false));
        let marker = called.clone();
        let start = Instant::now();
        let check = |_: &str| {
            if start.elapsed() >= Duration::from_millis(100) {
                Err(vortex_err!("test interruption while waiting for a slot"))
            } else {
                Ok(())
            }
        };
        let result = super::super::interruptible(
            None,
            &check,
            local_io(move || {
                marker.store(true, Ordering::Release);
                Ok(())
            }),
        )
        .await;
        assert!(result.is_err());
        assert!(!called.load(Ordering::Acquire));
        for sender in release {
            sender.send(()).expect("cancelled work retains its slot");
        }
        tokio::time::timeout(Duration::from_secs(2), local_io(|| Ok(())))
            .await
            .expect("released local slot")?;
        let released_descriptor = tokio::time::timeout(
            Duration::from_secs(2),
            FreshReservation::acquire(descriptors, 1),
        )
        .await
        .expect("queued close releases its reservation")?;
        drop(released_descriptor);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn descriptor_reservation_is_atomic_and_lives_with_the_file() -> VortexResult<()> {
        let slots = Arc::new(Semaphore::new(3));
        let reservation = FreshReservation::acquire(slots.clone(), 2).await?;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("fresh");
        std::fs::write(&path, [0; 16])?;
        let file = OpenFresh::open(path, 16, reservation.clone()).await?;
        let authorize: Arc<ReadAuthorization> = Arc::new(|| async { Ok(()) }.boxed());
        let cache_budget = Arc::new(AtomicUsize::new(16));
        let reader = FreshRead::new(
            file,
            authorize,
            Arc::new(AtomicUsize::new(16)),
            cache_budget.clone(),
            Arc::new(AtomicUsize::new(16)),
        );
        {
            let _reads = reader.vector_reads();
            let segment = SegmentId::from(1_u32);
            let buffer = BufferHandle::new_host(vortex::buffer::ByteBuffer::from(vec![0_u8; 8]));
            assert!(reader.admit_vector_segment(segment, 8)?);
            reader.remember_vector_segment(segment, buffer, 3, 0)?;
            assert_eq!(cache_budget.load(Ordering::Relaxed), 8);
            let (cached, decode_bytes) = reader
                .cached_vector_segment(segment)?
                .expect("vector segment cached");
            assert_eq!(cached.len(), 8);
            assert_eq!(decode_bytes, 3);
        }
        assert_eq!(cache_budget.load(Ordering::Relaxed), 8);
        assert!(
            reader
                .cached_vector_segment(SegmentId::from(1_u32))?
                .is_none()
        );
        drop(reservation);
        assert_eq!(slots.available_permits(), 1);

        let start = Instant::now();
        let check = |_: &str| {
            if start.elapsed() >= Duration::from_millis(100) {
                Err(vortex_err!("cancelled descriptor admission"))
            } else {
                Ok(())
            }
        };
        let result =
            super::super::interruptible(None, &check, FreshReservation::acquire(slots.clone(), 2))
                .await;
        assert!(result.is_err());
        assert_eq!(slots.available_permits(), 1);
        drop(reader);
        let all = tokio::time::timeout(
            Duration::from_secs(2),
            FreshReservation::acquire(slots.clone(), 3),
        )
        .await
        .expect("close completes and returns all descriptor slots")?;
        assert_eq!(slots.available_permits(), 0);
        drop(all);
        assert_eq!(slots.available_permits(), 3);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn vector_read_budget_is_shared_across_fresh_files() -> VortexResult<()> {
        let directory = tempfile::tempdir()?;
        let first = directory.path().join("first");
        let second = directory.path().join("second");
        std::fs::write(&first, [0; 16])?;
        std::fs::write(&second, [0; 16])?;
        let budget = Arc::new(AtomicUsize::new(8));
        let authorize: Arc<ReadAuthorization> = Arc::new(|| async { Ok(()) }.boxed());
        let reservation = FreshReservation::reserve(2).await?;
        let cache = Arc::new(AtomicUsize::new(8));
        let first = FreshRead::new(
            OpenFresh::open(first, 16, reservation.clone()).await?,
            authorize.clone(),
            budget.clone(),
            cache.clone(),
            Arc::new(AtomicUsize::new(8)),
        );
        let second = FreshRead::new(
            OpenFresh::open(second, 16, reservation).await?,
            authorize,
            budget,
            cache,
            Arc::new(AtomicUsize::new(8)),
        );
        {
            let _reads = first.vector_reads();
            first.read_at(0, 5, Alignment::none()).await?;
        }
        {
            let _reads = second.vector_reads();
            let error = second
                .read_at(0, 4, Alignment::none())
                .await
                .expect_err("shared byte limit");
            assert!(error.to_string().contains("DUCKLAKE_F_VECTOR_BYTES"));
            second.read_at(0, 3, Alignment::none()).await?;
        }
        second.read_at(3, 1, Alignment::none()).await?;
        Ok(())
    }
}
