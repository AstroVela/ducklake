use std::fs::File;
use std::num::NonZeroUsize;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::{FutureExt, future::BoxFuture};
use rustix::fs::{Mode, OFlags, open};
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBufferMut};
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::io::{CoalesceConfig, ReadAuthorization, VortexReadAt};

use super::broker::MAX_RANGE;

/// DuckLake creates a new local path for each committed file. Hold the open inode
/// so unlinking that name during a query cannot change the bytes seen by the view.
pub(super) struct FreshRead {
    file: Arc<File>,
    size: u64,
    authorize: Arc<ReadAuthorization>,
    vector_reads: AtomicBool,
    vector_bytes_remaining: Arc<AtomicUsize>,
}

pub(super) struct VectorReadGuard<'a>(&'a AtomicBool);

impl Drop for VectorReadGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl FreshRead {
    pub fn open(
        path: &Path,
        size: u64,
        authorize: Arc<ReadAuthorization>,
        vector_bytes_remaining: Arc<AtomicUsize>,
    ) -> VortexResult<Self> {
        vortex_ensure!(
            path.is_absolute(),
            "DuckLake F requires an absolute local source"
        );
        let fd = open(
            path,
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
            file: Arc::new(file),
            size,
            authorize,
            vector_reads: AtomicBool::new(false),
            vector_bytes_remaining,
        })
    }

    pub fn vector_reads(&self) -> VectorReadGuard<'_> {
        self.vector_reads.store(true, Ordering::Release);
        VectorReadGuard(&self.vector_reads)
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
        let size = self.size;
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
        let file = self.file.clone();
        let size = self.size;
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
            let buffer = tokio::task::spawn_blocking(move || {
                let mut buffer = ByteBufferMut::zeroed_aligned(length, alignment);
                file.read_exact_at(buffer.as_mut_slice(), offset)?;
                Ok::<_, std::io::Error>(buffer.freeze())
            })
            .await
            .map_err(|error| vortex_err!("DuckLake F range task failed: {error}"))??;
            authorize().await?;
            Ok(BufferHandle::new_host(buffer))
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn vector_read_budget_is_shared_across_fresh_files() -> VortexResult<()> {
        let directory = tempfile::tempdir()?;
        let first = directory.path().join("first");
        let second = directory.path().join("second");
        std::fs::write(&first, [0; 16])?;
        std::fs::write(&second, [0; 16])?;
        let budget = Arc::new(AtomicUsize::new(8));
        let authorize: Arc<ReadAuthorization> = Arc::new(|| async { Ok(()) }.boxed());
        let first = FreshRead::open(&first, 16, authorize.clone(), budget.clone())?;
        let second = FreshRead::open(&second, 16, authorize, budget)?;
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
