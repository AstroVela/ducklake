use std::fs::File;
use std::num::NonZeroUsize;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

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
}

impl FreshRead {
    pub fn open(path: &Path, size: u64, authorize: Arc<ReadAuthorization>) -> VortexResult<Self> {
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
        })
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
        async move {
            vortex_ensure!(
                length <= MAX_RANGE
                    && offset
                        .checked_add(length as u64)
                        .is_some_and(|end| end <= size),
                "DuckLake F range exceeds the ReadView"
            );
            authorize().await?;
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
