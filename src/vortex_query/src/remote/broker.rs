use std::io::{Read, Write};
use std::net::Shutdown;
use std::num::NonZeroUsize;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{FutureExt, future::BoxFuture};
use ring::digest::{SHA256, digest};
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with};
use rustix::{net::sockopt::socket_peercred, process::geteuid};
use serde::{Deserialize, Serialize};
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex::io::{
    CoalesceConfig, ReadAuthorization, VortexReadAt,
    tiered_read_at::{TieredObject, TieredReadCache, TieredReadScope},
};

use super::{AttachedCapture, StaticBinding, Target};

pub(super) const BLOCK: usize = 4096;
pub(super) const MAX_OBJECT: u64 = 64 * 1024 * 1024;
pub(super) const MAX_RANGE: usize = 1024 * 1024;
pub(crate) const MAX_OPEN_REQUEST: usize = 1024 * 1024;
const MAX_DESCRIPTOR: usize = 4 * 1024 * 1024;
const MAX_ERROR: usize = 512;

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Role {
    Source,
    Index,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Object {
    pub key: String,
    role: Role,
    version: String,
    etag: String,
    pub size: u64,
    pub sha: String,
    range_hashes: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Descriptor {
    pub catalog_uuid: String,
    pub binding: StaticBinding,
    pub base_file_id: Option<u64>,
    pub query_snapshot: u64,
    pub index_revision: u64,
    pub visible_offsets: Vec<u64>,
    block_bytes: usize,
    pub source: Object,
    pub index: Object,
}

impl Descriptor {
    fn validate(&self, target: Target<'_>) -> VortexResult<()> {
        self.binding.validate()?;
        match target {
            Target::Explicit {
                table_uuid,
                schema_hash,
            } => vortex_ensure!(
                self.base_file_id.is_none()
                    && self.binding.table_uuid == table_uuid
                    && self.binding.schema_hash == schema_hash
                    && self.binding.projection_digest.is_some(),
                "Invalid Static B table binding"
            ),
            Target::Attached(capture) => {
                let base = capture
                    .files
                    .iter()
                    .find(|entry| Some(entry.file.id) == self.base_file_id)
                    .ok_or_else(|| {
                        vortex_err!("DuckLake B is missing from the requested snapshot")
                    })?;
                vortex_ensure!(
                    self.binding.table_uuid == capture.table.table_uuid
                        && self.binding.projection_digest.is_none()
                        && self.binding.field_ids.as_slice() == capture.table.field_ids
                        && self.binding.source_rows == base.file.rows
                        && self.source.size == base.file.size
                        && self.query_snapshot == capture.snapshot_id
                        && self.visible_offsets.len() + base.deleted_offsets.len()
                            == base.file.rows as usize
                        && self
                            .visible_offsets
                            .iter()
                            .all(|offset| base.deleted_offsets.binary_search(offset).is_err()),
                    "B descriptor does not match the DuckLake attachment"
                );
            }
        }
        vortex_ensure!(
            self.block_bytes == BLOCK
                && self.query_snapshot >= self.binding.source_snapshot
                && self.index_revision != 0
                && self.source.role == Role::Source
                && self.index.role == Role::Index
                && self.source.key != self.index.key
                && self
                    .visible_offsets
                    .windows(2)
                    .all(|pair| pair[0] < pair[1])
                && self
                    .visible_offsets
                    .last()
                    .is_none_or(|last| *last < self.binding.source_rows),
            "Invalid Static B descriptor binding"
        );
        super::canonical_uuid(&self.catalog_uuid)?;
        for object in [&self.source, &self.index] {
            vortex_ensure!(
                (1..=MAX_OBJECT).contains(&object.size)
                    && !object.key.is_empty()
                    && !object.version.is_empty()
                    && object.version != "null"
                    && !object.etag.is_empty()
                    && object.range_hashes.len() as u64 == object.size.div_ceil(BLOCK as u64) * 64,
                "Invalid sealed Static B object"
            );
            super::validate_digest(&object.sha)?;
        }
        Ok(())
    }

    pub fn sharing_domain(&self) -> String {
        format!("{}:{}", self.catalog_uuid, self.binding.table_uuid)
    }
}

#[derive(Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Request<'a> {
    Open {
        name: &'a str,
        table_uuid: &'a str,
        schema_hash: &'a str,
    },
    OpenAttached {
        name: &'a str,
        capture: &'a AttachedCapture,
        opened_files: &'a [u64],
    },
    Authorize,
    Deliver,
    Read {
        role: Role,
        offset: u64,
        length: usize,
    },
    Close,
}

pub(crate) struct Broker {
    stream: UnixStream,
    requests: Mutex<()>,
}

impl Broker {
    pub(super) fn connect(path: &Path) -> VortexResult<Arc<Self>> {
        vortex_ensure!(
            path.is_absolute(),
            "Static B broker socket requires an absolute path"
        );
        // A full accept queue must not block an SQL thread before its request starts.
        let fd = socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
            None,
        )
        .map_err(std::io::Error::from)?;
        let address = SocketAddrUnix::new(path).map_err(std::io::Error::from)?;
        connect(&fd, &address).map_err(std::io::Error::from)?;
        let stream = UnixStream::from(fd);
        vortex_ensure!(
            socket_peercred(&stream).map_err(std::io::Error::from)?.uid == geteuid(),
            "Static B broker peer must run as the same user"
        );
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(Duration::from_secs(15)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        Ok(Arc::new(Self {
            stream,
            requests: Mutex::new(()),
        }))
    }

    pub(super) async fn open(
        self: &Arc<Self>,
        name: &str,
        target: Target<'_>,
        opened_files: &[u64],
    ) -> VortexResult<Descriptor> {
        let request = match target {
            Target::Explicit {
                table_uuid,
                schema_hash,
            } => {
                super::canonical_uuid(table_uuid)?;
                super::validate_digest(schema_hash)?;
                Request::Open {
                    name,
                    table_uuid,
                    schema_hash,
                }
            }
            Target::Attached(capture) => Request::OpenAttached {
                name,
                capture,
                opened_files,
            },
        };
        let budget = if matches!(request, Request::OpenAttached { .. }) {
            MAX_OPEN_REQUEST
        } else {
            4096
        };
        let bytes = serde_json::to_vec(&request).map_err(|error| vortex_err!("{error}"))?;
        let broker = self.clone();
        let bytes =
            tokio::task::spawn_blocking(move || broker.exchange(&bytes, budget, MAX_DESCRIPTOR))
                .await
                .map_err(|error| vortex_err!("Static B broker open failed: {error}"))??;
        let descriptor: Descriptor = serde_json::from_slice(&bytes)
            .map_err(|error| vortex_err!("Invalid Static B broker descriptor: {error}"))?;
        descriptor.validate(target)?;
        Ok(descriptor)
    }

    pub(super) fn abort(&self) {
        let _ = self.stream.shutdown(Shutdown::Both);
    }

    fn request(&self, request: Request<'_>, limit: usize) -> VortexResult<Vec<u8>> {
        let bytes = serde_json::to_vec(&request).map_err(|error| vortex_err!("{error}"))?;
        self.exchange(&bytes, 4096, limit)
    }

    fn exchange(&self, request: &[u8], budget: usize, limit: usize) -> VortexResult<Vec<u8>> {
        vortex_ensure!(
            request.len() <= budget,
            "Static B broker request exceeds its byte budget"
        );
        let _request = self
            .requests
            .lock()
            .map_err(|_| vortex_err!("Static B broker transport failed"))?;
        let result = self.exchange_locked(request, limit);
        if result.is_err() {
            self.abort();
        }
        result
    }

    fn exchange_locked(&self, request: &[u8], limit: usize) -> VortexResult<Vec<u8>> {
        let mut stream = &self.stream;
        stream.write_all(&(request.len() as u32).to_be_bytes())?;
        stream.write_all(request)?;
        let mut header = [0; 5];
        stream.read_exact(&mut header)?;
        let [a, b, c, d, status] = header;
        let length = (u32::from_be_bytes([a, b, c, d]) as usize)
            .checked_sub(1)
            .ok_or_else(|| vortex_err!("Invalid Static B broker frame"))?;
        let failed = match status {
            0 => false,
            1 => true,
            _ => vortex_bail!("Invalid Static B broker status"),
        };
        vortex_ensure!(
            length <= if failed { MAX_ERROR } else { limit },
            "Static B broker response exceeds its byte budget"
        );
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes)?;
        if failed {
            vortex_bail!("Static B ReadView: {}", String::from_utf8_lossy(&bytes));
        }
        Ok(bytes)
    }

    pub(super) async fn finish(self: &Arc<Self>, close: bool) -> VortexResult<()> {
        self.control(if close {
            Request::Close
        } else {
            Request::Deliver
        })
        .await
    }

    async fn control(self: &Arc<Self>, request: Request<'static>) -> VortexResult<()> {
        let broker = self.clone();
        tokio::task::spawn_blocking(move || broker.request(request, 0).map(drop))
            .await
            .map_err(|error| vortex_err!("Static B broker operation failed: {error}"))?
    }

    pub(super) fn authorization(self: &Arc<Self>) -> Arc<ReadAuthorization> {
        let broker = self.clone();
        Arc::new(move || {
            let broker = broker.clone();
            async move { broker.control(Request::Authorize).await }.boxed()
        })
    }
}

struct ObjectRange {
    broker: Arc<Broker>,
    authenticate: Arc<ReadAuthorization>,
    uri: Arc<str>,
    role: Role,
    start: u64,
    size: u64,
}

impl VortexReadAt for ObjectRange {
    fn uri(&self) -> Option<&Arc<str>> {
        Some(&self.uri)
    }

    fn read_authorization(&self) -> Option<Arc<ReadAuthorization>> {
        Some(self.authenticate.clone())
    }

    fn max_read_size(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(MAX_RANGE)
    }

    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        Some(CoalesceConfig::new(0, MAX_RANGE as u64))
    }

    fn concurrency(&self) -> usize {
        1
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let size = self.size;
        let authenticate = (self.authenticate)();
        async move {
            authenticate.await?;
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
        let (broker, role, start, size) = (self.broker.clone(), self.role, self.start, self.size);
        let authenticate = self.authenticate.clone();
        async move {
            vortex_ensure!(
                length <= MAX_RANGE
                    && offset
                        .checked_add(length as u64)
                        .is_some_and(|end| end <= size),
                "Invalid Static B origin range"
            );
            if length == 0 {
                authenticate().await?;
                return Ok(BufferHandle::new_host(ByteBuffer::empty()));
            }
            let offset = start
                .checked_add(offset)
                .ok_or_else(|| vortex_err!("Static B range offset overflow"))?;
            let bytes = tokio::task::spawn_blocking(move || {
                broker.request(
                    Request::Read {
                        role,
                        offset,
                        length,
                    },
                    length,
                )
            })
            .await
            .map_err(|error| vortex_err!("Static B read failed: {error}"))??;
            vortex_ensure!(bytes.len() == length, "Short Static B broker read");
            Ok(BufferHandle::new_host(
                ByteBuffer::from(bytes).aligned(alignment),
            ))
        }
        .boxed()
    }
}

impl Object {
    pub(super) fn reader(
        &self,
        broker: &Arc<Broker>,
        sharing_domain: &str,
        start: u64,
        size: u64,
    ) -> VortexResult<Arc<dyn VortexReadAt>> {
        vortex_ensure!(
            start.checked_add(size).is_some_and(|end| end <= self.size),
            "Static B object slice exceeds its sealed size"
        );
        let identity = serde_json::to_vec(&(sharing_domain, &self.key, &self.version, start, size))
            .map_err(|error| vortex_err!("{error}"))?;
        let uri = vortex_index::file::file_version(&identity);
        Ok(Arc::new(ObjectRange {
            broker: broker.clone(),
            authenticate: broker.authorization(),
            uri: uri.into(),
            role: self.role,
            start,
            size,
        }))
    }

    pub(super) fn cached_reader(
        &self,
        broker: &Arc<Broker>,
        cache: &Arc<TieredReadCache>,
        scope: TieredReadScope,
        sharing_domain: &str,
    ) -> VortexResult<Arc<dyn VortexReadAt>> {
        let source = self.reader(broker, sharing_domain, 0, self.size)?;
        let block_hashes = base16ct::lower::decode_vec(&self.range_hashes)
            .map_err(|_| vortex_err!("Invalid Static B SHA-256 block table"))?;
        let size = self.size;
        let identity = TieredObject {
            access: scope,
            versioned_uri: source
                .uri()
                .cloned()
                .ok_or_else(|| vortex_err!("Missing Static B URI"))?,
            integrity: vortex_index::file::file_version(&block_hashes).into(),
            size,
        };
        Ok(Arc::new(cache.reader(
            identity,
            source,
            Arc::new(move |offset, bytes| {
                vortex_ensure!(
                    offset < size
                        && offset % BLOCK as u64 == 0
                        && bytes.len() == (size - offset).min(BLOCK as u64) as usize,
                    "Invalid Static B verification block"
                );
                let start = (offset / BLOCK as u64) as usize * 32;
                vortex_ensure!(
                    block_hashes.get(start..start + 32) == Some(digest(&SHA256, bytes).as_ref()),
                    "Static B object block checksum mismatch"
                );
                Ok(())
            }),
        )?))
    }
}
