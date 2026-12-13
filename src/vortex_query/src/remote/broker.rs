use std::io::{Read, Write};
use std::net::Shutdown;
use std::num::NonZeroUsize;
use std::ops::Range;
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
// One gap of at most eight pages. The cache also limits it to half of
// the missing bytes and charges the entire response to the I/O budget.
const MAX_POSTING_GAP: u64 = 8 * BLOCK as u64;

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Role {
    Source,
    Index,
}

#[derive(Clone, Deserialize, PartialEq, Eq)]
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

enum RangeAccess {
    // Private input to TieredReadCache. Its scope owns the reader's live
    // authorization. Each origin GET also checks the view before and after I/O.
    CacheOrigin,
    // Exposed to the index store independently of the posting cache.
    ExternalPosting(Arc<ReadAuthorization>),
}

struct ObjectRange {
    broker: Arc<Broker>,
    access: RangeAccess,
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
        match &self.access {
            RangeAccess::CacheOrigin => None,
            RangeAccess::ExternalPosting(check) => Some(Arc::clone(check)),
        }
    }

    fn max_read_size(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(MAX_RANGE)
    }

    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        let distance = match self.access {
            RangeAccess::CacheOrigin => 0,
            RangeAccess::ExternalPosting(_) => MAX_POSTING_GAP,
        };
        Some(CoalesceConfig::new(distance, MAX_RANGE as u64))
    }

    fn concurrency(&self) -> usize {
        1
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let size = self.size;
        let broker = self.broker.clone();
        async move {
            broker.control(Request::Authorize).await?;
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
        async move {
            vortex_ensure!(
                length <= MAX_RANGE
                    && offset
                        .checked_add(length as u64)
                        .is_some_and(|end| end <= size),
                "Invalid Static B origin range"
            );
            if length == 0 {
                broker.control(Request::Authorize).await?;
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
    fn range(
        &self,
        broker: &Arc<Broker>,
        sharing_domain: &str,
        start: u64,
        size: u64,
        access: RangeAccess,
    ) -> VortexResult<ObjectRange> {
        vortex_ensure!(
            start.checked_add(size).is_some_and(|end| end <= self.size),
            "Static B object slice exceeds its sealed size"
        );
        let identity = serde_json::to_vec(&(sharing_domain, &self.key, &self.version, start, size))
            .map_err(|error| vortex_err!("{error}"))?;
        let uri = vortex_index::file::file_version(&identity);
        Ok(ObjectRange {
            broker: broker.clone(),
            access,
            uri: uri.into(),
            role: self.role,
            start,
            size,
        })
    }

    pub(super) fn posting_reader(
        &self,
        broker: &Arc<Broker>,
        sharing_domain: &str,
        start: u64,
        size: u64,
    ) -> VortexResult<(Arc<dyn VortexReadAt>, TieredReadScope)> {
        // Bind the independently usable posting origin and its cache to
        // the same live check. Each boundary still invokes it afresh.
        let scope = TieredReadScope::new(sharing_domain.into(), broker.authorization())?
            .with_gap_coalescing();
        let source = self.range(
            broker,
            sharing_domain,
            start,
            size,
            RangeAccess::ExternalPosting(scope.read_authorization()),
        )?;
        Ok((Arc::new(source), scope))
    }

    pub(super) fn cached_reader(
        &self,
        broker: &Arc<Broker>,
        cache: &Arc<TieredReadCache>,
        sharing_domain: &str,
    ) -> VortexResult<Arc<dyn VortexReadAt>> {
        self.cached_range(broker, cache, sharing_domain, 0..self.size, BLOCK)
    }

    // Staging consumes every byte in consecutive MAX_RANGE windows. Use one
    // cache entry per window, including a clipped final entry. The seal still
    // authenticates each BLOCK independently on both fills and hits.
    pub(super) fn cached_metadata(
        &self,
        broker: &Arc<Broker>,
        cache: &Arc<TieredReadCache>,
        sharing_domain: &str,
        range: Range<u64>,
    ) -> VortexResult<Arc<dyn VortexReadAt>> {
        self.cached_range(broker, cache, sharing_domain, range, MAX_RANGE)
    }

    fn cached_range(
        &self,
        broker: &Arc<Broker>,
        cache: &Arc<TieredReadCache>,
        sharing_domain: &str,
        range: Range<u64>,
        entry_bytes: usize,
    ) -> VortexResult<Arc<dyn VortexReadAt>> {
        vortex_ensure!(
            range.start <= range.end
                && range.end <= self.size
                && range.start.is_multiple_of(BLOCK as u64)
                && (range.end == self.size || range.end.is_multiple_of(BLOCK as u64)),
            "Invalid Static B cache extent"
        );
        let size = range.end - range.start;
        // Bind the scope and its private transport to the same broker here.
        // Advertising the same check on both would make Vortex run it twice
        // at every boundary, including in downstream segment and scan readers.
        let scope = TieredReadScope::new(sharing_domain.into(), broker.authorization())?;
        let source = self.range(
            broker,
            sharing_domain,
            range.start,
            size,
            RangeAccess::CacheOrigin,
        )?;
        // The cache verifier uses offsets relative to the bounded origin.
        // Slice the authenticated table at the same absolute block boundary.
        let first = (range.start / BLOCK as u64) as usize;
        let end = range.end.div_ceil(BLOCK as u64) as usize;
        let hashes = self
            .range_hashes
            .as_bytes()
            .get(first * 64..end * 64)
            .ok_or_else(|| vortex_err!("Truncated Static B SHA-256 block table"))?;
        let block_hashes = base16ct::lower::decode_vec(hashes)
            .map_err(|_| vortex_err!("Invalid Static B SHA-256 block table"))?;
        let identity = TieredObject {
            access: scope,
            versioned_uri: source.uri.clone(),
            integrity: vortex_index::file::file_version(&block_hashes).into(),
            size,
        };
        Ok(Arc::new(cache.reader_with_entry_size(
            identity,
            Arc::new(source),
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
            entry_bytes,
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::os::unix::fs::PermissionsExt;
    use std::thread::{self, JoinHandle};
    use vortex::io::tiered_read_at::TieredReadOptions;

    enum Reply {
        Allow,
        Bytes(usize),
        Revoke,
    }

    fn scripted_broker(
        script: Vec<(Value, Reply)>,
    ) -> std::io::Result<(Arc<Broker>, JoinHandle<()>)> {
        let (stream, mut peer) = UnixStream::pair()?;
        let timeout = Some(Duration::from_secs(5));
        stream.set_read_timeout(timeout)?;
        peer.set_read_timeout(timeout)?;
        let server = thread::spawn(move || {
            for (request, reply) in script {
                let mut header = [0; 4];
                peer.read_exact(&mut header).unwrap();
                let mut body = vec![0; u32::from_be_bytes(header) as usize];
                peer.read_exact(&mut body).unwrap();
                assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), request);
                let (status, bytes) = match reply {
                    Reply::Allow => (0, vec![]),
                    Reply::Bytes(len) => (0, vec![7; len]),
                    Reply::Revoke => (1, b"revoked".to_vec()),
                };
                peer.write_all(&(1 + bytes.len() as u32).to_be_bytes())
                    .unwrap();
                peer.write_all(&[status]).unwrap();
                peer.write_all(&bytes).unwrap();
            }
        });
        Ok((
            Arc::new(Broker {
                stream,
                requests: Mutex::new(()),
            }),
            server,
        ))
    }

    fn object(role: Role) -> Object {
        let sha = base16ct::lower::encode_string(digest(&SHA256, &[7; BLOCK]).as_ref());
        Object {
            key: "sealed".into(),
            role,
            version: "v1".into(),
            etag: "etag".into(),
            size: BLOCK as u64,
            sha: sha.clone(),
            range_hashes: sha,
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cached_extent_aligns_origin_and_hashes_and_stops_before_postings() -> VortexResult<()>
    {
        let directory = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in(std::env::temp_dir().canonicalize()?)?;
        let cache = Arc::new(
            TieredReadCache::open(
                directory.path(),
                TieredReadOptions {
                    memory_bytes: 2 * MAX_RANGE,
                    disk_bytes: 16 * 1024 * 1024,
                    block_bytes: BLOCK,
                    in_flight_bytes: MAX_RANGE,
                    max_range_bytes: MAX_RANGE,
                    concurrency: NonZeroUsize::MIN,
                },
            )
            .await?,
        );
        let mut index = object(Role::Index);
        index.size = (MAX_RANGE + 5 * BLOCK) as u64;
        // The manifest and posting blocks do not have the fixed files' checksum.
        let other = "0".repeat(64);
        index.range_hashes = format!("{other}{}{other}", index.sha.repeat(MAX_RANGE / BLOCK + 3));
        let first = BLOCK as u64;
        let last = first + MAX_RANGE as u64;
        let posting = last + 3 * first;
        let allow = || (json!({"op":"authorize"}), Reply::Allow);
        let (broker, server) = scripted_broker(vec![
            allow(),
            allow(),
            (
                json!({"op":"read","role":"index","offset":first,"length":MAX_RANGE}),
                Reply::Bytes(MAX_RANGE),
            ),
            allow(),
            allow(),
            allow(),
            (
                json!({"op":"read","role":"index","offset":last,"length":3 * BLOCK}),
                Reply::Bytes(3 * BLOCK),
            ),
            allow(),
            allow(), // the out-of-bounds request also authorizes before checking its extent
        ])?;
        for extent in [1..posting, first..posting - 1, first..index.size + 1] {
            assert!(
                index
                    .cached_metadata(&broker, &cache, "table", extent)
                    .is_err()
            );
        }
        let reader = index.cached_metadata(&broker, &cache, "table", first..posting)?;
        let window = reader
            .read_at(0, MAX_RANGE, Alignment::none())
            .await?
            .try_into_host()?
            .await?;
        assert_eq!(window.len(), MAX_RANGE);
        let tail = reader
            .read_at(posting - first - 1, 1, Alignment::none())
            .await?
            .try_into_host()?
            .await?;
        assert_eq!(tail.as_slice(), &[7]);
        assert!(
            reader
                .read_at(posting - first, 1, Alignment::none())
                .await
                .is_err_and(|e| e.to_string().contains("exceeds object size"))
        );
        server.join().unwrap();
        drop(reader);
        // Change only the final verification block of the full window.
        // A new seal must miss the old entry and reject the entire fill.
        index
            .range_hashes
            .replace_range(MAX_RANGE / BLOCK * 64..(MAX_RANGE / BLOCK + 1) * 64, &other);
        let (broker, server) = scripted_broker(vec![
            allow(),
            allow(),
            (
                json!({"op":"read","role":"index","offset":first,"length":MAX_RANGE}),
                Reply::Bytes(MAX_RANGE),
            ),
        ])?;
        let reader = index.cached_metadata(&broker, &cache, "table", first..posting)?;
        assert!(
            reader
                .read_at(0, MAX_RANGE, Alignment::none())
                .await
                .is_err_and(|e| e.to_string().contains("block checksum mismatch"))
        );
        server.join().unwrap();
        drop(reader);
        Arc::into_inner(cache).unwrap().close().await
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cache_checks_each_boundary_once_with_the_current_view() -> VortexResult<()> {
        let directory = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in(std::env::temp_dir().canonicalize()?)?;
        let cache = Arc::new(
            TieredReadCache::open(
                directory.path(),
                TieredReadOptions {
                    memory_bytes: 4 * BLOCK,
                    disk_bytes: 16 * 1024 * 1024,
                    block_bytes: BLOCK,
                    in_flight_bytes: BLOCK,
                    max_range_bytes: BLOCK,
                    concurrency: NonZeroUsize::MIN,
                },
            )
            .await?,
        );
        let source = object(Role::Source);
        let allow = || (json!({"op":"authorize"}), Reply::Allow);
        let revoke = || (json!({"op":"authorize"}), Reply::Revoke);
        {
            let (broker, server) = scripted_broker(vec![
                allow(), // upper reader
                allow(), // before cache lookup
                allow(), // before dispatching the origin read
                (
                    json!({"op":"read","role":"source","offset":0,"length":BLOCK}),
                    Reply::Bytes(BLOCK),
                ),
                allow(), // before returning the bytes
            ])?;
            let reader = source.cached_reader(&broker, &cache, "table")?;
            reader.read_authorization().unwrap()().await?;
            let bytes = reader
                .read_at(1, 2, Alignment::none())
                .await?
                .try_into_host()?
                .await?;
            assert_eq!(bytes.as_slice(), &[7, 7]);
            server.join().unwrap();
        }
        // A different view must be able to read the warm bytes with just
        // its own two checks. Any origin request fails this script.
        {
            let (broker, server) = scripted_broker(vec![allow(), allow()])?;
            let reader = source.cached_reader(&broker, &cache, "table")?;
            let bytes = reader
                .read_at(1, 2, Alignment::none())
                .await?
                .try_into_host()?
                .await?;
            assert_eq!(bytes.as_slice(), &[7, 7]);
            server.join().unwrap();
        }
        // Deny at lookup and then just before returning the same hit.
        for script in [vec![revoke()], vec![allow(), revoke()]] {
            let (broker, server) = scripted_broker(script)?;
            let reader = source.cached_reader(&broker, &cache, "table")?;
            let result = reader.read_at(1, 2, Alignment::none()).await;
            assert!(result.is_err_and(|e| e.to_string().contains("revoked")));
            server.join().unwrap();
        }
        Arc::into_inner(cache).unwrap().close().await
    }

    #[tokio::test(flavor = "current_thread")]
    async fn posting_cache_joins_only_misses_and_rechecks_the_current_view() -> VortexResult<()> {
        let directory = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in(std::env::temp_dir().canonicalize()?)?;
        let cache = Arc::new(
            TieredReadCache::open(
                directory.path(),
                TieredReadOptions {
                    memory_bytes: 8 * BLOCK,
                    disk_bytes: 16 * 1024 * 1024,
                    block_bytes: BLOCK,
                    in_flight_bytes: 3 * BLOCK,
                    max_range_bytes: 3 * BLOCK,
                    concurrency: NonZeroUsize::MIN,
                },
            )
            .await?,
        );
        let mut index = object(Role::Index);
        index.size = 4 * BLOCK as u64;
        let start = BLOCK as u64;
        let size = 3 * BLOCK as u64;
        let attach = |broker: &Arc<Broker>| {
            let (source, access) = index.posting_reader(broker, "table", start, size)?;
            let object = TieredObject {
                access,
                versioned_uri: source.uri().unwrap().clone(),
                integrity: "sealed".into(),
                size,
            };
            cache.reader(
                object,
                source,
                Arc::new(|_, bytes| {
                    vortex_ensure!(bytes == [7; BLOCK], "Bad posting page");
                    Ok(())
                }),
            )
        };
        let allow = || (json!({"op":"authorize"}), Reply::Allow);
        let ranges = vec![(2 * start, 1), (0, 1)];
        let (broker, server) = scripted_broker(vec![
            allow(), // before lookup
            allow(), // before dispatch
            (
                json!({"op":"read","role":"index","offset":start,"length":size}),
                Reply::Bytes(3 * BLOCK),
            ),
            allow(), // before return
        ])?;
        let reader = attach(&broker)?;
        let pages = reader
            .read_many(ranges.clone(), Alignment::none(), 1)
            .await?;
        assert_eq!(pages.len(), 2);
        server.join().unwrap();
        drop(reader);

        // Prove both pages hit across views without any GET for the gap,
        // then deny the next delivery using this second view.
        let (broker, server) = scripted_broker(vec![
            allow(),
            allow(),
            allow(),
            (json!({"op":"authorize"}), Reply::Revoke),
        ])?;
        let reader = attach(&broker)?;
        for page in reader
            .read_many(ranges.clone(), Alignment::none(), 1)
            .await?
        {
            assert_eq!(page.try_into_host()?.await?.as_slice(), &[7]);
        }
        assert!(
            reader
                .read_many(ranges, Alignment::none(), 1)
                .await
                .is_err_and(|error| error.to_string().contains("revoked"))
        );
        server.join().unwrap();
        drop(reader);
        Arc::into_inner(cache).unwrap().close().await
    }

    #[tokio::test(flavor = "current_thread")]
    async fn external_posting_keeps_its_live_authorization_and_bounds() -> VortexResult<()> {
        let (broker, server) = scripted_broker(vec![
            (json!({"op":"authorize"}), Reply::Allow),
            (json!({"op":"authorize"}), Reply::Allow),
            (
                json!({"op":"read","role":"index","offset":35,"length":2}),
                Reply::Bytes(2),
            ),
            (json!({"op":"authorize"}), Reply::Revoke),
        ])?;
        let (reader, scope) = object(Role::Index).posting_reader(&broker, "table", 32, 8)?;
        assert!(Arc::ptr_eq(
            &reader.read_authorization().unwrap(),
            &scope.read_authorization()
        ));
        assert_eq!(reader.coalesce_config().unwrap().distance, MAX_POSTING_GAP);
        assert_eq!(reader.size().await?, 8);
        reader.read_at(8, 0, Alignment::none()).await?;
        assert!(reader.read_at(7, 2, Alignment::none()).await.is_err());
        reader.read_at(3, 2, Alignment::none()).await?;
        let result = reader.read_authorization().unwrap()().await;
        assert!(result.is_err_and(|e| e.to_string().contains("revoked")));
        server.join().unwrap();
        Ok(())
    }
}
