"""Serve one R6 static B ReadView per authenticated local connection."""

import argparse
import fcntl
import json
import logging
import os
import signal
import socket
import socketserver
import stat
import struct
import uuid
from dataclasses import asdict
from pathlib import Path
from select import POLLERR, POLLHUP, POLLIN, POLLRDHUP, poll
from threading import BoundedSemaphore, Lock
from weakref import WeakValueDictionary

from vortex_attached_catalog import AttachedCatalog, attached_offsets
from vortex_bound_catalog import BoundCatalog, pack_binding
from vortex_postgres_metadata import MetadataError
from vortex_remote_backend import RANGE_BLOCK_BYTES, ContractError, canonical, require

LOG = logging.getLogger(__name__)
MAX_OPEN_REQUEST = 1024 * 1024
MAX_RESPONSE = 4 * 1024 * 1024
ORIGIN_READS_PER_PROCESS = 2
DISCONNECTED = POLLERR | POLLHUP | POLLRDHUP


def read_exact(peer, length):
    data = bytearray(length)
    remaining = memoryview(data)
    while remaining:
        received = peer.recv_into(remaining)
        if not received:
            raise EOFError
        remaining = remaining[received:]
    return data


def receive(peer, limit=4096):
    length = int.from_bytes(read_exact(peer, 4), "big")
    require(0 < length <= limit, "BROKER_REQUEST_BUDGET")
    payload = read_exact(peer, length)
    try:
        request = json.loads(payload)
    except (UnicodeError, ValueError) as error:
        raise ContractError("BAD_BROKER_REQUEST") from error
    require(type(request) is dict, "BAD_BROKER_REQUEST")
    return request


def send(peer, data=b"", error=False):
    require(len(data) + 1 <= MAX_RESPONSE, "BROKER_RESPONSE_BUDGET")
    peer.sendall(struct.pack("!IB", len(data) + 1, int(error)))
    peer.sendall(data)


def static_descriptor(view):
    captured = view.identity
    source = captured["source"]
    objects = {obj.role: obj for obj in view.objects.values()}
    require(
        len(view.objects) == 3 and set(objects) == {"source", "index", "manifest"},
        "BAD_STATIC_B_INVENTORY",
    )
    descriptor = {
        "catalog_uuid": view.catalog_uuid,
        "binding": pack_binding(source),
        "query_snapshot": view.snapshot_id,
        "index_revision": captured["revision"],
        "block_bytes": RANGE_BLOCK_BYTES,
        "source": asdict(objects["source"]),
        "index": asdict(objects["index"]),
    }
    if "native_file" in source:
        descriptor["base_file_id"] = source["native_file"]["id"]
        descriptor["visible_offsets"] = attached_offsets(captured)
    else:
        visible = set(captured["visible_source_rows"])
        descriptor["visible_offsets"] = [
            i for i, number in enumerate(source["row_ids"]) if number in visible
        ]
    return canonical(descriptor).encode(), objects


def peer_credentials(peer):
    return struct.unpack(
        "iII",
        peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII")),
    )


def read_with_slot(slots, disconnected, view, key, offset, length):
    while not slots.acquire(timeout=0.05):
        if disconnected.poll(0):
            raise EOFError
    try:
        if disconnected.poll(0):
            raise EOFError
        return view.read(key, offset, length)
    finally:
        slots.release()


def lookup(server, peer):
    bound = server.bound
    start = receive(peer, MAX_OPEN_REQUEST)
    if start.get("op") == "open_attached":
        require(
            set(start) == {"op", "name", "capture", "opened_files"}, "BAD_BROKER_OPEN"
        )
        bound = server.attached

        def capture(session, reader):
            bound.capture_attachment(
                session, start["name"], start["capture"], reader, start["opened_files"]
            )
    else:
        require(
            set(start) == {"op", "name", "table_uuid", "schema_hash"}
            and start["op"] == "open"
            and all(
                type(start[k]) is str for k in ("name", "table_uuid", "schema_hash")
            ),
            "BAD_BROKER_OPEN",
        )

        def capture(session, reader):
            bound.capture(
                session,
                start["name"],
                start["table_uuid"],
                start["schema_hash"],
                reader,
                kind="static_b",
            )

    session = bound.open_session(str(uuid.uuid4()), str(uuid.uuid4()))
    reader = str(uuid.uuid4())
    try:
        capture(session, reader)
        with bound.open_ranges(session, reader) as view:
            descriptor, objects = static_descriptor(view)
            send(peer, descriptor)
            origin_slots = server.origin_slots(peer_credentials(peer)[0])
            # A suspended SQL client keeps a valid view, and a dead PG lifetime
            # holder wakes the broker so the reclaimer can take the operation lock.
            lifetime = session.connection.fileno()
            waiting = poll()
            waiting.register(peer, POLLIN | DISCONNECTED)
            waiting.register(lifetime, DISCONNECTED)
            disconnected = poll()
            disconnected.register(peer, DISCONNECTED)
            disconnected.register(lifetime, DISCONNECTED)
            while True:
                waiting.poll()
                if disconnected.poll(0):
                    raise EOFError
                request = receive(peer)
                if request == {"op": "close"}:
                    break
                if request in ({"op": "authorize"}, {"op": "deliver"}):
                    view.authorize()
                    send(peer)
                    continue
                require(
                    set(request) == {"op", "role", "offset", "length"}
                    and request["op"] == "read"
                    and isinstance(request["role"], str)
                    and request["role"] in ("source", "index"),
                    "BAD_BROKER_READ",
                )
                data = read_with_slot(
                    origin_slots,
                    disconnected,
                    view,
                    objects[request["role"]].key,
                    request["offset"],
                    request["length"],
                )
                send(peer, data)
    finally:
        try:
            bound.close_broker_query(session, reader)
        finally:
            session.disconnect()
    send(peer)


class RemoteSearchHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(self.server.frame_timeout)
        try:
            try:
                lookup(self.server, self.request)
            except (EOFError, ConnectionError, TimeoutError):
                return
            except (ContractError, MetadataError) as error:
                send(self.request, str(error).encode(), error=True)
            except Exception:
                LOG.exception("Static B broker query failed")
                send(self.request, b"BROKER_QUERY_FAILED", error=True)
        except (ConnectionError, TimeoutError):
            # The peer can disconnect while the broker is reporting an error.
            pass


class RemoteSearchServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    request_queue_size = 8
    frame_timeout = 30

    def __init__(self, path, bound, workers=4):
        self.path = Path(path)
        require(self.path.is_absolute(), "BROKER_SOCKET_REQUIRES_ABSOLUTE_PATH")
        parent = self.path.parent.lstat()
        require(
            stat.S_ISDIR(parent.st_mode)
            and parent.st_uid == os.geteuid()
            and parent.st_mode & 0o077 == 0,
            "BROKER_SOCKET_REQUIRES_PRIVATE_DIRECTORY",
        )
        self.bound = bound
        self.attached = AttachedCatalog(bound.backend, bound.metadata)
        self.slots = BoundedSemaphore(workers)
        self._origin_slots = WeakValueDictionary()
        self._peers = set()
        self._peer_lock = Lock()
        self._path_lock = None
        self._staged_socket = None
        self.entry = None
        super().__init__(str(self.path), RemoteSearchHandler)

    def lock_path(self):
        lock = os.open(
            str(self.path) + ".lock",
            os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK,
            0o600,
        )
        try:
            entry = os.fstat(lock)
            require(
                stat.S_ISREG(entry.st_mode)
                and entry.st_uid == os.geteuid()
                and entry.st_mode & 0o077 == 0
                and entry.st_nlink == 1,
                "BROKER_SOCKET_REQUIRES_PRIVATE_LOCK",
            )
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ContractError("BROKER_SOCKET_IN_USE") from error
        except BaseException:
            os.close(lock)
            raise
        self._path_lock = lock

    @staticmethod
    def socket_identity(entry):
        require(
            stat.S_ISSOCK(entry.st_mode) and entry.st_uid == os.geteuid(),
            "BROKER_SOCKET_PATH_OCCUPIED",
        )
        return entry.st_dev, entry.st_ino

    def remove_stale_socket(self, staged):
        try:
            entry = self.socket_identity(self.path.lstat())
        except FileNotFoundError:
            return
        try:
            current = self.socket_identity(staged.lstat())
        except FileNotFoundError as error:
            raise ContractError("BROKER_SOCKET_PATH_OCCUPIED") from error
        require(current == entry, "BROKER_SOCKET_PATH_OCCUPIED")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
            probe.settimeout(0.2)
            try:
                probe.connect(str(self.path))
            except ConnectionRefusedError:
                pass
            else:
                raise ContractError("BROKER_SOCKET_IN_USE")
        require(
            self.socket_identity(self.path.lstat()) == entry,
            "BROKER_SOCKET_PATH_CHANGED",
        )
        self.path.unlink()

    def staging_socket(self):
        directory = self.path.with_name(self.path.name + ".bind")
        directory.mkdir(mode=0o700, exist_ok=True)
        entry = directory.lstat()
        require(
            stat.S_ISDIR(entry.st_mode)
            and entry.st_uid == os.geteuid()
            and entry.st_mode & 0o077 == 0,
            "BROKER_SOCKET_REQUIRES_PRIVATE_STAGING",
        )
        marker = directory / "owner"
        try:
            entry = marker.lstat()
        except FileNotFoundError:
            require(not any(directory.iterdir()), "BROKER_SOCKET_STAGING_OCCUPIED")
            with marker.open("xb") as owner:
                os.fsync(owner.fileno())
        else:
            require(
                stat.S_ISREG(entry.st_mode)
                and entry.st_uid == os.geteuid()
                and entry.st_size == 0,
                "BROKER_SOCKET_STAGING_OCCUPIED",
            )
        return directory / "socket"

    def publish_socket(self, staged):
        parent = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            os.fsync(parent)
            os.link(staged, self.path, follow_symlinks=False)
            os.fsync(parent)
        finally:
            os.close(parent)

    def server_bind(self):
        self.lock_path()
        staged = self.staging_socket()
        self.remove_stale_socket(staged)
        try:
            self.socket_identity(staged.lstat())
        except FileNotFoundError:
            pass
        else:
            staged.unlink()
        directory = os.open(
            staged.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        )
        try:
            # Bind through the directory descriptor to stay within Unix path limits.
            self.socket.bind(f"/proc/self/fd/{directory}/{staged.name}")
            self._staged_socket = staged
            self.entry = self.socket_identity(staged.lstat())
            staged.chmod(0o600)
            os.fsync(directory)
            # Keep the private link so ownership can be reverified after a crash.
            self.publish_socket(staged)
        finally:
            os.close(directory)

    def verify_request(self, request, _):
        return peer_credentials(request)[1] == os.geteuid()

    def origin_slots(self, pid):
        with self._peer_lock:
            slots = self._origin_slots.get(pid)
            if slots is None:
                slots = BoundedSemaphore(ORIGIN_READS_PER_PROCESS)
                self._origin_slots[pid] = slots
            return slots

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        with self._peer_lock:
            self._peers.add(request)
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.retire_request(request)
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.retire_request(request)

    def retire_request(self, request):
        with self._peer_lock:
            self._peers.remove(request)
        self.slots.release()

    def server_close(self):
        try:
            with self._peer_lock:
                for peer in self._peers:
                    try:
                        peer.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
            super().server_close()
            if self.entry is not None:
                for path in (self.path, self._staged_socket):
                    try:
                        entry = path.lstat()
                        if (entry.st_dev, entry.st_ino) == self.entry and stat.S_ISSOCK(
                            entry.st_mode
                        ):
                            path.unlink()
                    except FileNotFoundError:
                        pass
        finally:
            self.entry = None
            if self._path_lock is not None:
                os.close(self._path_lock)
                self._path_lock = None


def main():
    import boto3
    from vortex_postgres_metadata import TypedMetadata
    from vortex_remote_backend import Backend, S3Objects, pinned_sdk_core, s3_client_config

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("socket", "pg-schema", "s3-endpoint", "s3-region", "bucket", "prefix"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    # The credential provider remains configurable for deployment; SDK
    # models, plugins and client-side monitoring are pinned by the adapter.
    client = boto3.Session(botocore_session=pinned_sdk_core()).client(
        "s3",
        endpoint_url=args.s3_endpoint,
        region_name=args.s3_region,
        config=s3_client_config(),
    )
    backend = Backend(
        os.environ["DUCKLAKE_VORTEX_PG_DSN"],
        args.pg_schema,
        S3Objects(client, args.bucket, args.prefix),
    )

    def stop(_signum, _frame):
        raise KeyboardInterrupt

    with RemoteSearchServer(
        args.socket, BoundCatalog(backend, TypedMetadata(backend))
    ) as server:
        signal.signal(signal.SIGTERM, stop)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
