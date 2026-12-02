"""Serve one R6 static B ReadView per authenticated local connection."""

import argparse
import json
import logging
import os
import socket
import socketserver
import stat
import struct
import uuid
from dataclasses import asdict
from pathlib import Path
from threading import BoundedSemaphore

from vortex_attached_catalog import AttachedCatalog
from vortex_bound_catalog import BoundCatalog, pack_binding
from vortex_postgres_metadata import MetadataError
from vortex_remote_backend import RANGE_BLOCK_BYTES, ContractError, canonical, require

LOG = logging.getLogger(__name__)
MAX_OPEN_REQUEST = 1024 * 1024
MAX_RESPONSE = 4 * 1024 * 1024


def receive(stream, limit=4096):
    header = stream.read(4)
    if not header:
        raise EOFError
    require(len(header) == 4, "BROKER_FRAME_TRUNCATED")
    length = int.from_bytes(header, "big")
    require(0 < length <= limit, "BROKER_REQUEST_BUDGET")
    payload = stream.read(length)
    require(len(payload) == length, "BROKER_FRAME_TRUNCATED")
    try:
        request = json.loads(payload)
    except (UnicodeError, ValueError) as error:
        raise ContractError("BAD_BROKER_REQUEST") from error
    require(type(request) is dict, "BAD_BROKER_REQUEST")
    return request


def send(stream, data=b"", error=False):
    require(len(data) + 1 <= MAX_RESPONSE, "BROKER_RESPONSE_BUDGET")
    stream.write(struct.pack("!IB", len(data) + 1, int(error)))
    stream.write(data)
    stream.flush()


def static_descriptor(view):
    captured = view.identity
    source = captured["source"]
    visible = set(captured["visible_source_rows"])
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
        "visible_offsets": [
            i for i, number in enumerate(source["row_ids"]) if number in visible
        ],
        "block_bytes": RANGE_BLOCK_BYTES,
        "source": asdict(objects["source"]),
        "index": asdict(objects["index"]),
    }
    if "native_file" in source:
        descriptor["base_file_id"] = source["native_file"]["id"]
    return canonical(descriptor).encode(), objects


def lookup(bound, attached, stream):
    start = receive(stream, MAX_OPEN_REQUEST)
    if start.get("op") == "open_attached":
        require(set(start) == {"op", "name", "capture"}, "BAD_BROKER_OPEN")
        bound = attached

        def capture(session, reader):
            bound.capture_attachment(session, start["name"], start["capture"], reader)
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
            send(stream, descriptor)
            while True:
                request = receive(stream)
                if request == {"op": "close"}:
                    break
                if request == {"op": "authorize"}:
                    view.authorize()
                    send(stream)
                    continue
                require(
                    set(request) == {"op", "role", "offset", "length"}
                    and request["op"] == "read"
                    and isinstance(request["role"], str)
                    and request["role"] in ("source", "index"),
                    "BAD_BROKER_READ",
                )
                send(
                    stream,
                    view.read(
                        objects[request["role"]].key,
                        request["offset"],
                        request["length"],
                    ),
                )
    finally:
        try:
            bound.close_broker_query(session, reader)
        finally:
            session.disconnect()
    send(stream)


class RemoteSearchHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(30)
        try:
            with self.request.makefile("rwb") as stream:
                try:
                    lookup(self.server.bound, self.server.attached, stream)
                except (EOFError, ConnectionError, TimeoutError):
                    return
                except (ContractError, MetadataError) as error:
                    send(stream, str(error).encode(), error=True)
                except Exception:
                    LOG.exception("Static B broker query failed")
                    send(stream, b"BROKER_QUERY_FAILED", error=True)
        except (ConnectionError, TimeoutError):
            # Closing a buffered stream can flush again after the peer disconnects.
            pass


class RemoteSearchServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    request_queue_size = 8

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
        self.entry = None
        super().__init__(str(self.path), RemoteSearchHandler)

    def server_bind(self):
        super().server_bind()
        entry = self.path.lstat()
        self.entry = entry.st_dev, entry.st_ino
        self.path.chmod(0o600)

    def verify_request(self, request, _):
        creds = request.getsockopt(
            socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII")
        )
        return struct.unpack("iII", creds)[1] == os.geteuid()

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()

    def server_close(self):
        super().server_close()
        # The parent directory is exclusive to this UID.
        try:
            entry = self.path.lstat()
            if (entry.st_dev, entry.st_ino) == self.entry and stat.S_ISSOCK(
                entry.st_mode
            ):
                self.path.unlink()
        except FileNotFoundError:
            pass


def main():
    import boto3
    from botocore.config import Config
    from vortex_postgres_metadata import TypedMetadata
    from vortex_remote_backend import Backend, S3Objects

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("socket", "pg-schema", "s3-endpoint", "bucket", "prefix"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    client = boto3.client(
        "s3",
        endpoint_url=args.s3_endpoint,
        config=Config(
            signature_version="s3v4",
            retries={"total_max_attempts": 1},
            connect_timeout=5,
            read_timeout=5,
            s3={"addressing_style": "path"},
        ),
    )
    backend = Backend(
        os.environ["DUCKLAKE_VORTEX_PG_DSN"],
        args.pg_schema,
        S3Objects(client, args.bucket, args.prefix),
    )
    with RemoteSearchServer(
        args.socket, BoundCatalog(backend, TypedMetadata(backend))
    ) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
