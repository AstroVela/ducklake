"""Request timings for the serial cold SQL workload on local HTTPS MinIO."""

from contextlib import ExitStack, contextmanager
from itertools import pairwise
from time import monotonic_ns, thread_time_ns
from unittest.mock import patch

from vortex_remote_backend import require


# Only these top-level boundaries are needed for origin attribution. A GET
# crossing one is ambiguous, even if its response arrived in the next stage.
BOUNDARIES = (
    ("sql", "setup"),
    ("remote_admitted", "base_index_open"),
    ("remote_predicate", "base_predicate"),
    ("remote_ann", "spfresh_search"),
    ("remote_b_vectors", "base_rescore"),
    ("remote_f_filter", "fresh"),
    ("remote_t_vectors", "inline"),
    ("remote_ranked_take", "ranked_take"),
    ("remote_delivery", "delivery"),
    ("end", None),
)


def read_body(read, sock, row, *args, **kwargs):
    # HTTPResponse can already have buffered part or all of the body while
    # parsing headers. Count only TLS receives inside the original read.
    receive = sock.recv_into
    received = count = 0
    peak = None

    def timed_receive(*a, **kw):
        nonlocal received, count, peak
        start = monotonic_ns()
        cpu = thread_time_ns()
        try:
            size = receive(*a, **kw)
        except BaseException:
            row["failed_receive_ns"] = monotonic_ns() - start
            raise
        elapsed_cpu = thread_time_ns() - cpu
        elapsed = monotonic_ns() - start
        if peak is None or elapsed > peak["ns"]:
            peak = dict(ns=elapsed, cpu_ns=elapsed_cpu, previous_bytes=received, bytes=size)
        received += size
        count += 1
        return size

    with patch.object(sock, "recv_into", timed_receive):
        start = monotonic_ns()
        cpu = thread_time_ns()
        try:
            data = read(*args, **kwargs)
        finally:
            used = thread_time_ns() - cpu
            elapsed = monotonic_ns() - start
            row.update(body_ns=elapsed, body_cpu_ns=used, receives=count, received_bytes=received, longest_receive=peak)
    require(0 <= received <= len(data), "COLD_PROFILE_BODY_BYTES")
    return data


@contextmanager
def observe(transport, row):
    # The range view holds its operation lock. Wrap only instances owned by
    # this request, even on a reused connection. Preserve the HTTP read size,
    # deadline guard, one-attempt policy and all response validation.
    require(transport is not None, "COLD_PROFILE_TRANSPORT")
    connect = transport.open
    with ExitStack() as restore:
        def timed_open(*args, **kwargs):
            conn = connect(*args, **kwargs)
            sock, get = conn.sock, conn.getresponse

            def timed_headers():
                start = monotonic_ns()
                try:
                    response = get()
                finally:
                    row["headers_ns"] = monotonic_ns() - start
                read = response.read
                restore.enter_context(patch.object(
                    response, "read", lambda *a, **kw: read_body(read, sock, row, *a, **kw),
                ))
                return response

            restore.enter_context(patch.object(conn, "getresponse", timed_headers))
            return conn

        restore.enter_context(patch.object(transport, "open", timed_open))
        row["start"] = monotonic_ns()
        try:
            yield
        finally:
            row["stop"] = monotonic_ns()


def range_row(start, entry, timing, roles):
    key, version, offset, length = entry
    row = dict(role=roles.get((key, version)), offset=offset, length=length, **timing)
    left, right = row.pop("start", None), row.pop("stop", None)
    if left is not None:
        row["start_ns"] = left - start
        if right is not None:
            row["adapter_ns"] = right - left
    return row


def failed_rows(start, events, timings, roles, successes):
    # No trustworthy native stage boundaries on a failed SQL call. Include
    # the partial reads only after the last handler has stopped writing.
    observed = {token for kind, token, _ in events if kind == "success"}
    rows = []
    for kind, token, entry in events:
        if kind == "attempt":
            row = range_row(start, entry, timings.get(token, {}), roles)
            # Attempts precede adapter validation. A rejected request might
            # carry arbitrary JSON instead of numeric bounds.
            for field in ("offset", "length"):
                if type(row[field]) is not int:
                    row[field] = None
            row["state"] = "complete" if token in observed else "late" if token in successes else "failed"
            rows.append(row)
    return rows


def decode(response, start, stop, events, timings, roles):
    encoded, sep, payload = response.partition("\t")
    require(sep, "COLD_PROFILE_RESPONSE")
    labels = dict(BOUNDARIES)
    times = []
    previous = start
    for field in encoded.split(","):
        key, sep, ns = field.partition("=")
        require(sep and ns.isascii() and ns.isdecimal() and len(ns) <= 20, "COLD_PROFILE_STAMP")
        stamp = int(ns)
        require(previous <= stamp <= stop, "COLD_PROFILE_CLOCK")
        previous = stamp
        if key in labels:
            times.append((key, stamp))
    require([k for k, _ in times] == list(labels), "COLD_PROFILE_BOUNDARIES")
    stages = [(labels[key], a, b) for (key, a), (_, b) in pairwise(times)]
    rows = []
    # This fixture issues serial requests. Match each success to its own
    # attempt and timing, even when two object extents are identical.
    require(len(events) == 2 * len(timings), "COLD_PROFILE_REQUEST_COUNT")
    previous = start
    seen = set()
    for i in range(0, len(events), 2):
        kind, token, entry = events[i]
        require(kind == "attempt" and events[i + 1] == ("success", token, entry), "COLD_PROFILE_EVENT")
        require(token not in seen, "COLD_PROFILE_DUPLICATE")
        seen.add(token)
        timing = timings.get(token)
        require(timing and "headers_ns" in timing and "body_ns" in timing, "COLD_PROFILE_INCOMPLETE")
        left, right = timing["start"], timing["stop"]
        require(previous <= left < right, "COLD_PROFILE_INTERVAL")
        previous = right
        stage = next((stage for stage, a, b in stages if a <= left < right <= b), None)
        require(stage is not None, "COLD_PROFILE_STAGE_CROSSING")
        row = range_row(start, entry, timing, roles)
        require(row["role"] is not None, "COLD_PROFILE_ROLE")
        rows.append(dict(stage=stage, **row))
    return payload, rows
