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
        size = receive(*a, **kw)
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
        data = read(*args, **kwargs)
        used = thread_time_ns() - cpu
        elapsed = monotonic_ns() - start
    require(0 <= received <= len(data), "COLD_PROFILE_BODY_BYTES")
    row.update(body_ns=elapsed, body_cpu_ns=used, receives=count, received_bytes=received, longest_receive=peak)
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
                response = get()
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
        yield
        row["stop"] = monotonic_ns()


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
    for i in range(0, len(events), 2):
        kind, token, entry = events[i]
        require(kind == "attempt" and events[i + 1] == ("success", token, entry), "COLD_PROFILE_EVENT")
        timing = timings.pop(token, None)
        require(timing and "headers_ns" in timing and "body_ns" in timing, "COLD_PROFILE_INCOMPLETE")
        left, right = timing.pop("start"), timing.pop("stop")
        require(previous <= left < right, "COLD_PROFILE_INTERVAL")
        previous = right
        stage = next((stage for stage, a, b in stages if a <= left < right <= b), None)
        require(stage is not None, "COLD_PROFILE_STAGE_CROSSING")
        key, version, offset, length = entry
        rows.append(dict(
            stage=stage, role=roles[key, version], offset=offset, length=length,
            start_ns=left - start, adapter_ns=right - left, **timing,
        ))
    return payload, rows
