"""Request timings for the serial cold SQL workload on local HTTPS MinIO."""

from contextlib import ExitStack, contextmanager
from itertools import pairwise
from time import monotonic_ns, thread_time_ns
from unittest.mock import patch

from vortex_remote_backend import require
import vortex_warm_profile as warm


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

# In the fixed B/F/T fixture the first GET opens the source footer. The
# second remote_open begins admission, after both local file probes.
OPENING = (
    ("sql", "sql_setup"),
    ("capture", "native_capture"),
    ("captured", "capture_decode"),
    ("remote_open", "local_prepare"),
    ("remote_open", "broker_admission"),
    ("remote_admitted", "base_prepare"),
    ("remote_source_open", "source_open"),
)
LOCAL_MARKERS = ("remote_node_opened", "remote_open_f", "remote_open_f")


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
    native = []
    times = []
    previous = start
    for field in encoded.split(","):
        key, sep, ns = field.partition("=")
        require(sep and ns.isascii() and ns.isdecimal() and len(ns) <= 20, "COLD_PROFILE_STAMP")
        stamp = int(ns)
        require(previous <= stamp <= stop, "COLD_PROFILE_CLOCK")
        previous = stamp
        native.append((key, stamp))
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
    return payload, rows, native


def first_get(start, native, ranges, trace):
    """Partition SQL submission through entry into the first signed range adapter."""
    require(ranges and ranges[0]["stage"] == "base_index_open" and ranges[0]["role"] == "source",
            "COLD_PROFILE_FIRST_SOURCE")
    events = iter(native)

    def stamp(expected):
        name, when = next(events, (None, None))
        require(name == expected, "COLD_PROFILE_OPEN_SEQUENCE")
        return when

    edges = [start]
    labels = ["client_submit"]
    for name, stage in OPENING:
        edges.append(stamp(name))
        labels.append(stage)
        if stage == "native_capture":
            capture = [stamp(key) for key, _ in warm.CAPTURE_MARKERS]
        elif stage == "local_prepare":
            local = [stamp(key) for key in LOCAL_MARKERS]
    end = start + ranges[0]["start_ns"]
    edges.append(end)
    require(end + ranges[0]["adapter_ns"] <= stamp("remote_bundle_open"), "COLD_PROFILE_FIRST_WINDOW")
    # No opening markers are valid in the remaining search or delivery.
    opening_keys = {key for key, _ in (*OPENING, *warm.CAPTURE_MARKERS)} | set(LOCAL_MARKERS)
    require(not any(key in opening_keys or key in ("remote_node_reused", "remote_bundle_open")
                    for key, _ in events), "COLD_PROFILE_OPEN_SEQUENCE")
    result = warm.partition("stage", start, labels, edges)
    result["elapsed_ns"] = end - start

    def bounds(label):
        i = labels.index(label)
        return edges[i], edges[i + 1]

    a, b = bounds("native_capture")
    result.update(warm.partition("capture", start, warm.CAPTURE_STAGES, [a, *capture, b]))
    a, b = bounds("local_prepare")
    require(a < local[0] < local[1] < local[2] < b, "COLD_PROFILE_LOCAL_ORDER")
    result.update(warm.partition("local", start, warm.LOCAL_STAGES, [a, local[0], b]))

    # The initial check is part of admission. Only subsequent rechecks
    # preceding the first adapter call contribute to source_open.
    require(len(trace.checks) >= 2 and len(trace.transactions) == len(trace.checks) - 1,
            "COLD_PROFILE_CHECK_COUNT")
    reader, full, opened, ready = trace.checks[0]
    require(full and reader == trace.closed_reader, "COLD_PROFILE_READER")
    result.update(warm.admission_profile(trace.admission, start, *bounds("broker_admission"), opened, ready))
    checks, transactions = [], []
    previous = edges[-2]
    for (owner, initial, left, right), (begin, finish) in zip(trace.checks[1:], trace.transactions, strict=True):
        require(owner == reader and not initial and previous <= left <= begin < finish <= right,
                "COLD_PROFILE_RECHECK")
        previous = right
        if left < end:
            require(right <= end, "COLD_PROFILE_RECHECK_CROSSING")
            checks.append([left - start, right - start])
            transactions.append([begin - start, finish - start])
    require(checks, "COLD_PROFILE_FIRST_CHECK")
    result.update(recheck_offsets_ns=checks, transaction_offsets_ns=transactions,
                  recheck_ns=sum(b - a for a, b in checks), transaction_ns=sum(b - a for a, b in transactions))
    return result
