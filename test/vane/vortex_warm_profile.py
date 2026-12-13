"""Opt-in SQL timeline for the fixed, single-client SIFT-Small workload."""

from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from itertools import pairwise
from threading import Lock
from time import monotonic_ns

from vortex_attached_catalog import AttachedCatalog
from vortex_remote_backend import Backend, require


# The fixed fixture has one B and one F file. These are the actual stage
# transitions in the attached native search, including both local open probes.
# Each label names the interval starting at the corresponding marker.
MARKERS = (
    ("sql", "sql_setup"),
    ("capture", "native_capture"),
    ("captured", "capture_decode"),
    ("remote_open", "local_prepare"),
    ("remote_open_f", "local_prepare"),
    ("remote_open_f", "local_prepare"),
    ("remote_open", "broker_admission"),
    ("remote_admitted", "base_index_open"),
    ("remote_predicate", "base_predicate"),
    ("remote_ann", "spfresh_search"),
    ("remote_b_vectors", "base_rescore"),
    ("remote_f_filter", "fresh_open_filter"),
    ("remote_f_vectors", "fresh_score"),
    ("remote_t_vectors", "inline_score"),
    ("remote_ranked_take", "ranked_take"),
    ("remote_delivery", "remote_delivery"),
    ("decode", "decode_hits"),
    ("tail_business", "inline_business"),
    ("publish", "publish"),
    ("close", "broker_close"),
    ("closed", "sql_finish"),
    ("end", "client_receive"),
)
STAGES = tuple(dict.fromkeys(["client_submit", *(label for _, label in MARKERS)]))
MAX_CHECKS = 8192

# Every paired query uses a new worker after eviction, then reuses it.
# Check the path taken by the driver independently of the requested phase.
PROFILE_KEYS = {"nvme_restart": "restart_profile", "same_process_repeat": "warm_profile"}
NODE_MARKERS = {"nvme_restart": "remote_node_opened", "same_process_repeat": "remote_node_reused"}
CAPTURE_MARKERS = (
    ("capture_preflight", "preflight"),
    ("capture_snapshot", "snapshot"),
    ("capture_files", "files"),
    ("capture_inline_admit", "inline_admit"),
    ("capture_inline_read", "inline_read"),
    ("capture_encode", "encode"),
)
CAPTURE_STAGES = ("transaction", *(label for _, label in CAPTURE_MARKERS))
LOCAL_STAGES = ("acquire_node", "prepare_files")

# The range view rolls back its last recheck before the private reader
# and its pins are removed in a separate, committing transaction.
CLOSE_MARKERS = (
    ("final_begin", "final_recheck"),
    ("final_end", "range_release"),
    ("cleanup_begin", "setup"),
    ("connect_begin", "postgres_connect"),
    ("connect_end", "setup"),
    ("transaction_begin", "begin"),
    ("transaction_entered", "retire"),
    ("transaction_leaving", "commit"),
    ("transaction_committed", "disconnect"),
    ("cleanup_end", "reply"),
)
CLOSE_STAGES = tuple(dict.fromkeys(["dispatch", *(label for _, label in CLOSE_MARKERS)]))


# These markers subdivide base_index_open without moving the outer boundaries.
# Each interval includes any nested authorization work and transport waits.
def base_open_markers(phase):
    # The fixed SIFT-Small generation fits the node's retention budget.
    metadata = "remote_metadata_stage" if phase == "nvme_restart" else "remote_metadata_reuse"
    return (
        ("remote_source_open", "source_open"),
        ("remote_bundle_open", "bundle_manifest"),
        (metadata, "metadata_stage"),
        ("remote_store_open", "store_open"),
        ("remote_provider_open", "provider_open"),
    )


BASE_OPEN_STAGES = ("prepare", *(label for _, label in base_open_markers("nvme_restart")))
METADATA_MARKERS = {
    "remote_meta_prefix": "prefix", "remote_meta_read": "read",
    "remote_meta_hash": "hash", "remote_meta_write": "files",
}


def metadata_stages(phase, keys):
    # A window can span files and a file can span windows. Each chunk
    # must be hashed and written in that order, including the last one.
    if phase == "same_process_repeat":
        require(not keys, "PROFILE_METADATA_REUSE")
        return ["reuse"]
    stages = ["files"]
    # A prefix comes from the manifest block and is never a read window.
    allowed = {"prefix", "read"}
    for key in keys:
        stage = METADATA_MARKERS.get(key)
        require(stage in allowed, "PROFILE_METADATA_SEQUENCE")
        stages.append(stage)
        allowed = {"prefix": {"hash"}, "read": {"hash"}, "hash": {"files"}, "files": {"read", "hash"}}[stage]
    require(keys and stages[-1] == "files", "PROFILE_METADATA_SEQUENCE")
    return stages


# Starting at remote_b_vectors, each nonempty scan batch appends this
# sequence. The final read interval covers exhaustion and handoff to F.
RESCORE_MARKERS = (
    ("remote_b_decode_{rows}", "decode"),
    ("remote_b_distance", "distance"),
    ("remote_b_next", "read"),
)
RESCORE_STAGES = ("read", "decode", "distance")


# The fixture publishes B first and appends one F. A file contributes a
# read/decode pair only if it supplies a final hit. The independently
# checked cold response determines which pairs the repeat must contain.
RANKED_TAKE_MARKERS = (
    ("remote_take_b_read", "base_read"),
    ("remote_take_b_decode", "base_decode"),
    ("remote_take_f_read", "fresh_read"),
    ("remote_take_f_decode", "fresh_decode"),
    ("remote_take_restore", "restore"),
)
RANKED_TAKE_STAGES = ("prepare", *(label for _, label in RANKED_TAKE_MARKERS))


# A marker labels the work that follows it. Admission opens the operation
# and lifetime connections. Cleanup opens its own connection after the
# operation connection has closed, outside this measurement.
ADMISSION_MARKERS = (
    ("session_begin", "session"),
    ("connect_begin", "postgres_connect"),
    ("connect_end", "session"),
    ("connect_begin", "postgres_connect"),
    ("connect_end", "session"),
    ("session_end", "dispatch"),
    ("capture_begin", "capture"),
    ("pin_begin", "pin"),
    ("pin_end", "capture"),
    ("capture_end", "dispatch"),
    ("ranges_begin", "ranges"),
    ("initial_begin", "initial_check"),
    ("initial_end", "ranges"),
    ("ranges_end", "descriptor_reply"),
)
ADMISSION_STAGES = tuple(dict.fromkeys(["dispatch", *(label for _, label in ADMISSION_MARKERS)]))
# Set only inside a broker handler's admission calls. Other threads, setup,
# rechecks and close must not contribute PG connection durations.
_admission = ContextVar("admission", default=None)
_retirement = ContextVar("retirement", default=None)
# Active on the range handler after admission, through the final close check.
_range_transactions = ContextVar("range_transactions", default=None)


@dataclass
class WarmTrace:
    checks: list = field(default_factory=list)
    admission: list = field(default_factory=list)
    transactions: list = field(default_factory=list)
    retirement: list = field(default_factory=list)
    closed_reader: str | None = None


@contextmanager
def _observe_transaction(transaction, frames):
    require(len(frames) < MAX_CHECKS, "PROFILE_TRANSACTION_COUNT")
    begin = monotonic_ns()
    with transaction:
        entered = monotonic_ns()
        yield
        leaving = monotonic_ns()
    frames.append((begin, entered, leaving, monotonic_ns()))


@contextmanager
def _observe_retirement(transaction, events):
    events.append(("transaction_begin", monotonic_ns()))
    with transaction:
        events.append(("transaction_entered", monotonic_ns()))
        yield
        events.append(("transaction_leaving", monotonic_ns()))
    events.append(("transaction_committed", monotonic_ns()))


class ProfiledBackend(Backend):
    def _transaction(self, c, *, rollback=False):
        transaction = super()._transaction(c, rollback=rollback)
        retirement = _retirement.get()
        if retirement is not None and not rollback:
            return _observe_retirement(transaction, retirement)
        frames = _range_transactions.get() if rollback else None
        if frames is None:
            return transaction
        return _observe_transaction(transaction, frames)

    def connect(self):
        events = _admission.get()
        if events is None:
            events = _retirement.get()
        if events is None:
            return super().connect()
        events.append(("connect_begin", monotonic_ns()))
        connection = super().connect()
        events.append(("connect_end", monotonic_ns()))
        return connection


def admission_profile(events, start, begin, end, opened, ready):
    require(tuple(key for key, _ in events) == tuple(key for key, _ in ADMISSION_MARKERS),
            "PROFILE_ADMISSION_SEQUENCE")
    stamps = [begin, *(stamp for _, stamp in events), end]
    require(all(a < b for a, b in pairwise(stamps)), "PROFILE_ADMISSION_ORDER")
    labels = ["dispatch", *(label for _, label in ADMISSION_MARKERS)]
    initial = labels.index("initial_check")
    require((stamps[initial], stamps[initial + 1]) == (opened, ready), "PROFILE_INITIAL_CHECK_WINDOW")
    times = dict.fromkeys(ADMISSION_STAGES, 0)
    for label, (a, b) in zip(labels, pairwise(stamps)):
        times[label] += b - a
    require(sum(times.values()) == end - begin, "PROFILE_ADMISSION_ACCOUNTING")
    return {
        "admission_ns": times,
        "admission_offsets_ns": [stamp - start for stamp in stamps],
    }


class ProfiledAttachedCatalog(AttachedCatalog):
    """Time the existing PostgreSQL validation body, without changing its decisions."""

    def __init__(self, backend, metadata):
        super().__init__(backend, metadata)
        self._profile_lock = Lock()
        self._active_profile = None

    @contextmanager
    def collect(self):
        with self._profile_lock:
            require(self._active_profile is None, "PROFILE_ALREADY_ACTIVE")
            trace = self._active_profile = WarmTrace()
        try:
            yield trace
        finally:
            with self._profile_lock:
                self._active_profile = None

    @contextmanager
    def _phase(self, name):
        with self._profile_lock:
            trace = self._active_profile
        if trace is None:
            yield
            return
        token = _admission.set(trace.admission)
        try:
            trace.admission.append((name + "_begin", monotonic_ns()))
            yield
            trace.admission.append((name + "_end", monotonic_ns()))
        finally:
            _admission.reset(token)

    @contextmanager
    def broker_session(self, session_uuid, owner_uuid, reader_id):
        with ExitStack() as stack:
            with self._phase("session"):
                session = stack.enter_context(super().broker_session(session_uuid, owner_uuid, reader_id))
            yield session

    def capture_attachment(self, session, name, capture, reader, opened_files):
        with self._phase("capture"):
            return super().capture_attachment(session, name, capture, reader, opened_files)

    def _pin_view(self, *args, **kwargs):
        with self._phase("pin"):
            return super()._pin_view(*args, **kwargs)

    @contextmanager
    def open_ranges(self, session, reader_id):
        # Time entering the context, leaving the lease and exception handling
        # with the original context manager through the end of the query.
        token = None
        try:
            with ExitStack() as stack:
                with self._phase("ranges"):
                    view = stack.enter_context(super().open_ranges(session, reader_id))
                with self._profile_lock:
                    if self._active_profile is not None:
                        token = _range_transactions.set(self._active_profile.transactions)
                yield view
        finally:
            # Exiting the underlying context performs its own recheck.
            if token is not None:
                _range_transactions.reset(token)

    def close_broker_query(self, session, reader_id):
        with self._profile_lock:
            trace = self._active_profile
        if trace is None:
            return super().close_broker_query(session, reader_id)
        trace.closed_reader = reader_id
        token = _retirement.set(trace.retirement)
        try:
            trace.retirement.append(("cleanup_begin", monotonic_ns()))
            result = super().close_broker_query(session, reader_id)
            trace.retirement.append(("cleanup_end", monotonic_ns()))
            return result
        finally:
            _retirement.reset(token)

    def _materialization_view(self, c, session, reader_id, *, include_identity=True):
        with self._profile_lock:
            trace = self._active_profile
        if trace is None:
            return super()._materialization_view(c, session, reader_id, include_identity=include_identity)
        start = monotonic_ns()
        result = super()._materialization_view(c, session, reader_id, include_identity=include_identity)
        stop = monotonic_ns()
        with self._profile_lock:
            require(trace is self._active_profile and len(trace.checks) < MAX_CHECKS, "PROFILE_CHECK_WINDOW")
            if include_identity:
                trace.admission.extend((("initial_begin", start), ("initial_end", stop)))
            trace.checks.append((reader_id, include_identity, start, stop))
        return result


def split_stage(name, stages, start, bounds, markers, frames, intervals, total_tx, total_checks):
    begin, end = bounds
    edges = [begin, *markers, end]
    require(all(a < b for a, b in pairwise(edges)), f"PROFILE_{name.upper()}_ORDER")
    times = dict.fromkeys(stages, 0)
    transactions = dict.fromkeys(stages, 0)
    counts = dict.fromkeys(stages, 0)
    for key, (left, right) in zip(stages, pairwise(edges), strict=True):
        times[key] += right - left
        transactions[key] += sum(max(0, min(right, d) - max(left, a)) for a, _, _, d in frames)
        counts[key] += sum(left <= start + a < right for a, _ in intervals)
    require(
        sum(times.values()) == end - begin and sum(transactions.values()) == total_tx
        and sum(counts.values()) == total_checks,
        f"PROFILE_{name.upper()}_ACCOUNTING",
    )
    return {
        f"{name}_offsets_ns": [edge - start for edge in edges],
        f"{name}_ns": times, f"{name}_transaction_ns": transactions, f"{name}_recheck_count": counts,
    }


def partition(name, start, stages, edges):
    require(all(a < b for a, b in pairwise(edges)), f"PROFILE_{name.upper()}_ORDER")
    times = dict.fromkeys(stages, 0)
    for label, (a, b) in zip(stages, pairwise(edges), strict=True):
        times[label] += b - a
    return {f"{name}_ns": times, f"{name}_offsets_ns": [t - start for t in edges]}


def decode_profile(response, start, stop, trace, *, phase, filtered, b_candidates, base_hit, fresh_hit, inline_hit):
    # Both processes run on this Linux host. The driver reports absolute
    # CLOCK_MONOTONIC ns. Never accept missing stages or guess a clock offset.
    encoded, sep, payload = response.partition("\t")
    fields = encoded.split(",")
    take_markers = [
        (marker, label) for marker, label in RANKED_TAKE_MARKERS
        if (base_hit or not label.startswith("base_")) and (fresh_hit or not label.startswith("fresh_"))
    ]
    base_keys = base_open_markers(phase)
    meta_keys = [field.partition("=")[0] for field in fields if field.startswith("remote_meta_")]
    fixed = len(MARKERS) + len(CAPTURE_MARKERS) + 1 + len(base_keys) + len(meta_keys) + len(take_markers)
    extra = len(fields) - fixed
    batches, remainder = divmod(extra, len(RESCORE_MARKERS))
    require(sep and not remainder and 1 <= batches <= b_candidates, "PROFILE_MISSING_TIMELINE")
    events = iter(fields)
    sizes = []

    def stamp(expected):
        name, sep, value = next(events).partition("=")
        if "{rows}" in expected:
            rows = name.rpartition("_")[2]
            require(rows.isascii() and rows.isdecimal() and len(rows) <= 2 and int(rows) > 0,
                    "PROFILE_RESCORE_BATCH")
            sizes.append(int(rows))
            expected = expected.format(rows=int(rows))
        require(
            name == expected and sep and value.isascii() and value.isdecimal() and len(value) <= 20,
            "PROFILE_STAGE_SEQUENCE",
        )
        return int(value)

    stamps = [start]
    for expected, label in MARKERS:
        stamps.append(stamp(expected))
        if label == "native_capture":
            capture_markers = [stamp(key) for key, _ in CAPTURE_MARKERS]
        elif expected == "remote_open" and label == "local_prepare":
            node_ready = stamp(NODE_MARKERS[phase])
        elif label == "base_index_open":
            base_markers = []
            for key, stage in base_keys:
                base_markers.append(stamp(key))
                if stage == "metadata_stage":
                    meta_stages = metadata_stages(phase, meta_keys)
                    meta_stamps = [stamp(name) for name in meta_keys]
        elif label == "base_rescore":
            score_stamps = [stamp(key) for _ in range(batches) for key, _ in RESCORE_MARKERS]
            require(sum(sizes) == b_candidates, "PROFILE_RESCORE_BATCH")
        elif label == "ranked_take":
            take_stamps = [stamp(key) for key, _ in take_markers]
    stamps.append(stop)
    require(all(left <= right for left, right in pairwise(stamps)), "PROFILE_CLOCK_ORDER")
    require(stamps[1] < stamps[-2], "PROFILE_EMPTY_QUERY")
    labels = ["client_submit", *(label for _, label in MARKERS)]
    times = dict.fromkeys(STAGES, 0)
    nested = dict.fromkeys(STAGES, 0)
    calls = dict.fromkeys(STAGES, 0)
    for label, (left, right) in zip(labels, pairwise(stamps)):
        times[label] += right - left

    # One full admission, followed by same-reader pin/fence checks. Each
    # request runs on one broker handler.
    checks = trace.checks
    require(2 <= len(checks) <= MAX_CHECKS, "PROFILE_CHECK_COUNT")
    reader, initial, opened, ready = checks[0]
    admission = labels.index("broker_admission")
    close = labels.index("broker_close")
    require(
        initial and stamps[admission] <= opened < ready <= stamps[admission + 1],
        "PROFILE_ADMISSION_WINDOW",
    )
    detail = admission_profile(trace.admission, start, stamps[admission], stamps[admission + 1], opened, ready)
    capture = labels.index("native_capture")
    detail.update(partition("capture", start, CAPTURE_STAGES, [
        stamps[capture], *capture_markers, stamps[capture + 1],
    ]))
    local = labels.index("local_prepare")
    require(stamps[local] < node_ready < stamps[local + 1], "PROFILE_NODE_ORDER")
    detail.update(partition("local", start, LOCAL_STAGES, [stamps[local], node_ready, stamps[admission]]))
    previous = stamps[admission + 1]
    intervals = []
    frames = trace.transactions
    require(len(frames) == len(checks) - 1, "PROFILE_TRANSACTION_COUNT")
    transaction_ns = dict.fromkeys(STAGES, 0)
    begin_ns = dict.fromkeys(STAGES, 0)
    rollback_ns = dict.fromkeys(STAGES, 0)
    for (owner, full, left, right), frame in zip(checks[1:], frames, strict=True):
        require(owner == reader and not full, "PROFILE_CHECK_OWNER")
        require(
            isinstance(frame, (tuple, list)) and len(frame) == 4 and all(type(t) is int for t in frame),
            "PROFILE_TRANSACTION_FRAME",
        )
        opened_tx, entered, leaving, closed_tx = frame
        require(
            previous <= opened_tx < entered <= left < right <= leaving < closed_tx <= stamps[close + 1],
            "PROFILE_TRANSACTION_ORDER",
        )
        previous = closed_tx
        intervals.append((left - start, right - start))
        # Split a crossing span by overlap. These nested durations are NOT
        # additive with the enclosing stage times. Count a call at its start.
        for label, (begin, end) in zip(labels, pairwise(stamps)):
            transaction_ns[label] += max(0, min(closed_tx, end) - max(opened_tx, begin))
            begin_ns[label] += max(0, min(entered, end) - max(opened_tx, begin))
            rollback_ns[label] += max(0, min(closed_tx, end) - max(leaving, begin))
            nested[label] += max(0, min(right, end) - max(left, begin))
            calls[label] += int(begin <= left < end)
    # Every query in this fixture reads both B and F. Read batching varies,
    # so check coverage without prescribing a number of range operations.
    for stage in (
        "base_index_open", "spfresh_search", "base_rescore", "fresh_open_filter", "fresh_score",
    ):
        require(calls[stage] > 0, f"PROFILE_MISSING_CHECK_{stage.upper()}")
    require(bool(calls["base_predicate"]) == filtered, "PROFILE_PREDICATE_CHECK")

    # After ranked_take, the only remaining checks are synchronous. Rust
    # authorizes delivery, C++ optionally fetches T business columns and
    # publishes one diagnostics row, then the broker validates close. Match
    # each whole span to its stage, independently of the accounting sums.
    delivery = ["remote_delivery"]
    if inline_hit:
        delivery.append("inline_business")
    delivery.extend(("publish", "broker_close"))
    boundary = stamps[labels.index("remote_delivery")]
    tail = [(left, right) for left, _, _, right in frames if right > boundary]
    require(len(tail) == len(delivery), "PROFILE_DELIVERY_CHECK_COUNT")
    for name, (left, right) in zip(delivery, tail):
        i = labels.index(name)
        require(stamps[i] <= left < right <= stamps[i + 1], f"PROFILE_CHECK_WINDOW_{name.upper()}")
    require(
        sum(times.values()) == stop - start and sum(calls.values()) == len(intervals)
        and sum(nested.values()) == sum(b - a for a, b in intervals)
        and sum(transaction_ns.values()) == sum(d - a for a, _, _, d in frames)
        and sum(begin_ns.values()) == sum(b - a for a, b, _, _ in frames)
        and sum(rollback_ns.values()) == sum(d - c for _, _, c, d in frames)
        and all(
            begin_ns[k] + nested[k] + rollback_ns[k] <= transaction_ns[k] <= times[k] for k in STAGES
        ),
        "PROFILE_ACCOUNTING",
    )
    require(trace.closed_reader == reader, "PROFILE_CLOSE_OWNER")
    require(tuple(key for key, _ in trace.retirement) == tuple(key for key, _ in CLOSE_MARKERS[2:]),
            "PROFILE_CLOSE_SEQUENCE")
    detail.update(partition("close", start, ("dispatch", *(label for _, label in CLOSE_MARKERS)), [
        stamps[close], frames[-1][0], frames[-1][-1], *(t for _, t in trace.retirement), stamps[close + 1],
    ]))
    base = labels.index("base_index_open")
    detail.update(split_stage(
        "base_open", BASE_OPEN_STAGES, start, stamps[base:base + 2], base_markers, frames, intervals,
        transaction_ns["base_index_open"], calls["base_index_open"],
    ))
    detail.update(split_stage(
        "metadata", meta_stages, start, base_markers[2:4], meta_stamps, frames, intervals,
        detail["base_open_transaction_ns"]["metadata_stage"], detail["base_open_recheck_count"]["metadata_stage"],
    ))
    detail["metadata_stages"] = meta_stages
    score = labels.index("base_rescore")
    score_stages = ("read", *(label for _ in sizes for _, label in RESCORE_MARKERS))
    detail.update(split_stage(
        "base_rescore", score_stages, start, stamps[score:score + 2], score_stamps, frames, intervals,
        transaction_ns["base_rescore"], calls["base_rescore"],
    ))
    detail["base_rescore_batch_rows"] = sizes
    # Vortex guards entry, delivery of each batch, and exhaustion while
    # polling the stream. A concurrent prefetch crossing a boundary does
    # not count as one of these synchronous checks.
    score_edges = [stamps[score], *score_stamps, stamps[score + 1]]
    for i, (label, (left, right)) in enumerate(zip(score_stages, pairwise(score_edges), strict=True)):
        if label == "read":
            complete = sum(left <= a and d <= right for a, _, _, d in frames)
            require(complete >= (2 if i == 0 else 1), "PROFILE_MISSING_CHECK_RESCORE_READ")
    take = labels.index("ranked_take")
    take_stages = ("prepare", *(label for _, label in take_markers))
    detail.update(split_stage(
        "ranked_take", take_stages, start, stamps[take:take + 2], take_stamps, frames, intervals,
        transaction_ns["ranked_take"], calls["ranked_take"],
    ))
    for key in ("base_read", "fresh_read"):
        if key in take_stages:
            require(detail["ranked_take_recheck_count"][key] > 0, f"PROFILE_MISSING_CHECK_{key.upper()}")
    return payload, {
        **detail,
        "stage_ns": times, "recheck_ns": nested, "recheck_count": calls,
        "boundary_offsets_ns": [stamp - start for stamp in stamps],
        "initial_check_offsets_ns": (opened - start, ready - start),
        "recheck_offsets_ns": intervals,
        "transaction_offsets_ns": [[t - start for t in frame] for frame in frames],
        "transaction_ns": transaction_ns, "begin_ns": begin_ns, "rollback_ns": rollback_ns,
    }


def summarize_profiles(pairs, phase):
    """Use aggregate elapsed time for shares. Stage percentiles do not add up."""
    def summary(group):
        samples = [pair[phase] for pair in group]
        profiles = [sample[PROFILE_KEYS[phase]] for sample in samples]
        total = sum(sample["latency_ns"] for sample in samples)
        count = len(samples)

        def transaction_metrics(keys, elapsed):
            def total_ns(field):
                return sum(p[field][k] for p in profiles for k in keys)

            transactions = total_ns("transaction_ns")
            return {
                "mean_transaction_ms": round(transactions / count / 1e6, 3),
                "mean_begin_ms": round(total_ns("begin_ns") / count / 1e6, 3),
                "mean_rollback_ms": round(total_ns("rollback_ns") / count / 1e6, 3),
                "mean_outside_transaction_ms": round((elapsed - transactions) / count / 1e6, 3),
            }

        stages = {}
        for key in STAGES:
            durations = sorted(p["stage_ns"][key] for p in profiles)
            elapsed = sum(durations)
            nested = sum(p["recheck_ns"][key] for p in profiles)
            stages[key] = {
                "mean_ms": round(elapsed / count / 1e6, 3),
                "p50_ms": round(durations[(count - 1) // 2] / 1e6, 3),
                "p95_ms": round(durations[(count * 95 - 1) // 100] / 1e6, 3),
                "share_pct": round(100 * elapsed / total, 3),
                "mean_recheck_ms": round(nested / count / 1e6, 3),
                **transaction_metrics((key,), elapsed),
                "rechecks": sum(p["recheck_count"][key] for p in profiles),
            }
        def breakdown(name, keys, outer):
            result = {}
            outer_total = sum(p["stage_ns"][outer] for p in profiles)
            for key in keys:
                durations = sorted(p[f"{name}_ns"][key] for p in profiles)
                elapsed = sum(durations)
                result[key] = {
                    "mean_ms": round(elapsed / count / 1e6, 3),
                    "p50_ms": round(durations[(count - 1) // 2] / 1e6, 3),
                    "p95_ms": round(durations[(count * 95 - 1) // 100] / 1e6, 3),
                    "share_pct": round(100 * elapsed / outer_total, 3),
                }
            return result

        def substage_summary(name, keys):
            result = {}
            for key in keys:
                active = [p for p in profiles if key in p[f"{name}_ns"]]
                if not active:
                    continue
                durations = sorted(p[f"{name}_ns"][key] for p in active)
                elapsed = sum(durations)
                transactions = sum(p[f"{name}_transaction_ns"][key] for p in active)
                n = len(active)
                result[key] = {
                    "mean_ms": round(elapsed / n / 1e6, 3),
                    "p95_ms": round(durations[(n * 95 - 1) // 100] / 1e6, 3),
                    "mean_transaction_ms": round(transactions / n / 1e6, 3),
                    "mean_outside_transaction_ms": round((elapsed - transactions) / n / 1e6, 3),
                    "rechecks": sum(p[f"{name}_recheck_count"][key] for p in active),
                }
                if name == "ranked_take":
                    result[key]["queries"] = n
            return result

        # Link actual tail observations to their own timeline. Independent
        # stage percentiles generally come from different queries.
        ordered = sorted(group, key=lambda pair: (pair[phase]["latency_ns"], pair["query_id"]))
        tail = {}
        for name, percent in (("p95", 95), ("p99", 99), ("max", 100)):
            pair = ordered[(count * percent - 1) // 100]
            sample = pair[phase]
            key, elapsed = max(sample[PROFILE_KEYS[phase]]["stage_ns"].items(), key=lambda entry: entry[1])
            tail[name] = {
                "query_id": pair["query_id"], "latency_ns": sample["latency_ns"],
                "largest_stage": key, "largest_stage_ns": elapsed,
            }
        nested = sum(sum(p["recheck_ns"].values()) for p in profiles)
        return {
            "tail": tail,
            "capture": breakdown("capture", CAPTURE_STAGES, "native_capture"),
            "local": breakdown("local", LOCAL_STAGES, "local_prepare"),
            "admission": breakdown("admission", ADMISSION_STAGES, "broker_admission"),
            "close": breakdown("close", CLOSE_STAGES, "broker_close"),
            "base_open": substage_summary("base_open", BASE_OPEN_STAGES),
            "metadata": substage_summary("metadata", ("prefix", "read", "hash", "files", "reuse")),
            "metadata_windows": sum(p["metadata_stages"].count("read") for p in profiles),
            "base_rescore": substage_summary("base_rescore", RESCORE_STAGES),
            "base_rescore_batches": sum(len(p["base_rescore_batch_rows"]) for p in profiles),
            "ranked_take": substage_summary("ranked_take", RANKED_TAKE_STAGES),
            **transaction_metrics(STAGES, total),
            "queries": count, "mean_ms": round(total / count / 1e6, 3),
            "rechecks": sum(s["rechecks"] for s in stages.values()),
            "mean_recheck_ms": round(nested / count / 1e6, 3),
            "recheck_share_pct": round(100 * nested / total, 3), "stages": stages,
        }

    return {
        "all": summary(pairs),
        **{name: summary([pair for pair in pairs if pair["group"] == name]) for name in ("filtered", "unfiltered")},
    }
