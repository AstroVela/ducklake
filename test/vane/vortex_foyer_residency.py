"""Read-only observations of the private R6 test device, foyer-storage 0.22.3.

The timed worker never opens this observer. Index pages are not an API for
serving data. Only the diagnostic fixture owns this file and its writer.
"""

import ctypes
import os
import struct
from time import monotonic, sleep

from vortex_remote_backend import ContractError, require


PAGE = 4096
REGION = 4 * 1024 * 1024
SLOTS = 16
HEADER = struct.Struct(">QI")  # xxHash64 over bytes 8..4096, count
ENTRY = struct.Struct(">QQII")  # key hash, insertion sequence, relative offset, length
FULL = (PAGE - HEADER.size) // ENTRY.size


def checksum_function():
    checksum = ctypes.CDLL("libxxhash.so.0").XXH64
    checksum.argtypes = (ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint64)
    checksum.restype = ctypes.c_uint64
    return lambda data: checksum(data, len(data), 0)


def scan(fd, checksum):
    # Mirror the block engine's 4 KiB index and page-aligned entry spans.
    # An erased first page retires a whole 4 MiB region. A reused region
    # can still have old pages beyond the end of its new prefix.
    heads, records = [0] * SLOTS, {}
    for slot in range(SLOTS):
        cursor = 0
        while cursor + PAGE <= REGION:
            page = os.pread(fd, PAGE, slot * REGION + cursor)
            require(len(page) == PAGE, "REGION_SHORT_PAGE")
            if not any(page):
                break
            digest, count = HEADER.unpack_from(page)
            if digest != checksum(page[8:]):
                # After a full blob, the next page may still contain stale
                # data. Missing live indices fail sequence reconciliation.
                require(cursor > 0, "REGION_FIRST_PAGE_CHECKSUM")
                break
            require(0 < count <= FULL, "REGION_INDEX_COUNT")
            first = ENTRY.unpack_from(page, HEADER.size)[1]
            if cursor and first < heads[slot]:
                break
            if not cursor:
                heads[slot] = first
            span = PAGE
            for i in range(count):
                key, sequence, offset, length = ENTRY.unpack_from(page, HEADER.size + i * ENTRY.size)
                require(sequence > 0 and sequence not in records, "REGION_SEQUENCE")
                require(offset == span and length > 36, "REGION_ENTRY")
                span += (length + PAGE - 1) // PAGE * PAGE
                require(cursor + span <= REGION, "REGION_EXTENT")
                records[sequence] = (slot, key)
            if count != FULL:
                break
            cursor += span
    return heads, records


class HotRegions:
    """Follow the entries inserted by the four prime queries across region reuse."""

    def __init__(self, blocks, sweep, hot, deadline):
        self.fd = blocks.fileno()
        require(os.fstat(self.fd).st_size == SLOTS * REGION, "REGION_DEVICE_SIZE")
        self.checksum = checksum_function()
        self.deadline = deadline
        self.last_hot = hot - 1
        self.boundaries = {sweep[i - 1] for i, q in enumerate(sweep) if i and q == 0}
        self.boundaries.add(sweep[-1])  # include the tail when hot groups are shifted
        self.heads, self.records, self.last = [0] * SLOTS, {}, 0
        self.seed = None
        self.prime = {}

    def read(self, expected):
        heads, records = scan(self.fd, self.checksum)
        # The node reserves one clean region. A reclaim removes entries
        # from the live index before zeroing the old head. Even two equal
        # scans with all heads occupied can land in that window.
        require(0 in heads, "REGION_PENDING_RECLAIM")
        # Only an insertion advances the sequence in this fixture. All
        # writes since the previous boundary must still be observable.
        # Existing entries must survive exactly while their head survives.
        retained = {seq: item for seq, item in self.records.items() if heads[item[0]] == self.heads[item[0]]}
        require({seq: item for seq, item in records.items() if seq <= self.last} == retained,
                "REGION_PREFIX_CHANGED")
        new = {seq for seq in records if seq > self.last}
        require(len(new) == expected - self.last and max(new, default=self.last) == expected,
                "REGION_INCOMPLETE_WRITES")
        require(len({key for _, key in records.values()}) == len(records), "REGION_DUPLICATE_HASH")
        return heads, records

    def observe(self, phase, expected, hot):
        # Flush and reclaim run asynchronously. Require two matching
        # inventories and a complete insertion sequence, or fail closed.
        stop = min(self.deadline, monotonic() + 2)
        while True:
            try:
                heads, records = self.read(expected)
                require((heads, records) == self.read(expected), "REGION_MOVING_INDEX")
                break
            except ContractError:
                if monotonic() >= stop:
                    raise
                sleep(0.005)

        fresh = [records[seq] for seq in range(self.last + 1, expected + 1)]
        if phase == "prime":
            require(hot and not self.prime and fresh, "REGION_PRIME")
            self.prime = {key: number for number, (_, key) in enumerate(fresh)}
        # Never publish cache key hashes. An id is the insertion position
        # within this worker's prime batch and has no cross-run meaning.
        placed = [[self.prime[key], slot] for slot, key in fresh if key in self.prime]
        require(hot or not placed, "REGION_BACKGROUND_HOT_WRITE")
        counts = [0] * SLOTS
        for slot, key in records.values():
            if key in self.prime:
                counts[slot] += 1
        self.heads, self.records, self.last = heads, records, expected
        return {"heads": heads, "last": expected, "hot_per_region": counts, "placed": placed}

    def __call__(self, phase, sample, current):
        number = sample["query_id"]
        hot = number == self.last_hot
        # A bounded distance between observations keeps even a long
        # interval from overwriting its own new entries before the scan.
        if not (phase in ("recovered", "revisit") or hot or number in self.boundaries or number % 10 == 9):
            return
        if phase == "recovered":
            self.seed = current["disk_hits"]["entries"]
        require(self.seed is not None, "REGION_MISSING_SEED")
        expected = self.seed + current["source_fills"]["entries"]
        sample["regions"] = self.observe(phase, expected, hot)
