#!/usr/bin/env python3
"""Qualify synchronous SPFresh publication through DuckLake's native SQL entry points."""

import argparse
from ctypes import c_float
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import selectors
import signal
import struct
import subprocess
import sys
import time

LIMIT = 64 * 1024 * 1024
META = "__ducklake_metadata_lake"
ROWS = "STRUCT(id BIGINT,embedding FLOAT[],category VARCHAR,payload VARCHAR)[]"
THREAD_ENV = """OMP_NUM_THREADS OMP_DYNAMIC OMP_PROC_BIND OMP_PLACES GOMP_CPU_AFFINITY KMP_AFFINITY
OPENBLAS_NUM_THREADS MKL_NUM_THREADS NUMEXPR_NUM_THREADS VECLIB_MAXIMUM_THREADS RAYON_NUM_THREADS
TOKIO_WORKER_THREADS TORCH_NUM_THREADS""".split()


def require(condition, reason):
    if not condition:
        raise AssertionError(reason)


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def float32(value):
    return c_float(value).value


def select(sql):
    return "SELECT to_json(coalesce(list(t),[])) FROM (" + sql + ") t"


def lire_layout(artifacts):
    vectors = (artifacts / "HeadIndex/vectors.bin").read_bytes()
    count, dimensions = struct.unpack_from("=ii", vectors)
    coords = struct.unpack_from(f"={count * dimensions}f", vectors, 8)[::8]
    sizes = struct.unpack(f"={count + 2}i", (artifacts / "posting-sizes.bin").read_bytes())
    deleted, slots, width = struct.unpack_from("=iii", (artifacts / "HeadIndex/deletes.bin").read_bytes())
    require(
        dimensions == 8 and sizes[:2] == (count, 1) and (slots, width) == (count, 1),
        "SPFresh head and posting inventories disagree",
    )
    return coords, sizes[2:], count - deleted


def load_lire_oracle():
    spec = importlib.util.spec_from_file_location(
        "physical_lire", Path(__file__).with_name("vortex_spfresh_lire_oracle.py")
    )
    oracle = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(oracle)
    return oracle


def lire_inventory(oracle, probe, artifacts):
    _, versions = oracle.labels(artifacts / "versions.bin")
    _, retired = oracle.labels(artifacts / "HeadIndex/deletes.bin")
    manifest = json.loads((artifacts.parent / "manifest.json").read_bytes())
    ids = {row["vid"]: row["row"]["id"] for row in manifest["rows"]}
    postings = {}
    for head, payload in oracle.read_postings(probe, artifacts):
        postings[head] = {
            ids[vid] for vid, tag, *_ in struct.iter_unpack("<iB8f", bytes.fromhex(payload))
            if vid in ids and versions[vid] == tag
        }
    return postings, {head for head, tag in enumerate(retired) if tag != 1}, versions, ids


def verify_sdk_export(sdk, root):
    repo = Path(__file__).resolve().parents[2]
    dynamic = repo / "src/vortex_dynamic"
    worktree = root / "sdk-worktree"
    build = worktree / "build"
    build.mkdir(parents=True)
    subprocess.run(["git", "init", "--quiet", str(worktree)], check=True)
    prepared = Path(
        subprocess.check_output(
            [
                sys.executable,
                "-I",
                str(dynamic / "prepare_sdk.py"),
                str(sdk),
                str(build),
                str(repo / "test/vane/spfresh_update/native-update.patch"),
                str(dynamic / "dynamic-sdk.patch"),
                str(dynamic / "serial-lire-sdk.patch"),
                str(dynamic / "serial-lire-merge-sdk.patch"),
            ],
            text=True,
        ).strip()
    )
    require(prepared.parent == build, "SDK prepared outside the requested Git worktree")
    for path, markers in (
        ("inc/Core/SPANN/Index.h", ("SearchIndexFiltered(", "GetNumVids()")),
        ("inc/Core/SPANN/ExtraRocksDBController.h", ("static bool ReadOnly",)),
        ("inc/Core/Common.h", ("MaxDist = std::numeric_limits<float>::infinity()",)),
        ("src/Core/BKT/BKTIndex.cpp", ("InitSearchTrees<T>(m_pSamples, routingDistance,",)),
        (
            "inc/Core/SPANN/ExtraDynamicSearcher.h",
            (
                "std::async(std::launch::async, func)",
                "m_afterFirstPostingWriter",
                "WithSerialLire(",
                "InspectSerialPlacements(",
                "MergeSparsePosting(",
            ),
        ),
    ):
        source = (prepared / "AnnService" / path).read_text()
        require(all(marker in source for marker in markers), f"Git worktree SDK export skipped an overlay for {path}")
    return prepared.name


def verify_serial_lire_queue_budget(driver, root):
    process = subprocess.run([str(driver), "--serial-lire-budget"], capture_output=True, text=True, timeout=75)
    (root / "serial-lire-queue-budget.log").write_text(process.stdout + process.stderr)
    require(process.returncode == 0, "Serial LIRE queue budget failed: " + process.stderr)
    packets = [line[3:] for line in process.stdout.splitlines() if line.startswith("R7 ")]
    require(len(packets) == 1, "Serial LIRE queue budget did not report one result")
    return json.loads(packets[0])


class OptimizerSession:
    STATUS = "SELECT * FROM ducklake_vortex_optimizer_status('lake')"
    RESUME = "SELECT * FROM ducklake_resume_vortex_optimizer('lake','main','items','knn')"
    RECEIPTS = f"SELECT run_id,generation,revision FROM {META}.ducklake_vortex_optimizer_rewrite_receipts_v1"

    def __init__(self, fixture, stage=""):
        self.fixture = fixture
        self.stage = stage
        self.pauses = set()
        self.expected_exit = 0

    def __enter__(self):
        self.log = self.fixture.log("optimizer").open("wb", buffering=0)
        self.process = subprocess.Popen(
            [*self.fixture.driver_command, "optimizer:" + self.stage],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.log,
            start_new_session=True,
            bufsize=0,
        )
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.process.stdout, selectors.EVENT_READ)
        return self

    def __exit__(self, error_type, *_):
        try:
            if error_type is not None and self.process.poll() is None:
                os.killpg(self.process.pid, signal.SIGKILL)
            self.process.stdin.close()
            exit_code = self.process.wait(timeout=60)
            if error_type is None:
                require(exit_code == self.expected_exit, f"Optimizer driver exited {exit_code}: {self.log.name}")
        finally:
            if self.process.poll() is None:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait(timeout=30)
            self.selector.close()
            self.process.stdout.close()
            self.log.close()

    def message(self, deadline):
        require(self.selector.select(max(0, deadline - time.monotonic())), f"Optimizer reply timed out: {self.log.name}")
        line = self.process.stdout.readline()
        self.log.write(line)
        require(line.startswith(b"R7 "), f"Missing optimizer reply: {self.log.name}")
        return line.decode().rstrip("\n")

    def request(self, statement):
        require(os.sched_getaffinity(self.process.pid) == os.sched_getaffinity(0), "Optimizer CPU affinity changed")
        self.process.stdin.write((statement + "\n").encode())
        deadline = time.monotonic() + 60
        while True:
            message = self.message(deadline)
            if message.startswith("R7 PAUSE "):
                self.pauses.add(message[9:])
            else:
                return json.loads(message[3:])

    def sql(self, statement):
        return self.request(select(statement))

    def pause(self):
        if self.stage not in self.pauses:
            require(self.message(time.monotonic() + 60) == "R7 PAUSE " + self.stage, "Wrong optimizer stage")

    def wait(self, state, revision=None):
        deadline = time.monotonic() + 60
        while True:
            [row] = self.sql(self.STATUS)
            require(row["state"] != "failed" or state == "failed", f"Dynamic optimizer failed: {row}")
            if row["state"] == state and not row["running"] and (
                revision is None or row["published_revision"] == revision
            ):
                return row
            require(time.monotonic() < deadline, f"Optimizer did not settle as {state} at revision {revision}: {row}")
            time.sleep(0.02)

    def crash(self):
        os.killpg(self.process.pid, signal.SIGKILL)
        self.expected_exit = -9


class Fixture:
    def __init__(self, driver_command, root, report):
        self.driver_command = [*driver_command, str(root)]
        self.root = root
        self.report = report
        self.serial = 0
        self.indexes = root / "dynamic"
        self.indexes.mkdir(mode=0o700)
        (root / "static").mkdir(mode=0o700)

    def log(self, label):
        self.serial += 1
        return self.root / f"{self.serial:03d}-{label}.log"

    def run(self, *statements, reject=None, while_open=None, stage=None, driver=None):
        prefix = [] if while_open is None else [while_open]
        argv = self.driver_command.copy() if driver is None else [str(driver), str(self.root)]
        if while_open is not None:
            stage = "during-open"
        if stage is not None:
            argv.append(stage)
        request = "\n".join(prefix + list(statements)) + "\n"
        ran = subprocess.run(argv, input=request.encode(), capture_output=True, timeout=75)
        self.log("sql").write_bytes(ran.stdout + ran.stderr)
        output = ran.stdout.decode(errors="replace").splitlines()
        error = ran.stderr.decode(errors="replace")
        if reject is not None:
            require(ran.returncode == 1 and reject in error, f"Expected {reject}, received {error}")
            self.report["rejections"].append(reject)
            return
        require(ran.returncode == 0, error or repr(output[-12:]))
        rows = [json.loads(line[3:]) for line in output if line.startswith("R7 ")]
        require(len(rows) == len(statements), f"SQL result count differs: {output[-12:]}")
        return rows[-1]

    def sql(self, query, **kwargs):
        return self.run(select(query), **kwargs)

    def crash(self, sql, stage):
        with self.log(stage).open("wb") as log:
            process = subprocess.Popen(
                [*self.driver_command, stage],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=log,
                start_new_session=True,
                bufsize=0,
            )
            try:
                require(os.sched_getaffinity(process.pid) == os.sched_getaffinity(0), "Native SQL CPU affinity changed")
                process.stdin.write((select(sql) + "\n").encode())
                # Read pipe bytes, so a buffered line cannot hide the event.
                with selectors.DefaultSelector() as sel:
                    sel.register(process.stdout, selectors.EVENT_READ)
                    packets = b""
                    while b"R7 PAUSE " + stage.encode() + b"\n" not in packets:
                        require(sel.select(60), f"SQL crash handshake did not reach {stage}")
                        part = os.read(process.stdout.fileno(), 65536)
                        require(part, f"Native SQL exited before {stage}; see {log.name}")
                        packets += part
                os.killpg(process.pid, signal.SIGKILL)
                require(process.wait(timeout=30) == -9, "SQL crash was not SIGKILL")
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=30)
                process.stdin.close()
                process.stdout.close()
        self.report["crashes"].append({"stage": stage, "exit": -9})

    def snapshot(self):
        return self.sql("SELECT id FROM ducklake_current_snapshot('lake')")[0]["id"]

    def status(self):
        head = self.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})")[0]
        # This SELECT reads the committed row, ref and generation in one metastore snapshot.
        stored = self.sql(
            f"SELECT h.generation,h.revision,h.previous_cursor,h.applied_cursor,h.covered_snapshot,"
            f"h.builds AS native_builds,h.adds AS native_adds,h.deletes AS native_deletes "
            f"FROM {META}.ducklake_vortex_dynamic_heads_v1 h JOIN {META}.ducklake_vortex_generation_refs_v1 r "
            f"ON h.table_uuid=r.table_uuid AND h.index_root=r.index_root AND h.generation=r.generation "
            f"JOIN {META}.ducklake_vortex_generations_v1 g ON h.index_root=g.index_root AND h.generation=g.generation "
            f"WHERE h.table_uuid={quote(self.uuid)} AND r.index_name='' AND g.state='active'"
        )
        require(stored == [head], "SQL status and committed generation/ref/watermark differ")
        return head

    def initialize(self, tables=("items",)):
        self.run(
            "SELECT * FROM ducklake_initialize_vortex_indexes('lake')",
            "SELECT * FROM ducklake_initialize_vortex_writes('lake')",
            "SELECT * FROM ducklake_initialize_vortex_optimizer('lake')",
            "SELECT * FROM ducklake_initialize_vortex_dynamic('lake')",
        )
        statements = []
        for table in tables:
            target = f"'lake','main',{quote(table)}"
            statements.extend(
                (
                    f"CREATE TABLE lake.{table}(id BIGINT,embedding FLOAT[],category VARCHAR,payload VARCHAR)",
                    "CALL ducklake_set_option('lake','experimental_data_file_format','vortex',"
                    f"table_name=>{quote(table)})",
                    f"SELECT * FROM ducklake_create_vortex_index({target},'knn',{quote(self.root/'static')},8)",
                    f"SELECT * FROM ducklake_manage_vortex_writes({target},'knn')",
                )
            )
        self.run(*statements)
        table_rows = self.sql(
            f"SELECT table_name,table_uuid::VARCHAR AS uuid FROM {META}.ducklake_table WHERE end_snapshot IS NULL"
        )
        self.uuids = {row["table_name"]: row["uuid"] for row in table_rows}
        self.use_table(tables[0])

    def use_table(self, table):
        self.table = table
        self.target = f"'lake','main',{quote(table)}"
        self.uuid = self.uuids[table]

    def mutation(self, request, rows, deletes=()):
        return (
            f"SELECT * FROM ducklake_mutate_vortex_batch({self.target},'knn',{quote(request)},{rows}::{ROWS},"
            f"{list(deletes)}::BIGINT[],1::UBIGINT,{quote(self.uuid)})"
        )

    def mutate(self, request, rows, deletes=()):
        return self.sql(self.mutation(request, rows, deletes))

    def flush(self):
        self.run(f"CALL ducklake_flush_inlined_data('lake',table_name=>{quote(self.table)})")
        return self.snapshot()

    def advance(self, revision, snapshot, uuid=None, *, serial_lire=False):
        mode = ",serial_lire=>true" if serial_lire else ""
        return (
            f"SELECT * FROM ducklake_advance_vortex_dynamic({self.target},{quote(self.indexes)},"
            f"{quote(uuid or self.uuid)},{revision}::UBIGINT,{snapshot}::UBIGINT{mode})"
        )

    def reseed(self, revision, snapshot):
        return (
            f"SELECT * FROM ducklake_reseed_vortex_dynamic({self.target},{quote(self.indexes)},"
            f"{quote(self.uuid)},{revision}::UBIGINT,{snapshot}::UBIGINT)"
        )

    def cleanup(self, recovered):
        value = self.sql("SELECT * FROM ducklake_recover_vortex_builds('lake',16)")[0]
        require(list(value.values()) == [recovered], f"Expected {recovered} orphan build(s): {value}")
        self.report["build_gc"].append(self.sql(f"SELECT * FROM ducklake_collect_vortex_builds('lake',16,{LIMIT})")[0])
        require(not self.sql("SELECT * FROM ducklake_vortex_build_status('lake')"), "Build ownership remains")

    def collect_generations(self):
        result = self.sql(f"SELECT * FROM ducklake_collect_vortex_generations('lake',16,{LIMIT})")[0]
        self.report["generation_gc"].append(result)
        return result

    def enable_background(self, index_rows=1):
        return (
            f"SELECT * FROM ducklake_enable_vortex_optimizer({self.target},'knn',{quote(self.indexes)},"
            f"8,2,{4 * 1024 * 1024},{index_rows},{LIMIT},dynamic=>true)"
        )

    def alias_attachment(self):
        metadata = quote("ducklake:" + str(self.root / "metadata.ducklake"))
        return (
            f"ATTACH {metadata} AS second_lake(DATA_PATH {quote(self.root / 'data')},"
            "METADATA_CATALOG '__ducklake_metadata_lake',METADATA_SCHEMA 'MAIN')"
        )

    def set_budget(self, max_unindexed_rows):
        self.sql(
            f"SELECT * FROM ducklake_set_vortex_write_budget({self.target},'knn',"
            f"2,{4 * 1024 * 1024},{max_unindexed_rows},{LIMIT})"
        )

    def seed_background(self, check_unseeded=False, index_rows=1, seed_rows=100):
        self.initialize()
        if check_unseeded:
            self.sql(self.enable_background(), reject="requires a published generation")
        self.mutate(
            "background-seed",
            "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL} "
            f"FOR i IN range({seed_rows})]",
        )
        [head] = self.sql(self.advance(0, self.flush()))
        self.sql(self.enable_background(index_rows))
        return head

    def verify_background_advance(self):
        first = self.seed_background(check_unseeded=True)
        head_hash = sha(self.indexes / first["generation"] / "artifacts/HeadIndex/vectors.bin")
        self.sql("SELECT * FROM ducklake_set_vortex_source_retention('lake',true,1,0)")
        with OptimizerSession(self, "optimizer_flushed") as worker:
            require(worker.request("resume-optimizer") == ["idle"], "Dynamic optimizer policy did not reopen")
            worker.sql(
                self.mutation(
                    "background-threshold",
                    "[{'id':0,'embedding':[-0.5,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':'replaced'},"
                    "{'id':1000,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL}]",
                    [1],
                )
            )
            worker.pause()
            [target] = worker.sql("SELECT id FROM ducklake_current_snapshot('lake')")
            require(worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})") == [first],
                    "The flush alone advanced the dynamic head")
            worker.sql(
                self.mutation(
                    "newer-inline",
                    "[{'id':1001,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL}]",
                )
            )
            [latest] = worker.sql("SELECT id FROM ducklake_current_snapshot('lake')")
            [source_gc] = worker.sql(f"SELECT * FROM ducklake_collect_vortex_sources('lake',16,{LIMIT})")
            require(
                source_gc["blocked_by_transactions"] and source_gc["expired_snapshots"] == 0,
                "Source GC could expire the scheduled snapshot before ReadView capture",
            )
            worker.request("continue-optimizer")
            task = worker.wait("published", 2)
            [second] = worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})")
            require(
                task["task_kind"] == "advance" and task["candidate_generation"] == second["generation"]
                and second["covered_snapshot"] == second["applied_cursor"] == target["id"] < latest["id"]
                and second["previous_cursor"] == first["covered_snapshot"]
                and (second["native_builds"], second["native_adds"], second["native_deletes"]) == (0, 2, 2),
                "The worker did not publish the flush snapshot with native Add/Delete",
            )
            require(
                head_hash == sha(self.indexes / second["generation"] / "artifacts/HeadIndex/vectors.bin"),
                "The optimizer rebuilt the SPFresh heads",
            )
            [result] = worker.sql(
                f"SELECT * FROM ducklake_vortex_search_diagnostics({self.target},'knn',{[0] * 8}::FLOAT[],"
                "3,dynamic=>true)"
            )
            diagnostics = json.loads(result["diagnostics"])
            require(
                [row["id"] for row in result["hits"]] == [1001, 1000, 0]
                and diagnostics["dynamic"]["covered_snapshot"] == target["id"]
                and diagnostics["snapshot_id"] == latest["id"]
                and diagnostics["row_refs"][0]["kind"] == "inline",
                "The ordinary query did not merge the newer inline row with the scheduled generation",
            )
            [gc] = worker.sql(f"SELECT * FROM ducklake_collect_vortex_generations('lake',16,{LIMIT})")
            require(gc["collected_generations"] == 1 and not (self.indexes / first["generation"]).exists(),
                    "Generation GC did not reclaim the previous head")
            worker.request("CALL ducklake_flush_inlined_data('lake',table_name=>'items')")
            worker.wait("published", 3)
            worker.sql(self.mutation("deletion-only", "[]", [2]))
            worker.wait("published", 4)
            [deleted] = worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})")
            require(
                (deleted["native_adds"], deleted["native_deletes"]) == (0, 1),
                "Deleting a B row did not schedule a deletion-only advance",
            )
            remaining = [row["id"] for row in worker.sql("SELECT id FROM lake.items ORDER BY id")]
            worker.sql(self.mutation("delete-all", "[]", remaining))
            worker.wait("published", 5)
            [empty] = worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})")
            require(
                empty["native_adds"] == 0 and empty["native_deletes"] == len(remaining),
                "The last covered rows were not removed from the dynamic index",
            )
            query = f"SELECT id FROM ducklake_vortex_search({self.target},'knn',{[0] * 8}::FLOAT[],1,dynamic=>true)"
            require(worker.sql(query) == [], "Opened empty checkpoint returned a deleted row")
            worker.sql(
                self.mutation(
                    "after-empty",
                    "[{'id':2000,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL}]",
                )
            )
            worker.request("CALL ducklake_flush_inlined_data('lake',table_name=>'items')")
            worker.wait("published", 6)
            [refilled] = worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})")
            require(
                (refilled["native_builds"], refilled["native_adds"], refilled["native_deletes"]) == (0, 1, 0)
                and head_hash == sha(self.indexes / refilled["generation"] / "artifacts/HeadIndex/vectors.bin")
                and worker.sql(query) == [{"id": 2000}],
                "The optimizer could not append to the empty checkpoint without rebuilding",
            )
        self.report["background_advance"] = {
            "flush_snapshot": target["id"],
            "newer_inline_snapshot": latest["id"],
            "source_gc_blocked_before_capture": source_gc["blocked_by_transactions"],
            "native_adds": second["native_adds"],
            "native_deletes": second["native_deletes"],
            "deletion_only_revision": deleted["revision"],
            "empty_revision": empty["revision"],
            "refilled_revision": refilled["revision"],
        }

    def verify_background_static_coexistence(self):
        self.initialize()
        for start in (0, 100):
            self.mutate(
                f"static-source-{start}",
                "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL} "
                f"FOR i IN range({start},{start+100})]",
            )
            snapshot = self.flush()
        reference = quote(self.root / "static" / "coexist.json")
        [static] = self.sql(f"SELECT revision FROM ducklake_build_vortex_index({self.target},'knn',{reference},8,1)")
        require(static == {"revision": 2}, "Expected a ready static index")
        [dynamic] = self.sql(self.advance(0, snapshot))
        self.sql(self.enable_background())
        self.set_budget(1024)

        inventory_sql = f"SELECT data_file_id,path FROM {META}.ducklake_data_file WHERE end_snapshot IS NULL ORDER BY 1"
        inventory = self.sql(inventory_sql)
        require(len(inventory) == 2, "Static protection needs a merge of two indexed files")
        query = f"SELECT id FROM ducklake_vortex_search({self.target},'knn',{[0] * 8}::FLOAT[],1)"
        require(self.sql(query) == [{"id": 0}], "Initial default static search did not use a ready index")
        self.run("CALL ducklake_merge_adjacent_files('lake','items')", reject="cannot replace an indexed source")
        require(
            self.sql(query) == [{"id": 0}]
            and self.sql(inventory_sql) == inventory
            and self.status() == dynamic,
            "A rejected compaction changed the indexed files or search",
        )
        self.report["background_static_coexistence"] = {"indexed_sources": len(inventory), "static_search_id": 0}

    def verify_background_native_cleanup(self, source_gc=False):
        first = self.seed_background()
        if source_gc:
            self.sql("SELECT * FROM ducklake_set_vortex_source_retention('lake',true,1,0)")
        self.mutate(
            "native-cleanup-f",
            "[{'id':1000,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL}]",
        )
        target = self.flush()
        sources = set((self.root / "data").rglob("*.vortex"))
        require(len(sources) == 2, "Cleanup regression requires two separate physical sources")
        attach = self.alias_attachment()

        def cleanup(catalog):
            if source_gc:
                return f"SELECT * FROM ducklake_collect_vortex_sources({quote(catalog)},16,{LIMIT})"
            return f"SELECT path FROM ducklake_cleanup_old_files({quote(catalog)},cleanup_all=>true)"

        with OptimizerSession(self, "optimizer_before_dynamic_advance") as worker:
            worker.request("resume-optimizer")
            worker.pause()
            [merge] = worker.sql("SELECT * FROM ducklake_merge_adjacent_files('lake','items')")
            require(merge["files_processed"] == 2 and merge["files_created"] == 1, "Compaction did not retire sources")
            [expired] = worker.sql(
                f"SELECT count(*) AS n FROM ducklake_expire_snapshots('lake',versions=>[{target}]::UBIGINT[])"
            )
            require(expired["n"] == 1, "Native expiry did not remove the worker's selected historical snapshot")
            worker.request(attach)
            [count] = worker.sql("SELECT count(*) AS n FROM second_lake.items")
            require(count["n"] == 101, "The second alias did not attach to the same metadata")
            for catalog in ("lake", "second_lake"):
                result = worker.sql(cleanup(catalog))
                if source_gc:
                    require(result[0]["blocked_by_transactions"] and result[0]["expired_snapshots"] == 0
                            and result[0]["collected_files"] == 0, f"Source GC did not defer through {catalog}")
                else:
                    require(result == [], f"Native cleanup did not defer through {catalog}")
            if source_gc:
                [retention] = worker.sql("SELECT * FROM ducklake_vortex_source_retention_status('second_lake')")
                require(retention["blocked_by_transactions"], "Alias status did not report the pinned source")
            require(all(path.is_file() for path in sources), "A cleanup removed a source of the admitted transaction")
            worker.request("continue-optimizer")
            worker.wait("published", 3)
        current = self.status()
        require(current["previous_cursor"] == target, "The worker did not publish the pinned snapshot before compaction")
        require(current["covered_snapshot"] > target, "The worker did not advance to the compacted source")
        result = self.run(attach, select(cleanup("second_lake")))
        if source_gc:
            require(result[0]["collected_files"] == len(sources) and not result[0]["blocked_by_transactions"],
                    "Source GC stayed blocked after ReadView capture")
        else:
            require(sources <= {Path(row["path"]) for row in result}, "Native cleanup stayed blocked after capture")
        require(not any(path.exists() for path in sources), "Cleanup could not reclaim the old sources after capture")
        require(self.query(current, 0.25, 1)[0]["id"] == 1000, "The compacted generation lost the flushed row")
        key = "background_alias_source_gc" if source_gc else "background_native_cleanup"
        self.report[key] = {
            "original_cursor": first["applied_cursor"],
            "pinned_cursor": target,
            "compacted_cursor": current["applied_cursor"],
            "removed_sources": len(sources),
        }

    def verify_background_alias_control(self):
        first = self.seed_background()
        self.mutate(
            "before-alias-cancel",
            "[{'id':1000,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL}]",
        )
        target = self.flush()
        alias = "'second_lake','main','items','knn'"
        alias_status = "SELECT * FROM ducklake_vortex_optimizer_status('second_lake')"
        resume = f"SELECT * FROM ducklake_resume_vortex_optimizer({alias})"
        with OptimizerSession(self, "dynamic_sealed") as worker:
            worker.request("resume-optimizer")
            worker.pause()
            worker.request(self.alias_attachment())
            [original] = worker.sql(worker.STATUS)
            [mirrored] = worker.sql(alias_status)
            require(original["running"] and mirrored["running"] and original["run_id"] == mirrored["run_id"],
                    "SQL aliases did not report the same active run")
            worker.request("expect-error:Optimizer task is still running\t" + resume)
            worker.sql(f"SELECT * FROM ducklake_cancel_vortex_optimizer({alias})")
            [cancelling] = worker.sql(alias_status)
            require(cancelling["state"] == "cancelling" and not cancelling["enabled"],
                    "Alias cancellation did not mark the original run as cancelling")
            worker.request("continue-optimizer")
            worker.wait("cancelled")
            require(worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})") == [first],
                    "A run cancelled through an alias still published")
            worker.sql(resume)
            worker.wait("published", 2)
        resumed = self.status()
        require(resumed["covered_snapshot"] == target and resumed["native_adds"] == 1,
                "The idle policy could not resume on the second alias")
        self.report["background_alias_control"] = {"cancelled_before_commit": True, "resumed_snapshot": target}

    def verify_background_budget(self, flush_due=False):
        # With T due, F is deliberately below its indexing threshold but must still drain.
        index_rows = 3 if flush_due else 2
        first = self.seed_background(index_rows=index_rows)
        self.set_budget(2)

        def batch(start, stop):
            return (
                "[{'id':1000+i,'embedding':[(i+1)*0.25,0,0,0,0,0,0,0]::FLOAT[],"
                f"'category':'A','payload':NULL}} FOR i IN range({start},{stop})]"
            )

        self.mutate("budget-f", batch(0, 2))
        self.flush()
        inline_rows = 2 if flush_due else 1
        self.mutate("budget-t", batch(2, 2 + inline_rows))
        target = self.snapshot()
        with OptimizerSession(self, "optimizer_before_dynamic_advance") as worker:
            worker.request("resume-optimizer")
            worker.pause()
            [status] = worker.sql(worker.STATUS)
            require(
                status["task_kind"] == "advance" and status["run_count"] == 1
                and status["unindexed_rows"] == 2 and status["inline_rows"] == inline_rows,
                "The optimizer attempted to flush before draining full F",
            )
            worker.request("continue-optimizer")
            worker.wait("flushed" if flush_due else "published")
            [drained] = worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})")
            require(
                drained["revision"] == 2 and drained["previous_cursor"] == first["applied_cursor"]
                and drained["covered_snapshot"] == drained["applied_cursor"] == target
                and (drained["native_builds"], drained["native_adds"], drained["native_deletes"]) == (0, 2, 0),
                "Advance should index only the two materialized rows at the selected snapshot",
            )
            [result] = worker.sql(
                f"SELECT * FROM ducklake_vortex_search_diagnostics({self.target},'knn',{[0] * 8}::FLOAT[],4,dynamic=>true)"
            )
            routes = json.loads(result["diagnostics"])["routes"]
            require(
                [row["id"] for row in result["hits"]] == [0, 1000, 1001, 1002] and routes["ann_calls"] == 1
                and routes["scan_eligible_rows"] == (2 if flush_due else 0)
                and routes["inline_eligible_rows"] == (0 if flush_due else 1),
                "The ordinary query lost a row whose materialization was outside the pinned snapshot",
            )
            if not flush_due:
                worker.sql(self.mutation("budget-t-final", batch(3, 4)))
                worker.wait("published", 3)
                [flushed] = worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})")
                require(
                    flushed["covered_snapshot"] > target
                    and (flushed["native_builds"], flushed["native_adds"], flushed["native_deletes"]) == (0, 2, 0),
                    "T did not flush and advance after F reclaimed enough quota",
                )
        key = "background_budget_flush_due" if flush_due else "background_budget_inline"
        self.report[key] = {"drained_snapshot": target, "reopened_head": self.status()["revision"], "routes": routes}

    def verify_background_uncovered_deletion(self):
        self.seed_background(index_rows=3)
        self.mutate(
            "partial-replacement",
            "[{'id':1000,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL}]",
            [0],
        )
        mixed = f"SELECT id FROM ducklake_vortex_search({self.target},'knn',{[0] * 8}::FLOAT[],1,dynamic=>true)"
        with OptimizerSession(self) as worker:
            worker.request("resume-optimizer")
            worker.wait("published", 2)
            require(worker.sql(mixed) == [{"id": 1000}], "Mixed search lost the inline replacement")
        partial = self.status()
        cutoff = partial["covered_snapshot"]
        require(partial["native_deletes"] == 1 and partial["native_adds"] == 0, "Expected partial coverage of the B row")
        self.sql(
            f"SELECT * FROM ducklake_vortex_dynamic_search({self.target},{cutoff}::UBIGINT,{[0] * 8}::FLOAT[],1::UBIGINT)",
            reject="requires a fully materialized checkpoint",
        )
        self.mutate(
            "another-inline",
            "[{'id':1001,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL}]",
        )
        self.flush()
        [flushed] = self.sql(
            f"SELECT begin_snapshot,record_count FROM {META}.ducklake_data_file "
            "WHERE end_snapshot IS NULL ORDER BY data_file_id DESC LIMIT 1"
        )
        require(flushed == {"begin_snapshot": cutoff, "record_count": 2}, "Expected F to backdate to the partial head")
        self.mutate("delete-only-f", "[]", [1000])
        with OptimizerSession(self) as worker:
            worker.request("resume-optimizer")
            deadline = time.monotonic() + 60
            while True:
                [row] = worker.sql(worker.STATUS)
                require(row["run_count"] == 1 and row["state"] == "idle", "Deleting an uncovered F row scheduled work")
                if row["unindexed_rows"] == 2:
                    break
                require(time.monotonic() < deadline, "The worker did not probe the backdated F file")
                time.sleep(0.02)
            require(worker.sql(mixed) == [{"id": 1001}], "Mixed search lost the visible F row")
        require(self.status() == partial, "An uncovered F delete advanced the dynamic head")
        self.report["background_uncovered_deletion"] = {"partial_watermark": cutoff, "revision": partial["revision"]}

    def verify_background_mutation_split(self, replace=False):
        first = self.seed_background(seed_rows=600 if replace else 100)

        def batch(start, end):
            return (
                "[{'id':i,'embedding':[i%100,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':'workload'} "
                f"FOR i IN range({start},{end})]"
            )

        if not replace:
            self.mutate("split-f", batch(1000, 1600))
            self.flush()
        self.mutate("split-t", batch(0, 600) if replace else batch(1600, 2200))
        split_at = self.snapshot()
        with OptimizerSession(self, "optimizer_flushed") as worker:
            worker.request("resume-optimizer")
            worker.pause()
            [before_flush_advance] = worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})")
            require(
                before_flush_advance["revision"] == 2
                and before_flush_advance["covered_snapshot"] == split_at
                and before_flush_advance["previous_cursor"] == first["covered_snapshot"]
                and (before_flush_advance["native_adds"], before_flush_advance["native_deletes"])
                == ((0, 600) if replace else (600, 0)),
                "The first advance must apply the materialized half before the due flush",
            )
            worker.request("continue-optimizer")
            task = worker.wait("published", 3)
            require(task["run_count"] == 2, "The mutation workload did not use exactly two advances")
        final = self.status()
        require(
            final["covered_snapshot"] > split_at and final["previous_cursor"] == split_at
            and (final["native_builds"], final["native_adds"], final["native_deletes"]) == (0, 600, 0),
            "The second advance did not apply the flushed half within the mutation limit",
        )
        key = "background_split_replacements" if replace else "background_split_additions"
        self.report[key] = {"before_flush": before_flush_advance, "after_flush": final}

    def verify_background_flushed_deletions(self):
        self.seed_background()
        self.mutate("first-covered-delete", "[]", [0])
        with OptimizerSession(self) as worker:
            worker.request("resume-optimizer")
            worker.wait("published", 2)
        first = self.status()
        require(first["native_deletes"] == 1, "The first covered deletion was not applied")
        self.mutate("second-covered-delete", "[]", [1])
        deleted_at = self.snapshot()
        flushed_at = self.flush()
        [mask] = self.sql(
            f"SELECT begin_snapshot,partial_max,delete_count FROM {META}.ducklake_delete_file WHERE end_snapshot IS NULL"
        )
        require(
            mask == {"begin_snapshot": first["covered_snapshot"], "partial_max": deleted_at, "delete_count": 2},
            "Expected the flush to combine the old and new delete versions",
        )
        with OptimizerSession(self) as worker:
            worker.request("resume-optimizer")
            worker.wait("published", 3)
        second = self.status()
        require(
            second["covered_snapshot"] == flushed_at and second["previous_cursor"] == first["covered_snapshot"]
            and (second["native_builds"], second["native_adds"], second["native_deletes"]) == (0, 0, 1),
            "The newer deletion in a backdated external mask was not applied",
        )
        self.query(second, 0, 3)
        self.report["background_flushed_deletions"] = mask

    def verify_static_provider_policy(self, driver):
        first = self.seed_background()
        self.set_budget(2)
        root = quote(self.root / "static")
        static_table = "'lake','main','static_items'"
        self.run(
            "CREATE TABLE lake.static_items(id BIGINT,embedding FLOAT[],category VARCHAR,payload VARCHAR)",
            "CALL ducklake_set_option('lake','experimental_data_file_format','vortex',table_name=>'static_items')",
            select(f"SELECT * FROM ducklake_create_vortex_index({static_table},'static_proof',{root},8)"),
        )
        self.sql(
            f"SELECT * FROM ducklake_enable_vortex_optimizer({static_table},'static_proof',{root},8,2,4194304,1000,{LIMIT})"
        )
        status = "ducklake_vortex_optimizer_status('lake')"
        unsupported = "requires a dynamic provider"
        cases = (
            (
                "static_status",
                f"SELECT CASE WHEN count(*)=1 THEN true ELSE error('Static policy is missing') END "
                f"FROM {status} WHERE index_name='static_proof' AND enabled",
                None,
            ),
            ("dynamic_resume", f"SELECT * FROM ducklake_resume_vortex_optimizer({self.target},'knn')", unsupported),
            (
                "dynamic_budget_write",
                self.mutation(
                    "provider-off",
                    "[{'id':1000,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]",
                ),
                unsupported,
            ),
            ("dynamic_cancel", f"SELECT * FROM ducklake_cancel_vortex_optimizer({self.target},'knn')", None),
            (
                "cancelled_status",
                f"SELECT CASE WHEN count(*)=1 THEN true ELSE error('Dynamic policy is still enabled') END "
                f"FROM {status} WHERE index_name='knn' AND state='cancelled' AND NOT enabled",
                None,
            ),
        )
        for _, statement, error in cases:
            self.sql(statement, reject=error, driver=driver)
        require(self.status() == first, "The static-only provider changed the dynamic head")
        self.report["static_provider_policy"] = [label for label, _, _ in cases]

    def verify_background_cancel(self):
        first = self.seed_background()
        self.sql("SELECT * FROM ducklake_set_vortex_source_retention('lake',true,1,0)")
        self.mutate("pre-cancel", "[{'id':1000,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]")
        target = self.flush()
        with OptimizerSession(self, "dynamic_native_mutated") as worker:
            worker.request("resume-optimizer")
            worker.pause()
            [source_gc] = worker.sql(f"SELECT * FROM ducklake_collect_vortex_sources('lake',16,{LIMIT})")
            require(
                not source_gc["blocked_by_transactions"] and source_gc["expired_snapshots"] > 0,
                "The native build retained the planning transaction after ReadView capture",
            )
            worker.sql(f"SELECT * FROM ducklake_cancel_vortex_optimizer({self.target},'knn')")
            worker.request("continue-optimizer")
            cancelled = worker.wait("cancelled")
            require(not cancelled["enabled"], "Cancelled dynamic optimizer stayed enabled")
            require(worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})") == [first],
                    "Cancelled native mutation changed the head")
            [gc] = worker.sql(f"SELECT * FROM ducklake_collect_vortex_builds('lake',16,{LIMIT})")
            require(gc["collected_builds"] == 1, "Cancelled optimizer candidate was not reclaimed")
            worker.sql(worker.RESUME)
            worker.wait("published", 2)
        resumed = self.status()
        require(resumed["covered_snapshot"] == target and resumed["native_adds"] == 1,
                "Resume did not retry the same flushed state")
        self.report["background_cancel"] = {
            "covered_snapshot": target,
            "candidate_collected": True,
            "source_gc_expired_after_capture": source_gc["expired_snapshots"],
        }

        self.mutate("competing-task", "[{'id':1001,'embedding':[0.125,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]")
        target = self.flush()
        with OptimizerSession(self, "dynamic_sealed") as worker:
            worker.request("resume-optimizer")
            worker.pause()
            [winner] = worker.sql(self.advance(2, target))
            worker.request("continue-optimizer")
            superseded = worker.wait("interrupted")
            require(
                superseded["enabled"] and superseded["candidate_generation"] != winner["generation"]
                and worker.sql(f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})") == [winner],
                "The stale optimizer task overwrote the competing publication",
            )
            [gc] = worker.sql(f"SELECT * FROM ducklake_collect_vortex_builds('lake',16,{LIMIT})")
            require(gc["collected_builds"] == 1, "The superseded candidate was not reclaimed")
        self.report["background_superseded"] = {"winning_revision": winner["revision"], "candidate_collected": True}

    def verify_background_reseed_supersedes(self):
        first = self.seed_background()
        self.mutate(
            "before-competing-reseed",
            "[{'id':1000,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':'check','payload':NULL}]",
        )
        target = self.flush()
        with OptimizerSession(self, "dynamic_sealed") as worker:
            require(worker.request("resume-optimizer") == ["idle"], "Dynamic optimizer policy did not reopen")
            worker.pause()
            [task] = worker.sql(worker.STATUS)
            [build] = worker.sql("SELECT * FROM ducklake_vortex_build_status('lake')")
            candidate = self.indexes / task["candidate_generation"]
            require(
                task["running"] and task["state"] == "publishing" and task["task_kind"] == "advance"
                and build["state"] == "sealed" and build["build_id"] == task["run_id"]
                and build["generation"] == candidate.name and build["expected_revision"] == first["revision"]
                and candidate.is_dir(),
                "The worker did not reach publication with one sealed candidate",
            )

            [winner] = worker.sql(self.reseed(first["revision"], target))
            require(
                winner["generation"] != candidate.name and winner["revision"] == first["revision"] + 1
                and winner["previous_cursor"] == first["applied_cursor"]
                and winner["applied_cursor"] == winner["covered_snapshot"] == target
                and (winner["native_builds"], winner["native_adds"], winner["native_deletes"]) == (1, 0, 0),
                "Explicit reseed did not publish a new seeded generation",
            )
            worker.request("continue-optimizer")
            stale = worker.wait("interrupted")
            require(
                stale["enabled"] and stale["run_id"] == task["run_id"] and stale["run_count"] == 1
                and not worker.sql(worker.RECEIPTS),
                "The superseded optimizer recorded a publication",
            )
        self.cleanup(0)
        gc = self.report["build_gc"][-1]
        require(
            gc["collected_builds"] == 1 and gc["remaining_builds"] == 0 and not candidate.exists()
            and self.status() == winner and not self.sql(OptimizerSession.RECEIPTS),
            "Reopened build GC did not retain only the winning publication",
        )
        hits, routes = self.mixed_query(winner, target, [0] * 8, 1, "check")
        require(
            [hit["id"] for hit in hits] == [1000] and routes["ann_candidates"] == 1
            and routes["scan_eligible_rows"] == 0,
            "The reseeded ANN lost the flushed row after stale candidate GC",
        )
        self.report["background_reseed_supersedes"] = {"winner": winner, "interrupted": stale, "build_gc": gc}

    def verify_background_crash(self, stage, committed):
        first = self.seed_background()
        self.mutate("pre-crash", "[{'id':1000,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]")
        target = self.flush()
        with OptimizerSession(self, stage) as worker:
            worker.request("resume-optimizer")
            worker.pause()
            worker.crash()
        reopened = self.status()
        if committed:
            require(
                reopened["revision"] == 2 and reopened["covered_snapshot"] == target and reopened["native_adds"] == 1,
                "Reopen lost the committed worker publication",
            )
        else:
            require(reopened == first, "Worker crash exposed an uncommitted generation")
        self.cleanup(0 if committed else 1)
        if committed:
            self.mutate(
                "advance-after-worker-commit",
                "[{'id':1001,'embedding':[0.125,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]",
            )
            [newer] = self.sql(self.advance(2, self.flush()))
            self.collect_generations()
            require(not (self.indexes / reopened["generation"]).exists(),
                    "The committed worker generation still exists before resume")
        with OptimizerSession(self) as worker:
            [response] = worker.sql(worker.RESUME)
            require(
                list(response.values()) == ["published" if committed else "interrupted"],
                "Resume did not reconcile the known worker publication outcome",
            )
            task = worker.wait("published", 2)
            require(task["run_count"] == (1 if committed else 2), "Resume ran the wrong number of tasks")
        final = self.status()
        if committed:
            require(final == newer, "Resume republished a committed and collected generation")
        else:
            require(final["covered_snapshot"] == target and final["native_adds"] == 1, "Worker replay changed the outcome")
        self.report.setdefault("background_crashes", []).append(
            {"stage": stage, "exit": -9, "covered_snapshot": target, "runs": task["run_count"],
             "head_revision_after_resume": final["revision"]}
        )

    def verify_background_reseed_crash(self, committed):
        first = self.seed_background()
        self.mutate(
            "before-worker-crash",
            "[{'id':1000,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':'reseed-crash','payload':NULL}]",
        )
        target = self.flush()
        stage = "dynamic_after_commit" if committed else "dynamic_before_commit"
        with OptimizerSession(self, stage) as worker:
            require(worker.request("resume-optimizer") == ["idle"], "Dynamic optimizer policy did not reopen")
            worker.pause()
            worker.crash()

        [pending] = self.sql(OptimizerSession.STATUS)
        candidate = self.indexes / pending["candidate_generation"]
        worker_revision = first["revision"] + 1
        require(
            pending["state"] == "publishing" and not pending["running"] and pending["task_kind"] == "advance"
            and pending["run_count"] == 1 and pending["expected_revision"] == first["revision"] and candidate.is_dir(),
            "Reopen did not retain the outstanding worker publication identity",
        )
        receipt = {"run_id": pending["run_id"], "generation": candidate.name, "revision": worker_revision}
        receipts = [receipt] if committed else []
        require(self.sql(OptimizerSession.RECEIPTS) == receipts, "The worker receipt disagreed with the commit")
        reopened = self.status()
        if committed:
            require(
                reopened["generation"] == candidate.name and reopened["revision"] == worker_revision
                and reopened["covered_snapshot"] == target and reopened["native_adds"] == 1,
                "The committed worker generation did not survive reopen",
            )
            self.mutate(
                "after-worker-crash",
                "[{'id':1001,'embedding':[0.125,0,0,0,0,0,0,0]::FLOAT[],'category':'reseed-crash','payload':NULL}]",
            )
            target = self.flush()
        else:
            require(reopened == first, "The interrupted worker changed the committed head")

        [winner] = self.sql(self.reseed(reopened["revision"], target))
        require(
            winner["generation"] != candidate.name and winner["revision"] == worker_revision + int(committed)
            and winner["previous_cursor"] == reopened["applied_cursor"]
            and winner["applied_cursor"] == winner["covered_snapshot"] == target
            and (winner["native_builds"], winner["native_adds"], winner["native_deletes"]) == (1, 0, 0),
            "The reseed did not publish the expected generation and coverage after the crash",
        )
        self.cleanup(0 if committed else 1)
        build_gc = self.report["build_gc"][-1]
        generation_gc = self.collect_generations()
        require(
            build_gc["collected_builds"] == (0 if committed else 1) and not candidate.exists()
            and generation_gc["collected_generations"] == 1 + int(committed)
            and set(self.indexes.iterdir()) == {self.indexes / winner["generation"]}
            and self.status() == winner and self.sql(OptimizerSession.RECEIPTS) == receipts,
            "Reseed and GC did not retain the winning generation and the correct worker receipt",
        )

        outcome = "published" if committed else "interrupted"
        with OptimizerSession(self) as worker:
            [response] = worker.sql(worker.RESUME)
            require(list(response.values()) == [outcome], "Resume misidentified the old worker publication")
            task = worker.wait(outcome, worker_revision if committed else 0)
            require(
                task["enabled"] and task["run_id"] == pending["run_id"] and task["run_count"] == 1,
                "Resume replayed a task already covered by the reseed",
            )
        require(
            self.status() == winner and self.sql(OptimizerSession.RECEIPTS) == receipts,
            "Resume changed the winning generation or the prior receipt",
        )
        expected_ids = [1001, 1000] if committed else [1000]
        hits, routes = self.mixed_query(winner, target, [0] * 8, len(expected_ids), "reseed-crash")
        require(
            [hit["id"] for hit in hits] == expected_ids and routes["ann_candidates"] == len(expected_ids)
            and routes["scan_eligible_rows"] == 0,
            "The reseeded ANN lost a flushed row after recovery",
        )
        self.report.setdefault("background_reseed_crashes", []).append({
            "stage": stage, "exit": -9, "worker_revision": worker_revision, "winner": winner,
            "resume": outcome, "run_count": task["run_count"], "receipts": receipts,
            "build_gc": build_gc, "generation_gc": generation_gc,
        })

    def query(self, head, center, k, while_open=None):
        snapshot = head["covered_snapshot"]
        expected = self.sql(
            f"SELECT id,embedding,category,payload FROM lake.{self.table} AT (VERSION => {snapshot}) ORDER BY id"
        )
        query = [center] + [0] * 7
        query_float32 = [float32(value) for value in query]
        address_rows = (
            self.sql(f"SELECT rows FROM ducklake_vortex_read_view({self.target},8,{LIMIT},100000)")[0]["rows"]
            if snapshot == self.snapshot()
            else None
        )
        if address_rows is not None:
            addresses = {r["row"]["id"]: r["row_ref"] for r in json.loads(address_rows)}
        else:
            addresses = {}
        hits = self.sql(
            f"SELECT * FROM ducklake_vortex_dynamic_search({self.target},{snapshot}::UBIGINT,{query}::FLOAT[],"
            f"{k}::UBIGINT) ORDER BY distance,id",
            while_open=while_open,
        )

        def distance(row):
            deltas = (float32(float32(a) - b) for a, b in zip(row["embedding"], query_float32))
            squares = [float32(delta * delta) for delta in deltas]
            score = 0.0
            # The eight-component x86 kernel sums the two groups of four lane-wise.
            for low, high in zip(squares[:4], squares[4:]):
                score = float32(score + float32(low + high))
            return score

        rows = {row["id"]: row for row in expected}
        require(len(rows) == len(expected), "DuckLake ReadView contains duplicate IDs")
        scores = {row_id: distance(row) for row_id, row in rows.items()}
        top_scores = sorted(scores.values())[:k]
        require(len(hits) == len(top_scores), "SPFresh returned incomplete SQL results")
        seen = set()
        for hit, score in zip(hits, top_scores):
            row_id = hit["id"]
            require(row_id in rows and row_id not in seen, "SPFresh returned a duplicate or invisible row")
            seen.add(row_id)
            row = rows[row_id]
            require({key: hit[key] for key in row} == row, f"SQL ReadView row differs: {hit} vs {row}")
            require(scores[row_id] == score, "SPFresh returned a row outside the Float32 top-k")
            require(
                math.isfinite(hit["distance"]) and math.isclose(hit["distance"], score, rel_tol=1e-5, abs_tol=1e-5),
                "ANN distance differs",
            )
            require(
                all(hit[key] == head[key] for key in ("generation", "applied_cursor", "covered_snapshot")),
                "SQL result combined a generation and cursor from different commits",
            )
            if addresses:
                ref = addresses[hit["id"]]
                require(
                    ref["kind"] == "file"
                    and hit["file_id"] == ref["file_id"]
                    and hit["row_offset"] == ref["row_offset"],
                    "SQL hit used a different physical RowRef",
                )
        self.report["queries"].append({"snapshot": snapshot, "center": center, "k": k, "during_gc": bool(while_open)})
        return hits

    def mixed_query(self, head, snapshot, query, k, category=None, while_open=None):
        query_float32 = [float32(value) for value in query]
        expected = self.sql(f"SELECT id,embedding,category,payload FROM lake.{self.table} AT (VERSION => {snapshot})")
        [capture] = self.sql(f"SELECT rows FROM ducklake_vortex_read_view({self.target},8,{LIMIT},100000)")
        addresses = {item["row"]["id"]: item["row_ref"] for item in json.loads(capture["rows"])}
        require(len(addresses) == len(expected), "SQL rows and physical ReadView inventory differ")
        ranked = []
        for row in expected:
            address = addresses[row["id"]]
            if category is not None and row["category"] != category:
                continue
            distance = float32(sum((a - b) ** 2 for a, b in zip(row["embedding"], query_float32)))
            if address["kind"] == "file":
                tie = ("file", address["file_id"], address["row_offset"])
            else:
                tie = ("inline", address["source"], address["row_id"])
            ranked.append((distance, tie, {**row, "distance": distance}, address))
        ranked.sort(key=lambda row: row[:2])
        require(all(math.isfinite(row[0]) for row in ranked[:k]), "SQL oracle has an incomplete finite top-k")
        expected_hits = [row[2] for row in ranked[:k]]
        expected_refs = [row[3] for row in ranked[:k]]
        filter_arg = "" if category is None else f",category=>{quote(category)}"
        [result] = self.sql(
            f"SELECT * FROM ducklake_vortex_search_diagnostics("
            f"{self.target},'knn',{query}::FLOAT[],{k},dynamic=>true{filter_arg})",
            while_open=while_open,
        )
        diagnostics = json.loads(result["diagnostics"])
        require(result["hits"] == expected_hits, f"Mixed query differs from visible SQL top-k: {result['hits']}")
        require(diagnostics["row_refs"] == expected_refs, "Mixed query used the wrong physical RowRefs")
        require(
            diagnostics["snapshot_id"] == diagnostics["native_capture"]["snapshot_id"] == snapshot,
            "Mixed query did not record the bound ReadView snapshot",
        )
        require(
            all(diagnostics["dynamic"][key] == head[key]
                for key in ("generation", "revision", "applied_cursor", "covered_snapshot")),
            "Mixed query changed the bound generation or watermark",
        )
        cost = diagnostics["cost"]
        routes = diagnostics["routes"]
        artifact_bytes = cost["artifact_bytes"]
        require(
            artifact_bytes == diagnostics["dynamic"]["artifact_bytes"] > 0,
            "Mixed query did not account for its opened dynamic checkpoint",
        )
        if routes["ann_candidates"] == 0:
            require(cost["phases_us"]["rerank_us"] == 0, "Reranking was measured without ANN candidates")
        if routes["ann_calls"] == 0:
            require(cost["phases_us"]["ann_us"] == 0, "ANN time was recorded without an ANN call")
        self.report.setdefault("mixed_queries", []).append(
            {
                "snapshot": snapshot,
                "dynamic": diagnostics["dynamic"],
                "routes": routes,
                "accounted_artifact_bytes": artifact_bytes,
                "row_refs": expected_refs,
                "ids": [row["id"] for row in result["hits"]],
                "category": category,
                "during_gc": bool(while_open),
            }
        )
        return result["hits"], routes

    def verify_finite_distance_boundary(self, head):
        query = [1e19, 1.55010436e19, 0, 0, 0, 0, 0, 0]
        [hit], routes = self.mixed_query(head, head["covered_snapshot"], query, 1)
        require(
            hit["id"] == 0 and hit["distance"] == float.fromhex("0x1.fffffep127") and routes["ann_candidates"] == 1,
            "SPFresh lost a hit at the maximum finite Float32 distance",
        )
        self.report["finite_distance_boundary"] = {"id": hit["id"], "distance": hit["distance"]}

    def verify_mixed_read_view(self):
        self.initialize()
        seed = (
            "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],"
            "'category':CASE WHEN i%2=0 THEN 'A' ELSE 'B' END,'payload':'seed-'||i} FOR i IN range(100)]"
        )
        self.mutate("mixed-seed", seed)
        covered_snapshot = self.flush()
        origin = [0] * 8
        query = f"{self.target},'knn',{origin}::FLOAT[],6"
        [static] = self.sql(f"SELECT * FROM ducklake_vortex_search_diagnostics({query})")
        static_routes = json.loads(static["diagnostics"])["routes"]
        require(
            [row["id"] for row in static["hits"]] == list(range(6))
            and static_routes["ann_calls"] == 0
            and static_routes["scan_eligible_rows"] == 100,
            "Static index with no segments did not scan the visible file rows",
        )
        self.report["mixed_static_zero_b"] = static_routes
        self.run(
            f"SELECT * FROM ducklake_vortex_search({query},dynamic=>true)",
            reject="requires a published generation at or before the query snapshot",
        )
        first = self.sql(self.advance(0, covered_snapshot))[0]
        self.verify_finite_distance_boundary(first)
        extreme_query = [2e19] + [0] * 7
        extreme = f"{self.target},'knn',{extreme_query}::FLOAT[]"
        overflow = f"{extreme},2,dynamic=>true"
        for entry in ("ducklake_vortex_search", "ducklake_vortex_search_diagnostics"):
            self.run(f"SELECT * FROM {entry}({overflow})", reject="Dynamic Vortex returned an incomplete finite top-k")
        self.run(
            "BEGIN",
            f"SELECT * FROM ducklake_vortex_search({query},dynamic=>true)",
            reject="Dynamic Vortex operations require autocommit",
        )
        changes = (
            "[{'id':1,'embedding':[0.5,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':'replacement-f'},"
            "{'id':1000,'embedding':[1.25,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':'append-f'}]"
        )
        self.mutate("mixed-files", changes, [0])
        self.flush()
        tail = (
            "[{'id':2,'embedding':[0.25,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL},"
            "{'id':1001,'embedding':[0.75,0,0,0,0,0,0,0]::FLOAT[],'category':'a','payload':'append-t'}]"
        )
        self.mutate("mixed-inline", tail)
        snapshot = self.snapshot()
        require(self.status() == first and snapshot > covered_snapshot, "Business commits advanced the R7 head")
        hits, routes = self.mixed_query(first, snapshot, origin, 6, "A")
        require([row["id"] for row in hits] == [2, 1, 1000, 4, 6, 8], "Expected mixed B/F/T hits")
        require(
            routes["ann_calls"] == 1 and routes["ann_candidates"] >= 3
            and routes["scan_eligible_rows"] == 2 and routes["inline_eligible_rows"] == 1,
            "The mixed query did not use all three routes",
        )
        require(
            self.sql(f"SELECT * FROM ducklake_vortex_search({query},dynamic=>true,category=>'A')") == hits
            and self.sql(f"SELECT * FROM ducklake_vortex_search({query},category=>'A')") == hits,
            "The ordinary dynamic or static query differs from the deterministic SQL oracle",
        )
        measurements = {}
        for stage, phase in (
            ("dynamic_visibility", "filter_us"),
            ("dynamic_copy_artifact", "index_open_us"),
            ("dynamic_before_ann", "ann_us"),
        ):
            [result] = self.run(
                select(f"SELECT * FROM ducklake_vortex_search_diagnostics({query},dynamic=>true,category=>'A')"),
                stage=f"delay-{stage}",
            )
            cost = json.loads(result["diagnostics"])["cost"]
            require(result["hits"] == hits, f"{stage} delay changed the query result")
            require(cost["phases_us"][phase] >= 10_000, f"{phase} omitted the dynamic stage")
            require(cost["elapsed_us"] >= sum(cost["phases_us"].values()), "Elapsed time omitted dynamic work")
            measurements[phase] = cost["phases_us"][phase]
        self.report["dynamic_phase_timings"] = measurements
        self.mixed_query(first, snapshot, origin, 6)
        hits, routes = self.mixed_query(first, snapshot, origin, 6, "a")
        require([row["id"] for row in hits] == [1001] and routes["ann_calls"] == 0, "Empty B prefilter is incorrect")
        hits, routes = self.mixed_query(first, snapshot, origin, 64, "B")
        require(len(hits) == routes["ann_candidates"] == 49, "Sparse B prefilter lost eligible rows")
        generation = self.indexes / first["generation"]
        parked = self.indexes / "unavailable-checkpoint"
        generation.rename(parked)
        try:
            self.run(
                f"SELECT * FROM ducklake_vortex_search({query},dynamic=>true,category=>'a')",
                reject="Vortex index output directory does not exist",
            )
            self.run(
                f"SELECT * FROM ducklake_vortex_search_diagnostics({query},dynamic=>true,category=>'absent')",
                reject="Vortex index output directory does not exist",
            )
        finally:
            parked.rename(generation)

        publish = self.flush()
        late = self.mutation(
            "mixed-during-gc",
            "[{'id':2,'embedding':[50,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':'late-replacement'}]",
            [1],
        )
        pending = f"{self.advance(1, publish)}; {late}; SELECT * FROM ducklake_collect_vortex_generations('lake',16,{LIMIT})"
        frozen, _ = self.mixed_query(first, publish, origin, 6, "A", while_open=pending)
        require([row["id"] for row in frozen] == [2, 1, 1000, 4, 6, 8], "GC changed the frozen mixed ReadView")
        require(not (self.indexes / first["generation"]).exists(), "Old dynamic generation was not collected")
        second = self.status()
        require(second["revision"] == 2 and second["covered_snapshot"] == publish, "Replacement head was not published")
        latest, _ = self.mixed_query(second, self.snapshot(), origin, 6, "A")
        require([row["id"] for row in latest] == [1000, 4, 6, 8, 10, 12], "New ReadView missed the later commit")
        self.mutate(
            "mixed-visibility",
            "[{'id':i+2000,'embedding':[i+100,0,0,0,0,0,0,0]::FLOAT[],"
            "'category':'A','payload':NULL} FOR i IN range(256)]",
        )
        expanded = self.flush()
        self.run(
            f"SELECT * FROM ducklake_vortex_search({query},dynamic=>true,category=>'A')",
            stage="cancel-visibility",
            reject="Interrupt",
        )
        retried, routes = self.mixed_query(second, expanded, origin, 6, "A")
        require(
            retried == latest and routes["scan_eligible_rows"] == 257,
            "The cancelled visibility walk changed the next query or its F inventory",
        )

        self.mutate(
            "mixed-extreme-file",
            "[{'id':3000,'embedding':[2e19,1,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':'extreme-f'}]",
        )
        self.flush()
        self.mutate(
            "mixed-extreme-inline",
            "[{'id':3001,'embedding':[2e19,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':'extreme-t'},"
            "{'id':3002,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL}]",
        )
        hits, routes = self.mixed_query(second, self.snapshot(), extreme_query, 2)
        require([row["id"] for row in hits] == [3001, 3000], "F/T did not complete the finite top-k")
        require(
            routes["ann_calls"] == 1 and routes["ann_candidates"] == 0 and routes["merge_candidates"] == 2,
            "The finite top-k did not use the planned B/F/T routes",
        )
        require(self.sql(f"SELECT * FROM ducklake_vortex_search({overflow})") == hits, "Ordinary finite top-k differs")
        self.run(
            f"SELECT * FROM ducklake_vortex_search({extreme},3,dynamic=>true)",
            reject="Dynamic Vortex returned an incomplete finite top-k",
        )

    def verify(self):
        self.initialize()
        seed = (
            "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],"
            "'category':CASE WHEN i%2=0 THEN 'A' ELSE NULL END,'payload':'起始-'||i} FOR i IN range(256)]"
        )
        receipt = self.mutate("seed", seed)
        require(self.mutate("seed", seed) == receipt, "Managed seed receipt changed")
        s0 = self.flush()
        first = self.sql(self.advance(0, s0))[0]
        require(self.status() == first, "Initial publication receipt differs")
        require(
            (
                first["revision"],
                first["previous_cursor"],
                first["applied_cursor"],
                first["covered_snapshot"],
                first["native_builds"],
                first["native_adds"],
                first["native_deletes"],
            )
            == (1, 0, s0, s0, 1, 0, 0),
            f"Initial publication tuple changed: {first}",
        )
        self.query(first, 0, 10)
        self.report["distance_boundary"] = [
            {"center": center, "distance": self.query(first, center, 1)[0]["distance"]}
            for center in (5e18, 7e18, 1.8e19)
        ]
        self.sql(
            f"SELECT * FROM ducklake_vortex_dynamic_search({self.target},{s0}::UBIGINT,"
            f"{[2e19] + [0] * 7}::FLOAT[],1::UBIGINT)",
            reject="Dynamic Vortex returned an incomplete ANN result",
        )
        first_path = self.indexes / first["generation"]
        head_hash = sha(first_path / "artifacts/HeadIndex/vectors.bin")
        initial_manifest = json.loads((first_path / "manifest.json").read_text())

        self.run("CREATE TABLE lake.unrelated(id BIGINT)")
        ddl_snapshot = self.snapshot()
        schema = self.sql(f"SELECT schema_version FROM {META}.ducklake_snapshot " f"WHERE snapshot_id={ddl_snapshot}")[
            0
        ]["schema_version"]
        require(schema > initial_manifest["schema_version"], "Unrelated DDL did not change the catalog schema")

        changes = (
            "[{'id':0,'embedding':[-0.5,0,0,0,0,0,0,0]::FLOAT[],'category':'改','payload':'替换'},"
            "{'id':10000,'embedding':[-0.25,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':'新'||chr(0)}]"
        )
        receipt = self.mutate("second", changes, [1])
        require(self.mutate("second", changes, [1]) == receipt, "Managed second receipt changed")
        self.sql(self.advance(1, self.snapshot()), reject="flushed ReadView")
        require(self.status() == first, "Inline rejection moved dynamic coverage")
        require(
            self.sql("SELECT id,payload FROM lake.items WHERE id IN (0,1,10000) ORDER BY id")
            == [{"id": 0, "payload": "替换"}, {"id": 10000, "payload": "新\0"}],
            "Normal DuckLake SQL did not see both committed changes before flush",
        )
        self.cleanup(0)
        s1 = self.flush()
        self.sql(self.advance(1, s1, uuid="00000000-0000-0000-0000-000000000000"), reject="requested table")
        self.sql(self.advance(0, s1), reject="revision, cursor or root conflict")
        self.sql(
            f"SELECT * FROM ducklake_vortex_dynamic_search({self.target},{s1}::UBIGINT,{[0]*8}::FLOAT[],3::UBIGINT)",
            reject="watermark",
        )

        for stage in ("dynamic_native_mutated", "dynamic_before_commit"):
            self.crash(self.advance(1, s1), stage)
            require(self.status() == first, "Uncommitted candidate moved generation or watermark after reopen")
            self.query(first, 0, 3)
            self.cleanup(1)
            require(list(self.indexes.iterdir()) == [first_path], "Abandoned dynamic files survived bounded GC")

        self.crash(self.advance(1, s1), "dynamic_after_commit")
        second = self.status()
        require(
            not self.sql("SELECT * FROM ducklake_vortex_build_status('lake')"), "Committed build retained ownership"
        )
        require(
            (
                second["revision"],
                second["previous_cursor"],
                second["applied_cursor"],
                second["covered_snapshot"],
                second["native_builds"],
                second["native_adds"],
                second["native_deletes"],
            )
            == (2, s0, s1, s1, 0, 2, 2),
            f"Second batch did not publish the expected native delta: {second}",
        )
        second_path = self.indexes / second["generation"]
        second_manifest = json.loads((second_path / "manifest.json").read_text())
        require(
            second_manifest["field_ids"] == initial_manifest["field_ids"], "Unrelated DDL changed the field binding"
        )
        require(
            sha(second_path / "artifacts/HeadIndex/vectors.bin") == head_hash
            and second_manifest["next_vid"] == initial_manifest["next_vid"] + 2,
            "Incremental update rebuilt the head or reused native VIDs",
        )
        before = {r["row"]["id"]: r["vid"] for r in initial_manifest["rows"]}
        after = {r["row"]["id"]: r["vid"] for r in second_manifest["rows"]}
        require(
            1 not in after
            and after[0] != before[0]
            and after[2] == before[2]
            and after[10000] >= initial_manifest["next_vid"],
            "Incremental VID mapping did not track physical RowRefs",
        )
        versions = (second_path / "artifacts/versions.bin").read_bytes()
        deleted, total, width = struct.unpack_from("=iii", versions)
        labels = versions[struct.calcsize("=iii") :]
        require(
            (deleted, total, width) == (2, len(labels), 1)
            and total == second_manifest["next_vid"]
            and {vid for vid, label in enumerate(labels) if label == 0xFE} == {before[0], before[1]}
            and {vid for vid, label in enumerate(labels) if label != 0xFE} == set(after.values()),
            "RocksDB checkpoint's native VID labels did not preserve the second batch's additions and tombstones",
        )
        for center, k in ((0, 1), (0, 10), (64.25, 3), (250.25, 10)):
            self.query(second, center, k)
        self.sql(self.advance(1, s1), reject="revision, cursor or root conflict")
        self.cleanup(0)
        # Reclaim generation 1 before testing generation 2's independent query lease.
        self.collect_generations()
        require(not first_path.exists(), "Retired initial checkpoint survived GC")

        third_rows = "[{'id':20000,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':'B','payload':'第三笔'}]"
        self.mutate("third", third_rows, [10000])
        s2 = self.flush()
        operation = self.advance(2, s2) + f"; SELECT * FROM ducklake_collect_vortex_generations('lake',16,{LIMIT})"
        self.query(second, 0, 3, while_open=operation)
        require(not second_path.exists(), "Old ReadView did not overlap canonical checkpoint collection")
        third = self.status()
        require(
            (
                third["revision"],
                third["previous_cursor"],
                third["applied_cursor"],
                third["covered_snapshot"],
                third["native_builds"],
                third["native_adds"],
                third["native_deletes"],
            )
            == (3, s1, s2, s2, 0, 1, 1),
            "New SQL view did not use the complete third publication",
        )
        self.query(third, 0, 10)
        self.cleanup(0)
        require(
            self.sql(f"SELECT retired FROM ducklake_retire_vortex_table({self.target},{quote(self.uuid)})")
            == [{"retired": True}],
            "Managed retirement did not commit",
        )
        require(not self.sql(f"SELECT * FROM {META}.ducklake_vortex_dynamic_heads_v1"), "Retired dynamic head remains")
        self.collect_generations()
        require(not list(self.indexes.iterdir()), "Managed retirement retained a dynamic checkpoint after GC")
        self.report["published"] = [first, second, third]
        self.report["head_vectors_sha256"] = head_hash
        self.report["second_native_labels"] = {"total": total, "tombstones": deleted}
        self.report["unrelated_ddl"] = {
            "previous_schema_version": initial_manifest["schema_version"],
            "ddl_schema_version": schema,
            "ddl_snapshot": ddl_snapshot,
            "covered_snapshot": second["covered_snapshot"],
        }
        self.report["retired"] = True

    def verify_seed_posting_coverage(self):
        self.initialize()
        for offset in (0, 700):
            rows = (
                "[{'id':i,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL} "
                f"FOR i IN range({offset},{offset + 700})]"
            )
            self.mutate(f"equal-{offset}", rows)
            snapshot = self.flush()

        self.sql(self.advance(0, snapshot), reject="SPFresh posting coverage is incomplete")
        self.sql(
            f"SELECT * FROM ducklake_vortex_dynamic_status({self.target})",
            reject="No published dynamic Vortex generation",
        )
        require(self.sql("SELECT count(*) AS rows FROM lake.items") == [{"rows": 1400}], "Seed rejection changed rows")
        require(
            not self.sql(f"SELECT * FROM {META}.ducklake_vortex_generations_v1"), "Rejected seed published a generation"
        )
        self.cleanup(0)
        require(not list(self.indexes.iterdir()), "Rejected seed checkpoint survived build GC")

        # The 12-page posting holds 1,328 records of eight Float32 components.
        self.mutate("fit-posting", "[]", range(1328, 1400))
        snapshot = self.flush()
        head = self.sql(self.advance(0, snapshot))[0]
        require(head["revision"] == head["native_builds"] == 1, "Seed at the posting boundary failed")
        manifest = json.loads((self.indexes / head["generation"] / "manifest.json").read_text())
        require(
            len(manifest["rows"]) == manifest["next_vid"] == 1328, "Seed at the boundary did not cover all live rows"
        )
        hits = self.sql(
            f"SELECT id,distance FROM ducklake_vortex_dynamic_search({self.target},{snapshot}::UBIGINT,"
            f"{[0]*8}::FLOAT[],1::UBIGINT)"
        )
        require(
            len(hits) == 1 and 0 <= hits[0]["id"] < 1328 and hits[0]["distance"] == 0,
            "Posting boundary SQL hit differs",
        )
        self.report["seed_posting_coverage"] = {"rejected_rows": 1400, "accepted_rows": 1328}

        # A full posting of identical vectors has no valid two-way partition.
        extra = "[{'id':1400,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]"
        self.mutate("unsplittable", extra)
        next_snapshot = self.flush()
        self.sql(
            self.advance(1, next_snapshot, serial_lire=True),
            reject="SPFresh LIRE cannot split this posting",
        )
        require(
            self.status() == head and self.snapshot() == next_snapshot,
            "Failed split changed committed coverage",
        )
        self.cleanup(0)
        require(
            list(self.indexes.iterdir()) == [self.indexes / head["generation"]],
            "Failed split survived GC",
        )
        self.query(head, 0, 1)

    def prepare_serial_lire_split(self, faults):
        posting_limit = 12 * 4096 // (4 + 1 + 8 * 4)
        self.initialize()
        seed = (
            "[{'id':i,'embedding':[(i-128)*8,0,0,0,0,0,0,0]::FLOAT[],"
            "'category':'seed','payload':NULL} FOR i IN range(256)]"
        )
        self.mutate("lire-seed", seed)
        snapshot = self.flush()
        if faults:
            self.sql(
                self.advance(0, snapshot, serial_lire=True),
                reject="requires an explicit advance",
            )
        [initial] = self.sql(self.advance(0, snapshot))

        def artifacts(head):
            return self.indexes / head["generation"] / "artifacts"

        heads, sizes, active = lire_layout(artifacts(initial))
        hot = sorted(range(len(heads)), key=heads.__getitem__)[len(heads) // 2]
        center = heads[hot]
        require(
            len(heads) == active == 64 and 0 < sizes[hot] < 528,
            "Unexpected seed routing geometry",
        )

        def cluster_rows(start, count):
            # The interior point loses its neighbor replica when a new head moves past it.
            return (
                f"[{{'id':i,'embedding':[{center}+(CASE WHEN i=1000 THEN 0.15625 ELSE "
                "(CASE WHEN i%2=0 THEN -0.25 ELSE 0.25 END)+(i%64)/8192 END),"
                "0,0,0,0,0,0,0]::FLOAT[],'category':'cluster','payload':NULL} "
                f"FOR i IN range({start},{start + count})]"
            )

        self.mutate("lire-warm", cluster_rows(1000, 800))
        [warm] = self.sql(self.advance(1, self.flush()))
        warm_heads, warm_sizes, _ = lire_layout(artifacts(warm))
        require(
            warm_heads == heads and warm_sizes[hot] == sizes[hot] + 800,
            "Warm append missed the chosen posting",
        )
        self.mutate("lire-fill", cluster_rows(1800, posting_limit - warm_sizes[hot]))
        [full] = self.sql(self.advance(2, self.flush()))
        full_path = artifacts(full).parent
        filled_heads, filled_sizes, filled_active = lire_layout(artifacts(full))
        require(
            filled_heads == heads
            and filled_active == active
            and max(filled_sizes) == filled_sizes[hot] == posting_limit,
            "The target posting did not reach the existing page limit",
        )
        full_manifest = (full_path / "manifest.json").read_bytes()

        fresh = (
            f"[{{'id':1,'embedding':[{center}-0.1875,0,0,0,0,0,0,0]::FLOAT[],'category':'fresh','payload':'替换'}},"
            f"{{'id':3000,'embedding':[{center}+0.09375,0,0,0,0,0,0,0]::FLOAT[],'category':'fresh','payload':NULL}},"
            f"{{'id':3001,'embedding':[{center}+0.125,0,0,0,0,0,0,0]::FLOAT[],'category':'fresh','payload':'新'}}]"
        )
        self.mutate("lire-delta", fresh, [0])
        target = self.flush()
        advance = self.advance(3, target, serial_lire=True)
        if faults:
            self.collect_generations()
            self.sql(
                self.advance(3, target), reject="SPFresh posting capacity exceeded"
            )
            self.cleanup(0)
            self.sql(advance, stage="cancel-lire-split", reject="Interrupt")
            self.cleanup(0)
            for stage in ("dynamic_lire_split", "dynamic_before_commit"):
                self.crash(advance, stage)
                require(
                    self.status() == full and self.snapshot() == target,
                    f"{stage} changed a committed tuple",
                )
                self.cleanup(1)
                require(
                    list(self.indexes.iterdir()) == [full_path],
                    f"{stage} left an orphan candidate",
                )
            require(
                self.status() == full
                and (full_path / "manifest.json").read_bytes() == full_manifest,
                "Stopped candidate changed the active checkpoint",
            )
            self.crash(advance, "dynamic_after_commit")
            split = self.status()
            require(
                not self.sql("SELECT * FROM ducklake_vortex_build_status('lake')"),
                "Committed split retained ownership",
            )
        else:
            [split] = self.sql(advance)
        require(
            split == self.status()
            and split["generation"] != full["generation"]
            and (
                split["revision"],
                split["previous_cursor"],
                split["applied_cursor"],
                split["covered_snapshot"],
            )
            == (4, full["applied_cursor"], target, target)
            and (split["native_builds"], split["native_adds"], split["native_deletes"])
            == (0, 3, 2),
            "Split did not commit one complete native publication",
        )
        split_path = artifacts(split).parent
        split_heads, split_sizes, split_active = lire_layout(artifacts(split))
        require(
            split_heads[: len(heads)] == heads
            and split_active == active + 1
            and len(split_heads) in (65, 66)
            and all(0 <= size <= posting_limit for size in split_sizes)
            and all(size > 0 for size in split_sizes[len(heads) :]),
            "Reopened checkpoint did not retain one real posting split",
        )
        old = json.loads(full_manifest)
        new = json.loads((split_path / "manifest.json").read_bytes())
        before = {
            r["row"]["id"]: (r["vid"], r["file_id"], r["row_offset"])
            for r in old["rows"]
        }
        after = {
            r["row"]["id"]: (r["vid"], r["file_id"], r["row_offset"])
            for r in new["rows"]
        }
        [capture] = self.sql(
            f"SELECT rows FROM ducklake_vortex_read_view({self.target},8,{LIMIT},100000)"
        )
        refs = {r["row"]["id"]: r["row_ref"] for r in json.loads(capture["rows"])}
        require(
            after.keys() == refs.keys()
            and before.keys() - after.keys() == {0}
            and all(after[i] == before[i] for i in before.keys() - {0, 1})
            and {after[i][0] for i in (1, 3000, 3001)}
            == set(range(old["next_vid"], old["next_vid"] + 3))
            and all(
                (ref["kind"], ref["file_id"], ref["row_offset"])
                == ("file", *after[i][1:])
                for i, ref in refs.items()
            ),
            "Split changed surviving VIDs or mapped a row to the wrong physical address",
        )
        labels = (artifacts(split) / "versions.bin").read_bytes()
        deleted, total, width = struct.unpack_from("=iii", labels)
        labels = labels[12:]
        old_labels = (artifacts(full) / "versions.bin").read_bytes()[12:]
        require(
            (deleted, total, width) == (2, new["next_vid"], 1)
            and total == len(labels)
            and {i for i, label in enumerate(labels) if label == 0xFE}
            == {before[0][0], before[1][0]}
            and {i for i, label in enumerate(labels) if label != 0xFE}
            == {row[0] for row in after.values()},
            "Split damaged published native VID labels",
        )
        changed = sum(
            labels[before[i][0]] != old_labels[before[i][0]]
            for i in before.keys() - {0, 1}
        )
        require(labels[before[1000][0]] != old_labels[before[1000][0]], "The bridge VID was not reassigned")
        for query, k in ((center - 0.25, 10), (center + 0.25, 10), (center, 3)):
            self.query(split, query, k)
        origin = [center] + [0] * 7
        self.mixed_query(split, target, origin, 3, "fresh")

        evidence = {
            "head_slots": [len(heads), len(split_heads)],
            "active_heads": [active, split_active],
            "posting_limit": posting_limit,
            "reassigned_vids": changed,
            "watermark": target,
            "vids_checked": len(after),
            "crash_cancel_and_old_view": faults,
        }
        return split, center, full_path, evidence

    def verify_serial_lire(self, faults=True):
        split, center, full_path, evidence = self.prepare_serial_lire_split(faults)
        split_path = self.indexes / split["generation"]
        head_file = "artifacts/HeadIndex/vectors.bin"
        head_sha = sha(split_path / head_file)
        if faults:
            # Collect the pre-split generation and then supersede the split while its private query copy is open.
            self.collect_generations()
            require(not full_path.exists(), "The pre-split generation survived GC")
            late = "[{'id':4000,'embedding':[2048,0,0,0,0,0,0,0]::FLOAT[],'category':'later','payload':NULL}]"
            self.mutate("lire-post-split", late, [3000])
            next_snapshot = self.flush()
            pending = (
                self.advance(4, next_snapshot)
                + f"; SELECT * FROM ducklake_collect_vortex_generations('lake',16,{LIMIT})"
            )
            self.query(split, center, 3, while_open=pending)
            require(
                not split_path.exists(),
                "The old SQL query did not outlive canonical split generation GC",
            )
            subsequent = self.status()
            require(
                (
                    subsequent["revision"],
                    subsequent["native_builds"],
                    subsequent["native_adds"],
                    subsequent["native_deletes"],
                )
                == (5, 0, 1, 1)
                and sha(self.indexes / subsequent["generation"] / head_file) == head_sha,
                "The ordinary next advance did not reuse the split checkpoint",
            )
            self.query(subsequent, 2048, 1)

        self.report["serial_lire"] = evidence

    def verify_serial_lire_merge(self, probe):
        oracle = load_lire_oracle()
        split, center, full_path, _ = self.prepare_serial_lire_split(faults=False)
        split_path = self.indexes / split["generation"]
        split_manifest = (split_path / "manifest.json").read_bytes()
        old = json.loads(split_manifest)
        mapping = [None] * old["next_vid"]
        for item in json.loads((full_path / "manifest.json").read_bytes())["rows"] + old["rows"]:
            ref = {key: item[key] for key in ("file_id", "row_offset")}
            mapping[item["vid"]] = {**item, "row_ref": ref}

        def inspect(path, rows):
            return oracle.observe(
                probe,
                path / "artifacts",
                {"mapping": mapping, "capture": {"rows": [mapping[row["vid"]] for row in rows]}},
            )

        before = inspect(split_path, old["rows"])
        coords, _, _ = lire_layout(split_path / "artifacts")
        sparse = sorted(range(64), key=coords.__getitem__)[33]
        # This row keeps its nearest head but gains a replica after the donor retires.
        bridge = next(row["vid"] for row in old["rows"] if row["row"]["id"] == 125)
        current = before["current_postings"][str(sparse)]
        raw = dict(oracle.read_postings(probe, split_path / "artifacts"))[sparse]
        stored = [(vid, version) for vid, version, *_ in struct.iter_unpack("<iB8f", bytes.fromhex(raw))]
        bridge_record = (bridge, before["native_versions"][bridge])
        require(bridge in current and stored.index(bridge_record) > 0, "Merge fixture lacks a live record after its prefix")
        removed = set(current) - {bridge}
        require(0 < len(removed) <= 1000, "Merge fixture exceeds the existing delete budget")
        deleted_ids = sorted(mapping[vid]["row"]["id"] for vid in removed)

        self.collect_generations()
        self.mutate("merge-delete", "[]", deleted_ids)
        target = self.flush()
        advance = self.advance(split["revision"], target, serial_lire=True)
        self.sql(advance, stage="cancel-lire-merge", reject="Interrupt")
        self.cleanup(0)
        for stage in ("dynamic_lire_merge", "dynamic_before_commit"):
            self.crash(advance, stage)
            require(
                self.status() == split and self.snapshot() == target
                and (split_path / "manifest.json").read_bytes() == split_manifest,
                f"{stage} changed the committed checkpoint or its watermark",
            )
            self.cleanup(1)
            require(list(self.indexes.iterdir()) == [split_path], f"{stage} left an orphan candidate")
        self.crash(advance, "dynamic_after_commit")
        merged = self.status()
        require(
            merged["generation"] != split["generation"]
            and (merged["revision"], merged["previous_cursor"], merged["applied_cursor"], merged["covered_snapshot"])
            == (split["revision"] + 1, split["applied_cursor"], target, target)
            and (merged["native_builds"], merged["native_adds"], merged["native_deletes"]) == (0, 0, len(removed))
            and not self.sql("SELECT * FROM ducklake_vortex_build_status('lake')"),
            "The delete-only merge did not publish one atomic metadata tuple",
        )
        merged_path = self.indexes / merged["generation"]
        new = json.loads((merged_path / "manifest.json").read_bytes())
        require(
            new["next_vid"] == old["next_vid"]
            and new["rows"] == [row for row in old["rows"] if row["vid"] not in removed],
            "Merge changed surviving VIDs or physical RowRefs",
        )
        after = inspect(merged_path, new["rows"])
        require(
            after["head_slots"] == before["head_slots"] and after["active_heads"] == before["active_heads"] - 1
            and str(sparse) not in after["current_postings"]
            and not dict(oracle.read_postings(probe, merged_path / "artifacts"))[sparse]
            and after["native_versions"][bridge] != before["native_versions"][bridge],
            "Merge did not retire the sparse posting and reassign its live record beyond the deleted prefix",
        )
        [capture] = self.sql(f"SELECT rows FROM ducklake_vortex_read_view({self.target},8,{LIMIT},100000)")
        refs = {item["row"]["id"]: item["row_ref"] for item in json.loads(capture["rows"])}
        require(
            refs == {
                r["row"]["id"]: {"kind": "file", "file_id": r["file_id"], "row_offset": r["row_offset"]}
                for r in new["rows"]
            },
            "Merged physical bindings differ from the committed ReadView",
        )
        self.query(merged, center, 10)
        self.mixed_query(merged, target, [0] * 8, 3, "seed")
        self.collect_generations()
        require(not split_path.exists(), "Pre-merge generation survived GC")

        self.mutate(
            "merge-followup",
            "[{'id':5000,'embedding':[2048,0,0,0,0,0,0,0]::FLOAT[],'category':'later','payload':NULL}]",
        )
        subsequent_snapshot = self.flush()
        pending = (
            self.advance(merged["revision"], subsequent_snapshot)
            + f"; SELECT * FROM ducklake_collect_vortex_generations('lake',16,{LIMIT})"
        )
        self.query(merged, 0, 3, while_open=pending)
        require(not merged_path.exists(), "Old ReadView did not overlap merged generation GC")
        subsequent = self.status()
        require(
            (subsequent["revision"], subsequent["native_builds"], subsequent["native_adds"])
            == (merged["revision"] + 1, 0, 1),
            "Ordinary advancement did not reopen the merged checkpoint",
        )
        self.query(subsequent, 2048, 1)
        self.report["serial_lire_merge"] = {
            "removed": len(removed),
            "retired_head": sparse,
            "active_heads": [before["active_heads"], after["active_heads"]],
            "live_vids": after["live_vids"],
            "bridge_vid": bridge,
            "bridge_versions": [before["native_versions"][bridge], after["native_versions"][bridge]],
            "watermark": target,
        }

    def verify_serial_lire_merge_replicas(self, probe):
        oracle = load_lire_oracle()
        posting_limit = 12 * 4096 // struct.calcsize("<iB8f")
        self.initialize()
        # The penultimate head is closer to the outermost head than to its left neighbor.
        self.mutate(
            "merge-replica-seed",
            "[{'id':i,'embedding':[CASE WHEN i>244 THEN 928+(i-244)/4 ELSE (i-128)*8 END,0,0,0,0,0,0,0]::FLOAT[],"
            "'category':'seed','payload':NULL} FOR i IN range(256)]",
        )
        [head] = self.sql(self.advance(0, self.flush()))

        def artifacts(generation):
            return self.indexes / generation["generation"] / "artifacts"

        def inventory(generation):
            return lire_inventory(oracle, probe, artifacts(generation))

        coords, _, _ = lire_layout(artifacts(head))
        ordered = sorted(range(len(coords)), key=coords.__getitem__)
        secondary, donor, keeper = ordered[-3:]
        require(
            coords[keeper] - coords[donor] < coords[donor] - coords[secondary],
            "Sparse edge partition would merge into the wrong head",
        )

        def dense_rows(x, start, count):
            return (
                f"[{{'id':i,'embedding':[{x},CASE WHEN i%2=0 THEN -32 ELSE 32 END,0,0,0,0,0,0]::FLOAT[],"
                f"'category':'dense','payload':NULL}} FOR i IN range({start},{start + count})]"
            )

        # Two independent splits leave the subsequent merge with more active heads than the 64-head probe.
        for index, hot in enumerate((ordered[18], ordered[36])):
            start = 2000 + index * 2000
            self.mutate(f"merge-replica-warm-{index}", dense_rows(coords[hot], start, 800))
            [head] = self.sql(self.advance(head["revision"], self.flush()))
            remaining = posting_limit - len(inventory(head)[0][hot])
            require(0 < remaining < 1000, "Unexpected hot posting occupancy")
            self.mutate(f"merge-replica-split-{index}", dense_rows(coords[hot], start + 800, remaining + 1))
            [head] = self.sql(self.advance(head["revision"], self.flush(), serial_lire=True))

        bridge = 9000
        marker = 9001
        control = 9002
        x = coords[donor] + (coords[keeper] - coords[donor]) * 0.75

        def row(key, coordinate, category):
            return (
                f"{{'id':{key},'embedding':[{coordinate},0,0,0,0,0,0,0]::FLOAT[],"
                f"'category':'{category}','payload':NULL}}"
            )

        self.mutate(
            "merge-replica-bridge",
            "[" + row(bridge, x, "bridge") + "," + row(marker, coords[donor], "delete") + "] || "
            f"[{{'id':i,'embedding':[{coords[keeper]},0,0,0,0,0,0,0]::FLOAT[],"
            "'category':'keeper','payload':NULL} FOR i IN range(9100,9120)]",
        )
        [head] = self.sql(self.advance(head["revision"], self.flush()))
        before, active, versions_before, ids_before = inventory(head)
        bridge_vid = next(vid for vid, key in ids_before.items() if key == bridge)
        require(
            len(active) == 66 and {h for h, rows in before.items() if bridge in rows} == {donor, keeper},
            "Bridge did not start with its current primary and the retiring replica",
        )
        removed = sorted({marker} | {key for key in before[donor] if 244 <= key < 255})
        require(0 < len(before[donor] - set(removed)) <= 10, "Delete batch did not make the donor sparse")
        self.mutate("merge-replica-delete", "[]", removed)
        target = self.flush()
        [merged] = self.sql(self.advance(head["revision"], target, serial_lire=True))
        query = [min(coords), 0, 0, 0, 0, 0, 0, 0]
        hits, route = self.mixed_query(merged, target, query, 1, "bridge")
        require(
            [hit["id"] for hit in hits] == [bridge] and route["ann_calls"] == 1,
            "Reopened filtered query did not find the bridge from its new replica",
        )
        after, active, versions_after, ids_after = inventory(merged)
        require(
            len(active) == 65
            and donor not in active
            and {h for h, rows in after.items() if bridge in rows} == {secondary, keeper}
            and ids_after[bridge_vid] == bridge
            and versions_after[bridge_vid] != versions_before[bridge_vid],
            "Merge did not replace the obsolete secondary route for the surviving VID",
        )
        unchanged = next(vid for vid, key in ids_before.items() if key == 243)
        require(
            {h for h, rows in before.items() if 243 in rows} == {secondary, donor}
            and {h for h, rows in after.items() if 243 in rows} == {secondary, keeper}
            and versions_before[unchanged] == versions_after[unchanged],
            "Merge rewrote a routed record whose required replicas were already present",
        )

        self.mutate("merge-replica-control", "[" + row(control, x, "control") + "]")
        [same] = self.sql(self.advance(merged["revision"], self.flush()))
        postings, _, _, _ = inventory(same)
        hits, _ = self.mixed_query(same, same["covered_snapshot"], query, 1, "control")
        require(
            [hit["id"] for hit in hits] == [control]
            and {h for h, rows in postings.items() if control in rows} == {secondary, keeper}
            and {h for h, rows in postings.items() if bridge in rows} == {secondary, keeper},
            "A same-vector append and the merged row use different current replicas",
        )
        self.report["serial_lire_merge_replicas"] = {
            "active_heads": [66, 65],
            "head_retired": donor,
            "old_replicas": sorted((donor, keeper)),
            "current_replicas": sorted((secondary, keeper)),
            "bridge_vid": bridge_vid,
            "unchanged_vid": unchanged,
        }

    def verify_serial_lire_merge_split(self, probe):
        oracle = load_lire_oracle()
        limit = 12 * 4096 // struct.calcsize("<iB8f")
        self.initialize()
        self.mutate(
            "merge-split-seed",
            "[{'id':i,'embedding':[CASE WHEN i=1 THEN 1 WHEN i<122 THEN 2+(i-2)/4 "
            "WHEN i<126 THEN -33.01-(i-124)/10 WHEN i=126 THEN 35 ELSE 100+(i-126)*10 END,"
            "CASE WHEN i=1 THEN -0.5 WHEN i=121 THEN -1 WHEN i<=126 THEN 0 ELSE 50 END,0,0,0,0,0,0]"
            "::FLOAT[],'category':'seed','payload':NULL} FOR i IN range(256)]",
        )
        [head] = self.sql(self.advance(0, self.flush()))

        def artifacts(generation):
            return self.indexes / generation["generation"] / "artifacts"

        def advance(previous, *, serial=False):
            [published] = self.sql(self.advance(previous["revision"], self.flush(), serial_lire=serial))
            return published

        def postings(generation):
            return lire_inventory(oracle, probe, artifacts(generation))

        def owners(current, key):
            return {head for head, rows in current.items() if key in rows}

        def manifest(generation):
            return json.loads((artifacts(generation).parent / "manifest.json").read_bytes())

        primary, keeper, donor, promoted, full, warm = 0, 30, 31, 32, 33, 52
        vectors = (artifacts(head) / "HeadIndex/vectors.bin").read_bytes()
        centers = list(struct.iter_unpack("<8f", vectors[8:]))
        require(
            centers[primary][:2] == (1, -0.5) and centers[donor][:2] == (31.75, -1)
            and centers[full][:2] == (35, 0) and centers[promoted][0] < -33,
            "Merge/split fixture lost its native routing boundary",
        )

        def cluster(partition, first, count, gap):
            x, y, *_ = centers[partition]
            return (
                f"[{{'id':i,'embedding':[{x},{y},CASE WHEN i%2=0 THEN {gap} ELSE {-gap} END,0,0,0,0,0]"
                f"::FLOAT[],'category':'dense','payload':NULL}} FOR i IN range({first},{first + count})]"
            )

        # The first split puts one head just outside the fixed 64-head query.
        self.mutate("merge-split-warm-fill", cluster(warm, 2000, 800, 7))
        head = advance(head)
        remaining = limit - len(postings(head)[0][warm]) + 1
        require(0 < remaining < 1000, "Unexpected occupancy of warm posting")
        self.mutate("merge-split-warm", cluster(warm, 2800, remaining, 7))
        head = advance(head, serial=True)

        bridge, marker, trigger, control = 9000, 9001, 9002, 9003

        def row(key, x, y, category):
            return (
                f"{{'id':{key},'embedding':[{x},{y},0,0,0,0,0,0]::FLOAT[],"
                f"'category':'{category}','payload':NULL}}"
            )

        self.mutate(
            "merge-split-bridge",
            "[" + ",".join((row(bridge, 0, 0, "bridge"), row(marker, *centers[donor][:2], "marker"),
                            row(trigger, 30.75, -0.5, "trigger"))) + "] || "
            f"[{{'id':i,'embedding':[{centers[keeper][0]},{centers[keeper][1]},0,0,0,0,0,0]"
            "::FLOAT[],'category':'keeper','payload':NULL} FOR i IN range(9100,9125)]",
        )
        head = advance(head)
        self.mutate("merge-split-full-fill", cluster(full, 4000, 800, 2))
        head = advance(head)
        remaining = limit - len(postings(head)[0][full])
        require(0 < remaining < 1000, "Unexpected occupancy of posting to split")
        self.mutate("merge-split-full", cluster(full, 4800, remaining, 2))
        head = advance(head, serial=True)
        before, active, versions, ids = postings(head)
        bridge_vid = next(vid for vid, key in ids.items() if key == bridge)
        require(
            len(active) == 65 and lire_layout(artifacts(head))[1][full] == len(before[full]) == limit
            and owners(before, bridge) == {primary} and owners(before, marker) == {donor}
            and donor in owners(before, trigger) and full not in owners(before, trigger)
            and 0 < len(before[donor] - {marker}) <= 10,
            "Merge did not start with a surviving bridge outside both changed postings",
        )
        query = [0, 100000, 0, 0, 0, 0, 0, 0]
        hits, route = self.mixed_query(head, head["covered_snapshot"], query, 1, "bridge")
        require([hit["id"] for hit in hits] == [bridge] and route["ann_calls"] == 1, "Bridge was absent before merge")

        self.mutate("merge-split-delete", "[]", [marker])
        merged = advance(head, serial=True)
        current, new_active, new_versions, _ = postings(merged)
        children = new_active - active
        require(
            len(new_active) == 65 and active - new_active == {donor, full} and len(children) == 2
            and children.intersection(owners(current, trigger))
            and (merged["native_builds"], merged["native_adds"], merged["native_deletes"]) == (0, 0, 1),
            "Pure deletion did not merge the donor and split the selected full posting",
        )
        old, new = manifest(head), manifest(merged)
        require(
            new["next_vid"] == old["next_vid"]
            and new["rows"] == [item for item in old["rows"] if item["row"]["id"] != marker]
            and (merged["revision"], merged["previous_cursor"], merged["applied_cursor"])
            == (head["revision"] + 1, head["applied_cursor"], merged["covered_snapshot"]),
            "Split during merge changed a surviving RowRef or published a partial cursor",
        )
        hits, route = self.mixed_query(merged, merged["covered_snapshot"], query, 1, "bridge")
        require(
            [hit["id"] for hit in hits] == [bridge] and route["ann_calls"] == 1
            and owners(current, bridge) == {primary, promoted} and new_versions[bridge_vid] != versions[bridge_vid],
            "The bridge missed its newly eligible existing head after the nested split",
        )

        self.mutate("merge-split-control", "[" + row(control, 0, 0, "control") + "]")
        same = advance(merged)
        observed, _, _, _ = postings(same)
        hits, route = self.mixed_query(same, same["covered_snapshot"], query, 1, "control")
        require(
            [hit["id"] for hit in hits] == [control] and route["ann_calls"] == 1
            and owners(observed, control) == owners(observed, bridge) == {primary, promoted},
            "An identical append disagrees with the survivor's repaired placement",
        )
        self.report["serial_lire_merge_split"] = {
            "retired_heads": sorted(active - new_active),
            "new_heads": sorted(children),
            "full_posting_records": limit,
            "bridge_vid": bridge_vid,
            "bridge_owners": [sorted(owners(before, bridge)), sorted(owners(current, bridge))],
            "watermarks": [head["covered_snapshot"], merged["covered_snapshot"]],
        }

    def verify_serial_lire_budget_recovery(self, probe):
        self.initialize()
        self.mutate(
            "budget-seed",
            "[{'id':i,'embedding':[CASE WHEN i=1 THEN 0 ELSE (100+i)*1e15 END,0,0,0,0,0,0,0]::FLOAT[],"
            "'category':'seed','payload':NULL} FOR i IN range(256)]",
        )
        [head] = self.sql(self.advance(0, self.flush()))
        oracle = load_lire_oracle()
        posting_limit = 12 * 4096 // struct.calcsize("<iB8f")

        def publish(previous, serial=False):
            [result] = self.sql(self.advance(previous["revision"], self.flush(), serial_lire=serial))
            return result

        def artifacts(generation):
            return self.indexes / generation["generation"] / "artifacts"

        def row(key, y, category="budget"):
            return (
                f"{{'id':{key},'embedding':[0,{y},0,0,0,0,0,0]::FLOAT[],"
                f"'category':'{category}','payload':NULL}}"
            )

        def outliers(first, end):
            return "[" + ",".join(row(31000 + i, 1e16 * 0.25**i) for i in range(first, end)) + "]"

        coords, _, _ = lire_layout(artifacts(head))
        hot = coords.index(0)
        seeded, _, _, _ = lire_inventory(oracle, probe, artifacts(head))
        self.mutate("budget-remove-hot-seed", "[]", sorted(seeded[hot]))
        head = publish(head)

        # Keep enough live rows for repeated routing checks to use the real candidate budget.
        cold = [x for head_id, x in enumerate(coords) if head_id != hot]
        for start in range(1000, 5500, 900):
            self.mutate(
                f"budget-cold-{start}",
                f"[{{'id':i,'embedding':[({cold})[i%{len(cold)}+1],0,0,0,0,0,0,0]::FLOAT[],"
                f"'category':'cold','payload':NULL}} FOR i IN range({start},{start + 900})]",
            )
            head = publish(head)
        hot_end = 20000 + posting_limit - 1
        for start, end in ((20000, 20800), (20800, hot_end)):
            rows = (
                "[{'id':i,'embedding':[0,0,0,0,0,0,0,0]::FLOAT[],'category':'hot','payload':NULL} "
                f"FOR i IN range({start},{end})]"
            )
            if end == hot_end:
                rows += " || [" + row(31000, 1e16, "hot") + "]"
            self.mutate(f"budget-hot-{start}", rows)
            head = publish(head, serial=True)
        before, active, _, _ = lire_inventory(oracle, probe, artifacts(head))
        require(
            len(active) == 64 and lire_layout(artifacts(head))[1][hot] == posting_limit
            and before[hot] == set(range(20000, hot_end)) | {31000},
            "The budget fixture needs a full posting with one outlier",
        )

        # Each smaller outlier still routes through the zero head. Splitting removes the
        # prior outlier and creates a new head. The next outlier fills the zero posting again.
        self.mutate("budget-four-splits", outliers(1, 5))
        covered = publish(head, serial=True)
        current, new_active, _, _ = lire_inventory(oracle, probe, artifacts(covered))
        require(
            active <= new_active and len(new_active) == len(active) + 4
            and lire_layout(artifacts(covered))[1][hot] == len(current[hot]) == posting_limit
            and current[hot].intersection(range(31000, 31005)) == {31004}
            and covered["revision"] == head["revision"] + 1
            and covered["previous_cursor"] == head["applied_cursor"]
            and covered["applied_cursor"] == covered["covered_snapshot"] == self.snapshot()
            and (covered["native_builds"], covered["native_adds"], covered["native_deletes"]) == (0, 4, 0),
            "The shorter batch did not publish four native splits and leave a full posting",
        )
        generation = artifacts(covered).parent
        sealed = sha(generation / "manifest.json")
        published_paths = set(self.indexes.iterdir())
        generation_query = "SELECT * FROM ducklake_vortex_generation_status('lake') ORDER BY generation"
        generation_status = self.sql(generation_query)

        self.mutate("budget-exhaustion", outliers(5, 36))
        target = self.flush()
        self.sql(
            self.advance(covered["revision"], target, serial_lire=True),
            reject="SPFresh serial LIRE work budget exceeded",
        )
        # SQL calls open a fresh process and connection, including recovery after rejection.
        [failed] = self.sql("SELECT * FROM ducklake_vortex_build_status('lake')")
        workspace = Path(failed["workspace"])
        require(
            self.status() == covered and self.snapshot() == target
            and self.sql(generation_query) == generation_status
            and sha(generation / "manifest.json") == sealed,
            "Budget exhaustion changed the committed generation or coverage after reopen",
        )
        require(
            failed["state"] == "abandoned" and failed["expected_revision"] == covered["revision"]
            and not failed["keep_generation"]
            and workspace.parent == self.indexes and workspace.is_dir()
            and set(self.indexes.iterdir()) == published_paths | {workspace},
            "Budget exhaustion did not leave one recoverable private candidate",
        )

        self.mutate("budget-inline", "[" + row(31036, 0) + "]")
        read_snapshot = self.snapshot()
        self.cleanup(0)
        gc = self.report["build_gc"][-1]
        require(
            gc["collected_builds"] == 1 and gc["collected_bytes"] > 0 and gc["remaining_builds"] == 0
            and set(self.indexes.iterdir()) == published_paths and self.status() == covered,
            "Build GC did not reclaim just the abandoned candidate",
        )
        hits, routes = self.mixed_query(covered, read_snapshot, [0] * 8, 36, "budget")
        require(
            [hit["id"] for hit in hits] == list(range(31036, 31000, -1)) and routes["ann_calls"] == 1
            and routes["ann_candidates"] == 4 and routes["scan_eligible_rows"] == 31
            and routes["inline_eligible_rows"] == 1,
            "Reopened query lost a covered B, committed F or inline T row after build GC",
        )
        self.report["serial_lire_budget_recovery"] = {
            "published_splits": len(new_active - active),
            "posting_records": posting_limit,
            "rejected_adds": 31,
            "generation": covered["generation"],
            "revision": covered["revision"],
            "previous_cursor": covered["previous_cursor"],
            "applied_cursor": covered["applied_cursor"],
            "covered_snapshot": covered["covered_snapshot"],
            "rejected_snapshot": target,
            "query_snapshot": read_snapshot,
            "reclaimed": gc,
            "hits": {"B": routes["ann_candidates"], "F": routes["scan_eligible_rows"], "T": routes["inline_eligible_rows"]},
        }

    def verify_cumulative_vid_reseed(self):
        self.initialize()
        # Whole-file replacement retires each old Vortex file through the ordinary delete path.
        # The current ReadView stays small while native tombstones accumulate across generations.
        self.run("CALL ducklake_set_option('lake','data_inlining_row_limit','0',table_name=>'items')")
        self.mutate(
            "vid-seed",
            "[{'id':i,'embedding':[(i-128)*8,0,0,0,0,0,0,0]::FLOAT[],"
            "'category':CASE WHEN i=128 THEN 'check' ELSE 'seed' END,'payload':NULL} FOR i IN range(256)]",
        )
        start = self.flush()
        self.sql(self.reseed(0, start), reject="Reseeding requires an existing dynamic Vortex index")
        [head] = self.sql(self.advance(0, start))
        oracle = load_lire_oracle()
        vid_limit = 100000

        def generation_path(generation):
            return self.indexes / generation["generation"]

        def inventory(generation):
            path = generation_path(generation)
            manifest = json.loads((path / "manifest.json").read_bytes())
            deleted, versions = oracle.labels(path / "artifacts/versions.bin")
            require(
                len(versions) == manifest["next_vid"] and deleted + len(manifest["rows"]) == len(versions),
                "SPFresh VID labels and the sealed live row mapping disagree",
            )
            return manifest, deleted

        def row(key, coordinate, category="check"):
            return (
                f"[{{'id':{key},'embedding':[{coordinate},0,0,0,0,0,0,0]::FLOAT[],"
                f"'category':'{category}','payload':NULL}}]"
            )

        # Keep a small live set while allocating real VIDs through the public SQL path.
        total = 256
        batch = 0
        while total < vid_limit - 1:
            count = min(500, vid_limit - 1 - total)
            rows = (
                "[{'id':i,'embedding':[(i%256-128)*8+0.25,0,0,0,0,0,0,0]::FLOAT[],"
                f"'category':'update','payload':'pass-{batch}'}} FOR i IN range(1000,{1000 + count})]"
            )
            [snapshot] = self.run(
                self.mutation(f"vid-churn-{batch}", rows),
                select("SELECT id FROM ducklake_current_snapshot('lake')"),
            )
            [head] = self.sql(self.advance(head["revision"], snapshot["id"], serial_lire=True))
            require(
                (head["native_builds"], head["native_adds"], head["native_deletes"])
                == (0, count, count if batch else 0),
                "VID churn did not use native increment and delete",
            )
            batch += 1
            total += count
            if batch % 8 == 0:
                self.collect_generations()

        near, _ = inventory(head)
        require(near["next_vid"] == vid_limit - 1, "Expected one unallocated SPFresh VID")
        self.mutate("vid-last-slot", row(5000, 1024, "last-vid"))
        [full] = self.sql(self.advance(head["revision"], self.flush(), serial_lire=True))
        before, tombstones = inventory(full)
        physical_rows = sum(file["row_count"] for file in before["files"])
        require(
            (full["native_builds"], full["native_adds"], full["native_deletes"]) == (0, 1, 0)
            and before["next_vid"] == vid_limit
            and len(before["rows"]) == len(near["rows"]) + 1
            and physical_rows < vid_limit - 1
            and [item["row"]["id"] for item in before["rows"] if item["vid"] == vid_limit - 1] == [5000],
            "The last real SPFresh VID was not allocated independently of the physical row budget",
        )
        self.collect_generations()
        old_path = generation_path(full)
        old_seal = sha(old_path / "manifest.json")
        require(set(self.indexes.iterdir()) == {old_path}, "Unable to isolate the full checkpoint for the GC proof")

        self.sql(self.enable_background())
        self.mutate("vid-over-limit", row(5001, 0.5))
        overflow = self.flush()
        self.sql(self.advance(full["revision"], overflow), reject="Dynamic Vortex VID budget exceeded")
        self.cleanup(0)
        with OptimizerSession(self, "optimizer_before_dynamic_advance") as worker:
            require(worker.request("resume-optimizer") == ["idle"], "Dynamic optimizer policy did not reopen")
            worker.pause()
            worker.request("continue-optimizer")
            failed = worker.wait("failed")
        [abandoned] = self.sql("SELECT * FROM ducklake_vortex_build_status('lake')")
        abandoned_path = Path(abandoned["workspace"])
        require(
            not failed["enabled"] and failed["run_count"] == 1 and failed["task_kind"] == "advance"
            and failed["expected_revision"] == full["revision"] and "Dynamic Vortex VID budget exceeded" in failed["error"]
            and abandoned["build_id"] == failed["run_id"] and abandoned["generation"] == failed["candidate_generation"]
            and abandoned["state"] == "abandoned" and abandoned_path.is_dir()
            and not self.sql(OptimizerSession.RECEIPTS),
            "Optimizer VID exhaustion did not persist a failed run and abandoned build without a receipt",
        )
        self.cleanup(0)
        failed_gc = self.report["build_gc"][-1]
        require(
            failed_gc["collected_builds"] == 1 and failed_gc["remaining_builds"] == 0
            and set(self.indexes.iterdir()) == {old_path}
            and self.status() == full and self.snapshot() == overflow and sha(old_path / "manifest.json") == old_seal,
            "VID exhaustion recovery did not preserve the current checkpoint and committed DuckLake data",
        )
        self.run("CALL ducklake_set_option('lake','data_inlining_row_limit','1000',table_name=>'items')")
        self.mutate("vid-inline", row(5002, 0.25))
        mixed_snapshot = self.snapshot()
        hits, routes = self.mixed_query(full, mixed_snapshot, [0] * 8, 3, "check")
        require(
            [hit["id"] for hit in hits] == [128, 5002, 5001]
            and (routes["ann_calls"], routes["ann_candidates"], routes["scan_eligible_rows"], routes["inline_eligible_rows"])
            == (1, 1, 1, 1),
            "A full native VID space hid a committed B, F or T row",
        )
        target = self.flush()
        reseed = self.reseed(full["revision"], target)
        self.crash(reseed, "dynamic_before_commit")
        require(
            self.status() == full and self.snapshot() == target and sha(old_path / "manifest.json") == old_seal,
            "An interrupted reseed exposed the unpublished generation or its cursor",
        )
        self.cleanup(1)
        require(set(self.indexes.iterdir()) == {old_path}, "Recovery left the interrupted reseed on disk")

        pending = reseed + f"; SELECT * FROM ducklake_collect_vortex_generations('lake',16,{LIMIT})"
        held, held_routes = self.mixed_query(full, target, [0] * 8, 3, "check", while_open=pending)
        require(
            held == hits and held_routes["ann_candidates"] == 1 and held_routes["scan_eligible_rows"] == 2
            and not old_path.exists(),
            "The already-open ReadView did not survive reseeding and canonical generation GC",
        )
        compact = self.status()
        manifest, deleted = inventory(compact)
        require(
            compact["generation"] != full["generation"]
            and (compact["revision"], compact["previous_cursor"], compact["applied_cursor"], compact["covered_snapshot"])
            == (full["revision"] + 1, full["applied_cursor"], target, target)
            and (compact["native_builds"], compact["native_adds"], compact["native_deletes"]) == (1, 0, 0)
            and len(manifest["rows"]) == manifest["next_vid"] == len(before["rows"]) + 2 and deleted == 0
            and sorted(item["vid"] for item in manifest["rows"]) == list(range(manifest["next_vid"]))
            and not self.sql("SELECT * FROM ducklake_vortex_build_status('lake')"),
            "Reseed did not publish one dense VID mapping and complete generation/cursor tuple",
        )
        reseeded, new_routes = self.mixed_query(compact, target, [0] * 8, 3, "check")
        require(
            reseeded == hits and new_routes["ann_candidates"] == 3 and new_routes["scan_eligible_rows"] == 0,
            "The reseeded checkpoint did not cover all three flushed records",
        )

        self.mutate("vid-after-reseed", row(128, 0.125), [5001])
        resume_snapshot = self.flush()
        [still_failed] = self.sql(OptimizerSession.STATUS)
        require(
            still_failed["state"] == "failed" and not still_failed["enabled"]
            and still_failed["run_id"] == failed["run_id"] and still_failed["run_count"] == failed["run_count"]
            and still_failed["error"] == failed["error"] and not self.sql(OptimizerSession.RECEIPTS),
            "Explicit reseed changed the failed worker policy or wrote a worker receipt",
        )
        with OptimizerSession(self) as worker:
            [resumed] = worker.sql(worker.RESUME)
            require(list(resumed.values()) == ["idle"], "SQL resume did not enable the failed optimizer")
            published = worker.wait("published", compact["revision"] + 1)
        after = self.status()
        require(
            published["enabled"] and published["run_count"] == 2 and published["task_kind"] == "advance"
            and published["run_id"] != failed["run_id"] and not published["error"]
            and published["expected_revision"] == compact["revision"]
            and published["candidate_generation"] == after["generation"]
            and after["previous_cursor"] == compact["applied_cursor"]
            and after["applied_cursor"] == after["covered_snapshot"] == resume_snapshot
            and self.sql(OptimizerSession.RECEIPTS) == [
                {"run_id": published["run_id"], "generation": after["generation"], "revision": after["revision"]}
            ],
            "The resumed optimizer did not publish from the reseeded checkpoint with its own receipt",
        )
        final, final_deleted = inventory(after)
        head_vectors = "artifacts/HeadIndex/vectors.bin"
        require(
            (after["native_builds"], after["native_adds"], after["native_deletes"]) == (0, 1, 2)
            and final["next_vid"] == manifest["next_vid"] + 1 and final_deleted == 2
            and sha(generation_path(compact) / head_vectors) == sha(generation_path(after) / head_vectors),
            "The next batch did not reuse the reseeded native heads with Add/Delete",
        )
        following, _ = self.mixed_query(after, after["covered_snapshot"], [0] * 8, 2, "check")
        require([hit["id"] for hit in following] == [128, 5002], "The next Add/Delete batch lost a visible row")
        self.report["cumulative_vid_reseed"] = {
            "source_batches": batch,
            "full": {
                "vids": before["next_vid"], "live_rows": len(before["rows"]), "physical_rows": physical_rows,
                "tombstones": tombstones, **full,
            },
            "overflow_snapshot": overflow,
            "mixed_snapshot": mixed_snapshot,
            "reseeded": {"vids": manifest["next_vid"], "tombstones": deleted, **compact},
            "next": {"vids": final["next_vid"], "tombstones": final_deleted, **after},
            "old_read_view_after_gc": True,
            "optimizer": {"failed": failed, "failed_build_gc": failed_gc, "published": published},
        }

    def verify_reseed_publication_and_budget(self):
        self.initialize()
        self.mutate(
            "reseed-budget-seed",
            "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL} FOR i IN range(100)]",
        )
        [head] = self.sql(self.advance(0, self.flush()))
        self.mutate(
            "reseed-before-ack",
            "[{'id':100,'embedding':[0.125,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]",
        )
        target = self.flush()
        self.crash(self.reseed(head["revision"], target), "dynamic_after_commit")
        committed = self.status()
        require(
            committed["generation"] != head["generation"]
            and (committed["revision"], committed["previous_cursor"], committed["applied_cursor"], committed["covered_snapshot"])
            == (head["revision"] + 1, head["applied_cursor"], target, target)
            and (committed["native_builds"], committed["native_adds"], committed["native_deletes"]) == (1, 0, 0)
            and not self.sql("SELECT * FROM ducklake_vortex_build_status('lake')"),
            "A committed reseed did not reopen as one generation/cursor tuple",
        )
        self.query(committed, 0, 2)
        for first, last in ((101, 701), (701, 1102)):
            self.mutate(
                f"reseed-budget-{first}",
                "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL} "
                f"FOR i IN range({first},{last})]",
            )
            target = self.flush()
        self.sql(self.reseed(committed["revision"], target), reject="Dynamic Vortex mutation budget exceeded")
        self.cleanup(0)
        require(self.status() == committed and self.snapshot() == target, "Reseeding bypassed the limit on the source delta")
        self.report["reseed_publication_and_budget"] = {
            "reopened_after_commit": committed, "rejected_adds": 1001, "rejected_snapshot": target,
        }

    def verify_serial_lire_reassign(self, placement="adjacent"):
        self.initialize()
        centroid = placement == "centroid"
        existing_secondary = placement == "existing-secondary"
        self.mutate(
            "seed",
            f"[{{'id':i,'embedding':[(i-{32 if centroid else 128})*8,0,0,0,0,0,0,0]::FLOAT[],"
            f"'category':'seed','payload':NULL}} FOR i IN range({65 if centroid else 256})]",
        )
        [initial] = self.sql(self.advance(0, self.flush()))

        def artifacts(head):
            return self.indexes / head["generation"] / "artifacts"

        heads, _, active = lire_layout(artifacts(initial))
        ordered = sorted(range(len(heads)), key=heads.__getitem__)
        hot = ordered[-1 if centroid else 0 if placement == "distant" else -2]
        neighbor = ordered[-1]
        bridge_y = {"secondary": 250, "distant": 10000, "centroid": 0.0052}.get(placement, 500)
        bridge_x = heads[hot] + 0.0048828125 if existing_secondary else heads[neighbor]
        offset = "" if centroid else "+(i%64)/8192"
        upper, lower = (0.0008, 0.01) if centroid else (500, 0)

        def cluster(start, count):
            return (
                f"[{{'id':i,'embedding':[{heads[hot]}{offset},CASE WHEN i%2=0 THEN {upper} ELSE {lower} END,"
                "0,0,0,0,0,0]::FLOAT[],'category':'cluster','payload':NULL} "
                f"FOR i IN range({start},{start + count})]"
            )

        bridge = (
            f"[{{'id':9000,'embedding':[{bridge_x},{bridge_y},0,0,0,0,0,0]::FLOAT[],"
            "'category':'bridge','payload':NULL}]"
        )
        self.mutate("warm", cluster(1000, 800) + " || " + bridge)
        [warm] = self.sql(self.advance(1, self.flush()))
        remaining = 1328 - lire_layout(artifacts(warm))[1][hot]
        require(0 < remaining < 1000, "Unexpected neighbor reassign fixture occupancy")
        self.mutate("fill", cluster(1800, remaining))
        [full] = self.sql(self.advance(2, self.flush()))
        require(lire_layout(artifacts(full))[1][hot] == 1328, "Target posting is short of the split threshold")
        query = [heads[neighbor], -100000, 0, 0, 0, 0, 0, 0] if existing_secondary else [heads[ordered[0]], 500, 0, 0, 0, 0, 0, 0]
        hits_before, _ = self.mixed_query(full, full["covered_snapshot"], query, 1, "bridge")
        self.mutate("split", cluster(4000, 1))
        target = self.flush()
        [split] = self.sql(self.advance(3, target, serial_lire=True))
        require(lire_layout(artifacts(split))[2] == active + 1, "Neighbor reassign fixture did not split")
        hits_after, routes = self.mixed_query(split, target, query, 1, "bridge")
        require(hits_before == hits_after and routes["ann_calls"] == 1, "Split failed to reroute the bridge VID")
        self.report.setdefault("serial_lire_reassign", {})[placement] = {
            "bridge_id": hits_after[0]["id"],
            "watermark": target,
        }

    def verify_seed_and_distance_boundaries(self):
        self.initialize()
        seed = "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL} FOR i IN range(100)]"
        self.mutate("seed", seed)
        snapshot = self.flush()
        rows = self.run(
            select(self.advance(0, snapshot)),
            select("SELECT count(*) AS rows FROM lake.items"),
            stage="posting-writer-start-failure",
        )
        require(rows == [{"rows": 100}] and snapshot == self.snapshot(), "Worker start failure changed business data")
        require(
            not self.sql(f"SELECT * FROM {META}.ducklake_vortex_dynamic_heads_v1"), "Worker failure published a head"
        )
        require(
            self.sql("SELECT state FROM ducklake_vortex_build_status('lake')") == [{"state": "abandoned"}],
            "Worker failure did not abandon its candidate",
        )
        self.cleanup(0)
        require(not list(self.indexes.iterdir()), "Worker failure left a candidate after build GC")
        first = self.sql(self.advance(0, snapshot))[0]
        require(
            first["revision"] == first["native_builds"] == 1 and first["covered_snapshot"] == snapshot,
            "Could not seed routing heads at the same snapshot after worker failure",
        )
        self.report["posting_writer_start_failure"] = {
            "sql_session_continued": True,
            "candidate_collected": True,
            "retried_snapshot": snapshot,
        }
        ties = self.query(first, 1e10, 3)
        require({float32(hit["distance"]) for hit in ties} == {float32(1e20)}, "Float32 tie distance changed")
        self.report["float32_boundary_tie"] = {
            "center": 1e10,
            "hits": len(ties),
            "distance": float32(1e20),
        }

        added = "[{'id':1000,'embedding':[1e19,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]"
        self.mutate("far-append", added)
        snapshot = self.flush()
        second = self.sql(self.advance(first["revision"], snapshot))[0]
        require(
            second == self.status()
            and second["revision"] == 2
            and second["previous_cursor"] == first["applied_cursor"]
            and second["covered_snapshot"] == snapshot
            and (second["native_builds"], second["native_adds"], second["native_deletes"]) == (0, 1, 0),
            "Far vector was not published with native Add",
        )

        same = self.query(second, 1e19, 1)[0]
        far = self.query(second, 2e19, 1)[0]
        require(same["id"] == far["id"] == 1000 and same["distance"] == 0, "Far vector did not survive routing")
        self.sql(
            f"SELECT * FROM ducklake_vortex_dynamic_search({self.target},{snapshot}::UBIGINT,"
            f"{[2e19] + [0] * 7}::FLOAT[],2::UBIGINT)",
            reject="Dynamic Vortex returned an incomplete ANN result",
        )
        self.report["routing_distance_overflow"] = {
            "hit_id": far["id"],
            "distance_at_1e19": same["distance"],
            "distance_at_2e19": far["distance"],
        }

    def verify_replacement_capacity(self):
        tables = ["items", *(f"items_{i:02}" for i in range(1, 16))]
        self.initialize(tables)
        seed = "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL} " "FOR i IN range(100)]"
        for table in tables[:-1]:
            self.use_table(table)
            self.mutate("seed", seed)
            first = self.sql(self.advance(0, self.flush()))[0]
            require(first["revision"] == 1 and first["native_builds"] == 1, f"Could not seed {table}")

        budget_error = "candidate and generation budget exceeded"
        self.use_table(tables[-1])
        self.mutate("seed", seed)
        self.sql(self.advance(0, self.flush()), reject=budget_error)

        added = "[{'id':1000,'embedding':[-1,0,0,0,0,0,0,0]::FLOAT[],'category':NULL,'payload':NULL}]"
        self.use_table(tables[0])
        old = self.status()
        self.mutate("add", added)
        target = self.flush()
        replacement = self.sql(self.advance(1, target))[0]
        require(
            self.status() == replacement
            and replacement["generation"] != old["generation"]
            and replacement["previous_cursor"] == old["covered_snapshot"]
            and replacement["covered_snapshot"] == target,
            "Spare slot was not usable",
        )
        require(
            replacement["revision"] == 2 and replacement["native_builds"] == 0 and replacement["native_adds"] == 1,
            "Replacement at the live-head limit was not incremental",
        )
        occupied = self.sql(
            f"SELECT state,count(*) AS n FROM {META}.ducklake_vortex_generations_v1 GROUP BY state ORDER BY state"
        )
        require(occupied == [{"state": "active", "n": 15}, {"state": "retired", "n": 1}], "Generation budget changed")

        self.use_table(tables[1])
        self.mutate("add", added)
        target = self.flush()
        self.sql(self.advance(1, target), reject=budget_error)
        require(self.collect_generations()["collected_generations"] == 1, "Could not reclaim the replacement slot")
        require(not (self.indexes / old["generation"]).exists(), "Retired checkpoint still occupies the slot")
        reused = self.sql(self.advance(1, target))[0]
        require(
            self.status() == reused
            and reused["revision"] == 2
            and reused["native_adds"] == 1
            and reused["covered_snapshot"] == target,
            "Slot was not reusable",
        )
        self.query(reused, -1, 1)
        require(not self.sql("SELECT * FROM ducklake_vortex_build_status('lake')"), "Completed builds accumulated")

        require(self.collect_generations()["collected_generations"] == 1, "Expected one free replacement slot")
        self.use_table(tables[0])
        self.sql(self.enable_background())
        for start in (1001, 1003):
            self.mutate(
                f"capacity-backlog-{start}",
                "[{'id':i,'embedding':[i,0,0,0,0,0,0,0]::FLOAT[],'category':'A','payload':NULL} "
                f"FOR i IN range({start},{start+2})]",
            )
            if start == 1001:
                self.flush()
        before_flush = self.snapshot()
        with OptimizerSession(self) as worker:
            worker.request("resume-optimizer")
            task = worker.wait("published", 3)
            require(task["run_count"] == 1, "An unbudgeted flush and advance used more than one run")
        combined = self.status()
        require(
            combined["revision"] == 3 and combined["covered_snapshot"] > before_flush
            and (combined["native_builds"], combined["native_adds"], combined["native_deletes"]) == (0, 4, 0),
            "The last free generation slot did not cover both F and due T",
        )
        self.report["replacement_capacity"] = {
            "active_heads": 15,
            "peak_generations": 16,
            "incremental_publications": 2,
            "generation_gc_released_slot": True,
            "combined_unbudgeted_adds": combined["native_adds"],
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--driver", type=Path, required=True)
    parser.add_argument("--static-driver", type=Path, help="The linked driver built with the dynamic provider disabled")
    parser.add_argument("--sdk", type=Path, required=True)
    parser.add_argument("--posting-probe", type=Path, required=True, help="The R7 SPFresh read-only posting probe")
    parser.add_argument("--cpus", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    affinity = os.sched_getaffinity(0)
    cpus = {int(cpu) for cpu in args.cpus.split(",")}
    require(cpus and cpus <= affinity, "Requested CPU set is unavailable")
    root = args.output_dir.resolve()
    root.mkdir(mode=0o700)
    threads = {key: os.environ.get(key) for key in THREAD_ENV}
    report = {
        "status": "running",
        "affinity": sorted(cpus),
        "threads": threads,
        "driver_sha256": sha(args.driver),
        "crashes": [],
        "rejections": [],
        "queries": [],
        "build_gc": [],
        "generation_gc": [],
    }
    try:
        os.sched_setaffinity(0, cpus)
        driver = [str(args.driver.resolve())]
        report["sdk_worktree_export"] = verify_sdk_export(args.sdk.resolve(), root)
        report["serial_lire_queue_budget"] = verify_serial_lire_queue_budget(args.driver.resolve(), root)
        Fixture(driver, root, report).verify()
        for name, verify in (
            ("posting-coverage", Fixture.verify_seed_posting_coverage),
            ("seed-and-distance-boundaries", Fixture.verify_seed_and_distance_boundaries),
            ("replacement-capacity", Fixture.verify_replacement_capacity),
            ("serial-lire", Fixture.verify_serial_lire),
            ("serial-lire-merge", lambda fixture: fixture.verify_serial_lire_merge(args.posting_probe.resolve(strict=True))),
            ("serial-lire-merge-replicas", lambda fixture: fixture.verify_serial_lire_merge_replicas(args.posting_probe.resolve(strict=True))),
            ("serial-lire-merge-split", lambda fixture: fixture.verify_serial_lire_merge_split(args.posting_probe.resolve(strict=True))),
            ("serial-lire-budget-recovery", lambda fixture: fixture.verify_serial_lire_budget_recovery(args.posting_probe.resolve(strict=True))),
            ("cumulative-vid-reseed", Fixture.verify_cumulative_vid_reseed),
            ("reseed-publication-budget", Fixture.verify_reseed_publication_and_budget),
            ("serial-lire-adjacent", Fixture.verify_serial_lire_reassign),
            ("serial-lire-secondary", lambda fixture: fixture.verify_serial_lire_reassign("secondary")),
            ("serial-lire-distant", lambda fixture: fixture.verify_serial_lire_reassign("distant")),
            ("serial-lire-centroid", lambda fixture: fixture.verify_serial_lire_reassign("centroid")),
            ("serial-lire-existing-secondary", lambda fixture: fixture.verify_serial_lire_reassign("existing-secondary")),
            ("mixed-read-view", Fixture.verify_mixed_read_view),
            ("background-advance", Fixture.verify_background_advance),
            ("background-static-coexistence", Fixture.verify_background_static_coexistence),
            ("background-native-cleanup", Fixture.verify_background_native_cleanup),
            ("background-alias-source-gc", lambda fixture: fixture.verify_background_native_cleanup(source_gc=True)),
            ("background-alias-control", Fixture.verify_background_alias_control),
            ("background-budget-inline", Fixture.verify_background_budget),
            ("background-budget-flush-due", lambda fixture: fixture.verify_background_budget(flush_due=True)),
            ("background-split-additions", Fixture.verify_background_mutation_split),
            ("background-split-replacements", lambda fixture: fixture.verify_background_mutation_split(replace=True)),
            ("background-uncovered-deletion", Fixture.verify_background_uncovered_deletion),
            ("background-flushed-deletions", Fixture.verify_background_flushed_deletions),
            ("background-cancel", Fixture.verify_background_cancel),
            ("background-reseed-supersedes", Fixture.verify_background_reseed_supersedes),
            ("background-before-commit", lambda fixture: fixture.verify_background_crash("dynamic_before_commit", False)),
            ("background-after-commit", lambda fixture: fixture.verify_background_crash("dynamic_after_commit", True)),
            ("reseed-after-worker-before-commit", lambda fixture: fixture.verify_background_reseed_crash(False)),
            ("reseed-after-worker-after-commit", lambda fixture: fixture.verify_background_reseed_crash(True)),
        ):
            fixture = root / name
            fixture.mkdir(mode=0o700)
            verify(Fixture(driver, fixture, report))
        if args.static_driver:
            fixture = root / "static-provider-policy"
            fixture.mkdir(mode=0o700)
            Fixture(driver, fixture, report).verify_static_provider_policy(args.static_driver.resolve(strict=True))
        require(threads == {key: os.environ.get(key) for key in THREAD_ENV}, "Thread environment changed")
        report["status"] = "passed"
    except BaseException as error:
        report.update(status="failed", error=str(error))
        raise
    finally:
        os.sched_setaffinity(0, affinity)
        (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"status": report["status"], "queries": len(report["queries"]), "crashes": report["crashes"]}))


if __name__ == "__main__":
    main()
