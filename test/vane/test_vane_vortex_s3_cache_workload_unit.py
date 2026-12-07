#!/usr/bin/env python3
"""Offline tests for the cache workload's input identity, ranking and measurement math."""

import copy
import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_cache_workload as w
from vortex_remote_backend import ContractError


class WorkloadTests(unittest.TestCase):
    def test_fvecs_requires_exact_size_sha_and_dimensions(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / w.BASE_FILE
            data = w.FVECS_ROW.pack(w.DIMENSION, *range(w.DIMENSION))
            path.write_bytes(data)
            with patch.dict(w.FILE_SHA256, {path.name: hashlib.sha256(data).hexdigest()}):
                self.assertEqual(w.read_fvecs(path, 1), [list(range(w.DIMENSION))])
                path.write_bytes(data + b"extra")
                with self.assertRaisesRegex(ContractError, "SIFT_INPUT_IDENTITY"):
                    w.read_fvecs(path, 1)
            invalid = w.FVECS_ROW.pack(w.DIMENSION - 1, *range(w.DIMENSION))
            path.write_bytes(invalid)
            with patch.dict(w.FILE_SHA256, {path.name: hashlib.sha256(invalid).hexdigest()}):
                with self.assertRaisesRegex(ContractError, "SIFT_VECTOR_FORMAT"):
                    w.read_fvecs(path, 1)

    def test_native_fingerprint_hashes_bytes_and_size(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "artifact"
            path.write_bytes(b"fixed fixture")
            self.assertEqual(w.file_fingerprint(path), {
                "sha256": hashlib.sha256(b"fixed fixture").hexdigest(), "bytes": 13,
            })
            path.write_bytes(b"other fixture")
            self.assertNotEqual(w.file_fingerprint(path)["sha256"], hashlib.sha256(b"fixed fixture").hexdigest())

    def test_layout_and_query_mix_are_fixed(self):
        vector = [0.0] * w.DIMENSION
        rows, routes, order = w.make_rows([vector] * w.BASE_ROWS)
        self.assertEqual(len(set(order)), w.BASE_ROWS)
        self.assertEqual([routes[row_id] for row_id in order].count("B"), w.B_ROWS)
        self.assertEqual([routes[row_id] for row_id in order][-w.T_ROWS:], ["T"] * w.T_ROWS)
        self.assertEqual(order, w.make_rows([vector] * w.BASE_ROWS)[2])
        self.assertEqual(set(row["category"] for row in rows.values()), {f"c{i}" for i in range(w.CATEGORIES)})
        queries = w.make_queries([vector] * w.QUERY_ROWS, 8)
        self.assertEqual([query.number for query in queries], list(range(8)))
        self.assertEqual([query.category for query in queries], [None, "c0", None, "c1", None, "c2", None, "c3"])

    def fixture(self):
        rows, routes = {}, {}
        for i in range(11):
            # Nine strictly nearer rows, with two tied at rank ten.
            value = float(min(i, 9))
            rows[i] = {"id": i, "embedding": [value] + [0.0] * (w.DIMENSION - 1), "category": "c0", "payload": str(i)}
            routes[i] = "F" if i == 1 else "T" if i == 2 else "B"
        query = w.Query(0, [0.0] * w.DIMENSION, "c0")
        oracle = w.oracle_for(query, rows, routes)
        identity = {"snapshot_id": 7, "index_revision": 1, "ducklake_table_id": 2, "ducklake_data_file_id": 3}
        hits = [dict(rows[i], distance=w.score(rows[i]["embedding"], query.point)) for i in (*range(9), 10)]
        result = {
            "hits": hits,
            "diagnostics": json.dumps({
                **identity,
                "routes": {
                    "b_eligible_rows": 9, "f_files": 1, "f_visible_rows": w.F_ROWS,
                    "f_eligible_rows": 1, "t_visible_rows": w.T_ROWS, "t_eligible_rows": 1,
                    "b_ranked_rows": 8, "f_ranked_rows": 1, "t_ranked_rows": 1,
                },
            }),
        }
        return rows, routes, query, oracle, identity, result

    def test_recall_accepts_a_cutoff_tie_but_checks_visible_data_and_routes(self):
        rows, routes, query, oracle, identity, result = self.fixture()
        quality = w.validate_result(result, query, oracle, rows, routes, identity)
        self.assertEqual(quality["recall_at_10"], 1.0)
        self.assertEqual(quality["cutoff_ties"], 2)
        wrong = copy.deepcopy(result)
        wrong["hits"][0]["payload"] = "wrong"
        with self.assertRaisesRegex(ContractError, "WORKLOAD_WRONG_VISIBLE_DATA"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)
        wrong = copy.deepcopy(result)
        wrong["hits"][1]["distance"] += 9
        with self.assertRaisesRegex(ContractError, "WORKLOAD_DISTANCE_MISMATCH"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)
        wrong = copy.deepcopy(result)
        wrong["hits"][1] = wrong["hits"][0]
        with self.assertRaisesRegex(ContractError, "WORKLOAD_INVALID_HIT"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)
        wrong = copy.deepcopy(result)
        diag = json.loads(wrong["diagnostics"])
        diag["routes"]["t_ranked_rows"] = 0
        wrong["diagnostics"] = json.dumps(diag)
        with self.assertRaisesRegex(ContractError, "WORKLOAD_ROUTE_MISMATCH"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)
        wrong = copy.deepcopy(result)
        diag = json.loads(wrong["diagnostics"])
        diag["snapshot_id"] += 1
        wrong["diagnostics"] = json.dumps(diag)
        with self.assertRaisesRegex(ContractError, "WORKLOAD_READVIEW_CHANGED"):
            w.validate_result(wrong, query, oracle, rows, routes, identity)

    def test_nearest_rank_and_serial_qps_use_raw_nanoseconds(self):
        self.assertEqual(w.nearest_rank(list(range(1, 101)), 99), 99)
        self.assertEqual(w.nearest_rank([1, 2, 3, 4], 95), 4)
        sample = lambda ns, gets, size: {"latency_ns": ns, "s3_range_gets": gets, "s3_bytes": size}
        stats = w.summarize([sample(1_000_000, 2, 50), sample(3_000_000, 3, 100)])
        self.assertEqual(stats["p50_ms"], 1.0)
        self.assertEqual(stats["p95_ms"], 3.0)
        self.assertEqual(stats["p99_ms"], 3.0)
        self.assertEqual(stats["serial_service_qps"], 500.0)
        self.assertEqual(stats["s3_range_gets"], 5)
        self.assertEqual(stats["s3_bytes"], 150)

    def test_summary_counts_every_recall_and_physical_tier_failure(self):
        sample = {"latency_ns": 1_000_000, "s3_range_gets": 0, "s3_bytes": 0}
        pairs = [
            {"group": "unfiltered", "quality": {"recall_at_10": 1.0},
             "tier_proof": {"passed": True}, **dict.fromkeys(w.PHASES, sample)},
            {"group": "filtered", "quality": {"recall_at_10": 0.7},
             "tier_proof": {"passed": False}, **dict.fromkeys(w.PHASES, sample)},
        ]
        summary = w.summarize_pairs(pairs)
        self.assertEqual(summary["all"]["quality"]["below_0_8"], 1)
        self.assertEqual(summary["all"]["physical_tier_proof"], {"passed": 1, "failed": 1})
        self.assertEqual(summary["all"]["phases"]["cold"]["queries"], 2)
        self.assertEqual(summary["filtered"]["quality"]["minimum_recall_at_10"], 0.7)

    def test_measurement_counts_only_this_query_and_exact_object_versions(self):
        workload = object.__new__(w.Workload)
        workload.deadline = 100
        workload.store = Mock()
        workload.store.ranges = [("old", "v", 0, 99)]
        workload.object_roles = {("source", "v1"): "source", ("index", "v2"): "index"}
        query = w.Query(0, [0.0] * w.DIMENSION, None)

        def sql(_):
            workload.store.ranges.extend([("source", "v1", 0, 12), ("index", "v2", 4, 8)])
            return '{"hits":[],"diagnostics":"{}"}'

        with patch.object(w, "monotonic", return_value=1), patch.object(w, "perf_counter_ns", side_effect=(10, 100)):
            _, sample = workload.measure(sql, query)
        self.assertEqual(sample["latency_ns"], 90)
        self.assertEqual(sample["s3_range_gets"], 2)
        self.assertEqual(sample["s3_bytes"], 20)
        self.assertEqual(sample["by_role"]["index"], {"requests": 1, "bytes": 8})

    def test_invalid_minio_session_budget_is_rejected_before_client_creation(self):
        from test_vane_vortex_s3_qualification import minio_broker
        for seconds in (899, 3601, True):
            with self.assertRaisesRegex(ContractError, "BAD_MINIO_SESSION_DURATION"):
                minio_broker(Mock(), Mock(), duration_seconds=seconds)


if __name__ == "__main__":
    unittest.main()
