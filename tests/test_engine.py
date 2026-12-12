import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/release/breakwater"
sys.path.insert(0, str(ROOT / "tools"))
from reference import reference
from restart_demo import verify_restart


def command(*args, check=True):
    return subprocess.run([BIN, *map(str, args)], capture_output=True, text=True, check=check, timeout=30)


def query(path, *args):
    return json.loads(command("query", path, *args).stdout)


class EngineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name)
        cls.data = cls.root / "shipment events.parquet"
        command("generate", cls.data, "--rows", 131091, "--row-group-size", 16384)
        cls.expected = reference(cls.data, "region_id", "amount_cents", 1)["groups"]

    def test_worker_counts_and_partial_final_partition(self):
        for workers in (1, 3, 20):
            with self.subTest(workers=workers):
                result = query(self.data, "--workers", workers)
                self.assertEqual(result["groups"], self.expected)
                self.assertEqual(result["stats"]["workers_started"], min(workers, 9))
                self.assertEqual(result["stats"]["committed_partitions"], 9)
                self.assertEqual(result["stats"]["input_rows"], 131091)

    def test_replayed_process_death_and_duplicate_delivery(self):
        for seed in (0, 1, 7, 42, 1000, 2**64 - 1):
            with self.subTest(seed=seed):
                reports = []
                cuts = []
                for workers in (1, 3):
                    trace = self.root / f"replay-{seed}-{workers}.jsonl"
                    report = query(self.data, "--workers", workers, "--fail-seed", seed,
                                   "--duplicate-results", "--trace", trace)
                    reports.append(report)
                    self.assertEqual(report["groups"], self.expected)
                    stats = report["stats"]
                    self.assertEqual((stats["retries"], stats["faults_injected"], stats["worker_losses"]), (1, 1, 1))
                    self.assertEqual(stats["ignored_results"], 9)
                    self.assertEqual(stats["attempts"], 10)
                    events = [json.loads(line) for line in trace.read_text().splitlines()]
                    kill, = [e for e in events if e["event"] == "worker_killed"]
                    cuts.append((kill["partition"], kill["rows"]))
                    commits = [e for e in events if e["event"] == "committed"]
                    self.assertCountEqual([e["partition"] for e in commits], range(9))
                    retry, = [e for e in commits if e["partition"] == kill["partition"]]
                    self.assertEqual(retry["attempt"], 2)
                    self.assertNotEqual(retry["worker"], kill["worker"])
                self.assertEqual(reports[0]["fault_plan"], reports[1]["fault_plan"])
                self.assertEqual(cuts[0], cuts[1])

    def test_retry_exhaustion_produces_no_result(self):
        trace = self.root / "exhausted.jsonl"
        failed = command("query", self.data, "--fail-seed", 25, "--max-attempts", 1, "--trace", trace, check=False)
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(failed.stdout, "")
        self.assertIn("exhausted", failed.stderr)
        self.assertEqual(json.loads(trace.read_text().splitlines()[-1])["event"], "query_failed")

    def test_nulls_wide_sums_and_projected_column_order(self):
        path = self.root / "wide.parquet"
        with duckdb.connect() as db:
            db.execute('CREATE TABLE t (amount BIGINT, unused DOUBLE, "group ""name" VARCHAR, small SMALLINT)')
            largest = 2**63 - 1
            db.executemany("INSERT INTO t VALUES (?, 1, ?, ?)", [
                (largest, "Québec", 7), (largest, "Québec", 7), (largest, "Québec", 7),
                (None, "missing", -1), (None, None, None), (-5, None, None),
                (-2**63, "negative", 3), (-2**63, "negative", 3),
            ])
            db.table("t").write_parquet(str(path), compression="zstd")
        for key, value in [('group "name', "amount"), ("small", "small"), ("small", "amount")]:
            with self.subTest(key=key, value=value):
                checkpoint = self.root / f"wide-{key}-{value}.sqlite"
                args = ["--group-by", key, "--sum", value, "--checkpoint", checkpoint]
                got = query(path, *args, "--fail-seed", 9)
                self.assertEqual(got["groups"], reference(path, key, value, 2)["groups"])
                self.assertEqual(query(path, *args)["groups"], got["groups"])

    def test_empty_parquet_and_missing_columns(self):
        empty = self.root / "empty.parquet"
        command("generate", empty, "--rows", 0)
        checkpoint = self.root / "empty.checkpoint"
        report = query(empty, "--checkpoint", checkpoint, "--fail-seed", 7)
        self.assertEqual(report["groups"], reference(empty, "region_id", "amount_cents", 1)["groups"])
        self.assertIsNone(report["fault_plan"])
        self.assertEqual(query(empty, "--checkpoint", checkpoint)["stats"]["attempts"], 0)
        failed = command("query", empty, "--group-by", "absent", check=False)
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(failed.stdout, "")
        self.assertIn("absent", failed.stderr)

    def test_killed_coordinator_resumes_only_missing_partitions(self):
        out = self.root / "restart"
        out.mkdir()
        data = out / "restart.parquet"
        command("generate", data, "--rows", 1000000, "--row-group-size", 4096)
        receipt = verify_restart(data, out, 12)
        self.assertEqual(receipt["rows"], 1000000)
        self.assertTrue(receipt["partition_sets_disjoint_and_complete"])

    def test_checkpoint_ownership_identity_and_duplicate_results(self):
        data = self.root / "identity.parquet"
        shutil.copyfile(self.data, data)
        checkpoint = self.root / "identity.sqlite"
        first = query(data, "--checkpoint", checkpoint, "--fail-seed", 7, "--duplicate-results")
        self.assertEqual(first["groups"], self.expected)
        self.assertEqual(first["stats"]["ignored_results"], 9)
        other_query = command("query", data, "--checkpoint", checkpoint, "--sum", "region_id", check=False)
        self.assertIn("different input or query", other_query.stderr)
        db = sqlite3.connect(checkpoint)
        try:
            db.execute("BEGIN EXCLUSIVE")
            locked = command("query", data, "--checkpoint", checkpoint, check=False)
            self.assertNotEqual(locked.returncode, 0)
            self.assertIn("locked", locked.stderr)
        finally:
            db.close()
        cached = query(data, "--checkpoint", checkpoint, "--workers", 1, "--fail-seed", 7)
        self.assertEqual(cached["groups"], self.expected)
        self.assertIsNone(cached["fault_plan"])
        self.assertEqual(cached["stats"]["workers_started"], 0)
        self.assertEqual(cached["stats"]["restored_partitions"], 9)
        replacement = self.root / "replacement.parquet"
        shutil.copyfile(self.data, replacement)
        replacement.replace(data)
        changed = command("query", data, "--checkpoint", checkpoint, check=False)
        self.assertNotEqual(changed.returncode, 0)
        self.assertIn("different input or query", changed.stderr)

    def test_checkpoint_refuses_unrelated_database(self):
        path = self.root / "unrelated.sqlite"
        db = sqlite3.connect(path)
        try:
            db.execute("CREATE TABLE keep (value INTEGER)")
            db.execute("INSERT INTO keep VALUES (21)")
            db.commit()
            failed = command("query", self.data, "--checkpoint", path, check=False)
            self.assertNotEqual(failed.returncode, 0)
            self.assertIn("not a Breakwater checkpoint", failed.stderr)
            self.assertEqual(db.execute("SELECT * FROM keep").fetchall(), [(21,)])
            self.assertEqual(db.execute("SELECT name FROM sqlite_schema").fetchall(), [("keep",)])
        finally:
            db.close()

    def test_invalid_input_and_unsupported_types(self):
        invalid = self.root / "bad.parquet"
        invalid.write_bytes(b"not a parquet footer")
        failed = command("query", invalid, check=False)
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(failed.stdout, "")
        path = self.root / "float.parquet"
        with duckdb.connect() as db:
            db.sql("SELECT 1 AS region_id, 0.5::DOUBLE AS amount_cents").write_parquet(str(path))
        failed = command("query", path, check=False)
        self.assertNotEqual(failed.returncode, 0)
        self.assertIn("unsupported sum type", failed.stderr)

    def test_page_read_error_after_a_commit_never_emits_a_partial_answer(self):
        path = self.root / "damaged-page.parquet"
        with duckdb.connect() as db:
            offset, = db.execute("""
                SELECT data_page_offset FROM parquet_metadata(?)
                WHERE row_group_id = 1 AND path_in_schema = 'region_id'
            """, [str(self.data)]).fetchone()
        data = bytearray(self.data.read_bytes())
        data[offset:offset + 16] = bytes(16)
        path.write_bytes(data)
        trace = self.root / "damaged-page.jsonl"
        failed = command("query", path, "--workers", 1, "--trace", trace, check=False)
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(failed.stdout, "")
        events = [json.loads(line) for line in trace.read_text().splitlines()]
        self.assertEqual([e["partition"] for e in events if e["event"] == "committed"], [0])
        self.assertEqual(events[-1]["event"], "query_failed")

    def test_concurrent_fixture_publication_and_trace_protect_existing_files(self):
        dest = self.root / "race.parquet"
        def generate(seed):
            return command("generate", dest, "--rows", 128, "--seed", seed, check=False).returncode
        with ThreadPoolExecutor(max_workers=2) as pool:
            codes = list(pool.map(generate, [1, 2]))
        self.assertEqual(sum(code == 0 for code in codes), 1)
        existing = dest.read_bytes()
        self.assertEqual(query(dest)["stats"]["input_rows"], 128)
        failed = command("query", self.data, "--trace", dest, check=False)
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(dest.read_bytes(), existing)
