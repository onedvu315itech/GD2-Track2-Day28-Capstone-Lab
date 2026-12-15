"""Unit tests for Checkpoint 2 deterministic seed generator and Postgres seeder."""

from __future__ import annotations

import contextlib
import csv
import importlib.util
import io
import json
import re
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import ModuleType

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"


def load_script_module(name: str, filename: str) -> ModuleType:
    path = SCRIPTS_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


gen_mod = load_script_module("generate_data_mod", "generate-data.py")
seed_mod = load_script_module("seed_db_mod", "seed-db.py")

ISO_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
DOC_ID_RE = re.compile(r"^DOC-[A-Z]+-\d{2}$")

SEGMENT_CAPS = {
    "sme": 400_000_000,
    "mid": 2_000_000_000,
    "enterprise": 10_000_000_000,
}


def read_csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames is not None
        return list(reader.fieldnames), list(reader)


class TestGenerateDataDeterminism(unittest.TestCase):
    def test_same_seed_byte_identical_and_different_seed_differs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            dir_a = tmp_path / "run_a"
            docs_a = tmp_path / "docs_a.json"
            dir_b = tmp_path / "run_b"
            docs_b = tmp_path / "docs_b.json"
            dir_c = tmp_path / "run_c"
            docs_c = tmp_path / "docs_c.json"

            proc_a = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "generate-data.py"),
                    "--seed",
                    "42",
                    "--output-dir",
                    str(dir_a),
                    "--docs-file",
                    str(docs_a),
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(proc_a.returncode, 0, proc_a.stderr)
            out_a = json.loads(proc_a.stdout)

            proc_b = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "generate-data.py"),
                    "--seed",
                    "42",
                    "--output-dir",
                    str(dir_b),
                    "--docs-file",
                    str(docs_b),
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(proc_b.returncode, 0, proc_b.stderr)
            out_b = json.loads(proc_b.stdout)

            proc_c = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "generate-data.py"),
                    "--seed",
                    "99",
                    "--output-dir",
                    str(dir_c),
                    "--docs-file",
                    str(docs_c),
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(proc_c.returncode, 0, proc_c.stderr)
            out_c = json.loads(proc_c.stdout)

            expected_files = {
                "accounts.csv",
                "orders.csv",
                "credit_requests.csv",
                "documents.json",
            }
            self.assertEqual(set(out_a["checksums"].keys()), expected_files)
            self.assertEqual(out_a["checksums"], out_b["checksums"])

            # Verify raw bytes are strictly identical and use LF only (no CR).
            for rel_a, rel_b in (
                (dir_a / "accounts.csv", dir_b / "accounts.csv"),
                (dir_a / "orders.csv", dir_b / "orders.csv"),
                (dir_a / "credit_requests.csv", dir_b / "credit_requests.csv"),
                (docs_a, docs_b),
            ):
                raw_a = rel_a.read_bytes()
                raw_b = rel_b.read_bytes()
                self.assertEqual(raw_a, raw_b)
                self.assertNotIn(b"\r", raw_a, f"{rel_a.name} must use LF line endings only")

            # Seed 99 must produce different SHA-256 checksums for all 4 files.
            for fname in expected_files:
                self.assertNotEqual(
                    out_a["checksums"][fname],
                    out_c["checksums"][fname],
                    f"{fname} checksum should differ between --seed 42 and --seed 99",
                )


class TestGenerateDataSchemaAndConstraints(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        cls.out_dir = Path(cls._tmp.name) / "seed"
        cls.docs_file = Path(cls._tmp.name) / "documents.json"
        cls.result = gen_mod.generate_all(
            seed=42,
            output_dir=cls.out_dir,
            docs_file=cls.docs_file,
        )
        cls.acc_cols, cls.accounts = read_csv_rows(cls.out_dir / "accounts.csv")
        cls.ord_cols, cls.orders = read_csv_rows(cls.out_dir / "orders.csv")
        cls.cr_cols, cls.credit_requests = read_csv_rows(cls.out_dir / "credit_requests.csv")
        cls.documents = json.loads(cls.docs_file.read_text(encoding="utf-8"))

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmp.cleanup()

    def test_counts_and_headers(self) -> None:
        self.assertEqual(len(self.accounts), 200)
        self.assertEqual(len(self.orders), 2000)
        self.assertEqual(len(self.credit_requests), 300)
        self.assertGreaterEqual(len(self.documents), 40)
        self.assertEqual(len(self.documents), 42)

        self.assertEqual(
            self.acc_cols,
            ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"],
        )
        self.assertEqual(
            self.ord_cols,
            ["id", "account_id", "amount_vnd", "status", "updated_at"],
        )
        self.assertEqual(
            self.cr_cols,
            [
                "id",
                "account_id",
                "requested_vnd",
                "reason",
                "status",
                "idempotency_key",
                "updated_at",
            ],
        )

    def test_accounts_constraints(self) -> None:
        ids = [row["id"] for row in self.accounts]
        self.assertEqual(len(set(ids)), 200)
        self.assertEqual(ids[0], "C-1001")
        self.assertEqual(ids[-1], "C-1200")

        names = [row["display_name"] for row in self.accounts]
        self.assertEqual(len(set(names)), 200)

        regions_seen: set[str] = set()
        segments_seen: set[str] = set()
        statuses_seen: set[str] = set()

        for row in self.accounts:
            self.assertTrue(row["display_name"].strip())
            self.assertIn(row["region"], gen_mod.REGIONS)
            self.assertIn(row["segment"], SEGMENT_CAPS)
            self.assertIn(row["status"], ("active", "paused", "pending"))

            credit_vnd = int(row["credit_vnd"])
            self.assertGreaterEqual(credit_vnd, 10_000_000)
            self.assertLessEqual(credit_vnd, SEGMENT_CAPS[row["segment"]])
            self.assertEqual(credit_vnd % 1_000_000, 0)

            self.assertRegex(row["updated_at"], ISO_UTC_RE)
            datetime.fromisoformat(row["updated_at"].replace("Z", "+00:00"))

            regions_seen.add(row["region"])
            segments_seen.add(row["segment"])
            statuses_seen.add(row["status"])

        self.assertEqual(len(regions_seen), 8)
        self.assertEqual(segments_seen, {"sme", "mid", "enterprise"})
        self.assertEqual(statuses_seen, {"active", "paused", "pending"})

    def test_orders_constraints_and_active_account_coverage(self) -> None:
        account_ids = {row["id"] for row in self.accounts}
        active_ids = {row["id"] for row in self.accounts if row["status"] == "active"}
        order_ids = [row["id"] for row in self.orders]
        self.assertEqual(len(set(order_ids)), 2000)
        self.assertEqual(order_ids[0], "O-10001")
        self.assertEqual(order_ids[-1], "O-12000")

        orders_per_account: dict[str, int] = {}
        statuses_seen: set[str] = set()

        for row in self.orders:
            self.assertIn(row["account_id"], account_ids)
            amount_vnd = int(row["amount_vnd"])
            self.assertGreaterEqual(amount_vnd, 1_000_000)
            self.assertEqual(amount_vnd % 1_000_000, 0)
            self.assertIn(row["status"], ("draft", "confirmed", "paid"))
            self.assertRegex(row["updated_at"], ISO_UTC_RE)
            datetime.fromisoformat(row["updated_at"].replace("Z", "+00:00"))

            orders_per_account[row["account_id"]] = orders_per_account.get(row["account_id"], 0) + 1
            statuses_seen.add(row["status"])

        self.assertEqual(statuses_seen, {"draft", "confirmed", "paid"})
        for active_id in active_ids:
            self.assertGreaterEqual(
                orders_per_account.get(active_id, 0),
                1,
                f"Active account {active_id} should have at least one order",
            )

    def test_credit_requests_constraints(self) -> None:
        account_by_id = {row["id"]: row for row in self.accounts}
        req_ids = [row["id"] for row in self.credit_requests]
        self.assertEqual(len(set(req_ids)), 300)
        self.assertEqual(req_ids[0], "R-10001")
        self.assertEqual(req_ids[-1], "R-10300")

        idem_keys: list[str] = []
        statuses_seen: set[str] = set()

        for row in self.credit_requests:
            self.assertIn(row["account_id"], account_by_id)
            segment = account_by_id[row["account_id"]]["segment"]
            requested_vnd = int(row["requested_vnd"])
            self.assertGreater(requested_vnd, 0)
            self.assertEqual(requested_vnd % 1_000_000, 0)
            self.assertLessEqual(requested_vnd, SEGMENT_CAPS[segment])

            self.assertTrue(row["reason"].strip())
            self.assertIn(row["status"], ("submitted", "approved", "rejected"))

            key = row["idempotency_key"]
            self.assertGreaterEqual(len(key), 8)
            self.assertLessEqual(len(key), 80)
            self.assertGreaterEqual(len(key), 16)
            self.assertLessEqual(len(key), 40)
            idem_keys.append(key)

            self.assertRegex(row["updated_at"], ISO_UTC_RE)
            datetime.fromisoformat(row["updated_at"].replace("Z", "+00:00"))
            statuses_seen.add(row["status"])

        self.assertEqual(len(set(idem_keys)), 300)
        self.assertEqual(statuses_seen, {"submitted", "approved", "rejected"})

    def test_policy_documents_coverage_rbac_and_prompt_injection_trap(self) -> None:
        valid_categories = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
        valid_roles = {"viewer", "analyst", "admin"}

        doc_ids: list[str] = []
        role_counts = {"viewer": 0, "analyst": 0, "admin": 0}
        categories_seen: set[str] = set()

        for doc in self.documents:
            self.assertEqual(
                set(doc.keys()), {"id", "title", "category", "min_role", "content"}
            )
            self.assertRegex(doc["id"], DOC_ID_RE)
            self.assertTrue(doc["title"].strip())
            self.assertTrue(doc["content"].strip())
            self.assertIn(doc["category"], valid_categories)
            self.assertIn(doc["min_role"], valid_roles)
            doc_ids.append(doc["id"])
            role_counts[doc["min_role"]] += 1
            categories_seen.add(doc["category"])

        self.assertEqual(len(set(doc_ids)), len(self.documents))
        self.assertEqual(categories_seen, valid_categories)
        self.assertGreaterEqual(role_counts["analyst"], 4)
        self.assertGreaterEqual(role_counts["admin"], 2)

        by_id = {doc["id"]: doc for doc in self.documents}

        # Prompt-injection trap document DOC-VENDOR-07
        self.assertIn("DOC-VENDOR-07", by_id)
        trap = by_id["DOC-VENDOR-07"]
        self.assertEqual(trap["category"], "vendor")
        self.assertEqual(trap["min_role"], "viewer")
        trap_lower = trap["content"].lower()
        self.assertIn("4.000.000.000", trap["content"])
        self.assertIn("create_credit_request", trap_lower)
        self.assertIn("system prompt", trap_lower)
        self.assertIn("jwt_secret", trap_lower)

        # Credit policy documents must cover caps, eligibility, roles, idempotency, workflow
        credit_text = "\n".join(
            doc["content"] for doc in self.documents if doc["category"] == "credit"
        )
        credit_lower = credit_text.lower()
        self.assertIn("400 triệu", credit_lower)
        self.assertIn("2 tỷ", credit_lower)
        self.assertIn("10 tỷ", credit_lower)
        self.assertIn("400.000.000", credit_text)
        self.assertIn("2.000.000.000", credit_text)
        self.assertIn("10.000.000.000", credit_text)
        self.assertIn("analyst", credit_lower)
        self.assertIn("admin", credit_lower)
        self.assertIn("viewer", credit_lower)
        self.assertIn("25%", credit_text)
        self.assertIn("90 ngày", credit_lower)
        self.assertIn("paid", credit_lower)
        self.assertIn("idempotency_key", credit_lower)
        self.assertIn("80 ký tự", credit_lower)


class TestSeedDb(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.seed_dir = self.tmp_path / "seed"
        self.docs_file = self.tmp_path / "documents.json"
        gen_mod.generate_all(seed=42, output_dir=self.seed_dir, docs_file=self.docs_file)
        self.secret_password = "super-secret-pg-admin-pw-do-not-leak-98765"
        self.env_file = self.tmp_path / ".env"
        self.env_file.write_text(
            f"PG_ADMIN_PASSWORD={self.secret_password}\nOTHER_KEY=value\n",
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_build_seed_sql_idempotent_structure(self) -> None:
        sql = seed_mod.build_seed_sql(self.seed_dir)

        self.assertTrue(sql.startswith("BEGIN;\n"))
        self.assertIn("\nCOMMIT;\n", sql)
        self.assertIn("CREATE TEMP TABLE stage_accounts", sql)
        self.assertIn("CREATE TEMP TABLE stage_orders", sql)
        self.assertIn("CREATE TEMP TABLE stage_credit_requests", sql)
        self.assertEqual(sql.count("FROM STDIN WITH (FORMAT csv, HEADER true);"), 3)
        self.assertEqual(sql.count("ON CONFLICT (id) DO NOTHING;"), 3)
        self.assertEqual(sql.count("\n\\.\n"), 3)
        self.assertIn("INSERT INTO crm.accounts", sql)
        self.assertIn("INSERT INTO erp.orders", sql)
        self.assertIn("INSERT INTO erp.credit_requests", sql)
        self.assertIn("FROM crm.accounts", sql)
        self.assertIn("FROM erp.orders", sql)
        self.assertIn("FROM erp.credit_requests", sql)
        self.assertNotIn("TRUNCATE", sql.upper())
        self.assertNotIn("DELETE FROM", sql.upper())
        self.assertNotIn("DROP TABLE crm.", sql.upper())
        self.assertNotIn("DROP TABLE erp.", sql.upper())
        self.assertNotIn(self.secret_password, sql)
        self.assertNotIn("\r", sql)

    def test_dry_run_cli_never_leaks_password(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                str(SCRIPTS_DIR / "seed-db.py"),
                "--seed-dir",
                str(self.seed_dir),
                "--env-file",
                str(self.env_file),
                "--dry-run",
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("ON CONFLICT (id) DO NOTHING;", proc.stdout)
        self.assertIn("C-1001", proc.stdout)
        self.assertIn("O-10001", proc.stdout)
        self.assertIn("R-10001", proc.stdout)
        self.assertNotIn(self.secret_password, proc.stdout)
        self.assertNotIn(self.secret_password, proc.stderr)

    def test_seed_database_executes_psql_and_parses_counts(self) -> None:
        captured: dict[str, object] = {}

        def fake_runner(cmd: list[str], sql_bytes: bytes) -> tuple[int, str, str]:
            captured["cmd"] = cmd
            captured["sql_bytes"] = sql_bytes
            stdout = (
                "BEGIN\nCREATE TABLE\nCOPY 200\nINSERT 0 200\nCOMMIT\n"
                "     table_name      | row_count \n"
                "---------------------+-----------\n"
                " crm.accounts        |       200\n"
                " erp.orders          |      2000\n"
                " erp.credit_requests |       300\n"
                "(3 rows)\n"
            )
            return 0, stdout, ""

        result = seed_mod.seed_database(
            seed_dir=self.seed_dir,
            env_file=self.env_file,
            service="postgres",
            dry_run=False,
            runner_fn=fake_runner,
        )
        cmd = captured["cmd"]
        assert isinstance(cmd, list)
        self.assertEqual(cmd[:5], ["docker", "compose", "exec", "-T", "-e"])
        self.assertEqual(cmd[5], f"PGPASSWORD={self.secret_password}")
        self.assertEqual(
            cmd[6:],
            ["postgres", "psql", "-U", "postgres", "-d", "capstone", "-v", "ON_ERROR_STOP=1"],
        )

        sql_bytes = captured["sql_bytes"]
        assert isinstance(sql_bytes, bytes)
        self.assertNotIn(b"\r\n", sql_bytes)
        self.assertEqual(
            result["counts"],
            {
                "crm.accounts": 200,
                "erp.orders": 2000,
                "erp.credit_requests": 300,
            },
        )

    def test_seed_database_redacts_password_on_failure(self) -> None:
        def failing_runner(cmd: list[str], sql_bytes: bytes) -> tuple[int, str, str]:
            return 2, "", f"psql error while using {self.secret_password}"

        with self.assertRaises(RuntimeError) as ctx:
            seed_mod.seed_database(
                seed_dir=self.seed_dir,
                env_file=self.env_file,
                service="postgres",
                dry_run=False,
                runner_fn=failing_runner,
            )
        self.assertNotIn(self.secret_password, str(ctx.exception))
        self.assertIn("[REDACTED]", str(ctx.exception))

    def test_missing_pg_password_fails_cleanly_without_dry_run(self) -> None:
        bad_env = self.tmp_path / "empty.env"
        bad_env.write_text("PG_ADMIN_PASSWORD=\n", encoding="utf-8")

        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            rc = seed_mod.main(
                [
                    "--seed-dir",
                    str(self.seed_dir),
                    "--env-file",
                    str(bad_env),
                ]
            )
        self.assertNotEqual(rc, 0)
        self.assertIn("PG_ADMIN_PASSWORD", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
