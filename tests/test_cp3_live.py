"""Live verification tests for Checkpoint 3 (Lakehouse Pipeline + Airflow Orchestration)."""

from __future__ import annotations

import importlib.util
import os
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"


def _load_verify_module():
    path = SCRIPTS_DIR / "verify-checkpoint.py"
    spec = importlib.util.spec_from_file_location("verify_checkpoint_cp3_mod", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["verify_checkpoint_cp3_mod"] = module
    spec.loader.exec_module(module)
    return module


verify_mod = _load_verify_module()
SKIP_LIVE = os.environ.get("SKIP_LIVE_TESTS") == "1"


@unittest.skipIf(SKIP_LIVE, "SKIP_LIVE_TESTS=1")
class TestCheckpoint3LiveStack(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.env_vals = verify_mod.parse_env_file(REPO_ROOT / ".env")
        cls.keys_vals = verify_mod.parse_env_file(REPO_ROOT / ".work" / "litellm-keys.env")
        cls.secrets = verify_mod.collect_secrets()

    def test_01_cdc_to_gold_serving_end_to_end(self) -> None:
        res = verify_mod.check_cp3_cdc_to_gold_serving(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_02_contract_gate_quarantine_and_recovery(self) -> None:
        res = verify_mod.check_cp3_contract_gate_and_quarantine(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_03_delete_propagation(self) -> None:
        res = verify_mod.check_cp3_delete_propagation(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_04_idempotent_bronze_replay(self) -> None:
        res = verify_mod.check_cp3_idempotent_bronze_replay(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_05_documents_qdrant_lineage_and_metrics(self) -> None:
        res = verify_mod.check_cp3_documents_qdrant_lineage_metrics(self.env_vals, self.keys_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_06_evidence_file_redacted(self) -> None:
        evidence = REPO_ROOT / "evidence" / "cp3-lakehouse.txt"
        self.assertTrue(evidence.is_file(), "evidence/cp3-lakehouse.txt must exist")
        content = evidence.read_text(encoding="utf-8")
        self.assertIn("Summary: 5/5 checks passed.", content)
        verify_mod.assert_no_secrets_remain(content, self.secrets)


if __name__ == "__main__":
    unittest.main()
