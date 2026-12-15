"""Live verification tests for Checkpoint 2 (Deterministic Seed Data + Debezium CDC)."""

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
    spec = importlib.util.spec_from_file_location("verify_checkpoint_cp2_mod", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["verify_checkpoint_cp2_mod"] = module
    spec.loader.exec_module(module)
    return module


verify_mod = _load_verify_module()
SKIP_LIVE = os.environ.get("SKIP_LIVE_TESTS") == "1"


@unittest.skipIf(SKIP_LIVE, "SKIP_LIVE_TESTS=1")
class TestCheckpoint2LiveStack(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.env_vals = verify_mod.parse_env_file(REPO_ROOT / ".env")
        cls.secrets = verify_mod.collect_secrets()

    def test_01_deterministic_data_generation(self) -> None:
        res = verify_mod.check_cp2_deterministic_generation()
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_02_postgres_counts_and_documents_json(self) -> None:
        res = verify_mod.check_cp2_postgres_and_docs(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_03_debezium_connector_running(self) -> None:
        res = verify_mod.check_cp2_debezium_status()
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_04_kafka_topics_and_snapshot_offsets(self) -> None:
        res = verify_mod.check_cp2_kafka_topics_and_offsets()
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_05_live_cdc_update_stream_and_restore(self) -> None:
        res = verify_mod.check_cp2_live_cdc_update(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_06_evidence_file_redacted(self) -> None:
        evidence = REPO_ROOT / "evidence" / "cp2-cdc.txt"
        self.assertTrue(evidence.is_file(), "evidence/cp2-cdc.txt must exist")
        content = evidence.read_text(encoding="utf-8")
        self.assertIn("Summary: 5/5 checks passed.", content)
        verify_mod.assert_no_secrets_remain(content, self.secrets)


if __name__ == "__main__":
    unittest.main()
