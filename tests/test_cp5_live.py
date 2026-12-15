"""Live verification tests for Checkpoint 5 (agent-api, HITL, memory persistence, sandbox & prompt-injection)."""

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
    spec = importlib.util.spec_from_file_location("verify_checkpoint_cp5_mod", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["verify_checkpoint_cp5_mod"] = module
    spec.loader.exec_module(module)
    return module


verify_mod = _load_verify_module()
SKIP_LIVE = os.environ.get("SKIP_LIVE_TESTS") == "1"


@unittest.skipIf(SKIP_LIVE, "SKIP_LIVE_TESTS=1")
class TestCheckpoint5LiveStack(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.env_vals = verify_mod.parse_env_file(REPO_ROOT / ".env")
        cls.secrets = verify_mod.collect_secrets()

    def test_01_auth_tools_and_probe(self) -> None:
        res = verify_mod.check_cp5_auth_tools_and_probe(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_02_crm_gold_policy_chat(self) -> None:
        res = verify_mod.check_cp5_crm_gold_policy_chat(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_03_hitl_credit_request_and_idempotency(self) -> None:
        res = verify_mod.check_cp5_hitl_credit_request_and_idempotency(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_04_memory_across_restart(self) -> None:
        res = verify_mod.check_cp5_memory_across_restart(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_05_viewer_denied_in_chat(self) -> None:
        res = verify_mod.check_cp5_viewer_denied_in_chat(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_06_sandbox_math_and_network(self) -> None:
        res = verify_mod.check_cp5_sandbox_math_and_network(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_07_a2a_prompt_injection_and_metrics(self) -> None:
        res = verify_mod.check_cp5_a2a_prompt_injection_and_metrics(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_08_evidence_file_redacted(self) -> None:
        evidence = REPO_ROOT / "evidence" / "cp5-agent.txt"
        self.assertTrue(evidence.is_file(), "evidence/cp5-agent.txt must exist")
        content = evidence.read_text(encoding="utf-8")
        self.assertIn("Summary: 7/7 checks passed.", content)
        verify_mod.assert_no_secrets_remain(content, self.secrets)


if __name__ == "__main__":
    unittest.main()
