"""Live verification tests for Checkpoint 4 (MCP servers, LiteLLM /mcp & A2A research-agent)."""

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
    spec = importlib.util.spec_from_file_location("verify_checkpoint_cp4_mod", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["verify_checkpoint_cp4_mod"] = module
    spec.loader.exec_module(module)
    return module


verify_mod = _load_verify_module()
SKIP_LIVE = os.environ.get("SKIP_LIVE_TESTS") == "1"


@unittest.skipIf(SKIP_LIVE, "SKIP_LIVE_TESTS=1")
class TestCheckpoint4LiveStack(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.env_vals = verify_mod.parse_env_file(REPO_ROOT / ".env")
        cls.keys_vals = verify_mod.parse_env_file(REPO_ROOT / ".work" / "litellm-keys.env")
        cls.secrets = verify_mod.collect_secrets()

    def test_01_litellm_mcp_tools_list(self) -> None:
        res = verify_mod.check_cp4_litellm_mcp_tools_list(self.env_vals, self.keys_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_02_two_layer_rbac(self) -> None:
        res = verify_mod.check_cp4_two_layer_rbac(self.env_vals, self.keys_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_03_qdrant_rbac_knowledge(self) -> None:
        res = verify_mod.check_cp4_qdrant_rbac_knowledge(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_04_idempotent_credit_request(self) -> None:
        res = verify_mod.check_cp4_idempotent_credit_request(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_05_research_agent_a2a(self) -> None:
        res = verify_mod.check_cp4_research_agent_a2a(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_06_evidence_file_redacted(self) -> None:
        evidence = REPO_ROOT / "evidence" / "cp4-mcp-a2a.txt"
        self.assertTrue(evidence.is_file(), "evidence/cp4-mcp-a2a.txt must exist")
        content = evidence.read_text(encoding="utf-8")
        self.assertIn("Summary: 5/5 checks passed.", content)
        verify_mod.assert_no_secrets_remain(content, self.secrets)


if __name__ == "__main__":
    unittest.main()
