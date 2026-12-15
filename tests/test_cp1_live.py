"""Verification tests for Checkpoint 1 live stack and secret redaction (Python 3.12 stdlib only)."""

from __future__ import annotations

import datetime as dt
import importlib.util
import os
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"


def _load_verify_module():
    path = SCRIPTS_DIR / "verify-checkpoint.py"
    spec = importlib.util.spec_from_file_location("verify_checkpoint_mod", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["verify_checkpoint_mod"] = module
    spec.loader.exec_module(module)
    return module


verify_mod = _load_verify_module()
SKIP_LIVE = os.environ.get("SKIP_LIVE_TESTS") == "1"


class TestSecretRedactionUnit(unittest.TestCase):
    def test_redact_literals_and_patterns(self) -> None:
        secrets = ["supersecretpassword12345678", "my-qdrant-key-9999"]
        sample = (
            "Authorization: Bearer sk-abc1234567890xyz\n"
            "api-key: my-qdrant-key-9999\n"
            "DATABASE_URL=postgresql://litellm:supersecretpassword12345678@postgres:5432/litellm\n"
            "raw=supersecretpassword12345678\n"
        )
        redacted = verify_mod.redact_text(sample, secrets)
        self.assertNotIn("supersecretpassword12345678", redacted)
        self.assertNotIn("my-qdrant-key-9999", redacted)
        self.assertNotIn("sk-abc1234567890xyz", redacted)
        self.assertIn("[REDACTED]", redacted)
        verify_mod.assert_no_secrets_remain(redacted, secrets)

    def test_assert_no_secrets_remain_raises_on_leak(self) -> None:
        with self.assertRaises(RuntimeError):
            verify_mod.assert_no_secrets_remain("leaked=secret123456", ["secret123456"])

    def test_sigv4_headers_format(self) -> None:
        headers = verify_mod.build_s3_sigv4_headers(
            method="GET",
            host="127.0.0.1:28103",
            canonical_uri="/",
            access_key="minioadmin",
            secret_key="test-secret-key",
            now=dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc),
        )
        self.assertEqual(headers["Host"], "127.0.0.1:28103")
        self.assertEqual(headers["x-amz-date"], "20260102T030405Z")
        self.assertTrue(headers["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=minioadmin/20260102/us-east-1/s3/aws4_request"))


@unittest.skipIf(SKIP_LIVE, "SKIP_LIVE_TESTS=1")
class TestCheckpoint1LiveStack(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.env_vals = verify_mod.parse_env_file(REPO_ROOT / ".env")
        cls.keys_vals = verify_mod.parse_env_file(REPO_ROOT / ".work" / "litellm-keys.env")
        cls.secrets = verify_mod.collect_secrets()

    def test_01_postgres(self) -> None:
        res = verify_mod.check_postgres(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_02_minio(self) -> None:
        res = verify_mod.check_minio(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_03_qdrant(self) -> None:
        res = verify_mod.check_qdrant(self.env_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_04_litellm_auth(self) -> None:
        res = verify_mod.check_litellm_auth()
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_05_litellm_chat_vietnamese(self) -> None:
        res = verify_mod.check_litellm_chat(self.keys_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_06_litellm_embed_384(self) -> None:
        res = verify_mod.check_litellm_embed(self.keys_vals)
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_07_litellm_metrics(self) -> None:
        res = verify_mod.check_litellm_metrics()
        self.assertTrue(res.passed, "\n".join(res.details))

    def test_08_evidence_file_redacted(self) -> None:
        evidence = REPO_ROOT / "evidence" / "cp1-core.txt"
        self.assertTrue(evidence.is_file(), "evidence/cp1-core.txt must exist")
        content = evidence.read_text(encoding="utf-8")
        self.assertIn("Summary: 7/7 checks passed.", content)
        verify_mod.assert_no_secrets_remain(content, self.secrets)


if __name__ == "__main__":
    unittest.main()
