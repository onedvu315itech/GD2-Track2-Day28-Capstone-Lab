"""Unit tests for Checkpoint 1 Milestone A scripts (Python 3.12 stdlib only)."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from urllib.parse import urlparse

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


init_env_mod = load_script_module("init_env_mod", "init-env.py")
download_model_mod = load_script_module("download_model_mod", "download-model.py")
wait_ready_mod = load_script_module("wait_ready_mod", "wait-ready.py")
bootstrap_litellm_mod = load_script_module("bootstrap_litellm_mod", "bootstrap-litellm.py")


@contextlib.contextmanager
def running_http_server(handler_cls: type[BaseHTTPRequestHandler]):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        host, port = server.server_address
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


class TestGitignoreAndShellWrapper(unittest.TestCase):
    def test_gitignore_contains_models_and_work(self) -> None:
        lines = [
            line.strip()
            for line in (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
        ]
        self.assertIn("models/", lines)
        self.assertIn(".work/", lines)
        self.assertIn(".env", lines)
        self.assertIn(".llm.env", lines)

    def test_init_env_sh_uses_lf_only(self) -> None:
        raw = (SCRIPTS_DIR / "init-env.sh").read_bytes()
        self.assertNotIn(b"\r\n", raw, "scripts/init-env.sh must not contain CRLF")
        self.assertNotIn(b"\r", raw, "scripts/init-env.sh must use LF only")
        self.assertIn(b"\n", raw)
        self.assertIn(b"init-env.py", raw)


class TestInitEnv(unittest.TestCase):
    def setUp(self) -> None:
        self.example_file = REPO_ROOT / ".env.example"

    def test_generate_17_keys_exclude_llm_and_preserve_idempotently(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env_file = tmp_path / ".env"
            llm_file = tmp_path / ".llm.env"
            llm_file.write_text(
                "LLM_API_KEY=sk-test-secret-do-not-print\nLLM_MODEL=gpt-6-luna\n",
                encoding="utf-8",
            )

            stdout = io.StringIO()
            stderr = io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                rc = init_env_mod.main(
                    [
                        "--env-file",
                        str(env_file),
                        "--llm-env-file",
                        str(llm_file),
                        "--example-file",
                        str(self.example_file),
                    ]
                )
            self.assertEqual(rc, 0, stderr.getvalue())
            self.assertNotIn("sk-test-secret-do-not-print", stdout.getvalue())

            parsed = init_env_mod.parse_env_file(env_file)
            self.assertEqual(len(parsed), 17)
            self.assertNotIn("LLM_API_KEY", parsed)
            self.assertNotIn("LLM_MODEL", parsed)
            for key, value in parsed.items():
                self.assertGreaterEqual(len(value), 24, f"{key} secret too short")

            original_bytes = env_file.read_bytes()

            # Second run without --force must preserve .env untouched
            rc2 = init_env_mod.main(
                [
                    "--env-file",
                    str(env_file),
                    "--llm-env-file",
                    str(llm_file),
                    "--example-file",
                    str(self.example_file),
                ]
            )
            self.assertEqual(rc2, 0)
            self.assertEqual(env_file.read_bytes(), original_bytes)

            # --force regenerates secrets
            rc3 = init_env_mod.main(
                [
                    "--force",
                    "--env-file",
                    str(env_file),
                    "--llm-env-file",
                    str(llm_file),
                    "--example-file",
                    str(self.example_file),
                ]
            )
            self.assertEqual(rc3, 0)
            self.assertNotEqual(env_file.read_bytes(), original_bytes)
            regenerated = init_env_mod.parse_env_file(env_file)
            self.assertEqual(len(regenerated), 17)
            for value in regenerated.values():
                self.assertGreaterEqual(len(value), 24)

    def test_missing_or_empty_llm_env_fails_clearly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env_file = tmp_path / ".env"
            llm_file = tmp_path / ".llm.env"

            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                rc = init_env_mod.main(
                    [
                        "--env-file",
                        str(env_file),
                        "--llm-env-file",
                        str(llm_file),
                        "--example-file",
                        str(self.example_file),
                    ]
                )
            self.assertNotEqual(rc, 0)
            self.assertIn(".llm.env", stderr.getvalue())
            # .env should still have been generated cleanly
            self.assertTrue(env_file.is_file())

            # Empty LLM_API_KEY should also fail
            llm_file.write_text("LLM_API_KEY=\nLLM_MODEL=gpt-6-luna\n", encoding="utf-8")
            stderr2 = io.StringIO()
            with contextlib.redirect_stderr(stderr2):
                rc2 = init_env_mod.main(
                    [
                        "--env-file",
                        str(env_file),
                        "--llm-env-file",
                        str(llm_file),
                        "--example-file",
                        str(self.example_file),
                    ]
                )
            self.assertNotEqual(rc2, 0)
            self.assertIn("LLM_API_KEY", stderr2.getvalue())

    def test_subprocess_cli_in_temp_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env_file = tmp_path / ".env"
            llm_file = tmp_path / ".llm.env"
            llm_file.write_text("LLM_API_KEY=sk-subproc-check\nLLM_MODEL=gpt-6-luna\n", encoding="utf-8")
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "init-env.py"),
                    "--env-file",
                    str(env_file),
                    "--llm-env-file",
                    str(llm_file),
                    "--example-file",
                    str(self.example_file),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertNotIn("sk-subproc-check", proc.stdout)


class TestDownloadModel(unittest.TestCase):
    def test_recursive_discovery_and_idempotency(self) -> None:
        repo_id = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
        file_contents = {
            "config.json": b'{"hidden_size": 384}',
            "1_Pooling/config.json": b'{"pooling_mode_mean_tokens": true}',
            "model.safetensors": b"fake-safetensors-weights",
            "tokenizer.json": b'{"version": "1.0"}',
        }
        requests_log: list[str] = []

        class MockHFHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                requests_log.append(self.path)
                parsed = urlparse(self.path)
                if parsed.path == f"/api/models/{repo_id}/tree/main":
                    tree = [
                        {"type": "directory", "path": "1_Pooling"},
                        *[
                            {"type": "file", "path": rel, "size": len(data)}
                            for rel, data in file_contents.items()
                        ],
                    ]
                    body = json.dumps(tree).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                prefix = f"/{repo_id}/resolve/main/"
                if parsed.path.startswith(prefix):
                    rel = parsed.path[len(prefix) :]
                    if rel in file_contents:
                        body = file_contents[rel]
                        self.send_response(200)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return

                self.send_response(404)
                self.end_headers()

        with tempfile.TemporaryDirectory() as tmp:
            model_dir = Path(tmp) / "paraphrase-multilingual-MiniLM-L12-v2"
            with running_http_server(MockHFHandler) as base_url:
                result = download_model_mod.download_model(
                    model_dir=model_dir,
                    repo_id=repo_id,
                    base_url=base_url,
                )
                self.assertFalse(result["skipped"])
                self.assertEqual(len(result["downloaded_files"]), 4)
                self.assertTrue(download_model_mod.is_model_ready(model_dir))
                self.assertFalse(any(p.name.endswith(".part") for p in model_dir.rglob("*")))

                # Remove 1_Pooling/config.json -> must NOT be considered ready
                pooling_cfg = model_dir / "1_Pooling" / "config.json"
                pooling_cfg.unlink()
                self.assertFalse(download_model_mod.is_model_ready(model_dir))

                # Re-running restores missing file
                result_repair = download_model_mod.download_model(
                    model_dir=model_dir,
                    repo_id=repo_id,
                    base_url=base_url,
                )
                self.assertFalse(result_repair["skipped"])
                self.assertEqual(result_repair["downloaded_files"], ["1_Pooling/config.json"])
                self.assertTrue(download_model_mod.is_model_ready(model_dir))

                # Subsequent run with all files present skips HTTP calls completely
                count_before = len(requests_log)
                result_skip = download_model_mod.download_model(
                    model_dir=model_dir,
                    repo_id=repo_id,
                    base_url=base_url,
                )
                self.assertTrue(result_skip["skipped"])
                self.assertEqual(len(requests_log), count_before)

                # --force re-downloads all files
                result_force = download_model_mod.download_model(
                    model_dir=model_dir,
                    repo_id=repo_id,
                    base_url=base_url,
                    force=True,
                )
                self.assertFalse(result_force["skipped"])
                self.assertEqual(len(result_force["downloaded_files"]), 4)


class TestWaitReady(unittest.TestCase):
    def test_parse_ndjson_and_json_array(self) -> None:
        ndjson = (
            '{"Service":"postgres","State":"running","Health":"healthy","ExitCode":0}\n'
            '{"Service":"minio-init","State":"exited","Health":"","ExitCode":0}\n'
        )
        arr = json.dumps(
            [
                {"Service": "postgres", "State": "running", "Health": "healthy", "ExitCode": 0},
                {"Service": "minio-init", "State": "exited", "Health": "", "ExitCode": 0},
            ]
        )
        parsed_ndjson = wait_ready_mod.parse_compose_ps(ndjson)
        parsed_arr = wait_ready_mod.parse_compose_ps(arr)
        self.assertEqual(len(parsed_ndjson), 2)
        self.assertEqual(parsed_ndjson, parsed_arr)
        self.assertEqual(wait_ready_mod.parse_compose_ps("  \n "), [])

    def test_minio_init_exited_0_ready_and_exited_1_fails_fast(self) -> None:
        healthy_stack = [
            {"Service": "postgres", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "minio", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "minio-init", "State": "exited", "Health": "", "ExitCode": 0},
            {"Service": "qdrant", "State": "running", "Health": "", "ExitCode": 0},
            {"Service": "vllm-embedding", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "litellm", "State": "running", "Health": "healthy", "ExitCode": 0},
        ]
        ready, pending, failed = wait_ready_mod.evaluate_compose_services(healthy_stack)
        self.assertTrue(ready)
        self.assertEqual(pending, [])
        self.assertEqual(failed, [])

        failed_init = [
            {"Service": "minio", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "minio-init", "State": "exited", "Health": "", "ExitCode": 1},
        ]
        ready2, _, failed2 = wait_ready_mod.evaluate_compose_services(failed_init)
        self.assertFalse(ready2)
        self.assertEqual(len(failed2), 1)
        self.assertEqual(failed2[0][0], "minio-init")

        sleep_calls: list[float] = []
        with self.assertRaises(RuntimeError) as ctx:
            wait_ready_mod.wait_until_ready(
                timeout=60,
                interval=3,
                qdrant_url=None,
                ps_fn=lambda: failed_init,
                logs_fn=lambda svc: f"mock error log for {svc}",
                sleep_fn=sleep_calls.append,
            )
        self.assertIn("minio-init", str(ctx.exception))
        self.assertIn("mock error log for minio-init", str(ctx.exception))
        self.assertEqual(sleep_calls, [], "Fail-fast must not sleep before raising")

    def test_qdrant_readyz_probe_and_polling_transition(self) -> None:
        probe_attempts = {"count": 0}

        class MockQdrantHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/readyz":
                    probe_attempts["count"] += 1
                    if probe_attempts["count"] == 1:
                        self.send_response(503)
                        self.end_headers()
                        return
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b"all shards are ready")
                    return
                self.send_response(404)
                self.end_headers()

        polls = {"n": 0}

        def fake_ps():
            polls["n"] += 1
            if polls["n"] == 1:
                return [
                    {"Service": "postgres", "State": "running", "Health": "starting", "ExitCode": 0},
                    {"Service": "minio-init", "State": "running", "Health": "", "ExitCode": 0},
                    {"Service": "qdrant", "State": "running", "Health": "", "ExitCode": 0},
                ]
            return [
                {"Service": "postgres", "State": "running", "Health": "healthy", "ExitCode": 0},
                {"Service": "minio-init", "State": "exited", "Health": "", "ExitCode": 0},
                {"Service": "qdrant", "State": "running", "Health": "", "ExitCode": 0},
            ]

        fake_clock = {"t": 0.0}

        def fake_monotonic() -> float:
            return fake_clock["t"]

        def fake_sleep(secs: float) -> None:
            fake_clock["t"] += secs

        with running_http_server(MockQdrantHandler) as base_url:
            result = wait_ready_mod.wait_until_ready(
                timeout=30,
                interval=1,
                qdrant_url=f"{base_url}/readyz",
                ps_fn=fake_ps,
                logs_fn=lambda _: "",
                sleep_fn=fake_sleep,
                monotonic_fn=fake_monotonic,
            )
        self.assertTrue(result["ready"])
        self.assertGreaterEqual(polls["n"], 2)
        self.assertGreaterEqual(probe_attempts["count"], 2)


class TestBootstrapLiteLLM(unittest.TestCase):
    def _make_mock_litellm_handler(self, state: dict):
        class MockLiteLLMHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def _check_auth(self) -> bool:
                if self.headers.get("Authorization") != f"Bearer {state['master_key']}":
                    self.send_response(401)
                    self.end_headers()
                    return False
                return True

            def _read_json(self) -> dict:
                length = int(self.headers.get("Content-Length", "0"))
                return json.loads(self.rfile.read(length).decode("utf-8")) if length else {}

            def _send_json(self, code: int, payload: dict) -> None:
                body = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:  # noqa: N802
                if not self._check_auth():
                    return
                if self.path.startswith("/key/list"):
                    self._send_json(200, {"keys": list(state["db"].values())})
                    return
                self._send_json(404, {"error": "not found"})

            def do_POST(self) -> None:  # noqa: N802
                if not self._check_auth():
                    return
                body = self._read_json()

                if self.path == "/key/generate":
                    state["counter"] += 1
                    idx = state["counter"]
                    alias = body["key_alias"]
                    hashed = f"sha256-hash-{alias}-{idx}"
                    plaintext = f"sk-plain-{alias}-{idx}"
                    state["db"][hashed] = {
                        "key_alias": alias,
                        "token": hashed,
                        "models": body.get("models", []),
                        "max_budget": body.get("max_budget"),
                    }
                    state["generated"].append(alias)
                    self._send_json(200, {"key": plaintext, "token": hashed, "key_alias": alias})
                    return

                if self.path == "/key/update":
                    hashed = body["key"]
                    if hashed not in state["db"]:
                        self._send_json(404, {"error": f"unknown hashed key {hashed}"})
                        return
                    state["db"][hashed]["models"] = body.get("models", [])
                    if "max_budget" in body:
                        state["db"][hashed]["max_budget"] = body["max_budget"]
                    state["updated"].append(hashed)
                    self._send_json(200, state["db"][hashed])
                    return

                if self.path == "/key/delete":
                    for hashed in body.get("keys", []):
                        state["db"].pop(hashed, None)
                        state["deleted"].append(hashed)
                    self._send_json(200, {"deleted_keys": body.get("keys", [])})
                    return

                self._send_json(404, {"error": "not found"})

        return MockLiteLLMHandler

    def test_create_idempotent_update_missing_local_and_rotate(self) -> None:
        state = {
            "master_key": "master-secret-xyz",
            "counter": 0,
            "db": {},
            "generated": [],
            "updated": [],
            "deleted": [],
        }

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env_file = tmp_path / ".env"
            env_file.write_text(f"LITELLM_MASTER_KEY={state['master_key']}\n", encoding="utf-8")
            keys_file = tmp_path / ".work" / "litellm-keys.env"

            with running_http_server(self._make_mock_litellm_handler(state)) as base_url:
                # 1. Fresh create of all 4 keys
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout):
                    rc = bootstrap_litellm_mod.main(
                        [
                            "--base-url",
                            base_url,
                            "--env-file",
                            str(env_file),
                            "--keys-file",
                            str(keys_file),
                        ]
                    )
                self.assertEqual(rc, 0)
                self.assertNotIn("sk-plain-", stdout.getvalue())
                self.assertNotIn(state["master_key"], stdout.getvalue())
                self.assertEqual(
                    sorted(state["generated"]),
                    ["agent-api", "mcp-knowledge", "pipeline", "research-agent"],
                )
                self.assertEqual(len(state["db"]), 4)
                saved = bootstrap_litellm_mod.parse_env_file(keys_file)
                self.assertEqual(
                    set(saved.keys()),
                    {
                        "LITELLM_KEY_AGENT_API",
                        "LITELLM_KEY_RESEARCH_AGENT",
                        "LITELLM_KEY_PIPELINE",
                        "LITELLM_KEY_MCP_KNOWLEDGE",
                    },
                )
                by_alias = {entry["key_alias"]: entry for entry in state["db"].values()}
                self.assertEqual(by_alias["agent-api"]["max_budget"], 1.00)
                self.assertEqual(by_alias["agent-api"]["models"], ["llm", "embed"])
                self.assertEqual(by_alias["research-agent"]["max_budget"], 0.50)
                self.assertEqual(by_alias["research-agent"]["models"], ["llm", "embed"])
                self.assertEqual(by_alias["pipeline"]["models"], ["embed"])
                self.assertEqual(by_alias["mcp-knowledge"]["models"], ["embed"])

                # 2. Idempotent second run updates via hashed token without creating duplicates
                saved_before = dict(saved)
                rc2 = bootstrap_litellm_mod.main(
                    [
                        "--base-url",
                        base_url,
                        "--env-file",
                        str(env_file),
                        "--keys-file",
                        str(keys_file),
                    ]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(len(state["db"]), 4)
                self.assertEqual(len(state["updated"]), 4)
                for hashed in state["updated"]:
                    self.assertTrue(hashed.startswith("sha256-hash-"))
                self.assertEqual(bootstrap_litellm_mod.parse_env_file(keys_file), saved_before)

                # 3. Missing local plaintext key without --rotate must fail clearly
                keys_file.unlink()
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    rc3 = bootstrap_litellm_mod.main(
                        [
                            "--base-url",
                            base_url,
                            "--env-file",
                            str(env_file),
                            "--keys-file",
                            str(keys_file),
                        ]
                    )
                self.assertNotEqual(rc3, 0)
                self.assertIn("--rotate", stderr.getvalue())

                # 4. --rotate deletes hashed keys and regenerates new plaintext tokens
                rc4 = bootstrap_litellm_mod.main(
                    [
                        "--base-url",
                        base_url,
                        "--env-file",
                        str(env_file),
                        "--keys-file",
                        str(keys_file),
                        "--rotate",
                    ]
                )
                self.assertEqual(rc4, 0)
                self.assertEqual(len(state["deleted"]), 4)
                self.assertEqual(len(state["db"]), 4)
                rotated = bootstrap_litellm_mod.parse_env_file(keys_file)
                self.assertEqual(set(rotated.keys()), set(saved_before.keys()))
                for k in saved_before:
                    self.assertNotEqual(rotated[k], saved_before[k])


if __name__ == "__main__":
    unittest.main()
