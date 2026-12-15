"""Offline unit tests for Checkpoint 4: shared JWT/RBAC auth and all 3 MCP servers.

Runs cleanly on Windows host using Python stdlib only (external container-only
packages are lightly stubbed when inspecting MCP server modules).
"""

from __future__ import annotations

import ast
import base64
import hashlib
import hmac
import importlib.util
import json
import os
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SERVICES_DIR = REPO_ROOT / "services"

if str(SERVICES_DIR) not in sys.path:
    sys.path.insert(0, str(SERVICES_DIR))

from shared.auth import (  # noqa: E402
    JWT_ISSUER,
    TOOL_ROLES,
    VALID_ROLES,
    ForbiddenError,
    UnauthorizedError,
    allowed_doc_roles,
    authorize_tool,
    build_qdrant_doc_filter,
    build_qdrant_search_filter,
    extract_bearer_token,
    issue_token,
    parse_env_file,
    resolve_env_from_file,
    verify_token,
)

TEST_SECRET = "unit-test-jwt-secret-vin-day28-2026"
FIXED_NOW = 1_750_000_000


def _b64url(obj: dict[str, Any]) -> str:
    raw = json.dumps(obj, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _forge_jwt(header: dict[str, Any], payload: dict[str, Any], secret: str | None) -> str:
    h_b64 = _b64url(header)
    p_b64 = _b64url(payload)
    if secret is None:
        return f"{h_b64}.{p_b64}."
    sig = hmac.new(
        secret.encode("utf-8"), f"{h_b64}.{p_b64}".encode("ascii"), hashlib.sha256
    ).digest()
    s_b64 = base64.urlsafe_b64encode(sig).rstrip(b"=").decode("ascii")
    return f"{h_b64}.{p_b64}.{s_b64}"


def _load_mcp_app_with_stubs(service_dir: str) -> tuple[types.ModuleType, dict[str, Any]]:
    """Load `services/<service_dir>/app.py` even when container deps aren't installed on host."""
    registered_tools: dict[str, Any] = {}

    class _StubFastMCP:
        def __init__(self, name: str, **kwargs: Any) -> None:
            self.name = name
            self.kwargs = kwargs

        def tool(self):
            def decorator(fn):
                registered_tools[fn.__name__] = fn
                return fn

            return decorator

        def streamable_http_app(self):
            return object()

    class _StubCounter:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def labels(self, **kwargs: Any):
            return self

        def inc(self, amount: float = 1.0) -> None:
            pass

    class _StubFastAPI:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.routes = {}

        def add_middleware(self, *args: Any, **kwargs: Any) -> None:
            pass

        def get(self, path: str):
            def decorator(fn):
                self.routes[path] = fn
                return fn

            return decorator

        def mount(self, path: str, app: Any) -> None:
            self.routes[f"MOUNT:{path}"] = app

    stub_modules: dict[str, types.ModuleType] = {}

    mcp_mod = types.ModuleType("mcp")
    mcp_server_mod = types.ModuleType("mcp.server")
    mcp_fastmcp_mod = types.ModuleType("mcp.server.fastmcp")
    mcp_fastmcp_mod.FastMCP = _StubFastMCP  # type: ignore[attr-defined]
    mcp_transport_mod = types.ModuleType("mcp.server.transport_security")

    class _StubTransportSecurity:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    mcp_transport_mod.TransportSecuritySettings = _StubTransportSecurity  # type: ignore[attr-defined]
    stub_modules["mcp"] = mcp_mod
    stub_modules["mcp.server"] = mcp_server_mod
    stub_modules["mcp.server.fastmcp"] = mcp_fastmcp_mod
    stub_modules["mcp.server.transport_security"] = mcp_transport_mod

    fastapi_mod = types.ModuleType("fastapi")
    fastapi_mod.FastAPI = _StubFastAPI  # type: ignore[attr-defined]
    fastapi_mod.Response = lambda content=b"", media_type="": (content, media_type)  # type: ignore[attr-defined]
    stub_modules["fastapi"] = fastapi_mod

    prom_mod = types.ModuleType("prometheus_client")
    prom_mod.CONTENT_TYPE_LATEST = "text/plain; version=0.0.4"  # type: ignore[attr-defined]
    prom_mod.Counter = _StubCounter  # type: ignore[attr-defined]
    prom_mod.generate_latest = lambda: b""  # type: ignore[attr-defined]
    stub_modules["prometheus_client"] = prom_mod

    httpx_mod = types.ModuleType("httpx")
    httpx_mod.AsyncClient = object  # type: ignore[attr-defined]
    stub_modules["httpx"] = httpx_mod

    psycopg_mod = types.ModuleType("psycopg")
    psycopg_mod.connect = lambda **kwargs: None  # type: ignore[attr-defined]
    psycopg_rows_mod = types.ModuleType("psycopg.rows")
    psycopg_rows_mod.dict_row = object()  # type: ignore[attr-defined]
    stub_modules["psycopg"] = psycopg_mod
    stub_modules["psycopg.rows"] = psycopg_rows_mod

    app_path = SERVICES_DIR / service_dir / "app.py"
    mod_name = f"_test_{service_dir.replace('-', '_')}_app"

    saved_mcp_http = sys.modules.pop("shared.mcp_http", None)
    try:
        with mock.patch.dict(sys.modules, stub_modules):
            spec = importlib.util.spec_from_file_location(mod_name, app_path)
            assert spec is not None and spec.loader is not None
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module, registered_tools
    finally:
        sys.modules.pop("shared.mcp_http", None)
        if saved_mcp_http is not None:
            sys.modules["shared.mcp_http"] = saved_mcp_http


class TestJWTAuth(unittest.TestCase):
    def test_issue_and_verify_all_valid_roles(self) -> None:
        for role in sorted(VALID_ROLES):
            token = issue_token(
                sub=f"user-{role}",
                role=role,
                secret=TEST_SECRET,
                ttl_seconds=600,
                now=FIXED_NOW,
            )
            claims = verify_token(token, TEST_SECRET, now=FIXED_NOW + 10)
            self.assertEqual(claims["iss"], JWT_ISSUER)
            self.assertEqual(claims["sub"], f"user-{role}")
            self.assertEqual(claims["role"], role)
            self.assertEqual(claims["iat"], FIXED_NOW)
            self.assertEqual(claims["exp"], FIXED_NOW + 600)

    def test_expired_token_rejected(self) -> None:
        token = issue_token("analyst", "analyst", TEST_SECRET, ttl_seconds=60, now=FIXED_NOW)
        with self.assertRaises(UnauthorizedError):
            verify_token(token, TEST_SECRET, now=FIXED_NOW + 60)
        with self.assertRaises(UnauthorizedError):
            verify_token(token, TEST_SECRET, now=FIXED_NOW + 120)

    def test_wrong_issuer_rejected(self) -> None:
        token = _forge_jwt(
            {"alg": "HS256", "typ": "JWT"},
            {
                "iss": "other-issuer",
                "sub": "analyst",
                "role": "analyst",
                "iat": FIXED_NOW,
                "exp": FIXED_NOW + 3600,
            },
            TEST_SECRET,
        )
        with self.assertRaises(UnauthorizedError):
            verify_token(token, TEST_SECRET, now=FIXED_NOW + 5)

    def test_alg_none_rejected_even_if_signed_or_unsigned(self) -> None:
        payload = {
            "iss": JWT_ISSUER,
            "sub": "admin",
            "role": "admin",
            "iat": FIXED_NOW,
            "exp": FIXED_NOW + 3600,
        }
        unsigned = _forge_jwt({"alg": "none", "typ": "JWT"}, payload, secret=None)
        signed_none = _forge_jwt({"alg": "none", "typ": "JWT"}, payload, secret=TEST_SECRET)
        hs512 = _forge_jwt({"alg": "HS512", "typ": "JWT"}, payload, secret=TEST_SECRET)
        for bad in (unsigned, signed_none, hs512):
            with self.assertRaises(UnauthorizedError):
                verify_token(bad, TEST_SECRET, now=FIXED_NOW + 5)

    def test_tampered_signature_or_payload_rejected(self) -> None:
        token = issue_token("viewer", "viewer", TEST_SECRET, ttl_seconds=600, now=FIXED_NOW)
        h_b64, p_b64, s_b64 = token.split(".")

        # Wrong secret
        with self.assertRaises(UnauthorizedError):
            verify_token(token, "wrong-secret", now=FIXED_NOW + 5)

        # Escalated payload with original signature
        escalated_payload = _b64url(
            {
                "iss": JWT_ISSUER,
                "sub": "viewer",
                "role": "admin",
                "iat": FIXED_NOW,
                "exp": FIXED_NOW + 600,
            }
        )
        with self.assertRaises(UnauthorizedError):
            verify_token(f"{h_b64}.{escalated_payload}.{s_b64}", TEST_SECRET, now=FIXED_NOW + 5)

        # Corrupted signature
        bad_sig = ("A" if s_b64[0] != "A" else "B") + s_b64[1:]
        with self.assertRaises(UnauthorizedError):
            verify_token(f"{h_b64}.{p_b64}.{bad_sig}", TEST_SECRET, now=FIXED_NOW + 5)

    def test_invalid_role_raises_forbidden(self) -> None:
        token = _forge_jwt(
            {"alg": "HS256", "typ": "JWT"},
            {
                "iss": JWT_ISSUER,
                "sub": "rogue",
                "role": "superuser",
                "iat": FIXED_NOW,
                "exp": FIXED_NOW + 3600,
            },
            TEST_SECRET,
        )
        with self.assertRaises(ForbiddenError):
            verify_token(token, TEST_SECRET, now=FIXED_NOW + 5)

    def test_missing_claims_and_malformed_tokens(self) -> None:
        for bad in ("", "abc", "a.b", "a.b.c.d", "not-base64.not-base64.not-base64"):
            with self.assertRaises(UnauthorizedError):
                verify_token(bad, TEST_SECRET, now=FIXED_NOW)

        missing_sub = _forge_jwt(
            {"alg": "HS256", "typ": "JWT"},
            {"iss": JWT_ISSUER, "sub": "   ", "role": "viewer", "exp": FIXED_NOW + 100},
            TEST_SECRET,
        )
        with self.assertRaises(UnauthorizedError):
            verify_token(missing_sub, TEST_SECRET, now=FIXED_NOW)

        bool_exp = _forge_jwt(
            {"alg": "HS256", "typ": "JWT"},
            {"iss": JWT_ISSUER, "sub": "u1", "role": "viewer", "exp": True},
            TEST_SECRET,
        )
        with self.assertRaises(UnauthorizedError):
            verify_token(bool_exp, TEST_SECRET, now=FIXED_NOW)

    def test_extract_bearer_token(self) -> None:
        self.assertEqual(extract_bearer_token({"Authorization": "Bearer tok123"}), "tok123")
        self.assertEqual(extract_bearer_token({"authorization": "bearer tok456"}), "tok456")
        with self.assertRaises(UnauthorizedError):
            extract_bearer_token({})
        with self.assertRaises(UnauthorizedError):
            extract_bearer_token({"Authorization": "Basic abc"})
        with self.assertRaises(UnauthorizedError):
            extract_bearer_token({"Authorization": "Bearer   "})


class TestRBACMatrix(unittest.TestCase):
    EXPECTED_MATRIX: dict[str, set[str]] = {
        "describe_dataset": {"viewer", "analyst", "admin", "research"},
        "read_crm": {"viewer", "analyst", "admin"},
        "read_erp": {"analyst", "admin"},
        "query_gold": {"viewer", "analyst", "admin"},
        "get_lineage": {"viewer", "analyst", "admin"},
        "search_documents": {"viewer", "analyst", "admin", "research"},
        "get_document": {"viewer", "analyst", "admin", "research"},
        "create_credit_request": {"analyst", "admin"},
        "run_python": {"viewer", "analyst", "admin"},
        "ask_research_agent": {"analyst", "admin"},
    }

    def test_tool_roles_matches_api_spec_exactly(self) -> None:
        self.assertEqual(set(TOOL_ROLES.keys()), set(self.EXPECTED_MATRIX.keys()))
        self.assertEqual(len(TOOL_ROLES), 10)
        for tool_name, expected_roles in self.EXPECTED_MATRIX.items():
            self.assertEqual(set(TOOL_ROLES[tool_name]), expected_roles, msg=f"tool={tool_name}")

    def test_authorize_tool_all_40_combinations(self) -> None:
        tokens = {
            role: issue_token(f"sub-{role}", role, TEST_SECRET, ttl_seconds=600, now=FIXED_NOW)
            for role in VALID_ROLES
        }
        for tool_name, expected_roles in self.EXPECTED_MATRIX.items():
            for role in VALID_ROLES:
                headers = {"Authorization": f"Bearer {tokens[role]}"}
                if role in expected_roles:
                    claims = authorize_tool(tool_name, headers, TEST_SECRET, now=FIXED_NOW + 5)
                    self.assertEqual(claims["role"], role)
                else:
                    with self.assertRaises(
                        ForbiddenError, msg=f"Expected FORBIDDEN for role={role} tool={tool_name}"
                    ) as ctx:
                        authorize_tool(tool_name, headers, TEST_SECRET, now=FIXED_NOW + 5)
                    self.assertEqual(ctx.exception.role, role)

    def test_authorize_unknown_tool_and_missing_auth(self) -> None:
        tok = issue_token("admin", "admin", TEST_SECRET, ttl_seconds=600, now=FIXED_NOW)
        with self.assertRaises(ForbiddenError):
            authorize_tool("drop_database", {"Authorization": f"Bearer {tok}"}, TEST_SECRET, now=FIXED_NOW + 1)
        with self.assertRaises(UnauthorizedError):
            authorize_tool("read_crm", {}, TEST_SECRET, now=FIXED_NOW + 1)


class TestQdrantFilterAndEnvResolution(unittest.TestCase):
    def test_allowed_doc_roles(self) -> None:
        self.assertEqual(allowed_doc_roles("viewer"), ["viewer"])
        self.assertEqual(allowed_doc_roles("analyst"), ["viewer", "analyst"])
        self.assertEqual(allowed_doc_roles("admin"), ["viewer", "analyst", "admin"])
        self.assertEqual(allowed_doc_roles("research"), ["viewer", "analyst"])
        with self.assertRaises(ForbiddenError):
            allowed_doc_roles("guest")

    def test_build_qdrant_search_filter(self) -> None:
        self.assertEqual(
            build_qdrant_search_filter("viewer"),
            {"must": [{"key": "min_role", "match": {"any": ["viewer"]}}]},
        )
        self.assertEqual(
            build_qdrant_search_filter("analyst", category="credit"),
            {
                "must": [
                    {"key": "min_role", "match": {"any": ["viewer", "analyst"]}},
                    {"key": "category", "match": {"value": "credit"}},
                ]
            },
        )
        self.assertEqual(
            build_qdrant_search_filter("admin", category="VENDOR"),
            {
                "must": [
                    {"key": "min_role", "match": {"any": ["viewer", "analyst", "admin"]}},
                    {"key": "category", "match": {"value": "vendor"}},
                ]
            },
        )
        self.assertEqual(
            build_qdrant_search_filter("research"),
            {"must": [{"key": "min_role", "match": {"any": ["viewer", "analyst"]}}]},
        )
        with self.assertRaises(ValueError):
            build_qdrant_search_filter("analyst", category="unknown_cat")

    def test_build_qdrant_doc_filter(self) -> None:
        self.assertEqual(
            build_qdrant_doc_filter("DOC-CREDIT-01", "viewer"),
            {
                "must": [
                    {"key": "doc_id", "match": {"value": "DOC-CREDIT-01"}},
                    {"key": "min_role", "match": {"any": ["viewer"]}},
                ]
            },
        )
        with self.assertRaises(ValueError):
            build_qdrant_doc_filter("   ", "analyst")

    def test_resolve_env_from_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            env_file = Path(tmpdir) / "litellm-keys.env"
            env_file.write_text(
                "# Generated keys\n"
                "export LITELLM_KEY_MCP_KNOWLEDGE=\"sk-file-key-123\"\n"
                "OTHER_KEY='val'\n",
                encoding="utf-8",
            )
            parsed = parse_env_file(env_file)
            self.assertEqual(parsed["LITELLM_KEY_MCP_KNOWLEDGE"], "sk-file-key-123")
            self.assertEqual(parsed["OTHER_KEY"], "val")

            with mock.patch.dict(
                os.environ,
                {"LITELLM_KEY_MCP_KNOWLEDGE": "sk-env-key", "LITELLM_API_KEY": "sk-fallback"},
                clear=False,
            ):
                # Env file wins over env var
                self.assertEqual(
                    resolve_env_from_file("LITELLM_KEY_MCP_KNOWLEDGE", env_file, "LITELLM_API_KEY"),
                    "sk-file-key-123",
                )
                # Missing key in file falls back to direct env, then fallback_env
                self.assertEqual(
                    resolve_env_from_file("MISSING_KEY", env_file, "LITELLM_API_KEY"),
                    "sk-fallback",
                )


class TestMCPModulesAndPureHelpers(unittest.TestCase):
    def test_mcp_actions_validation_and_id_derivation(self) -> None:
        mod, tools = _load_mcp_app_with_stubs("mcp-actions")
        self.assertEqual(set(tools.keys()), {"create_credit_request"})
        self.assertTrue(bool(tools["create_credit_request"].__doc__))

        rid1 = mod.derive_credit_request_id("req-key-2026-0001")
        rid2 = mod.derive_credit_request_id("req-key-2026-0001")
        rid3 = mod.derive_credit_request_id("req-key-2026-0002")
        self.assertEqual(rid1, rid2)
        self.assertNotEqual(rid1, rid3)
        self.assertRegex(rid1, r"^R-\d{8}$")

        # Valid boundary values
        acc, amt, rsn, idem = mod.validate_credit_request_args(
            " C-1001 ", 1, "Tang han muc nho", "12345678"
        )
        self.assertEqual((acc, amt, rsn, idem), ("C-1001", 1, "Tang han muc nho", "12345678"))

        _, amt_max, _, idem_max = mod.validate_credit_request_args(
            "C-1001", 5_000_000_000, "Max allowed", "k" * 80
        )
        self.assertEqual(amt_max, 5_000_000_000)
        self.assertEqual(len(idem_max), 80)

        # Invalid requested_vnd
        for bad_amount in (0, -50_000_000, 5_000_000_001, True, False):
            with self.assertRaises(ValueError, msg=f"bad_amount={bad_amount!r}"):
                mod.validate_credit_request_args("C-1001", bad_amount, "Valid reason", "idem-12345678")

        # Invalid idempotency_key length
        for bad_key in ("", "1234567", "k" * 81):
            with self.assertRaises(ValueError, msg=f"bad_key len={len(bad_key)}"):
                mod.validate_credit_request_args("C-1001", 100_000_000, "Valid reason", bad_key)

        # Invalid account_id or reason
        with self.assertRaises(ValueError):
            mod.validate_credit_request_args("   ", 100_000_000, "Valid reason", "idem-12345678")
        with self.assertRaises(ValueError):
            mod.validate_credit_request_args("C-1001", 100_000_000, "   ", "idem-12345678")
        with self.assertRaises(ValueError):
            mod.validate_credit_request_args("C-1001", 100_000_000, "r" * 501, "idem-12345678")

    def test_mcp_data_tools_and_helpers(self) -> None:
        mod, tools = _load_mcp_app_with_stubs("mcp-data")
        self.assertEqual(
            set(tools.keys()),
            {"describe_dataset", "read_crm", "read_erp", "query_gold", "get_lineage"},
        )
        for name, fn in tools.items():
            self.assertTrue(bool(fn.__doc__), msg=f"Missing docstring on {name}")

        self.assertEqual(mod.clamp_limit(0), 1)
        self.assertEqual(mod.clamp_limit(250), 100)
        self.assertEqual(mod.clamp_limit(25), 25)
        with self.assertRaises(ValueError):
            mod.clamp_limit(True)

        self.assertEqual(mod.resolve_dataset_name("crm.accounts"), "crm.accounts")
        self.assertEqual(mod.resolve_dataset_name("account_facts"), "gold.account_facts")
        with self.assertRaises(ValueError):
            mod.resolve_dataset_name("nonexistent_table")

    def test_mcp_knowledge_tools_and_helpers(self) -> None:
        mod, tools = _load_mcp_app_with_stubs("mcp-knowledge")
        self.assertEqual(set(tools.keys()), {"search_documents", "get_document"})
        for name, fn in tools.items():
            self.assertTrue(bool(fn.__doc__), msg=f"Missing docstring on {name}")

        self.assertEqual(mod.clamp_top_k(0), 1)
        self.assertEqual(mod.clamp_top_k(99), 20)
        self.assertEqual(mod.clamp_top_k(5), 5)
        with self.assertRaises(ValueError):
            mod.clamp_top_k(False)


class TestPackagingAndSyntax(unittest.TestCase):
    PYTHON_FILES = [
        SERVICES_DIR / "shared" / "__init__.py",
        SERVICES_DIR / "shared" / "auth.py",
        SERVICES_DIR / "shared" / "mcp_http.py",
        SERVICES_DIR / "mcp-data" / "app.py",
        SERVICES_DIR / "mcp-knowledge" / "app.py",
        SERVICES_DIR / "mcp-actions" / "app.py",
    ]

    MCP_SERVICES = ("mcp-data", "mcp-knowledge", "mcp-actions")

    def test_all_python_files_parse_and_compile(self) -> None:
        for py_file in self.PYTHON_FILES:
            self.assertTrue(py_file.is_file(), msg=f"Missing file: {py_file}")
            source = py_file.read_text(encoding="utf-8")
            ast.parse(source, filename=str(py_file))
            compile(source, str(py_file), "exec")

    def test_dockerfiles_follow_services_build_context(self) -> None:
        for svc in self.MCP_SERVICES:
            dockerfile = SERVICES_DIR / svc / "Dockerfile"
            self.assertTrue(dockerfile.is_file(), msg=f"Missing {dockerfile}")
            text = dockerfile.read_text(encoding="utf-8")
            self.assertIn("FROM python:3.12-slim", text)
            self.assertIn(f"COPY {svc}/requirements.txt ./requirements.txt", text)
            self.assertIn("COPY shared ./shared", text)
            self.assertIn(f"COPY {svc}/app.py ./app.py", text)
            self.assertIn("EXPOSE 8000", text)
            self.assertIn('CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]', text)

    def test_requirements_files_present_with_core_packages(self) -> None:
        expected_extra = {
            "mcp-data": ("psycopg[binary]", "httpx"),
            "mcp-knowledge": ("httpx",),
            "mcp-actions": ("psycopg[binary]",),
        }
        for svc in self.MCP_SERVICES:
            req_file = SERVICES_DIR / svc / "requirements.txt"
            self.assertTrue(req_file.is_file(), msg=f"Missing {req_file}")
            text = req_file.read_text(encoding="utf-8")
            for base_pkg in ("mcp", "fastapi", "uvicorn[standard]", "prometheus-client"):
                self.assertRegex(text, re.escape(base_pkg), msg=f"{svc} missing {base_pkg}")
            for extra_pkg in expected_extra[svc]:
                self.assertRegex(text, re.escape(extra_pkg), msg=f"{svc} missing {extra_pkg}")


if __name__ == "__main__":
    unittest.main()
