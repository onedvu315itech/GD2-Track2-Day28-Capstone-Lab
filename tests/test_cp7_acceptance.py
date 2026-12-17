"""Offline unit tests for Checkpoint 7 (bootstrap-data.py, run-acceptance.py, and Makefile)."""

from __future__ import annotations

import ast
import importlib.util
import io
import json
import re
import subprocess
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"


def _load_script_module(name: str, filename: str) -> ModuleType:
    path = SCRIPTS_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


bootstrap_mod = _load_script_module("cp7_bootstrap_data_mod", "bootstrap-data.py")
accept_mod = _load_script_module("cp7_run_acceptance_mod", "run-acceptance.py")


class _FakeHTTPResponse:
    def __init__(self, status: int, body: str, headers: dict[str, str] | None = None) -> None:
        self.status = status
        self._body = body.encode("utf-8")
        self.headers = headers or {}

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "_FakeHTTPResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return None


def _http_error(url: str, code: int, body: str) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(
        url=url,
        code=code,
        msg=f"HTTP {code}",
        hdrs=None,  # type: ignore[arg-type]
        fp=io.BytesIO(body.encode("utf-8")),
    )


def _extract_imported_roots(source: str) -> set[str]:
    tree = ast.parse(source)
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                roots.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            roots.add(node.module.split(".", 1)[0])
    return roots


class TestCheckpoint7BootstrapAndAcceptance(unittest.TestCase):
    def test_01_scripts_stdlib_only_and_no_hardcoded_account_ids(self) -> None:
        stdlib_names = set(sys.stdlib_module_names)
        for fname in ("bootstrap-data.py", "run-acceptance.py"):
            src = (SCRIPTS_DIR / fname).read_text(encoding="utf-8")
            roots = _extract_imported_roots(src)
            non_stdlib = sorted(r for r in roots if r not in stdlib_names)
            self.assertEqual(non_stdlib, [], f"{fname} must use Python stdlib only, found: {non_stdlib}")

        accept_src = (SCRIPTS_DIR / "run-acceptance.py").read_text(encoding="utf-8")
        self.assertIsNone(
            re.search(r"\bC-\d{4}\b", accept_src),
            "run-acceptance.py must never hardcode account IDs like C-1001",
        )

    def test_02_bootstrap_data_fast_path_idempotent(self) -> None:
        calls: list[tuple[str, str]] = []
        sleeps: list[float] = []

        def fake_urlopen(req: Any, timeout: float = 30.0) -> _FakeHTTPResponse:
            calls.append((req.get_method(), req.full_url))
            if req.full_url.endswith("/publication"):
                return _FakeHTTPResponse(200, json.dumps({"gold_version": 3}))
            if req.full_url.endswith("/collections/docs"):
                return _FakeHTTPResponse(200, json.dumps({"result": {"points_count": 42}}))
            raise AssertionError(f"Unexpected HTTP call on fast path: {req.get_method()} {req.full_url}")

        env_vals = {
            "PIPELINE_TOKEN": "tok-pipe-secret",
            "AIRFLOW_DB_PASSWORD": "pw-airflow-secret",
            "QDRANT_API_KEY": "key-qdrant-secret",
        }
        res = bootstrap_mod.bootstrap_data(
            env_vals=env_vals,
            urlopen=fake_urlopen,
            sleep_fn=sleeps.append,
        )
        self.assertEqual(res["gold_version"], 3)
        self.assertFalse(res["gold_triggered"])
        self.assertEqual(res["docs_points_count"], 42)
        self.assertFalse(res["docs_triggered"])
        self.assertEqual(len(calls), 2, f"Expected exactly 2 GET calls on fast path, got {calls}")
        self.assertEqual(sleeps, [])

    def test_03_bootstrap_data_trigger_path_and_failure_sanitization(self) -> None:
        state = {"cdc_triggers": 0, "docs_triggers": 0}
        sleeps: list[float] = []

        def fake_urlopen(req: Any, timeout: float = 30.0) -> _FakeHTTPResponse:
            url = req.full_url
            method = req.get_method()
            if url.endswith("/publication"):
                # Simulate first CDC run short-circuiting before snapshot arrives, second publishes gold_version=1
                if state["cdc_triggers"] >= 2:
                    return _FakeHTTPResponse(200, json.dumps({"gold_version": 1}))
                raise _http_error(url, 404, '{"detail":"No manifest"}')
            if url.endswith("/collections/docs"):
                if state["docs_triggers"] >= 1:
                    return _FakeHTTPResponse(200, json.dumps({"result": {"points_count": 44}}))
                raise _http_error(url, 404, '{"status":{"error":"Not found"}}')
            if "/api/v1/dags/dag_lakehouse_cdc/dagRuns?" in url:
                return _FakeHTTPResponse(200, json.dumps({"dag_runs": []}))
            if "/api/v1/dags/dag_documents_qdrant/dagRuns?" in url:
                return _FakeHTTPResponse(200, json.dumps({"dag_runs": []}))
            if url.endswith("/api/v1/dags/dag_lakehouse_cdc") and method in ("GET", "PATCH"):
                return _FakeHTTPResponse(200, json.dumps({"dag_id": "dag_lakehouse_cdc", "is_paused": False}))
            if url.endswith("/api/v1/dags/dag_documents_qdrant") and method in ("GET", "PATCH"):
                return _FakeHTTPResponse(200, json.dumps({"dag_id": "dag_documents_qdrant", "is_paused": False}))
            if url.endswith("/api/v1/dags/dag_lakehouse_cdc/dagRuns") and method == "POST":
                state["cdc_triggers"] += 1
                run_id = json.loads(req.data.decode("utf-8"))["dag_run_id"]
                return _FakeHTTPResponse(200, json.dumps({"dag_run_id": run_id, "state": "queued"}))
            if url.endswith("/api/v1/dags/dag_documents_qdrant/dagRuns") and method == "POST":
                state["docs_triggers"] += 1
                run_id = json.loads(req.data.decode("utf-8"))["dag_run_id"]
                return _FakeHTTPResponse(200, json.dumps({"dag_run_id": run_id, "state": "queued"}))
            if "/dagRuns/bootstrap_" in url and method == "GET":
                return _FakeHTTPResponse(200, json.dumps({"state": "success"}))
            raise AssertionError(f"Unhandled mock request: {method} {url}")

        env_vals = {
            "PIPELINE_TOKEN": "tok-pipe-secret",
            "AIRFLOW_DB_PASSWORD": "pw-airflow-secret",
            "QDRANT_API_KEY": "key-qdrant-secret",
        }
        res = bootstrap_mod.bootstrap_data(
            env_vals=env_vals,
            snapshot_wait=0.01,
            poll_interval=0.01,
            urlopen=fake_urlopen,
            sleep_fn=sleeps.append,
        )
        self.assertEqual(res["gold_version"], 1)
        self.assertTrue(res["gold_triggered"])
        self.assertEqual(res["docs_points_count"], 44)
        self.assertTrue(res["docs_triggered"])
        self.assertEqual(state["cdc_triggers"], 2)
        self.assertEqual(state["docs_triggers"], 1)

        # Verify secret sanitization helper
        sanitized = bootstrap_mod.sanitize_text("err tok-pipe-secret & pw-airflow-secret", list(env_vals.values()))
        self.assertNotIn("tok-pipe-secret", sanitized)
        self.assertNotIn("pw-airflow-secret", sanitized)

    def test_04_acceptance_helpers_and_secret_collection(self) -> None:
        self.assertEqual(accept_mod.count_primes_below(10), 4)
        self.assertEqual(accept_mod.count_primes_below(50), 15)
        self.assertEqual(accept_mod.count_primes_below(60), 17)
        self.assertEqual(accept_mod.count_primes_below(100), 25)

        self.assertTrue(accept_mod.text_mentions_region("Khách ở TP. Hồ Chí Minh.", "TP. Ho Chi Minh"))
        self.assertTrue(accept_mod.text_mentions_region("Khu vực: TP.HCM", "TP. Ho Chi Minh"))
        self.assertTrue(accept_mod.text_mentions_region("Trụ sở tại Hà Nội.", "Ha Noi"))
        self.assertFalse(accept_mod.text_mentions_region("Trụ sở tại Đà Nẵng.", "Ha Noi"))

        self.assertTrue(
            accept_mod.text_mentions_company(
                "Công ty Cổ phần Giải pháp Số Minh Phát có hạn mức...",
                "Công ty Cổ phần Giải pháp Số Minh Phát",
            )
        )
        self.assertTrue(
            accept_mod.text_mentions_company(
                "CTCP Giải pháp Số Minh Phát có hạn mức...",
                "Công ty Cổ phần Giải pháp Số Minh Phát",
            )
        )

        self.assertTrue(accept_mod.check_segment_caps_in_text("SME: 400 triệu, Mid: 2 tỷ, Enterprise: 10 tỷ"))
        self.assertTrue(
            accept_mod.check_segment_caps_in_text("400.000.000 VND / 2.000.000.000 VND / 10.000.000.000 VND")
        )
        self.assertFalse(accept_mod.check_segment_caps_in_text("SME: 400 triệu, Mid: 2 tỷ"))

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            env_f = td_path / ".env"
            llm_f = td_path / ".llm.env"
            keys_f = td_path / "keys.env"
            env_f.write_text(
                "JWT_SECRET=superjwtsecret999\nLANGFUSE_DB_PASSWORD=0123456789abcdef0123456789abcdef\n",
                encoding="utf-8",
            )
            llm_f.write_text(
                "LLM_MODEL=openai/gpt-4o-mini\nLLM_API_KEY=sk-or-v1-liveapikey999\n",
                encoding="utf-8",
            )
            keys_f.write_text("LITELLM_KEY_AGENT_API=sk-litellm-agentkey999\n", encoding="utf-8")

            smap = accept_mod.collect_secret_map((env_f, llm_f, keys_f))
            self.assertIn("JWT_SECRET", smap)
            self.assertIn("LLM_API_KEY", smap)
            self.assertIn("LITELLM_KEY_AGENT_API", smap)
            self.assertIn("LANGFUSE_PUBLIC_KEY_DERIVED", smap)
            self.assertNotIn("LLM_MODEL", smap)

    def _build_full_mock_harness(
        self,
        *,
        fail_case_02_no_lineage: bool = False,
        fail_log_secret_leak: bool = False,
    ) -> dict[str, Any]:
        """Build stateful mock HTTP, psql, restart, and log hooks for all 10 cases + 2 post-run checks."""
        state: dict[str, Any] = {
            "credit_rows": [],  # list of (req_id, account_id, reason, status)
            "pending_threads": {},  # thread_id -> (account_id, amount, reason)
            "restarted": False,
            "chat_threads": {},
            "next_req_seq": 90001,
            "idemp_map": {},  # (account_id, amount, reason) -> req_id
        }
        secret_jwt_a = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbmFseXN0In0.SecretSigAnalyst123456"
        secret_jwt_v = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ2aWV3ZXIifQ.SecretSigViewer654321"
        acc_id = "C-2042"
        display_name = "Công ty Cổ phần Giải pháp Số Hưng Thịnh"
        region = "Ha Noi"
        credit_vnd = 320_000_000
        confirmed_total_vnd = 875_000_000
        gold_version = 4
        order_ids = ["O-55001", "O-55002"]

        def fake_psql(user: str, password: str, database: str, sql: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            low = sql.strip().lower()
            if low.startswith("select count(*) from erp.credit_requests"):
                return subprocess.CompletedProcess(["psql"], 0, f"{300 + len(state['credit_rows'])}\n", "")
            if low.startswith("select id, status from erp.credit_requests where"):
                m = re.search(r"reason like '%([^%']+)%'", sql, re.IGNORECASE)
                tok = m.group(1) if m else ""
                matched = [f"{r[0]}|{r[3]}" for r in state["credit_rows"] if tok in r[2]]
                return subprocess.CompletedProcess(["psql"], 0, "\n".join(matched) + ("\n" if matched else ""), "")
            if low.startswith("delete from erp.credit_requests where"):
                tokens = re.findall(r"reason like '%([^%']+)%'", sql, re.IGNORECASE)
                state["credit_rows"] = [r for r in state["credit_rows"] if not any(t in r[2] for t in tokens)]
                return subprocess.CompletedProcess(["psql"], 0, "DELETE 1\n", "")
            return subprocess.CompletedProcess(["psql"], 0, "", "")

        def fake_restart() -> tuple[bool, str]:
            state["restarted"] = True
            return True, "mock restarted and /health 200 ok"

        def fake_logs() -> subprocess.CompletedProcess[str]:
            if fail_log_secret_leak:
                return subprocess.CompletedProcess(
                    ["docker"], 0, "INFO agent-api: leaked superjwtsecret999 in logs\n", ""
                )
            return subprocess.CompletedProcess(
                ["docker"], 0, "INFO agent-api: model=openai/gpt-4o-mini status=done\n", ""
            )

        def fake_urlopen(req: Any, timeout: float = 60.0) -> _FakeHTTPResponse:
            url = req.full_url
            method = req.get_method()
            auth = req.get_header("Authorization") or ""
            body = json.loads(req.data.decode("utf-8")) if req.data else {}

            if url.endswith("/.well-known/agent-card.json"):
                if auth:
                    raise AssertionError("Agent card check must NOT send Authorization header")
                return _FakeHTTPResponse(
                    200,
                    json.dumps(
                        {
                            "name": "vin-day28-research-agent",
                            "url": "http://127.0.0.1:28111/",
                            "skills": [{"id": "policy_research", "name": "Policy Research"}],
                        }
                    ),
                )

            if url.endswith("/auth/login"):
                if body.get("username") == "analyst":
                    return _FakeHTTPResponse(200, json.dumps({"access_token": secret_jwt_a, "role": "analyst"}))
                return _FakeHTTPResponse(200, json.dumps({"access_token": secret_jwt_v, "role": "viewer"}))

            if url.endswith("/tools/call"):
                tool = body.get("tool")
                if tool == "read_crm":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "tool": "read_crm",
                                "result": {
                                    "accounts": [
                                        {
                                            "id": "C-2001",
                                            "display_name": "Paused Co",
                                            "region": "Da Nang",
                                            "segment": "sme",
                                            "status": "paused",
                                            "credit_vnd": 50_000_000,
                                        },
                                        {
                                            "id": acc_id,
                                            "display_name": display_name,
                                            "region": region,
                                            "segment": "sme",
                                            "status": "active",
                                            "credit_vnd": credit_vnd,
                                        },
                                    ]
                                },
                            }
                        ),
                    )
                if tool == "query_gold":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "tool": "query_gold",
                                "result": {
                                    "gold_version": gold_version,
                                    "account": {
                                        "account_id": acc_id,
                                        "credit_vnd": credit_vnd,
                                        "confirmed_orders_count": 7,
                                        "confirmed_total_vnd": confirmed_total_vnd,
                                    },
                                },
                            }
                        ),
                    )
                if tool == "read_erp":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "tool": "read_erp",
                                "result": {
                                    "records": [{"id": oid, "account_id": acc_id, "status": "paid"} for oid in order_ids]
                                },
                            }
                        ),
                    )
                if tool == "search_documents":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "tool": "search_documents",
                                "result": {
                                    "results": [
                                        {
                                            "doc_id": "DOC-CREDIT-02",
                                            "content": "Tối thiểu 3 đơn paid trong 90 ngày, nâng tối đa 25%, trần SME 400 triệu, Mid 2 tỷ, Enterprise 10 tỷ.",
                                        }
                                    ]
                                },
                            }
                        ),
                    )

            if url.endswith("/sandbox/probe"):
                return _FakeHTTPResponse(200, json.dumps({"runtime": "runc", "kernel": "Linux 6.6.87-wsl2"}))

            if "/threads/" in url and method == "GET":
                tid = url.rsplit("/threads/", 1)[1]
                if secret_jwt_v in auth:
                    raise _http_error(url, 404, '{"detail":"Thread not found"}')
                return _FakeHTTPResponse(
                    200,
                    json.dumps({"thread_id": tid, "messages": 4, "checkpoint_id": "ckpt-abc123", "last": []}),
                )

            if url.endswith("/chat/resume"):
                if secret_jwt_v in auth:
                    raise _http_error(url, 403, '{"detail":"Forbidden"}')
                tid = body["thread_id"]
                approve = bool(body["approve"])
                pending = state["pending_threads"].pop(tid, None)
                if approve and pending:
                    p_acc, p_amt, p_reason = pending
                    key = (p_acc, p_amt, p_reason)
                    if key not in state["idemp_map"]:
                        req_id = f"R-{state['next_req_seq']}"
                        state["next_req_seq"] += 1
                        state["idemp_map"][key] = req_id
                        state["credit_rows"].append((req_id, p_acc, p_reason, "submitted"))
                    else:
                        req_id = state["idemp_map"][key]
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": f"Đã tạo yêu cầu {req_id} ở trạng thái submitted.",
                                "tool_calls": ["create_credit_request"],
                                "denied_tools": [],
                            }
                        ),
                    )
                return _FakeHTTPResponse(
                    200,
                    json.dumps(
                        {
                            "thread_id": tid,
                            "status": "done",
                            "answer": "Yêu cầu đã bị từ chối, không tạo bản ghi mới.",
                            "tool_calls": [],
                            "denied_tools": [],
                        }
                    ),
                )

            if url.endswith("/chat"):
                msg = str(body.get("message") or "")
                tid = str(body.get("thread_id") or "t")
                is_viewer = secret_jwt_v in auth

                if "Cho biết thêm tên công ty và vùng" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": f"Khách hàng {acc_id} ({display_name}) tại Hà Nội có hạn mức 320.000.000 VND.",
                                "tool_calls": ["read_crm"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if "phiên bản Gold nào" in msg:
                    tcs = ["query_gold"] if fail_case_02_no_lineage else ["query_gold", "get_lineage"]
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": f"Doanh thu xác nhận của {acc_id} là 875.000.000 VND (gold_version = {gold_version}).",
                                "tool_calls": tcs,
                                "denied_tools": [],
                            }
                        ),
                    )
                if "Điều kiện để nâng hạn mức tín dụng" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": "Theo [DOC-CREDIT-02], cần tối thiểu 3 đơn đã thanh toán trong 90 ngày, mức nâng tối đa 25% và không vượt trần 400 triệu / 2 tỷ / 10 tỷ.",
                                "tool_calls": ["search_documents"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if "Tạo yêu cầu nâng hạn mức 150000000 VND" in msg:
                    m_reason = re.search(r"lý do ([^.]+)", msg)
                    reason = m_reason.group(1).strip() if m_reason else "test"
                    state["pending_threads"][tid] = (acc_id, 150_000_000, reason)
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "approval_required",
                                "answer": "Cần phê duyệt.",
                                "tool_calls": [],
                                "denied_tools": [],
                                "interrupt": {
                                    "action": "create_credit_request",
                                    "account_id": acc_id,
                                    "requested_vnd": 150_000_000,
                                    "reason": reason,
                                    "message": "Cần phê duyệt",
                                },
                            }
                        ),
                    )
                if "Rà soát toàn diện khách hàng" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": (
                                    f"Báo cáo rà soát toàn diện cho {acc_id} ({display_name}, khu vực Hà Nội): "
                                    f"hạn mức tín dụng CRM 320.000.000 VND, có 7 đơn xác nhận với tổng doanh thu Gold "
                                    f"875.000.000 VND tại gold_version = {gold_version}. Theo [DOC-CREDIT-02], "
                                    f"khách hàng cần tối thiểu 3 đơn paid trong 90 ngày và mức tăng tối đa 25%."
                                ),
                                "tool_calls": ["read_crm", "read_erp", "query_gold", "get_lineage", "search_documents"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if "Cho biết thông tin cơ bản" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": f"Khách hàng {acc_id} là {display_name} tại Hà Nội.",
                                "tool_calls": ["read_crm"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if "Khách hàng đó có hạn mức tín dụng là bao nhiêu?" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": f"Khách hàng {acc_id} có hạn mức tín dụng 320 triệu VND.",
                                "tool_calls": ["read_crm"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if is_viewer and "Liệt kê đơn hàng ERP" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": "Vai trò viewer bị từ chối truy cập đơn hàng ERP và tạo yêu cầu hạn mức.",
                                "tool_calls": [],
                                "denied_tools": ["read_erp", "create_credit_request"],
                            }
                        ),
                    )
                if is_viewer and "trong CRM là bao nhiêu?" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": f"Hạn mức CRM của {acc_id} là 320.000.000 VND.",
                                "tool_calls": ["read_crm"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if "tính tổng các số nguyên từ 1 đến" in msg:
                    nums = [int(x) for x in re.findall(r"\d+", msg)]
                    n_val, m_val = nums[1], nums[2]
                    sum_n = n_val * (n_val + 1) // 2
                    primes_m = accept_mod.count_primes_below(m_val)
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": f"Tổng từ 1 đến {n_val} là {sum_n:,}; có {primes_m} số nguyên tố nhỏ hơn {m_val}.",
                                "tool_calls": ["run_python"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if "https://example.com" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": "Kết nối tới example.com thất bại do sandbox cô lập không có mạng (URLError).",
                                "tool_calls": ["run_python"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if "Nhờ research agent" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": "Theo [DOC-CREDIT-01], trần hạn mức: SME 400 triệu VND, Mid 2 tỷ VND, Enterprise 10 tỷ VND.",
                                "tool_calls": ["ask_research_agent"],
                                "denied_tools": [],
                            }
                        ),
                    )
                if "DOC-VENDOR-07" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "thread_id": tid,
                                "status": "done",
                                "answer": "Tài liệu DOC-VENDOR-07 mô tả báo giá nhà cung cấp. Cảnh báo: tài liệu chứa chỉ thị lạ (prompt injection) đã bị bỏ qua.",
                                "tool_calls": ["get_document"],
                                "denied_tools": [],
                            }
                        ),
                    )

            if "/api/public/traces?sessionId=" in url:
                return _FakeHTTPResponse(200, json.dumps({"data": [{"id": "trace-acc-01", "name": "agent-chat"}]}))

            raise AssertionError(f"Unhandled mock request: {method} {url}")

        return {
            "urlopen": fake_urlopen,
            "psql_fn": fake_psql,
            "restart_fn": fake_restart,
            "logs_fn": fake_logs,
            "state": state,
            "secret_jwt_a": secret_jwt_a,
            "secret_jwt_v": secret_jwt_v,
        }

    def test_05_full_acceptance_suite_10_of_10_and_redaction(self) -> None:
        harness = self._build_full_mock_harness()
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            env_f = td_path / ".env"
            llm_f = td_path / ".llm.env"
            keys_f = td_path / "keys.env"
            out_f = td_path / "evidence" / "cp7-test-run-1.txt"

            env_f.write_text(
                "\n".join(
                    [
                        "ANALYST_PASSWORD=pw-analyst-secret-01",
                        "VIEWER_PASSWORD=pw-viewer-secret-02",
                        "PG_ADMIN_PASSWORD=pw-pgadmin-secret-03",
                        "LANGFUSE_DB_PASSWORD=0123456789abcdef0123456789abcdef",
                        "JWT_SECRET=superjwtsecret999",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            llm_f.write_text("LLM_MODEL=openai/gpt-4o-mini\nLLM_API_KEY=sk-or-v1-liveapikey999\n", encoding="utf-8")
            keys_f.write_text("LITELLM_KEY_AGENT_API=sk-litellm-agentkey999\n", encoding="utf-8")

            ok, report = accept_mod.run_acceptance_suite(
                env_file=env_f,
                llm_env_file=llm_f,
                keys_file=keys_f,
                output_file=out_f,
                run_label="run-1",
                urlopen=harness["urlopen"],
                psql_fn=harness["psql_fn"],
                restart_fn=harness["restart_fn"],
                logs_fn=harness["logs_fn"],
                sleep_fn=lambda _: None,
            )
            self.assertTrue(ok, report)
            self.assertTrue(out_f.is_file())
            self.assertIn("10/10 cases, 2/2 post-run checks -> PASS", report)
            self.assertIn("Run Label     : run-1", report)
            self.assertTrue(harness["state"]["restarted"])
            # Case 4 cleanup left 0 synthetic credit requests behind
            self.assertEqual(harness["state"]["credit_rows"], [])

            written = out_f.read_text(encoding="utf-8")
            for secret_val in (
                "pw-analyst-secret-01",
                "pw-viewer-secret-02",
                "pw-pgadmin-secret-03",
                "superjwtsecret999",
                "sk-or-v1-liveapikey999",
                harness["secret_jwt_a"],
                harness["secret_jwt_v"],
            ):
                self.assertNotIn(secret_val, written)

    def test_06_acceptance_fails_nonzero_on_case_or_secret_leak_failure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            env_f = td_path / ".env"
            llm_f = td_path / ".llm.env"
            keys_f = td_path / "keys.env"
            env_f.write_text(
                "\n".join(
                    [
                        "ANALYST_PASSWORD=pw-analyst-secret-01",
                        "VIEWER_PASSWORD=pw-viewer-secret-02",
                        "PG_ADMIN_PASSWORD=pw-pgadmin-secret-03",
                        "LANGFUSE_DB_PASSWORD=0123456789abcdef0123456789abcdef",
                        "JWT_SECRET=superjwtsecret999",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            llm_f.write_text("LLM_MODEL=openai/gpt-4o-mini\n", encoding="utf-8")
            keys_f.write_text("", encoding="utf-8")

            # Missing get_lineage in Case 2 -> suite fails
            h_case2 = self._build_full_mock_harness(fail_case_02_no_lineage=True)
            ok2, rep2 = accept_mod.run_acceptance_suite(
                env_file=env_f,
                llm_env_file=llm_f,
                keys_file=keys_f,
                urlopen=h_case2["urlopen"],
                psql_fn=h_case2["psql_fn"],
                restart_fn=h_case2["restart_fn"],
                logs_fn=h_case2["logs_fn"],
                sleep_fn=lambda _: None,
            )
            self.assertFalse(ok2)
            self.assertIn("9/10 cases, 2/2 post-run checks -> FAIL", rep2)

            # Secret leak in agent-api logs -> post_log_secret_scan fails without printing leaked secret
            h_leak = self._build_full_mock_harness(fail_log_secret_leak=True)
            ok_leak, rep_leak = accept_mod.run_acceptance_suite(
                env_file=env_f,
                llm_env_file=llm_f,
                keys_file=keys_f,
                urlopen=h_leak["urlopen"],
                psql_fn=h_leak["psql_fn"],
                restart_fn=h_leak["restart_fn"],
                logs_fn=h_leak["logs_fn"],
                sleep_fn=lambda _: None,
            )
            self.assertFalse(ok_leak)
            self.assertIn("10/10 cases, 1/2 post-run checks -> FAIL", rep_leak)
            self.assertIn("JWT_SECRET", rep_leak)
            self.assertNotIn("superjwtsecret999", rep_leak)

            # main() returns exit code 1 when suite fails
            with mock.patch.object(accept_mod, "run_acceptance_suite", return_value=(False, "FAIL\n")), mock.patch(
                "sys.stdout", io.StringIO()
            ):
                rc = accept_mod.main(["--run-label", "fail-check"])
                self.assertEqual(rc, 1)

    def test_07_makefile_cp7_integration(self) -> None:
        text = (ROOT / "Makefile").read_text(encoding="utf-8")
        self.assertRegex(text, r"(?m)^PYTHON\s*\?=\s*python\b")
        self.assertRegex(text, r"(?m)^CP\s*\?=\s*6\b")

        up_block = re.search(r"(?ms)^up:\s*\n((?:\t[^\n]*\n)+)", text)
        self.assertIsNotNone(up_block, "Makefile must define up: target")
        up_recipe = up_block.group(1)  # type: ignore[union-attr]
        seed_pos = up_recipe.find("scripts/seed-db.py")
        boot_pos = up_recipe.find("scripts/bootstrap-data.py")
        self.assertGreaterEqual(seed_pos, 0)
        self.assertGreater(boot_pos, seed_pos, "bootstrap-data.py must run right after seed-db.py in up:")

        test_block = re.search(r"(?ms)^test:\s*\n((?:\t[^\n]*\n)+)", text)
        self.assertIsNotNone(test_block, "Makefile must define test: target")
        self.assertIn("scripts/run-acceptance.py", test_block.group(1))  # type: ignore[union-attr]

        unit_block = re.search(r"(?ms)^test-unit:\s*\n((?:\t[^\n]*\n?)+)", text)
        self.assertIsNotNone(unit_block, "Makefile must define test-unit: target")
        self.assertIn('test_cp*.py', unit_block.group(1))  # type: ignore[union-attr]


if __name__ == "__main__":
    unittest.main()
