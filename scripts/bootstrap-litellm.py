#!/usr/bin/env python3
"""Idempotently bootstrap LiteLLM virtual keys and persist plaintext tokens to .work/litellm-keys.env."""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BASE_URL = "http://127.0.0.1:28108"
DEFAULT_ENV_FILE = REPO_ROOT / ".env"
DEFAULT_KEYS_FILE = REPO_ROOT / ".work" / "litellm-keys.env"


@dataclass(frozen=True)
class VirtualKeySpec:
    alias: str
    models: tuple[str, ...]
    max_budget: float | None = None

    @property
    def env_var(self) -> str:
        return "LITELLM_KEY_" + self.alias.upper().replace("-", "_")


DEFAULT_KEY_SPECS: tuple[VirtualKeySpec, ...] = (
    VirtualKeySpec(alias="agent-api", models=("llm", "embed"), max_budget=1.00),
    VirtualKeySpec(alias="research-agent", models=("llm", "embed"), max_budget=0.50),
    VirtualKeySpec(alias="pipeline", models=("embed",), max_budget=None),
    VirtualKeySpec(alias="mcp-knowledge", models=("embed",), max_budget=None),
)


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE entries from an env file."""
    if not path.is_file():
        return {}
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
            value = value[1:-1]
        if key:
            values[key] = value
    return values


def write_secure_env(path: Path, entries: dict[str, str]) -> None:
    """Write env entries with LF line endings and 0o600 permissions on POSIX."""
    path.parent.mkdir(parents=True, exist_ok=True)
    content = "".join(f"{key}={value}\n" for key, value in entries.items())
    if os.name != "nt":
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(content)
        finally:
            os.chmod(path, 0o600)
    else:
        with path.open("w", encoding="utf-8", newline="\n") as fh:
            fh.write(content)


def load_master_key(env_file: Path) -> str:
    """Resolve LITELLM_MASTER_KEY from env_file or process environment."""
    env_values = parse_env_file(env_file)
    master_key = env_values.get("LITELLM_MASTER_KEY", "").strip()
    if not master_key:
        master_key = os.environ.get("LITELLM_MASTER_KEY", "").strip()
    if not master_key:
        raise ValueError(
            f"LITELLM_MASTER_KEY not found in {env_file} or environment. "
            "Run scripts/init-env.py first."
        )
    return master_key


def _request_json(
    method: str,
    url: str,
    master_key: str,
    payload: dict[str, Any] | None = None,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
    timeout: float = 30.0,
) -> Any:
    headers = {
        "Authorization": f"Bearer {master_key}",
        "Accept": "application/json",
    }
    data: bytes | None = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"LiteLLM API {method} {url} failed with HTTP {exc.code}: {body}") from exc


def list_existing_keys(
    base_url: str,
    master_key: str,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> dict[str, list[dict[str, Any]]]:
    """Fetch existing virtual keys from LiteLLM and group by key_alias."""
    url = f"{base_url.rstrip('/')}/key/list?return_full_object=true"
    resp = _request_json("GET", url, master_key, urlopen=urlopen)
    if isinstance(resp, dict):
        raw_keys = resp.get("keys", [])
    elif isinstance(resp, list):
        raw_keys = resp
    else:
        raise ValueError(f"Unexpected /key/list response type: {type(resp).__name__}")

    by_alias: dict[str, list[dict[str, Any]]] = {}
    for item in raw_keys:
        if not isinstance(item, dict):
            continue
        alias = item.get("key_alias")
        if isinstance(alias, str) and alias:
            by_alias.setdefault(alias, []).append(item)
    return by_alias


def _build_key_payload(spec: VirtualKeySpec, key_field_name: str, key_field_value: str) -> dict[str, Any]:
    payload: dict[str, Any] = {
        key_field_name: key_field_value,
        "models": list(spec.models),
    }
    if spec.max_budget is not None:
        payload["max_budget"] = spec.max_budget
    return payload


def bootstrap_keys(
    base_url: str = DEFAULT_BASE_URL,
    master_key: str = "",
    keys_file: Path = DEFAULT_KEYS_FILE,
    rotate: bool = False,
    specs: tuple[VirtualKeySpec, ...] = DEFAULT_KEY_SPECS,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> dict[str, str]:
    """Ensure all required LiteLLM virtual keys exist and match configured budgets/models.

    Returns a mapping of alias -> action ('created' | 'updated' | 'rotated').
    """
    if not master_key:
        raise ValueError("master_key must be non-empty")

    base_clean = base_url.rstrip("/")
    existing_by_alias = list_existing_keys(base_clean, master_key, urlopen=urlopen)
    local_keys = parse_env_file(keys_file)
    actions: dict[str, str] = {}

    for spec in specs:
        existing_entries = existing_by_alias.get(spec.alias, [])
        local_plaintext = local_keys.get(spec.env_var, "").strip()

        if not existing_entries:
            gen_payload = _build_key_payload(spec, "key_alias", spec.alias)
            created = _request_json(
                "POST",
                f"{base_clean}/key/generate",
                master_key,
                payload=gen_payload,
                urlopen=urlopen,
            )
            plaintext = str(created.get("key") or "").strip()
            if not plaintext:
                raise RuntimeError(f"LiteLLM /key/generate did not return a plaintext key for {spec.alias}")
            local_keys[spec.env_var] = plaintext
            actions[spec.alias] = "created"
            continue

        hashed_tokens = [
            str(entry.get("token") or entry.get("key") or "").strip()
            for entry in existing_entries
        ]
        hashed_tokens = [tok for tok in hashed_tokens if tok]
        if not hashed_tokens:
            raise RuntimeError(
                f"LiteLLM /key/list returned existing alias {spec.alias!r} without a token identifier"
            )

        if local_plaintext:
            update_payload = _build_key_payload(spec, "key", hashed_tokens[0])
            _request_json(
                "POST",
                f"{base_clean}/key/update",
                master_key,
                payload=update_payload,
                urlopen=urlopen,
            )
            actions[spec.alias] = "updated"
            continue

        if not rotate:
            raise RuntimeError(
                f"Virtual key alias {spec.alias!r} already exists in LiteLLM DB, "
                f"but plaintext token {spec.env_var} is missing from {keys_file}. "
                "Re-run with --rotate to delete and regenerate the key."
            )

        _request_json(
            "POST",
            f"{base_clean}/key/delete",
            master_key,
            payload={"keys": hashed_tokens},
            urlopen=urlopen,
        )
        gen_payload = _build_key_payload(spec, "key_alias", spec.alias)
        rotated = _request_json(
            "POST",
            f"{base_clean}/key/generate",
            master_key,
            payload=gen_payload,
            urlopen=urlopen,
        )
        plaintext = str(rotated.get("key") or "").strip()
        if not plaintext:
            raise RuntimeError(f"LiteLLM /key/generate did not return a plaintext key during rotate for {spec.alias}")
        local_keys[spec.env_var] = plaintext
        actions[spec.alias] = "rotated"

    write_secure_env(keys_file, local_keys)
    return actions


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Bootstrap LiteLLM virtual keys idempotently and save plaintext tokens to .work/litellm-keys.env."
    )
    parser.add_argument(
        "--base-url",
        default=DEFAULT_BASE_URL,
        help=f"LiteLLM gateway base URL (default: {DEFAULT_BASE_URL}).",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=DEFAULT_ENV_FILE,
        help=f"Path to .env containing LITELLM_MASTER_KEY (default: {DEFAULT_ENV_FILE}).",
    )
    parser.add_argument(
        "--keys-file",
        type=Path,
        default=DEFAULT_KEYS_FILE,
        help=f"Output path for generated virtual keys (default: {DEFAULT_KEYS_FILE}).",
    )
    parser.add_argument(
        "--rotate",
        action="store_true",
        help="Delete and regenerate keys that exist in LiteLLM DB without a local plaintext token.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        master_key = load_master_key(args.env_file)
        actions = bootstrap_keys(
            base_url=args.base_url,
            master_key=master_key,
            keys_file=args.keys_file,
            rotate=args.rotate,
        )
    except (ValueError, RuntimeError, urllib.error.URLError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    summary = ", ".join(f"{alias}={status}" for alias, status in actions.items())
    print(f"LiteLLM virtual keys bootstrapped ({summary}) -> {args.keys_file}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
