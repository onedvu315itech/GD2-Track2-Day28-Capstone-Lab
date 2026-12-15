#!/usr/bin/env python3
"""Initialize and validate .env and .llm.env files from .env.example."""

from __future__ import annotations

import argparse
import os
import secrets
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
LLM_EXCLUDED_KEYS = frozenset({"LLM_API_KEY", "LLM_MODEL"})
REQUIRED_LLM_KEYS = ("LLM_API_KEY", "LLM_MODEL")


def parse_example_keys(example_path: Path) -> list[str]:
    """Parse core variable names from .env.example, excluding LLM_* keys."""
    if not example_path.is_file():
        raise FileNotFoundError(f"Example env file not found: {example_path}")

    keys: list[str] = []
    seen: set[str] = set()
    for raw_line in example_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _ = line.split("=", 1)
        key = key.strip()
        if not key or key in LLM_EXCLUDED_KEYS or key in seen:
            continue
        seen.add(key)
        keys.append(key)
    return keys


def parse_env_file(env_path: Path) -> dict[str, str]:
    """Parse KEY=VALUE lines from an env file without printing values."""
    values: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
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


def validate_keys_present(values: dict[str, str], required_keys: list[str] | tuple[str, ...]) -> list[str]:
    """Return list of keys that are missing or have empty values."""
    return [key for key in required_keys if not values.get(key, "").strip()]


def write_secure_env(env_path: Path, entries: dict[str, str]) -> None:
    """Write env entries using LF line endings and 0o600 permissions on POSIX."""
    env_path.parent.mkdir(parents=True, exist_ok=True)
    content = "".join(f"{key}={value}\n" for key, value in entries.items())

    if os.name != "nt":
        fd = os.open(env_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(content)
        finally:
            os.chmod(env_path, 0o600)
    else:
        with env_path.open("w", encoding="utf-8", newline="\n") as fh:
            fh.write(content)


def init_env(
    env_file: Path,
    llm_env_file: Path,
    example_file: Path,
    force: bool = False,
) -> tuple[bool, str]:
    """Create or validate .env and validate .llm.env.

    Returns (created_or_overwritten, status_message).
    """
    core_keys = parse_example_keys(example_file)
    if not core_keys:
        raise ValueError(f"No core variables found in {example_file}")

    wrote_env = False
    if force or not env_file.exists():
        generated = {key: secrets.token_hex(16) for key in core_keys}
        write_secure_env(env_file, generated)
        wrote_env = True
        action_msg = f"Generated {env_file} with {len(core_keys)} random secrets."
    else:
        existing = parse_env_file(env_file)
        missing_core = validate_keys_present(existing, core_keys)
        if missing_core:
            raise ValueError(
                f"{env_file} is missing or has empty values for keys: {', '.join(missing_core)}. "
                "Re-run with --force to regenerate or populate the missing keys."
            )
        action_msg = f"Verified {env_file} ({len(core_keys)} core variables present; preserved)."

    if not llm_env_file.is_file():
        raise FileNotFoundError(
            f"Missing LLM config file: {llm_env_file}. "
            "Create it with LLM_API_KEY=<your-key> and LLM_MODEL=<provider/model> (chmod 600)."
        )

    llm_values = parse_env_file(llm_env_file)
    missing_llm = validate_keys_present(llm_values, REQUIRED_LLM_KEYS)
    if missing_llm:
        raise ValueError(
            f"{llm_env_file} is missing or has empty values for: {', '.join(missing_llm)}. "
            "Set non-empty LLM_API_KEY and LLM_MODEL before starting the stack."
        )

    return wrote_env, f"{action_msg} Verified {llm_env_file} (LLM_API_KEY and LLM_MODEL set)."


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Bootstrap .env secrets from .env.example and validate .llm.env."
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite an existing .env file with newly generated secrets.",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=REPO_ROOT / ".env",
        help="Path to the .env file (default: <repo>/.env).",
    )
    parser.add_argument(
        "--llm-env-file",
        type=Path,
        default=REPO_ROOT / ".llm.env",
        help="Path to the .llm.env file (default: <repo>/.llm.env).",
    )
    parser.add_argument(
        "--example-file",
        type=Path,
        default=REPO_ROOT / ".env.example",
        help="Path to the .env.example template (default: <repo>/.env.example).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        _, message = init_env(
            env_file=args.env_file,
            llm_env_file=args.llm_env_file,
            example_file=args.example_file,
            force=args.force,
        )
    except (FileNotFoundError, ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(message)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
