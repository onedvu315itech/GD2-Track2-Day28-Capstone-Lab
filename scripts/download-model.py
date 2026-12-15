#!/usr/bin/env python3
"""Download the offline 384-dim multilingual embedding model via HF Hub API."""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Callable

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_REPO_ID = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
DEFAULT_MODEL_DIR = REPO_ROOT / "models" / "paraphrase-multilingual-MiniLM-L12-v2"
DEFAULT_BASE_URL = "https://huggingface.co"
CHUNK_SIZE = 64 * 1024

WEIGHT_FILES = ("model.safetensors", "pytorch_model.bin")
TOKENIZER_FILES = ("tokenizer.json", "tokenizer_config.json", "sentencepiece.bpe.model")


def _non_empty_file(path: Path) -> bool:
    return path.is_file() and path.stat().st_size > 0


def is_model_ready(model_dir: Path) -> bool:
    """Return True if all required model config, pooling, weights, and tokenizer files exist."""
    if not _non_empty_file(model_dir / "config.json"):
        return False
    if not _non_empty_file(model_dir / "1_Pooling" / "config.json"):
        return False
    if not any(_non_empty_file(model_dir / name) for name in WEIGHT_FILES):
        return False
    if not any(_non_empty_file(model_dir / name) for name in TOKENIZER_FILES):
        return False
    return True


def _safe_target_path(model_dir: Path, rel_path: str) -> Path:
    """Resolve a repository-relative path safely inside model_dir."""
    normalized = rel_path.strip().lstrip("/")
    if not normalized:
        raise ValueError("Empty file path in model tree")
    parts = Path(normalized).parts
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError(f"Unsafe path in model tree: {rel_path!r}")
    root_resolved = model_dir.resolve()
    target = (root_resolved / normalized).resolve()
    try:
        target.relative_to(root_resolved)
    except ValueError as exc:
        raise ValueError(f"Path escapes target model directory: {rel_path!r}") from exc
    return target


def discover_model_files(
    base_url: str = DEFAULT_BASE_URL,
    repo_id: str = DEFAULT_REPO_ID,
    urlopen: Callable[..., object] = urllib.request.urlopen,
    timeout: float = 30.0,
) -> list[dict[str, object]]:
    """Query Hugging Face Hub API for all files in the model repository."""
    tree_url = f"{base_url.rstrip('/')}/api/models/{repo_id}/tree/main?recursive=true"
    req = urllib.request.Request(
        tree_url,
        headers={
            "User-Agent": "vin-day28-model-downloader/1.0",
            "Accept": "application/json",
        },
    )
    with urlopen(req, timeout=timeout) as resp:  # type: ignore[attr-defined]
        payload = json.loads(resp.read().decode("utf-8"))

    if not isinstance(payload, list):
        raise ValueError(f"Unexpected HF tree response type: {type(payload).__name__}")

    files: list[dict[str, object]] = []
    for item in payload:
        if isinstance(item, dict) and item.get("type") == "file" and isinstance(item.get("path"), str):
            files.append(item)
    if not files:
        raise ValueError(f"No downloadable files found for {repo_id}")
    return files


def download_file(
    url: str,
    dest_path: Path,
    expected_size: int | None = None,
    force: bool = False,
    urlopen: Callable[..., object] = urllib.request.urlopen,
    timeout: float = 120.0,
) -> bool:
    """Stream a single file to <dest>.part and atomically rename into place.

    Returns True if downloaded, False if skipped because existing file matched.
    """
    if not force and dest_path.is_file():
        size = dest_path.stat().st_size
        if size > 0 and (expected_size is None or size == expected_size):
            return False

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_path.with_name(f"{dest_path.name}.part")
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "vin-day28-model-downloader/1.0"},
    )
    try:
        with urlopen(req, timeout=timeout) as resp:  # type: ignore[attr-defined]
            with part_path.open("wb") as fh:
                while True:
                    chunk = resp.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    fh.write(chunk)
                fh.flush()
                os.fsync(fh.fileno())
        os.replace(part_path, dest_path)
    except BaseException:
        if part_path.exists():
            part_path.unlink(missing_ok=True)
        raise
    return True


def download_model(
    model_dir: Path = DEFAULT_MODEL_DIR,
    repo_id: str = DEFAULT_REPO_ID,
    base_url: str = DEFAULT_BASE_URL,
    force: bool = False,
    urlopen: Callable[..., object] = urllib.request.urlopen,
) -> dict[str, object]:
    """Download model repository files idempotently into model_dir."""
    if not force and is_model_ready(model_dir):
        return {
            "skipped": True,
            "model_dir": str(model_dir),
            "downloaded_files": [],
            "total_files": 0,
        }

    files = discover_model_files(base_url=base_url, repo_id=repo_id, urlopen=urlopen)
    downloaded: list[str] = []
    base_clean = base_url.rstrip("/")

    for item in files:
        rel_path = str(item["path"])
        expected_size = item.get("size") if isinstance(item.get("size"), int) else None
        dest_path = _safe_target_path(model_dir, rel_path)
        encoded_rel = urllib.parse.quote(rel_path, safe="/")
        file_url = f"{base_clean}/{repo_id}/resolve/main/{encoded_rel}"
        did_download = download_file(
            url=file_url,
            dest_path=dest_path,
            expected_size=expected_size,
            force=force,
            urlopen=urlopen,
        )
        if did_download:
            downloaded.append(rel_path)

    if not is_model_ready(model_dir):
        raise RuntimeError(
            f"Download completed for {repo_id}, but required model files are missing in {model_dir}."
        )

    return {
        "skipped": False,
        "model_dir": str(model_dir),
        "downloaded_files": downloaded,
        "total_files": len(files),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Download sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2 for offline use."
    )
    parser.add_argument(
        "--model-dir",
        type=Path,
        default=DEFAULT_MODEL_DIR,
        help=f"Target directory (default: {DEFAULT_MODEL_DIR}).",
    )
    parser.add_argument(
        "--repo-id",
        default=DEFAULT_REPO_ID,
        help=f"Hugging Face model repo ID (default: {DEFAULT_REPO_ID}).",
    )
    parser.add_argument(
        "--base-url",
        default=DEFAULT_BASE_URL,
        help=f"Hugging Face base URL (default: {DEFAULT_BASE_URL}).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download all files even if the model is already present.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = download_model(
            model_dir=args.model_dir,
            repo_id=args.repo_id,
            base_url=args.base_url,
            force=args.force,
        )
    except (urllib.error.URLError, urllib.error.HTTPError, ValueError, RuntimeError, OSError) as exc:
        print(f"ERROR: Failed to download model: {exc}", file=sys.stderr)
        return 1

    if result["skipped"]:
        print(f"Model already present and valid at {result['model_dir']}; skipping download.")
    else:
        print(
            f"Model ready at {result['model_dir']} "
            f"({len(result['downloaded_files'])} downloaded, {result['total_files']} total files)."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
