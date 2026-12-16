"""Lightweight offline OpenAI-compatible /v1/embeddings server powered by ONNX Runtime."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from tokenizers import Tokenizer

MODEL_DIR = Path(os.environ.get("EMBEDDING_MODEL_DIR", "/models/paraphrase-multilingual-MiniLM-L12-v2"))
SERVED_MODEL_NAME = os.environ.get("SERVED_MODEL_NAME", "embed")
MAX_MODEL_LEN = int(os.environ.get("MAX_MODEL_LEN", "512"))
EMBEDDING_DIM = 384


class EmbeddingRequest(BaseModel):
    model: str = SERVED_MODEL_NAME
    input: str | list[str]
    encoding_format: str | None = None


class ONNXEmbedder:
    """Runs mean-pooled 384-dim sentence-transformers inference offline via ONNX Runtime."""

    def __init__(self, model_dir: Path, max_length: int = MAX_MODEL_LEN) -> None:
        tokenizer_path = model_dir / "tokenizer.json"
        onnx_path = model_dir / "onnx" / "model.onnx"
        if not tokenizer_path.is_file():
            raise FileNotFoundError(f"Tokenizer not found: {tokenizer_path}")
        if not onnx_path.is_file():
            raise FileNotFoundError(f"ONNX model not found: {onnx_path}")

        self.tokenizer = Tokenizer.from_file(str(tokenizer_path))
        self.tokenizer.enable_truncation(max_length=max_length)
        self.tokenizer.enable_padding(pad_id=0, pad_token="<pad>")

        sess_opts = ort.SessionOptions()
        sess_opts.intra_op_num_threads = int(os.environ.get("ORT_NUM_THREADS", "2"))
        sess_opts.inter_op_num_threads = 1
        self.session = ort.InferenceSession(
            str(onnx_path),
            sess_options=sess_opts,
            providers=["CPUExecutionProvider"],
        )
        self.input_names = {inp.name for inp in self.session.get_inputs()}

    def embed(self, texts: list[str]) -> tuple[list[list[float]], int]:
        if not texts:
            return [], 0

        encodings = self.tokenizer.encode_batch(texts)
        input_ids = np.asarray([e.ids for e in encodings], dtype=np.int64)
        attention_mask = np.asarray([e.attention_mask for e in encodings], dtype=np.int64)
        token_count = int(attention_mask.sum())

        feeds: dict[str, np.ndarray] = {
            "input_ids": input_ids,
            "attention_mask": attention_mask,
        }
        if "token_type_ids" in self.input_names:
            feeds["token_type_ids"] = np.asarray([e.type_ids for e in encodings], dtype=np.int64)

        outputs = self.session.run(None, feeds)
        token_embeddings = outputs[0]  # (batch, seq_len, hidden_size=384)

        # Sentence-Transformers mean pooling matching 1_Pooling/config.json
        mask = attention_mask[:, :, None].astype(np.float32)
        summed = (token_embeddings * mask).sum(axis=1)
        counts = np.clip(mask.sum(axis=1), a_min=1e-9, a_max=None)
        pooled = summed / counts

        if pooled.shape[-1] != EMBEDDING_DIM:
            raise RuntimeError(f"Unexpected embedding dimension {pooled.shape[-1]}, expected {EMBEDDING_DIM}")

        return [[float(x) for x in row] for row in pooled], token_count


_embedder: ONNXEmbedder | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _embedder
    _embedder = ONNXEmbedder(MODEL_DIR, max_length=MAX_MODEL_LEN)
    yield
    _embedder = None


app = FastAPI(title="Vin Day 28 ONNX Embedding Server", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, Any]:
    if _embedder is None:
        raise HTTPException(status_code=503, detail="Embedding model not initialized")
    return {"status": "ok", "model": SERVED_MODEL_NAME, "dimensions": EMBEDDING_DIM}


@app.get("/v1/models")
def list_models() -> dict[str, Any]:
    return {
        "object": "list",
        "data": [
            {
                "id": SERVED_MODEL_NAME,
                "object": "model",
                "owned_by": "vin-day28-local-onnx",
            }
        ],
    }


@app.post("/v1/embeddings")
def create_embeddings(req: EmbeddingRequest) -> dict[str, Any]:
    if _embedder is None:
        raise HTTPException(status_code=503, detail="Embedding model not initialized")

    texts = [req.input] if isinstance(req.input, str) else list(req.input)
    if not texts:
        raise HTTPException(status_code=400, detail="input must not be empty")

    vectors, token_count = _embedder.embed(texts)
    return {
        "object": "list",
        "data": [
            {
                "object": "embedding",
                "index": idx,
                "embedding": vec,
            }
            for idx, vec in enumerate(vectors)
        ],
        "model": req.model or SERVED_MODEL_NAME,
        "usage": {
            "prompt_tokens": token_count,
            "total_tokens": token_count,
        },
    }
