"""FastAPI application for the Vin-Day28 stateless Lakehouse Pipeline service."""

from __future__ import annotations

import hmac
import logging
import uuid
from typing import Any, Callable

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .config import KNOWN_DELTA_TABLES, Settings
from .metrics import hydrate_from_manifest, record_step_outcome, render_metrics
from .steps_cdc import (
    ContractViolationError,
    run_bronze,
    run_contract,
    run_gold,
    run_publish,
    run_silver,
)
from .steps_docs import (
    run_docs_bronze,
    run_docs_contract,
    run_docs_embed,
    run_docs_silver,
)
from .storage import LakeStorage

logger = logging.getLogger("vin_day28.pipeline")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = FastAPI(title="vin-day28 Pipeline Service", version="1.0.0")

_settings: Settings | None = None
_storage: LakeStorage | None = None


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings.from_env()
    return _settings


def get_storage(settings: Settings = Depends(get_settings)) -> LakeStorage:
    global _storage
    if _storage is None:
        _storage = LakeStorage(settings)
    return _storage


def require_pipeline_token(
    authorization: str | None = Header(default=None),
    settings: Settings = Depends(get_settings),
) -> None:
    expected = settings.pipeline_token
    if not expected:
        raise HTTPException(status_code=401, detail="PIPELINE_TOKEN is not configured")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")
    provided = authorization[len("Bearer ") :].strip()
    if not provided or not hmac.compare_digest(provided, expected):
        raise HTTPException(status_code=401, detail="Invalid Bearer token")


class StepRequest(BaseModel):
    airflow_run_id: str = Field(
        default_factory=lambda: f"manual-{uuid.uuid4().hex[:12]}",
        min_length=1,
        max_length=200,
    )


def _execute_step(
    step_name: str,
    runner: Callable[[Settings, LakeStorage, str], dict[str, Any]],
    req: StepRequest,
    settings: Settings,
    storage: LakeStorage,
) -> Any:
    try:
        result = runner(settings, storage, req.airflow_run_id)
        record_step_outcome(step_name, "success")
        return result
    except ContractViolationError as exc:
        record_step_outcome(step_name, "failed")
        logger.warning("Contract violation in %s: %s", step_name, exc.failed)
        return JSONResponse(
            status_code=422,
            content={
                "message": str(exc),
                "scope": exc.scope,
                "failed": exc.failed,
                "report_key": exc.report_key,
                "quarantine_key": exc.quarantine_key,
            },
        )
    except Exception as exc:
        record_step_outcome(step_name, "failed")
        logger.exception("Step %s failed", step_name)
        raise HTTPException(status_code=500, detail=f"Step {step_name} failed: {exc}") from exc


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics(storage: LakeStorage = Depends(get_storage)) -> Response:
    try:
        manifest = storage.get_json("manifests/latest.json")
        hydrate_from_manifest(manifest)
    except Exception:
        logger.debug("Could not hydrate metrics from manifests/latest.json", exc_info=True)
    payload, content_type = render_metrics()
    return Response(content=payload, media_type=content_type)


@app.post("/steps/bronze", dependencies=[Depends(require_pipeline_token)])
def step_bronze(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("bronze", run_bronze, req or StepRequest(), settings, storage)


@app.post("/steps/silver", dependencies=[Depends(require_pipeline_token)])
def step_silver(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("silver", run_silver, req or StepRequest(), settings, storage)


@app.post("/steps/contract", dependencies=[Depends(require_pipeline_token)])
def step_contract(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("contract", run_contract, req or StepRequest(), settings, storage)


@app.post("/steps/gold", dependencies=[Depends(require_pipeline_token)])
def step_gold(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("gold", run_gold, req or StepRequest(), settings, storage)


@app.post("/steps/publish", dependencies=[Depends(require_pipeline_token)])
def step_publish(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("publish", run_publish, req or StepRequest(), settings, storage)


@app.post("/steps/docs_bronze", dependencies=[Depends(require_pipeline_token)])
def step_docs_bronze(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("docs_bronze", run_docs_bronze, req or StepRequest(), settings, storage)


@app.post("/steps/docs_silver", dependencies=[Depends(require_pipeline_token)])
def step_docs_silver(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("docs_silver", run_docs_silver, req or StepRequest(), settings, storage)


@app.post("/steps/docs_contract", dependencies=[Depends(require_pipeline_token)])
def step_docs_contract(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("docs_contract", run_docs_contract, req or StepRequest(), settings, storage)


@app.post("/steps/docs_embed", dependencies=[Depends(require_pipeline_token)])
def step_docs_embed(
    req: StepRequest | None = None,
    settings: Settings = Depends(get_settings),
    storage: LakeStorage = Depends(get_storage),
) -> Any:
    return _execute_step("docs_embed", run_docs_embed, req or StepRequest(), settings, storage)


@app.get("/publication", dependencies=[Depends(require_pipeline_token)])
def get_publication(storage: LakeStorage = Depends(get_storage)) -> dict[str, Any]:
    manifest = storage.get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication manifest found yet")
    return manifest


@app.get("/facts/{account_id}", dependencies=[Depends(require_pipeline_token)])
def get_account_facts(
    account_id: str,
    storage: LakeStorage = Depends(get_storage),
) -> dict[str, Any]:
    manifest = storage.get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication manifest found yet")

    delta_ver = manifest.get("account_facts_delta_version")
    arrow_tbl = storage.read_delta_arrow("gold/account_facts", version=delta_ver)
    if arrow_tbl is None:
        raise HTTPException(status_code=404, detail="gold/account_facts table not found")

    import duckdb

    con = duckdb.connect(":memory:")
    try:
        con.register("gold_account_facts", arrow_tbl)
        cur = con.execute(
            "SELECT * FROM gold_account_facts WHERE account_id = ? LIMIT 1",
            [account_id],
        )
        row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Account {account_id!r} not found in Gold")
        cols = [d[0] for d in cur.description]
        result = dict(zip(cols, row))
        result["gold_version"] = int(manifest["gold_version"])
        return result
    finally:
        con.close()


@app.get("/gold/region_summary", dependencies=[Depends(require_pipeline_token)])
def get_region_summary(storage: LakeStorage = Depends(get_storage)) -> dict[str, Any]:
    manifest = storage.get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication manifest found yet")

    delta_ver = manifest.get("region_summary_delta_version")
    arrow_tbl = storage.read_delta_arrow("gold/region_summary", version=delta_ver)
    if arrow_tbl is None:
        raise HTTPException(status_code=404, detail="gold/region_summary table not found")

    return {
        "gold_version": int(manifest["gold_version"]),
        "regions": arrow_tbl.to_pylist(),
    }


@app.get("/tables", dependencies=[Depends(require_pipeline_token)])
def get_tables(storage: LakeStorage = Depends(get_storage)) -> dict[str, Any]:
    tables: list[dict[str, Any]] = []
    for table_path in KNOWN_DELTA_TABLES:
        info = storage.delta_table_info(table_path)
        if info is not None:
            tables.append(info)
    return {"tables": tables}


@app.get("/lineage/events", dependencies=[Depends(require_pipeline_token)])
def get_lineage_events(
    limit: int = Query(default=20, ge=1, le=200),
    storage: LakeStorage = Depends(get_storage),
) -> dict[str, Any]:
    events = storage.list_recent_json("lineage/", limit=limit)
    return {"count": len(events), "events": events}
