import os
import secrets
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel, Field
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

from . import lakehouse
from .pipeline import execute_step


PIPELINE_STEPS = frozenset(
    {
        "bronze",
        "silver",
        "contract",
        "gold",
        "publish",
        "docs_bronze",
        "docs_silver",
        "docs_contract",
        "docs_embed",
    }
)

STEP_REQUESTS = Counter(
    "day28_pipeline_steps_total",
    "Pipeline step requests by step and outcome.",
    labelnames=("step", "outcome"),
)
BRONZE_EVENTS = Counter(
    "day28_pipeline_bronze_events_total",
    "CDC records persisted or quarantined by source topic.",
    labelnames=("topic", "outcome"),
)
GOLD_VERSION = Gauge("day28_pipeline_gold_version", "Latest published Gold version.")
PUBLISHED_SECONDS = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp of the latest Gold publication.",
)
CDC_DELAY_SECONDS = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "Age in seconds of the latest processed CDC event.",
)


class StepRequest(BaseModel):
    airflow_run_id: str = Field(min_length=1, max_length=250)


def require_pipeline_token(
    authorization: Annotated[str | None, Header()] = None,
) -> None:
    expected = os.getenv("PIPELINE_TOKEN", "")
    if not expected:
        raise HTTPException(
            status_code=503,
            detail="Pipeline authorization is not configured.",
        )

    parts = authorization.split() if authorization else []
    if len(parts) != 2 or parts[0].casefold() != "bearer":
        raise HTTPException(
            status_code=401,
            detail="A valid Bearer token is required.",
            headers={"WWW-Authenticate": "Bearer"},
        )

    supplied = parts[1]
    if not secrets.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(
            status_code=401,
            detail="A valid Bearer token is required.",
            headers={"WWW-Authenticate": "Bearer"},
        )


app = FastAPI(title="Day28 Pipeline", version="0.1.0")
protected = APIRouter(dependencies=[Depends(require_pipeline_token)])


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@protected.post("/steps/{step}")
def run_step(step: str, request: StepRequest) -> dict[str, object]:
    if step not in PIPELINE_STEPS:
        raise HTTPException(status_code=404, detail="Unknown pipeline step.")
    try:
        outcome = execute_step(step, request.airflow_run_id)
    except lakehouse.ContractViolation as error:
        STEP_REQUESTS.labels(step=step, outcome="contract_failed").inc()
        raise HTTPException(
            status_code=422,
            detail={
                "message": str(error),
                "failed": error.report["failed"],
            },
        ) from error

    result = outcome.result
    status = "success" if outcome.changed else "unchanged"
    STEP_REQUESTS.labels(step=step, outcome=status).inc()
    for topic, count in result.get("processed_by_topic", {}).items():
        BRONZE_EVENTS.labels(topic=topic, outcome="processed").inc(count)
    for topic, count in result.get("quarantined_by_topic", {}).items():
        BRONZE_EVENTS.labels(topic=topic, outcome="quarantined").inc(count)
    if step == "publish":
        GOLD_VERSION.set(result["gold_version"])
        PUBLISHED_SECONDS.set(
            datetime.fromisoformat(result["published_at"]).timestamp()
        )
        CDC_DELAY_SECONDS.set(result["cdc_delay_seconds"])

    return {
        key: value
        for key, value in result.items()
        if key not in {"processed_by_topic", "quarantined_by_topic"}
    }


@protected.get("/publication")
def get_publication() -> dict[str, object]:
    return lakehouse.get_publication()


@protected.get("/facts/{account_id}")
def get_facts(account_id: str) -> dict[str, object]:
    publication = lakehouse.get_publication()
    version = int(publication["gold_version"])
    fact = lakehouse.get_facts(account_id, version)
    if fact is None:
        raise HTTPException(status_code=404, detail="Account facts not found.")
    return {**fact, "gold_version": version}


@protected.get("/gold/region_summary")
def get_region_summary() -> dict[str, object]:
    publication = lakehouse.get_publication()
    return {
        "gold_version": publication["gold_version"],
        "rows": lakehouse.get_region_summary(
            int(publication["region_summary_version"])
        ),
    }


@protected.get("/tables")
def get_tables() -> dict[str, object]:
    return lakehouse.get_tables()


@protected.get("/lineage/events")
def get_lineage_events(
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
) -> dict[str, object]:
    return {"events": lakehouse.get_lineage_events(limit)}


@protected.get("/metrics")
def metrics() -> Response:
    return Response(
        content=generate_latest(),
        headers={"Content-Type": CONTENT_TYPE_LATEST},
    )


app.include_router(protected)
