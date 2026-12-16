import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from . import bronze, lakehouse


OPENLINEAGE_PRODUCER = "https://github.com/OpenLineage/OpenLineage/tree/1.26.0"
OPENLINEAGE_SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json"


@dataclass(frozen=True)
class StepOutcome:
    result: dict[str, Any]

    @property
    def changed(self) -> bool:
        return bool(self.result.get("changed", False))

    @property
    def rows(self) -> int:
        return int(self.result.get("rows", 0))


def _lineage_event(
    event_type: str,
    step: str,
    airflow_run_id: str,
    run_uuid: str,
    *,
    row_count: int | None = None,
    error: Exception | None = None,
) -> dict[str, Any]:
    event: dict[str, Any] = {
        "eventType": event_type,
        "eventTime": datetime.now(timezone.utc).isoformat(),
        "producer": OPENLINEAGE_PRODUCER,
        "schemaURL": OPENLINEAGE_SCHEMA,
        "run": {
            "runId": run_uuid,
            "facets": {
                "pipelineContext": {
                    "_producer": OPENLINEAGE_PRODUCER,
                    "_schemaURL": "https://vin-day28.local/spec/facets/1-0-0/PipelineContextRunFacet.json",
                    "airflowRunId": airflow_run_id,
                }
            },
        },
        "job": {
            "namespace": "vin-day28",
            "name": f"pipeline.{step}",
        },
    }
    if row_count is not None:
        event["outputs"] = [
            {
                "namespace": "s3://lake",
                "name": step,
                "outputFacets": {
                    "outputStatistics": {
                        "_producer": OPENLINEAGE_PRODUCER,
                        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputFacet.json",
                        "rowCount": row_count,
                    }
                },
            }
        ]
    if error is not None:
        event["eventType"] = "FAIL"
        event["run"]["facets"]["errorMessage"] = {
            "_producer": OPENLINEAGE_PRODUCER,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/ErrorMessageRunFacet.json",
            "message": str(error),
        }
    return event


def _record_lineage(
    event_type: str,
    step: str,
    airflow_run_id: str,
    run_uuid: str,
    **kwargs: Any,
) -> None:
    event = _lineage_event(
        event_type,
        step,
        airflow_run_id,
        run_uuid,
        **kwargs,
    )
    date_path = datetime.now(timezone.utc).strftime("%Y%m%d")
    key = f"lineage/{date_path}/{run_uuid}-{event['eventType'].lower()}.json"
    lakehouse._put_json(key, event)


def _dispatch(step: str, airflow_run_id: str) -> dict[str, Any]:
    if step == "bronze":
        result = bronze.run_bronze()
        return {
            "changed": result.changed,
            "rows": result.rows,
            "quarantined": result.quarantined,
            "offsets": result.offsets,
            "processed_by_topic": result.processed_by_topic,
            "quarantined_by_topic": result.quarantined_by_topic,
        }
    if step == "silver":
        return lakehouse.run_silver()
    if step == "contract":
        return lakehouse.run_contract(airflow_run_id)
    if step == "gold":
        return lakehouse.run_gold()
    if step == "publish":
        return lakehouse.run_publish()
    if step == "docs_bronze":
        from .documents import run_docs_bronze

        return run_docs_bronze()
    if step == "docs_silver":
        from .documents import run_docs_silver

        return run_docs_silver()
    if step == "docs_contract":
        from .documents import run_docs_contract

        return run_docs_contract(airflow_run_id)
    if step == "docs_embed":
        from .documents import run_docs_embed

        return run_docs_embed()
    raise ValueError(f"Unknown pipeline step: {step}")


def execute_step(step: str, airflow_run_id: str) -> StepOutcome:
    run_uuid = str(uuid.uuid4())
    _record_lineage("START", step, airflow_run_id, run_uuid)
    try:
        result = _dispatch(step, airflow_run_id)
    except Exception as error:
        _record_lineage(
            "FAIL",
            step,
            airflow_run_id,
            run_uuid,
            error=error,
        )
        raise

    _record_lineage(
        "COMPLETE",
        step,
        airflow_run_id,
        run_uuid,
        row_count=int(result.get("rows", 0)),
    )
    return StepOutcome(result)
