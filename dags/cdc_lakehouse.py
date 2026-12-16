from datetime import datetime, timedelta
import os

import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator


DEFAULT_ARGS = {
    "owner": "vin-day28",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}


def _call_pipeline(step: str, **context):
    base_url = os.environ["PIPELINE_BASE_URL"].rstrip("/")
    token = os.environ["PIPELINE_TOKEN"]
    response = requests.post(
        f"{base_url}/steps/{step}",
        headers={"Authorization": f"Bearer {token}"},
        json={"airflow_run_id": context["run_id"]},
        timeout=120,
    )
    if response.status_code == 422:
        raise AirflowFailException(
            f"Pipeline contract check failed: {response.text[:2000]}"
        )
    response.raise_for_status()
    return response.json()


def _run_bronze(**context):
    return _call_pipeline("bronze", **context)


def _run_silver(**context):
    return _call_pipeline("silver", **context)


def _run_contract(**context):
    return _call_pipeline("contract", **context)


def _run_gold(**context):
    return _call_pipeline("gold", **context)


def _run_publish(**context):
    return _call_pipeline("publish", **context)


def _bronze_changed(**context) -> bool:
    result = context["ti"].xcom_pull(task_ids="cdc_to_bronze")
    return bool(result and result.get("changed"))


with DAG(
    dag_id="cdc_lakehouse",
    description="Load CDC events into Bronze, validate Silver, build and publish Gold.",
    schedule="* * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cp3", "cdc", "lakehouse"],
) as dag:
    cdc_to_bronze = PythonOperator(
        task_id="cdc_to_bronze",
        python_callable=_run_bronze,
    )
    changed = ShortCircuitOperator(
        task_id="bronze_changed",
        python_callable=_bronze_changed,
    )
    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=_run_silver,
    )
    contract_check = PythonOperator(
        task_id="contract_check",
        python_callable=_run_contract,
    )
    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=_run_gold,
    )
    publish = PythonOperator(
        task_id="publish",
        python_callable=_run_publish,
    )

    cdc_to_bronze >> changed >> bronze_to_silver >> contract_check >> silver_to_gold >> publish
