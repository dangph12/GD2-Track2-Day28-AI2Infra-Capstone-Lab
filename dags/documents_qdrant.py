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
            f"Document contract check failed: {response.text[:2000]}"
        )
    response.raise_for_status()
    return response.json()


def _run_docs_bronze(**context):
    return _call_pipeline("docs_bronze", **context)


def _run_docs_silver(**context):
    return _call_pipeline("docs_silver", **context)


def _run_docs_contract(**context):
    return _call_pipeline("docs_contract", **context)


def _run_docs_embed(**context):
    return _call_pipeline("docs_embed", **context)


def _documents_changed(**context) -> bool:
    result = context["ti"].xcom_pull(task_ids="docs_to_bronze")
    return bool(result and result.get("changed"))


with DAG(
    dag_id="documents_qdrant",
    description="Version policy documents and index validated content in Qdrant.",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cp3", "documents", "qdrant"],
) as dag:
    docs_to_bronze = PythonOperator(
        task_id="docs_to_bronze",
        python_callable=_run_docs_bronze,
    )
    changed = ShortCircuitOperator(
        task_id="documents_changed",
        python_callable=_documents_changed,
    )
    docs_to_silver = PythonOperator(
        task_id="docs_to_silver",
        python_callable=_run_docs_silver,
    )
    contract_check = PythonOperator(
        task_id="docs_contract_check",
        python_callable=_run_docs_contract,
    )
    docs_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=_run_docs_embed,
    )

    docs_to_bronze >> changed >> docs_to_silver >> contract_check >> docs_embed
