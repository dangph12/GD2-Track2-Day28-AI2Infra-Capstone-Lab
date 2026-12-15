import pytest
from fastapi.testclient import TestClient

from services.pipeline.app import main
from services.pipeline.app.pipeline import StepOutcome

app = main.app


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    monkeypatch.setenv("PIPELINE_TOKEN", "test-pipeline-token")
    return TestClient(app)


def test_health_is_available_without_authentication() -> None:
    response = TestClient(app).get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Bearer wrong-token"},
        {"Authorization": "Basic test-pipeline-token"},
    ],
)
def test_pipeline_routes_reject_missing_or_invalid_bearer(
    client: TestClient,
    headers: dict[str, str],
) -> None:
    response = client.get("/publication", headers=headers)

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"


def test_routes_fail_closed_when_token_is_not_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PIPELINE_TOKEN", raising=False)

    response = TestClient(app).get(
        "/publication",
        headers={"Authorization": "Bearer test-pipeline-token"},
    )

    assert response.status_code == 503


def test_bronze_step_returns_ingestion_result(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        main,
        "execute_step",
        lambda step, run_id: StepOutcome(
            {
                "changed": True,
                "rows": 2,
                "quarantined": 1,
                "offsets": {"vin.crm.accounts:0": 3},
                "processed_by_topic": {"vin.crm.accounts": 2},
                "quarantined_by_topic": {"vin.crm.accounts": 1},
            }
        ),
    )

    response = client.post(
        "/steps/bronze",
        headers={"Authorization": "Bearer test-pipeline-token"},
        json={"airflow_run_id": "manual__test"},
    )

    assert response.status_code == 200
    assert response.json() == {
        "changed": True,
        "rows": 2,
        "quarantined": 1,
        "offsets": {"vin.crm.accounts:0": 3},
    }


def test_silver_step_dispatches_to_implemented_pipeline(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        main,
        "execute_step",
        lambda step, run_id: StepOutcome({"changed": True, "rows": 42}),
    )

    response = client.post(
        "/steps/silver",
        headers={"Authorization": "Bearer test-pipeline-token"},
        json={"airflow_run_id": "manual__test"},
    )

    assert response.status_code == 200
    assert response.json() == {"changed": True, "rows": 42}


def test_contract_failure_is_returned_as_422(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    violation = main.lakehouse.ContractViolation(
        {
            "failed": [{"id": "accounts_credit_segment_cap", "violations": 1}],
        }
    )

    def fail_contract(step: str, run_id: str) -> StepOutcome:
        raise violation

    monkeypatch.setattr(main, "execute_step", fail_contract)

    response = client.post(
        "/steps/contract",
        headers={"Authorization": "Bearer test-pipeline-token"},
        json={"airflow_run_id": "manual__test"},
    )

    assert response.status_code == 422
    assert response.json()["detail"]["failed"] == [
        {"id": "accounts_credit_segment_cap", "violations": 1}
    ]


def test_unknown_step_returns_not_found(client: TestClient) -> None:
    response = client.post(
        "/steps/not-a-step",
        headers={"Authorization": "Bearer test-pipeline-token"},
        json={"airflow_run_id": "manual__test"},
    )

    assert response.status_code == 404


def test_metrics_route_requires_authentication_and_exposes_pipeline_metrics(
    client: TestClient,
) -> None:
    unauthenticated = client.get("/metrics")
    authenticated = client.get(
        "/metrics",
        headers={"Authorization": "Bearer test-pipeline-token"},
    )

    assert unauthenticated.status_code == 401
    assert authenticated.status_code == 200
    assert "day28_pipeline_steps_total" in authenticated.text
