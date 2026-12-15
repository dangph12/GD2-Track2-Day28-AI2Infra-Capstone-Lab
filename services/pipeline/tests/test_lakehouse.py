import json
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest
from deltalake import DeltaTable

from services.pipeline.app import bronze, lakehouse


def record(topic: str, key_id: str, offset: int, operation: str, after: dict | None):
    return SimpleNamespace(
        topic=topic,
        partition=0,
        offset=offset,
        key=json.dumps({"id": key_id}).encode(),
        value=json.dumps(
            {
                "op": operation,
                "after": after,
                "source": {"ts_ms": 1000 + offset},
            }
        ).encode(),
    )


@pytest.fixture
def local_delta(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    def table_uri(path: str) -> str:
        return str(tmp_path / path)

    monkeypatch.setattr(bronze, "_table_uri", table_uri)
    monkeypatch.setattr(bronze, "_storage_options", lambda: {})
    monkeypatch.setattr(lakehouse, "_table_uri", table_uri)
    monkeypatch.setattr(lakehouse, "_storage_options", lambda: {})
    monkeypatch.setattr(lakehouse, "_put_json", lambda key, document: None)
    return tmp_path


def test_silver_contract_gold_and_replay_are_consistent(local_delta: Path) -> None:
    bronze._persist_partition(
        "vin.crm.accounts",
        0,
        [
            record(
                "vin.crm.accounts",
                "C-1001",
                0,
                "r",
                {
                    "id": "C-1001",
                    "display_name": "Test Company",
                    "region": "Hà Nội",
                    "segment": "sme",
                    "status": "active",
                    "credit_vnd": 100000000,
                    "updated_at": "2026-01-01T00:00:00Z",
                },
            ),
            record(
                "vin.crm.accounts",
                "C-1001",
                1,
                "u",
                {
                    "id": "C-1001",
                    "display_name": "Test Company",
                    "region": "Hà Nội",
                    "segment": "sme",
                    "status": "active",
                    "credit_vnd": 200000000,
                    "updated_at": "2026-01-02T00:00:00Z",
                },
            ),
        ],
        {},
    )
    bronze._persist_partition(
        "vin.erp.orders",
        0,
        [
            record(
                "vin.erp.orders",
                "O-1001",
                0,
                "r",
                {
                    "id": "O-1001",
                    "account_id": "C-1001",
                    "amount_vnd": 50000000,
                    "status": "paid",
                    "updated_at": "2026-01-03T00:00:00Z",
                },
            )
        ],
        {},
    )
    bronze._persist_partition(
        "vin.erp.credit_requests",
        0,
        [
            record(
                "vin.erp.credit_requests",
                "R-1001",
                0,
                "r",
                {
                    "id": "R-1001",
                    "account_id": "C-1001",
                    "requested_vnd": 100000000,
                    "reason": "growth",
                    "status": "submitted",
                    "idempotency_key": "request-1001",
                    "updated_at": "2026-01-04T00:00:00Z",
                },
            )
        ],
        {},
    )

    first_silver = lakehouse.run_silver()
    replay_silver = lakehouse.run_silver()
    contract = lakehouse.run_contract("manual__unit_test")
    gold = lakehouse.run_gold()
    facts = DeltaTable(
        str(local_delta / "gold/account_facts")
    ).to_pyarrow_table().to_pylist()
    summary = DeltaTable(
        str(local_delta / "gold/region_summary")
    ).to_pyarrow_table().to_pylist()

    assert first_silver["changed"] is True
    assert first_silver["rows"] == 3
    assert replay_silver["changed"] is False
    assert contract["failed"] == []
    assert contract["rows"] >= 15
    assert gold["rows"] == 2
    assert facts == [
        {
            "account_id": "C-1001",
            "region": "Hà Nội",
            "segment": "sme",
            "status": "active",
            "credit_vnd": 200000000,
            "confirmed_order_count": 1,
            "confirmed_total_vnd": 50000000,
            "open_credit_requests": 1,
        }
    ]
    assert summary[0]["confirmed_total_vnd"] == 50000000


def test_contract_reports_invalid_data_and_does_not_create_gold(
    local_delta: Path,
) -> None:
    account = {
        "id": "C-1001",
        "display_name": "Test Company",
        "region": "Hà Nội",
        "segment": "sme",
        "status": "active",
        "credit_vnd": 400000001,
        "updated_at": "2026-01-01T00:00:00Z",
    }
    bronze._persist_partition(
        "vin.crm.accounts",
        0,
        [record("vin.crm.accounts", "C-1001", 0, "r", account)],
        {},
    )
    bronze._persist_partition(
        "vin.erp.orders",
        0,
        [
            record(
                "vin.erp.orders",
                "O-1001",
                0,
                "r",
                {
                    "id": "O-1001",
                    "account_id": "C-1001",
                    "amount_vnd": 1,
                    "status": "draft",
                    "updated_at": "2026-01-01T00:00:00Z",
                },
            )
        ],
        {},
    )
    bronze._persist_partition(
        "vin.erp.credit_requests",
        0,
        [
            record(
                "vin.erp.credit_requests",
                "R-1001",
                0,
                "r",
                {
                    "id": "R-1001",
                    "account_id": "C-1001",
                    "requested_vnd": 1,
                    "reason": "",
                    "status": "submitted",
                    "idempotency_key": "request-1001",
                    "updated_at": "2026-01-01T00:00:00Z",
                },
            )
        ],
        {},
    )
    lakehouse.run_silver()

    with pytest.raises(lakehouse.ContractViolation) as failure:
        lakehouse.run_contract("manual__invalid_contract")

    assert any(
        item["id"] == "accounts_credit_segment_cap"
        for item in failure.value.report["failed"]
    )
    assert any(
        item["id"] == "credit_requests_required_text"
        for item in failure.value.report["failed"]
    )
    assert not DeltaTable.is_deltatable(str(local_delta / "gold/account_facts"))


def test_gold_reads_can_be_pinned_to_a_published_delta_version(
    local_delta: Path,
) -> None:
    schema = pa.schema(
        [
            ("account_id", pa.string()),
            ("region", pa.string()),
            ("segment", pa.string()),
            ("status", pa.string()),
            ("credit_vnd", pa.int64()),
            ("confirmed_order_count", pa.int64()),
            ("confirmed_total_vnd", pa.int64()),
            ("open_credit_requests", pa.int64()),
        ]
    )
    initial = pa.Table.from_pylist(
        [
            {
                "account_id": "C-1001",
                "region": "Hà Nội",
                "segment": "sme",
                "status": "active",
                "credit_vnd": 170000000,
                "confirmed_order_count": 1,
                "confirmed_total_vnd": 50000000,
                "open_credit_requests": 0,
            }
        ],
        schema=schema,
    )
    changed = initial.set_column(
        4,
        "credit_vnd",
        pa.array([180000000], type=pa.int64()),
    )
    lakehouse._write_snapshot("gold/account_facts", initial)
    lakehouse._write_snapshot("gold/account_facts", changed)

    published_fact = lakehouse._read_gold_version(
        "gold/account_facts",
        0,
    ).to_pylist()[0]

    assert published_fact["credit_vnd"] == 170000000
    assert lakehouse._read_delta("gold/account_facts").to_pylist()[0]["credit_vnd"] == 180000000


def test_delete_and_tombstone_remove_account_from_silver_and_gold(
    local_delta: Path,
) -> None:
    accounts = [
        {
            "id": account_id,
            "display_name": account_id,
            "region": "Hà Nội",
            "segment": "sme",
            "status": "active",
            "credit_vnd": 100000000,
            "updated_at": "2026-01-01T00:00:00Z",
        }
        for account_id in ("C-1001", "C-1002")
    ]
    bronze._persist_partition(
        "vin.crm.accounts",
        0,
        [
            record("vin.crm.accounts", item["id"], index, "r", item)
            for index, item in enumerate(accounts)
        ],
        {},
    )
    bronze._persist_partition(
        "vin.erp.orders",
        0,
        [
            record(
                "vin.erp.orders",
                "O-1001",
                0,
                "r",
                {
                    "id": "O-1001",
                    "account_id": "C-1001",
                    "amount_vnd": 50000000,
                    "status": "confirmed",
                    "updated_at": "2026-01-02T00:00:00Z",
                },
            )
        ],
        {},
    )
    bronze._persist_partition(
        "vin.erp.credit_requests",
        0,
        [
            record(
                "vin.erp.credit_requests",
                "R-1001",
                0,
                "r",
                {
                    "id": "R-1001",
                    "account_id": "C-1001",
                    "requested_vnd": 1000000,
                    "reason": "test",
                    "status": "submitted",
                    "idempotency_key": "request-1001",
                    "updated_at": "2026-01-03T00:00:00Z",
                },
            )
        ],
        {},
    )
    lakehouse.run_silver()
    bronze._persist_partition(
        "vin.crm.accounts",
        0,
        [
            record("vin.crm.accounts", "C-1002", 2, "d", None),
            SimpleNamespace(
                topic="vin.crm.accounts",
                partition=0,
                offset=3,
                key=b'{"id":"C-1002"}',
                value=None,
            ),
        ],
        {},
    )

    silver = lakehouse.run_silver()
    lakehouse.run_contract("manual__delete_test")
    lakehouse.run_gold()
    facts = DeltaTable(
        str(local_delta / "gold/account_facts")
    ).to_pyarrow_table().to_pylist()

    assert silver["changed"] is True
    assert len(facts) == 1
    assert facts[0]["account_id"] == "C-1001"
