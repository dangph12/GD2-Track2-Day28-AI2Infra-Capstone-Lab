import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from deltalake import DeltaTable

from services.pipeline.app import bronze


def kafka_record(
    *,
    topic: str = "vin.crm.accounts",
    key: bytes | None = b'{"id":"C-1001"}',
    value: bytes | None = None,
    offset: int = 0,
) -> SimpleNamespace:
    return SimpleNamespace(
        topic=topic,
        partition=0,
        offset=offset,
        key=key,
        value=value,
    )


def test_validate_snapshot_create_event() -> None:
    record = kafka_record(
        value=json.dumps(
            {
                "op": "r",
                "after": {"id": "C-1001", "credit_vnd": 170000000},
                "source": {"ts_ms": 1234},
            }
        ).encode(),
    )

    event, rejected = bronze.validate_record(record)

    assert rejected is None
    assert event is not None
    assert event["offset_id"] == "vin.crm.accounts:0:0"
    assert event["key_id"] == "C-1001"
    assert event["op"] == "r"
    assert event["source_ms"] == 1234
    assert json.loads(event["after_json"])["credit_vnd"] == 170000000


def test_validate_delete_and_tombstone_events() -> None:
    delete_event, delete_rejected = bronze.validate_record(
        kafka_record(value=b'{"op":"d","after":null}', offset=1)
    )
    tombstone_event, tombstone_rejected = bronze.validate_record(
        kafka_record(value=None, offset=2)
    )

    assert delete_rejected is None
    assert delete_event is not None
    assert delete_event["op"] == "d"
    assert delete_event["after_json"] is None
    assert tombstone_rejected is None
    assert tombstone_event is not None
    assert tombstone_event["op"] == "t"


@pytest.mark.parametrize(
    ("record", "reason"),
    [
        (kafka_record(key=b"not-json"), "invalid_key_json"),
        (kafka_record(key=b"{}"), "missing_key_id"),
        (kafka_record(key=b'{"id":"O-42"}'), "invalid_key_id"),
        (kafka_record(value=b"not-json"), "invalid_value_json"),
        (kafka_record(value=b'{"op":"x","after":{}}'), "invalid_operation"),
        (kafka_record(value=b'{"op":"u","after":null}'), "missing_after_value"),
    ],
)
def test_invalid_records_are_quarantined(record: object, reason: str) -> None:
    event, rejected = bronze.validate_record(record)

    assert event is None
    assert rejected is not None
    assert rejected["reason"] == reason


def test_delta_merge_and_checkpoint_are_idempotent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(bronze, "_table_uri", lambda path: str(tmp_path / path))
    record = kafka_record(
        value=b'{"op":"u","after":{"id":"C-1001"},"source":{"ts_ms":1234}}',
        offset=10,
    )
    rejected_record = kafka_record(value=b'{"op":"invalid"}', offset=11)

    bronze._persist_partition(
        "vin.crm.accounts",
        0,
        [record, rejected_record],
        {},
    )
    bronze._persist_partition(
        "vin.crm.accounts",
        0,
        [record, rejected_record],
        {},
    )

    events = DeltaTable(str(tmp_path / "bronze/cdc")).to_pyarrow_table().to_pylist()
    quarantine = DeltaTable(
        str(tmp_path / "quarantine/cdc")
    ).to_pyarrow_table().to_pylist()
    offsets = DeltaTable(
        str(tmp_path / "bronze/checkpoints/cdc_offsets")
    ).to_pyarrow_table().to_pylist()

    assert len(events) == 1
    assert events[0]["offset_id"] == "vin.crm.accounts:0:10"
    assert len(quarantine) == 1
    assert quarantine[0]["offset_id"] == "vin.crm.accounts:0:11"
    assert quarantine[0]["reason"] == "invalid_operation"
    assert len(offsets) == 1
    assert offsets[0]["topic"] == "vin.crm.accounts"
    assert offsets[0]["partition"] == 0
    assert offsets[0]["next_offset"] == 12
