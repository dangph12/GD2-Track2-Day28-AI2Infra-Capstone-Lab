import json
import os
import re
import threading
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata


TOPIC_TABLES = {
    "vin.crm.accounts": "C",
    "vin.erp.orders": "O",
    "vin.erp.credit_requests": "R",
}
ID_PATTERN = re.compile(r"^(C|O|R)-[0-9]+$")
OFFSET_ID_PATTERN = re.compile(r"^[^:]+:[0-9]+:[0-9]+$")
MAX_MESSAGES = 500
BRONZE_LOCK = threading.Lock()

BRONZE_SCHEMA = pa.schema(
    [
        pa.field("topic", pa.string(), nullable=False),
        pa.field("partition", pa.int32(), nullable=False),
        pa.field("kafka_offset", pa.int64(), nullable=False),
        pa.field("offset_id", pa.string(), nullable=False),
        pa.field("key_id", pa.string(), nullable=False),
        pa.field("op", pa.string(), nullable=False),
        pa.field("after_json", pa.string()),
        pa.field("source_ms", pa.int64()),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("topic", pa.string(), nullable=False),
        pa.field("partition", pa.int32(), nullable=False),
        pa.field("kafka_offset", pa.int64(), nullable=False),
        pa.field("offset_id", pa.string(), nullable=False),
        pa.field("reason", pa.string(), nullable=False),
        pa.field("key_json", pa.string()),
        pa.field("value_json", pa.string()),
        pa.field("quarantined_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
CHECKPOINT_SCHEMA = pa.schema(
    [
        pa.field("topic", pa.string(), nullable=False),
        pa.field("partition", pa.int32(), nullable=False),
        pa.field("next_offset", pa.int64(), nullable=False),
        pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


@dataclass(frozen=True)
class BronzeBatchResult:
    changed: bool
    rows: int
    quarantined: int
    offsets: dict[str, int]
    processed_by_topic: dict[str, int]
    quarantined_by_topic: dict[str, int]


def _raw_text(value: bytes | None) -> str | None:
    if value is None:
        return None
    return value.decode("utf-8", errors="replace")


def _json_value(raw: bytes | None) -> Any:
    if raw is None:
        return None
    return json.loads(raw)


def _quarantine(record: Any, reason: str) -> dict[str, Any]:
    return {
        "topic": record.topic,
        "partition": record.partition,
        "kafka_offset": record.offset,
        "offset_id": f"{record.topic}:{record.partition}:{record.offset}",
        "reason": reason,
        "key_json": _raw_text(record.key),
        "value_json": _raw_text(record.value),
        "quarantined_at": datetime.now(timezone.utc),
    }


def validate_record(record: Any) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    topic = record.topic
    offset_id = f"{topic}:{record.partition}:{record.offset}"
    if topic not in TOPIC_TABLES:
        return None, _quarantine(record, "unexpected_topic")
    if not OFFSET_ID_PATTERN.fullmatch(offset_id):
        return None, _quarantine(record, "invalid_offset_identity")

    try:
        key = _json_value(record.key)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, _quarantine(record, "invalid_key_json")
    if not isinstance(key, dict) or not isinstance(key.get("id"), str):
        return None, _quarantine(record, "missing_key_id")

    key_id = key["id"]
    expected_prefix = TOPIC_TABLES[topic]
    if not ID_PATTERN.fullmatch(key_id) or not key_id.startswith(f"{expected_prefix}-"):
        return None, _quarantine(record, "invalid_key_id")

    if record.value is None:
        return (
            {
                "topic": topic,
                "partition": record.partition,
                "kafka_offset": record.offset,
                "offset_id": offset_id,
                "key_id": key_id,
                "op": "t",
                "after_json": None,
                "source_ms": None,
                "ingested_at": datetime.now(timezone.utc),
            },
            None,
        )

    try:
        envelope = _json_value(record.value)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, _quarantine(record, "invalid_value_json")
    if not isinstance(envelope, dict):
        return None, _quarantine(record, "invalid_envelope")

    operation = envelope.get("op")
    if not isinstance(operation, str) or operation not in {"c", "u", "d", "r"}:
        return None, _quarantine(record, "invalid_operation")

    after = envelope.get("after")
    if operation == "d":
        if after is not None:
            return None, _quarantine(record, "delete_has_after_value")
    elif not isinstance(after, dict):
        return None, _quarantine(record, "missing_after_value")
    elif after.get("id") != key_id:
        return None, _quarantine(record, "key_after_id_mismatch")

    source = envelope.get("source")
    source_ms = source.get("ts_ms") if isinstance(source, dict) else None
    if source_ms is None:
        source_ms = envelope.get("ts_ms")
    if source_ms is not None and (isinstance(source_ms, bool) or not isinstance(source_ms, int)):
        return None, _quarantine(record, "invalid_source_timestamp")

    return (
        {
            "topic": topic,
            "partition": record.partition,
            "kafka_offset": record.offset,
            "offset_id": offset_id,
            "key_id": key_id,
            "op": operation,
            "after_json": (
                json.dumps(after, ensure_ascii=False, separators=(",", ":"))
                if after is not None
                else None
            ),
            "source_ms": source_ms,
            "ingested_at": datetime.now(timezone.utc),
        },
        None,
    )


def _storage_options() -> dict[str, str]:
    endpoint = os.environ["S3_ENDPOINT"]
    access_key = os.environ["S3_ACCESS_KEY"]
    secret_key = os.environ["S3_SECRET_KEY"]
    return {
        "AWS_ACCESS_KEY_ID": access_key,
        "AWS_SECRET_ACCESS_KEY": secret_key,
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_REGION": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        "AWS_ALLOW_HTTP": "true" if endpoint.startswith("http://") else "false",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        "AWS_S3_ADDRESSING_STYLE": "path",
    }


def _table_uri(path: str) -> str:
    bucket = os.getenv("S3_BUCKET", "lake")
    return f"s3://{bucket}/{path}"


def _merge_rows(
    path: str,
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    storage_options: dict[str, str],
    match_columns: tuple[str, ...],
    update_condition: str | None = None,
) -> None:
    if not rows:
        return

    uri = _table_uri(path)
    source = pa.Table.from_pylist(rows, schema=schema)
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        write_deltalake(
            uri,
            source,
            mode="append",
            storage_options=storage_options,
        )
        return

    predicate = " AND ".join(
        f"target.{column} = source.{column}" for column in match_columns
    )
    merge = DeltaTable(uri, storage_options=storage_options).merge(
        source,
        predicate=predicate,
        source_alias="source",
        target_alias="target",
    )
    if update_condition is None:
        merge.when_not_matched_insert_all().execute()
    else:
        merge.when_matched_update_all(predicate=update_condition).when_not_matched_insert_all().execute()


def _read_checkpoints(storage_options: dict[str, str]) -> dict[tuple[str, int], int]:
    uri = _table_uri("bronze/checkpoints/cdc_offsets")
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        return {}
    rows = DeltaTable(uri, storage_options=storage_options).to_pyarrow_table(
        columns=["topic", "partition", "next_offset"]
    ).to_pylist()
    return {
        (row["topic"], row["partition"]): row["next_offset"]
        for row in rows
    }


def _persist_partition(
    topic: str,
    partition: int,
    records: list[Any],
    storage_options: dict[str, str],
) -> tuple[int, int, int]:
    bronze_rows: list[dict[str, Any]] = []
    quarantine_rows: list[dict[str, Any]] = []
    for record in records:
        valid, rejected = validate_record(record)
        if valid is not None:
            bronze_rows.append(valid)
        if rejected is not None:
            quarantine_rows.append(rejected)

    _merge_rows(
        "bronze/cdc",
        bronze_rows,
        BRONZE_SCHEMA,
        storage_options,
        ("offset_id",),
    )
    _merge_rows(
        "quarantine/cdc",
        quarantine_rows,
        QUARANTINE_SCHEMA,
        storage_options,
        ("offset_id",),
    )

    next_offset = max(record.offset for record in records) + 1
    now = datetime.now(timezone.utc)
    _merge_rows(
        "bronze/checkpoints/cdc_offsets",
        [
            {
                "topic": topic,
                "partition": partition,
                "next_offset": next_offset,
                "updated_at": now,
            }
        ],
        CHECKPOINT_SCHEMA,
        storage_options,
        ("topic", "partition"),
        update_condition="source.next_offset > target.next_offset",
    )
    return len(bronze_rows), len(quarantine_rows), next_offset


def run_bronze() -> BronzeBatchResult:
    with BRONZE_LOCK:
        storage_options = _storage_options()
        checkpoints = _read_checkpoints(storage_options)
        consumer = KafkaConsumer(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id="day28-pipeline-bronze",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=MAX_MESSAGES,
            consumer_timeout_ms=1000,
        )
        try:
            assigned: list[TopicPartition] = []
            for topic in TOPIC_TABLES:
                partitions = consumer.partitions_for_topic(topic)
                if not partitions:
                    raise RuntimeError(f"Kafka topic is missing or has no partitions: {topic}")
                assigned.extend(TopicPartition(topic, number) for number in partitions)

            consumer.assign(assigned)
            beginnings = consumer.beginning_offsets(assigned)
            endings = consumer.end_offsets(assigned)
            for partition in assigned:
                next_offset = checkpoints.get((partition.topic, partition.partition))
                if next_offset is None:
                    consumer.seek_to_beginning(partition)
                    continue
                if next_offset < beginnings[partition]:
                    raise RuntimeError(
                        f"Bronze checkpoint for {partition.topic}[{partition.partition}] "
                        f"is older than Kafka retention."
                    )
                if next_offset > endings[partition]:
                    raise RuntimeError(
                        f"Bronze checkpoint for {partition.topic}[{partition.partition}] "
                        "is ahead of the Kafka log end."
                    )
                consumer.seek(partition, next_offset)

            polled = consumer.poll(timeout_ms=1000, max_records=MAX_MESSAGES)
            batches: dict[TopicPartition, list[Any]] = defaultdict(list)
            for partition, records in polled.items():
                batches[partition].extend(records)

            if not batches:
                return BronzeBatchResult(False, 0, 0, {}, {}, {})

            row_count = 0
            quarantine_count = 0
            offsets: dict[str, int] = {}
            processed_by_topic: dict[str, int] = defaultdict(int)
            quarantined_by_topic: dict[str, int] = defaultdict(int)
            committed: dict[TopicPartition, OffsetAndMetadata] = {}
            for partition, records in batches.items():
                rows, rejected, next_offset = _persist_partition(
                    partition.topic,
                    partition.partition,
                    records,
                    storage_options,
                )
                row_count += rows
                quarantine_count += rejected
                processed_by_topic[partition.topic] += rows
                quarantined_by_topic[partition.topic] += rejected
                offsets[f"{partition.topic}:{partition.partition}"] = next_offset
                committed[partition] = OffsetAndMetadata(next_offset, "", -1)

            consumer.commit(offsets=committed)
            return BronzeBatchResult(
                True,
                row_count,
                quarantine_count,
                offsets,
                dict(processed_by_topic),
                dict(quarantined_by_topic),
            )
        finally:
            consumer.close()
