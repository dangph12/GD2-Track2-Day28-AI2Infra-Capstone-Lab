import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake

from .bronze import _storage_options, _table_uri


TABLE_SCHEMAS = {
    "accounts": pa.schema(
        [
            ("id", pa.string()),
            ("display_name", pa.string()),
            ("region", pa.string()),
            ("segment", pa.string()),
            ("status", pa.string()),
            ("credit_vnd", pa.int64()),
            ("updated_at", pa.timestamp("us", tz="UTC")),
        ]
    ),
    "orders": pa.schema(
        [
            ("id", pa.string()),
            ("account_id", pa.string()),
            ("amount_vnd", pa.int64()),
            ("status", pa.string()),
            ("updated_at", pa.timestamp("us", tz="UTC")),
        ]
    ),
    "credit_requests": pa.schema(
        [
            ("id", pa.string()),
            ("account_id", pa.string()),
            ("requested_vnd", pa.int64()),
            ("reason", pa.string()),
            ("status", pa.string()),
            ("idempotency_key", pa.string()),
            ("updated_at", pa.timestamp("us", tz="UTC")),
        ]
    ),
}
TOPIC_DATASETS = {
    "vin.crm.accounts": "accounts",
    "vin.erp.orders": "orders",
    "vin.erp.credit_requests": "credit_requests",
}


class ContractViolation(Exception):
    def __init__(self, report: dict[str, Any]):
        super().__init__("Silver data contract failed.")
        self.report = report


def _read_delta(path: str) -> pa.Table:
    uri = _table_uri(path)
    if not DeltaTable.is_deltatable(uri, storage_options=_storage_options()):
        raise RuntimeError(f"Required Delta table does not exist: {path}")
    return DeltaTable(uri, storage_options=_storage_options()).to_pyarrow_table()


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=lambda item: item.isoformat() if hasattr(item, "isoformat") else str(item),
    )


def _table_fingerprint(table: pa.Table) -> str:
    rows = sorted(
        table.to_pylist(),
        key=lambda row: tuple(str(row.get(column, "")) for column in table.column_names),
    )
    return hashlib.sha256(_canonical_json(rows).encode("utf-8")).hexdigest()


def _write_snapshot(path: str, table: pa.Table) -> tuple[bool, int, int]:
    storage_options = _storage_options()
    uri = _table_uri(path)
    previous_version: int | None = None
    if DeltaTable.is_deltatable(uri, storage_options=storage_options):
        existing = DeltaTable(uri, storage_options=storage_options)
        previous_version = existing.version()
        if _table_fingerprint(existing.to_pyarrow_table()) == _table_fingerprint(table):
            return False, previous_version, table.num_rows

    write_deltalake(
        uri,
        table,
        mode="overwrite",
        schema_mode="overwrite",
        storage_options=storage_options,
    )
    current_version = DeltaTable(uri, storage_options=storage_options).version()
    return True, current_version, table.num_rows


def _event_timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def run_silver() -> dict[str, Any]:
    cdc = _read_delta("bronze/cdc")
    connection = duckdb.connect(":memory:")
    connection.register("cdc", cdc)
    versions: dict[str, int] = {}
    changed = False
    total_rows = 0
    try:
        for topic, dataset in TOPIC_DATASETS.items():
            latest = connection.execute(
                """
                SELECT key_id, op, after_json
                FROM (
                    SELECT key_id, op, after_json,
                           ROW_NUMBER() OVER (
                               PARTITION BY key_id
                               ORDER BY kafka_offset DESC, partition DESC
                           ) AS row_number
                    FROM cdc
                    WHERE topic = ?
                )
                WHERE row_number = 1
                """,
                [topic],
            ).fetchall()
            rows: list[dict[str, Any]] = []
            for key_id, operation, after_json in latest:
                if operation in {"d", "t"}:
                    continue
                if after_json is None:
                    raise ValueError(f"CDC event for {topic}/{key_id} has no after payload.")
                payload = json.loads(after_json)
                if not isinstance(payload, dict) or payload.get("id") != key_id:
                    raise ValueError(f"CDC event for {topic}/{key_id} has an invalid after payload.")
                if "updated_at" in payload:
                    payload["updated_at"] = _event_timestamp(payload["updated_at"])
                rows.append(payload)

            rows.sort(key=lambda row: str(row["id"]))
            table = pa.Table.from_pylist(rows, schema=TABLE_SCHEMAS[dataset])
            table_changed, version, count = _write_snapshot(
                f"silver/{dataset}",
                table,
            )
            versions[dataset] = version
            changed = changed or table_changed
            total_rows += count
    finally:
        connection.close()

    return {"changed": changed, "rows": total_rows, "versions": versions}


def _s3_client():
    import boto3
    from botocore.config import Config

    endpoint = os.environ["S3_ENDPOINT"]
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}),
    )


def _put_json(key: str, document: dict[str, Any]) -> None:
    _s3_client().put_object(
        Bucket=os.getenv("S3_BUCKET", "lake"),
        Key=key,
        Body=_canonical_json(document).encode("utf-8"),
        ContentType="application/json",
    )


def _run_component(run_id: str) -> str:
    suffix = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:12]
    readable = "".join(
        character if character.isalnum() or character in "-_." else "_"
        for character in run_id
    )[:80]
    return f"{readable or 'run'}-{suffix}"


def run_contract(run_id: str) -> dict[str, Any]:
    datasets = {
        dataset: _read_delta(f"silver/{dataset}")
        for dataset in TABLE_SCHEMAS
    }
    connection = duckdb.connect(":memory:")
    for name, table in datasets.items():
        connection.register(name, table)

    definition_path = Path(__file__).parent / "contracts" / "silver.yaml"
    definition = yaml.safe_load(definition_path.read_text(encoding="utf-8"))
    results: list[dict[str, Any]] = []
    try:
        for check in definition["checks"]:
            value = connection.execute(check["sql"]).fetchone()
            if value is None or len(value) != 1 or not isinstance(value[0], int):
                raise ValueError(f"Contract check did not return one integer: {check['id']}")
            results.append(
                {
                    "id": check["id"],
                    "dataset": check["dataset"],
                    "violations": value[0],
                }
            )
    finally:
        connection.close()

    failed = [result for result in results if result["violations"] > 0]
    now = datetime.now(timezone.utc)
    date_path = now.strftime("%Y%m%d")
    component = _run_component(run_id)
    report = {
        "run_id": run_id,
        "checked_at": now.isoformat(),
        "ok": not failed,
        "checks": results,
        "failed": failed,
    }
    report_key = f"contracts/reports/{date_path}/{component}.json"
    _put_json(report_key, report)
    if failed:
        _put_json(f"quarantine/contracts/{date_path}/{component}.json", report)
        raise ContractViolation(report)
    return {"changed": False, "rows": len(results), "report": report_key, "failed": []}


def _gold_account_facts() -> pa.Table:
    accounts = _read_delta("silver/accounts")
    orders = _read_delta("silver/orders")
    credit_requests = _read_delta("silver/credit_requests")
    connection = duckdb.connect(":memory:")
    connection.register("accounts", accounts)
    connection.register("orders", orders)
    connection.register("credit_requests", credit_requests)
    try:
        return connection.execute(
            """
            WITH order_totals AS (
                SELECT account_id,
                       COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid'))::BIGINT
                           AS confirmed_order_count,
                       COALESCE(SUM(amount_vnd) FILTER (
                           WHERE status IN ('confirmed', 'paid')
                       ), 0)::BIGINT AS confirmed_total_vnd
                FROM orders
                GROUP BY account_id
            ),
            request_totals AS (
                SELECT account_id,
                       COUNT(*) FILTER (WHERE status = 'submitted')::BIGINT
                           AS open_credit_requests
                FROM credit_requests
                GROUP BY account_id
            )
            SELECT a.id AS account_id, a.region, a.segment, a.status, a.credit_vnd,
                   COALESCE(o.confirmed_order_count, 0)::BIGINT AS confirmed_order_count,
                   COALESCE(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
                   COALESCE(r.open_credit_requests, 0)::BIGINT AS open_credit_requests
            FROM accounts a
            LEFT JOIN order_totals o ON o.account_id = a.id
            LEFT JOIN request_totals r ON r.account_id = a.id
            ORDER BY a.id
            """
        ).fetch_arrow_table()
    finally:
        connection.close()


def _gold_region_summary(account_facts: pa.Table) -> pa.Table:
    connection = duckdb.connect(":memory:")
    connection.register("account_facts", account_facts)
    try:
        return connection.execute(
            """
            SELECT region,
                   COUNT(*)::BIGINT AS account_count,
                   SUM(credit_vnd)::BIGINT AS total_credit_vnd,
                   SUM(confirmed_order_count)::BIGINT AS confirmed_order_count,
                   SUM(confirmed_total_vnd)::BIGINT AS confirmed_total_vnd,
                   SUM(open_credit_requests)::BIGINT AS open_credit_requests
            FROM account_facts
            GROUP BY region
            ORDER BY region
            """
        ).fetch_arrow_table()
    finally:
        connection.close()


def run_gold() -> dict[str, Any]:
    account_facts = _gold_account_facts()
    region_summary = _gold_region_summary(account_facts)
    facts_changed, version, facts_rows = _write_snapshot(
        "gold/account_facts",
        account_facts,
    )
    summary_changed, _, summary_rows = _write_snapshot(
        "gold/region_summary",
        region_summary,
    )
    return {
        "changed": facts_changed or summary_changed,
        "rows": facts_rows + summary_rows,
        "gold_version": version,
    }


def run_publish() -> dict[str, Any]:
    import psycopg

    facts = _read_delta("gold/account_facts").to_pylist()
    storage_options = _storage_options()
    version = DeltaTable(
        _table_uri("gold/account_facts"),
        storage_options=storage_options,
    ).version()
    region_summary_version = DeltaTable(
        _table_uri("gold/region_summary"),
        storage_options=storage_options,
    ).version()
    account_ids = [row["account_id"] for row in facts]
    with psycopg.connect(os.environ["DATABASE_URL"]) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                (account_ids,),
            )
            cursor.executemany(
                """
                INSERT INTO serving.account_features (
                    account_id, region, segment, status, credit_vnd,
                    confirmed_order_count, confirmed_total_vnd,
                    open_credit_requests, gold_version
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (account_id) DO UPDATE SET
                    region = EXCLUDED.region,
                    segment = EXCLUDED.segment,
                    status = EXCLUDED.status,
                    credit_vnd = EXCLUDED.credit_vnd,
                    confirmed_order_count = EXCLUDED.confirmed_order_count,
                    confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                    open_credit_requests = EXCLUDED.open_credit_requests,
                    gold_version = EXCLUDED.gold_version,
                    updated_at = now()
                """,
                [
                    (
                        row["account_id"],
                        row["region"],
                        row["segment"],
                        row["status"],
                        row["credit_vnd"],
                        row["confirmed_order_count"],
                        row["confirmed_total_vnd"],
                        row["open_credit_requests"],
                        version,
                    )
                    for row in facts
                ],
            )

    latest_source_ms = _latest_source_ms()
    now = datetime.now(timezone.utc)
    cdc_delay_seconds = (
        max(0.0, now.timestamp() - latest_source_ms / 1000)
        if latest_source_ms is not None
        else 0.0
    )
    manifest = {
        "gold_version": version,
        "region_summary_version": region_summary_version,
        "published_at": now.isoformat(),
        "cdc_delay_seconds": cdc_delay_seconds,
    }
    _put_json("manifests/latest.json", manifest)
    return {
        "changed": True,
        "rows": len(facts),
        **manifest,
    }


def _latest_source_ms() -> int | None:
    cdc = _read_delta("bronze/cdc")
    if "source_ms" not in cdc.column_names:
        return None
    values = [value for value in cdc.column("source_ms").to_pylist() if value is not None]
    return max(values) if values else None


def get_publication() -> dict[str, Any]:
    response = _s3_client().get_object(
        Bucket=os.getenv("S3_BUCKET", "lake"),
        Key="manifests/latest.json",
    )
    return json.loads(response["Body"].read())


def _read_gold_version(path: str, version: int) -> pa.Table:
    table = DeltaTable(
        _table_uri(path),
        storage_options=_storage_options(),
    )
    table.load_as_version(version)
    return table.to_pyarrow_table()


def get_facts(account_id: str, gold_version: int) -> dict[str, Any] | None:
    table = _read_gold_version("gold/account_facts", gold_version)
    matches = table.filter(
        pa.compute.equal(table["account_id"], account_id)
    ).to_pylist()
    return matches[0] if matches else None


def get_region_summary(gold_version: int) -> list[dict[str, Any]]:
    return _read_gold_version("gold/region_summary", gold_version).to_pylist()


def get_tables() -> dict[str, Any]:
    tables: dict[str, Any] = {}
    for name in (
        "bronze/cdc",
        "bronze/checkpoints/cdc_offsets",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "bronze/documents",
        "silver/documents",
        "gold/account_facts",
        "gold/region_summary",
    ):
        uri = _table_uri(name)
        if not DeltaTable.is_deltatable(uri, storage_options=_storage_options()):
            tables[name] = {"version": None, "rows": 0}
            continue
        table = DeltaTable(uri, storage_options=_storage_options())
        tables[name] = {
            "version": table.version(),
            "rows": table.to_pyarrow_table().num_rows,
        }
    return tables


def get_lineage_events(limit: int) -> list[dict[str, Any]]:
    client = _s3_client()
    paginator = client.get_paginator("list_objects_v2")
    objects: list[dict[str, Any]] = []
    for page in paginator.paginate(
        Bucket=os.getenv("S3_BUCKET", "lake"),
        Prefix="lineage/",
    ):
        objects.extend(page.get("Contents", []))
    events: list[dict[str, Any]] = []
    for item in sorted(objects, key=lambda value: value["LastModified"], reverse=True)[:limit]:
        response = client.get_object(
            Bucket=os.getenv("S3_BUCKET", "lake"),
            Key=item["Key"],
        )
        events.append(json.loads(response["Body"].read()))
    return events
