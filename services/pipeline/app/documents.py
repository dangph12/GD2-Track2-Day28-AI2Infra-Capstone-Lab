import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pyarrow as pa
from deltalake import DeltaTable

from . import lakehouse
from .bronze import _merge_rows, _storage_options, _table_uri


DOCUMENT_CATEGORIES = {
    "credit",
    "order",
    "data",
    "ops",
    "privacy",
    "agent",
    "vendor",
}
DOCUMENT_ROLES = {"viewer", "analyst", "admin"}
DOCUMENT_ID = re.compile(r"^DOC-[A-Z]+-[0-9]{2}$")
BRONZE_DOCUMENT_SCHEMA = pa.schema(
    [
        pa.field("doc_id", pa.string(), nullable=False),
        pa.field("revision", pa.string(), nullable=False),
        pa.field("content_json", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
SILVER_DOCUMENT_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("title", pa.string()),
        pa.field("category", pa.string()),
        pa.field("min_role", pa.string()),
        pa.field("content", pa.string()),
        pa.field("revision", pa.string(), nullable=False),
    ]
)


def _read_documents() -> list[dict[str, Any]]:
    path = Path(os.getenv("DOCUMENTS_PATH", "/app/data/documents.json"))
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ValueError("Documents source must be a JSON array of objects.")
    return value


def _revision(document: dict[str, Any]) -> str:
    canonical = json.dumps(
        document,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def run_docs_bronze() -> dict[str, Any]:
    documents = _read_documents()
    existing: set[str] = set()
    uri = _table_uri("bronze/documents")
    storage_options = _storage_options()
    existing_documents: dict[str, dict[str, Any]] = {}
    if DeltaTable.is_deltatable(uri, storage_options=storage_options):
        table = DeltaTable(uri, storage_options=storage_options).to_pyarrow_table()
        existing = set(table.column("revision").to_pylist())
        connection = duckdb.connect(":memory:")
        connection.register("documents_bronze", table)
        try:
            latest = connection.execute(
                """
                SELECT doc_id, content_json
                FROM (
                    SELECT doc_id, content_json,
                           ROW_NUMBER() OVER (
                               PARTITION BY doc_id
                               ORDER BY ingested_at DESC, revision DESC
                           ) AS row_number
                    FROM documents_bronze
                )
                WHERE row_number = 1
                """
            ).fetchall()
        finally:
            connection.close()
        existing_documents = {
            doc_id: json.loads(content_json)
            for doc_id, content_json in latest
        }

    now = datetime.now(timezone.utc)
    rows = []
    current_ids: set[str] = set()
    for document in documents:
        revision = _revision(document)
        doc_id = document.get("id")
        if not isinstance(doc_id, str):
            doc_id = f"__INVALID__{revision[:16]}"
        current_ids.add(doc_id)
        if revision in existing:
            continue
        rows.append(
            {
                "doc_id": doc_id,
                "revision": revision,
                "content_json": json.dumps(
                    document,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                "ingested_at": now,
            }
        )
    for removed_id in existing_documents.keys() - current_ids:
        tombstone = {"id": removed_id, "_deleted": True}
        revision = _revision(tombstone)
        if revision not in existing:
            rows.append(
                {
                    "doc_id": removed_id,
                    "revision": revision,
                    "content_json": json.dumps(
                        tombstone,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    ),
                    "ingested_at": now,
                }
            )

    _merge_rows(
        "bronze/documents",
        rows,
        BRONZE_DOCUMENT_SCHEMA,
        storage_options,
        ("revision",),
    )
    return {"changed": bool(rows), "rows": len(rows)}


def run_docs_silver() -> dict[str, Any]:
    uri = _table_uri("bronze/documents")
    if not DeltaTable.is_deltatable(uri, storage_options=_storage_options()):
        raise RuntimeError("Bronze documents table does not exist.")
    bronze = DeltaTable(uri, storage_options=_storage_options()).to_pyarrow_table()
    connection = duckdb.connect(":memory:")
    connection.register("documents_bronze", bronze)
    try:
        latest = connection.execute(
            """
            SELECT doc_id, revision, content_json
            FROM (
                SELECT doc_id, revision, content_json,
                       ROW_NUMBER() OVER (
                           PARTITION BY doc_id
                           ORDER BY ingested_at DESC, revision DESC
                       ) AS row_number
                FROM documents_bronze
            )
            WHERE row_number = 1
            """
        ).fetchall()
    finally:
        connection.close()

    rows = []
    for doc_id, revision, content_json in latest:
        document = json.loads(content_json)
        if document.get("_deleted"):
            continue
        rows.append(
            {
                "id": doc_id,
                "title": document.get("title"),
                "category": document.get("category"),
                "min_role": document.get("min_role"),
                "content": document.get("content"),
                "revision": revision,
            }
        )
    rows.sort(key=lambda row: row["id"])
    table = pa.Table.from_pylist(rows, schema=SILVER_DOCUMENT_SCHEMA)
    changed, version, row_count = lakehouse._write_snapshot(
        "silver/documents",
        table,
    )
    return {"changed": changed, "rows": row_count, "version": version}


def run_docs_contract(run_id: str) -> dict[str, Any]:
    documents = lakehouse._read_delta("silver/documents").to_pylist()
    ids = [document["id"] for document in documents]
    checks = [
        {
            "id": "documents_minimum_count",
            "violations": max(0, 40 - len(documents)),
        },
        {
            "id": "documents_unique_id",
            "violations": len(ids) - len(set(ids)),
        },
        {
            "id": "documents_id_format",
            "violations": sum(not DOCUMENT_ID.fullmatch(doc_id or "") for doc_id in ids),
        },
        {
            "id": "documents_required_text",
            "violations": sum(
                not (document["title"] or "").strip()
                or not (document["content"] or "").strip()
                for document in documents
            ),
        },
        {
            "id": "documents_category_domain",
            "violations": sum(
                document["category"] not in DOCUMENT_CATEGORIES
                for document in documents
            ),
        },
        {
            "id": "documents_min_role_domain",
            "violations": sum(
                document["min_role"] not in DOCUMENT_ROLES
                for document in documents
            ),
        },
    ]
    failed = [check for check in checks if check["violations"]]
    now = datetime.now(timezone.utc)
    date_path = now.strftime("%Y%m%d")
    component = lakehouse._run_component(run_id)
    report = {
        "run_id": run_id,
        "checked_at": now.isoformat(),
        "ok": not failed,
        "checks": checks,
        "failed": failed,
    }
    report_key = f"contracts/docs/{date_path}/{component}.json"
    lakehouse._put_json(report_key, report)
    if failed:
        lakehouse._put_json(
            f"quarantine/docs/{date_path}/{component}.json",
            report,
        )
        raise lakehouse.ContractViolation(report)
    return {"changed": False, "rows": len(checks), "report": report_key, "failed": []}


def _document_point_id(doc_id: str) -> int:
    return int.from_bytes(hashlib.sha256(doc_id.encode("utf-8")).digest()[:8], "big")


def _qdrant_request(
    client: httpx.Client,
    method: str,
    path: str,
    *,
    json_body: dict[str, Any] | None = None,
) -> httpx.Response:
    response = client.request(
        method,
        f"{os.environ['QDRANT_URL'].rstrip('/')}{path}",
        headers={"api-key": os.environ["QDRANT_API_KEY"]},
        json=json_body,
    )
    return response


def _ensure_docs_collection(client: httpx.Client) -> None:
    response = _qdrant_request(client, "GET", "/collections/docs")
    if response.status_code == 404:
        created = _qdrant_request(
            client,
            "PUT",
            "/collections/docs",
            json_body={"vectors": {"size": 384, "distance": "Cosine"}},
        )
        created.raise_for_status()
        for field in ("category", "min_role"):
            index = _qdrant_request(
                client,
                "PUT",
                "/collections/docs/index?wait=true",
                json_body={"field_name": field, "field_schema": "keyword"},
            )
            index.raise_for_status()
        return

    response.raise_for_status()
    vectors = response.json()["result"]["config"]["params"]["vectors"]
    if isinstance(vectors, dict) and "size" in vectors:
        dimension = vectors["size"]
    elif isinstance(vectors, dict) and vectors:
        dimension = next(iter(vectors.values()))["size"]
    else:
        dimension = None
    if dimension != 384:
        raise RuntimeError(f"Qdrant docs collection has vector size {dimension}, expected 384.")


def _embed_batch(client: httpx.Client, texts: list[str]) -> list[list[float]]:
    api_key = os.getenv("LITELLM_API_KEY", "")
    if not api_key:
        raise RuntimeError("PIPELINE_LITELLM_KEY is required for docs_embed.")
    response = client.post(
        f"{os.getenv('LITELLM_BASE_URL', 'http://litellm:4000').rstrip('/')}/v1/embeddings",
        headers={"Authorization": f"Bearer {api_key}"},
        json={"model": "embed", "input": texts},
    )
    response.raise_for_status()
    values = response.json().get("data")
    if not isinstance(values, list) or len(values) != len(texts):
        raise RuntimeError("LiteLLM returned an unexpected embedding batch size.")
    values.sort(key=lambda item: item.get("index", -1))
    vectors = [item.get("embedding") for item in values]
    if any(
        not isinstance(vector, list)
        or len(vector) != 384
        or any(isinstance(value, bool) or not isinstance(value, (int, float)) for value in vector)
        for vector in vectors
    ):
        raise RuntimeError("LiteLLM returned an invalid embedding vector; expected 384 numbers.")
    return vectors


def _scroll_all_points(client: httpx.Client) -> list[dict[str, Any]]:
    points: list[dict[str, Any]] = []
    offset = None
    while True:
        body: dict[str, Any] = {
            "limit": 256,
            "with_payload": ["doc_id"],
            "with_vector": False,
        }
        if offset is not None:
            body["offset"] = offset
        response = _qdrant_request(
            client,
            "POST",
            "/collections/docs/points/scroll",
            json_body=body,
        )
        response.raise_for_status()
        result = response.json()["result"]
        points.extend(result["points"])
        offset = result.get("next_page_offset")
        if offset is None:
            return points


def run_docs_embed() -> dict[str, Any]:
    documents = lakehouse._read_delta("silver/documents").to_pylist()
    if not os.getenv("LITELLM_API_KEY"):
        raise RuntimeError("PIPELINE_LITELLM_KEY is required for docs_embed.")
    if not os.getenv("QDRANT_API_KEY"):
        raise RuntimeError("QDRANT_API_KEY is required for docs_embed.")

    points: list[dict[str, Any]] = []
    with httpx.Client(timeout=60) as client:
        _ensure_docs_collection(client)
        for start in range(0, len(documents), 16):
            batch = documents[start : start + 16]
            texts = [f"{document['title']}\n\n{document['content']}" for document in batch]
            vectors = _embed_batch(client, texts)
            for document, vector in zip(batch, vectors, strict=True):
                points.append(
                    {
                        "id": _document_point_id(document["id"]),
                        "vector": vector,
                        "payload": {
                            "doc_id": document["id"],
                            "title": document["title"],
                            "category": document["category"],
                            "min_role": document["min_role"],
                            "content": document["content"],
                        },
                    }
                )
            upsert = _qdrant_request(
                client,
                "PUT",
                "/collections/docs/points?wait=true",
                json_body={"points": points[-len(batch) :]},
            )
            upsert.raise_for_status()

        valid_ids = {document["id"] for document in documents}
        stale_ids = [
            point["id"]
            for point in _scroll_all_points(client)
            if point.get("payload", {}).get("doc_id") not in valid_ids
        ]
        if stale_ids:
            deletion = _qdrant_request(
                client,
                "POST",
                "/collections/docs/points/delete?wait=true",
                json_body={"points": stale_ids},
            )
            deletion.raise_for_status()

    return {"changed": True, "rows": len(points), "deleted": len(stale_ids)}
