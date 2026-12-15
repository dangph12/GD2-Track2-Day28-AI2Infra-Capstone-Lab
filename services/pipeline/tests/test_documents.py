import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from services.pipeline.app import bronze, documents, lakehouse


def test_document_bronze_silver_and_contract_replay(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def table_uri(path: str) -> str:
        return str(tmp_path / path)

    source = (
        Path(__file__).parents[3]
        / "data"
        / "generated"
        / "documents.json"
    )
    monkeypatch.setenv("DOCUMENTS_PATH", str(source))
    monkeypatch.setattr(bronze, "_table_uri", table_uri)
    monkeypatch.setattr(bronze, "_storage_options", lambda: {})
    monkeypatch.setattr(documents, "_table_uri", table_uri)
    monkeypatch.setattr(documents, "_storage_options", lambda: {})
    monkeypatch.setattr(lakehouse, "_table_uri", table_uri)
    monkeypatch.setattr(lakehouse, "_storage_options", lambda: {})
    monkeypatch.setattr(lakehouse, "_put_json", lambda key, document: None)

    first_bronze = documents.run_docs_bronze()
    replay_bronze = documents.run_docs_bronze()
    silver = documents.run_docs_silver()
    contract = documents.run_docs_contract("manual__documents_test")

    assert first_bronze == {"changed": True, "rows": 42}
    assert replay_bronze == {"changed": False, "rows": 0}
    assert silver["changed"] is True
    assert silver["rows"] == 42
    assert contract["failed"] == []


def test_invalid_document_fields_fail_the_documents_contract(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "documents.json"
    source.write_text(
        json.dumps(
            [
                {
                    "id": "DOC-CREDIT-01",
                    "title": "   ",
                    "category": "credit",
                    "min_role": "viewer",
                    "content": "Policy.",
                }
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("DOCUMENTS_PATH", str(source))
    monkeypatch.setattr(documents, "_table_uri", lambda path: str(tmp_path / path))
    monkeypatch.setattr(bronze, "_table_uri", lambda path: str(tmp_path / path))
    monkeypatch.setattr(bronze, "_storage_options", lambda: {})
    monkeypatch.setattr(documents, "_storage_options", lambda: {})
    monkeypatch.setattr(lakehouse, "_table_uri", lambda path: str(tmp_path / path))
    monkeypatch.setattr(lakehouse, "_storage_options", lambda: {})
    monkeypatch.setattr(lakehouse, "_put_json", lambda key, document: None)

    documents.run_docs_bronze()
    documents.run_docs_silver()

    with pytest.raises(lakehouse.ContractViolation) as failure:
        documents.run_docs_contract("manual__invalid_docs")

    failed_checks = {check["id"] for check in failure.value.report["failed"]}
    assert "documents_minimum_count" in failed_checks
    assert "documents_required_text" in failed_checks


def test_removed_document_is_tombstoned_out_of_silver(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = (
        Path(__file__).parents[3]
        / "data"
        / "generated"
        / "documents.json"
    )
    input_documents = json.loads(source.read_text(encoding="utf-8"))
    target = tmp_path / "documents.json"
    target.write_text(json.dumps(input_documents, ensure_ascii=False), encoding="utf-8")
    monkeypatch.setenv("DOCUMENTS_PATH", str(target))
    monkeypatch.setattr(bronze, "_table_uri", lambda path: str(tmp_path / path))
    monkeypatch.setattr(bronze, "_storage_options", lambda: {})
    monkeypatch.setattr(documents, "_table_uri", lambda path: str(tmp_path / path))
    monkeypatch.setattr(documents, "_storage_options", lambda: {})
    monkeypatch.setattr(lakehouse, "_table_uri", lambda path: str(tmp_path / path))
    monkeypatch.setattr(lakehouse, "_storage_options", lambda: {})

    documents.run_docs_bronze()
    documents.run_docs_silver()
    removed_id = input_documents[-1]["id"]
    target.write_text(
        json.dumps(input_documents[:-1], ensure_ascii=False),
        encoding="utf-8",
    )

    bronze_result = documents.run_docs_bronze()
    silver_result = documents.run_docs_silver()
    silver = lakehouse._read_delta("silver/documents").to_pylist()

    assert bronze_result == {"changed": True, "rows": 1}
    assert silver_result["rows"] == 41
    assert removed_id not in {document["id"] for document in silver}


class FakeResponse:
    def __init__(self, status_code: int, payload: dict[str, Any]):
        self.status_code = status_code
        self.payload = payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self) -> dict[str, Any]:
        return self.payload


class FakeHttpClient:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def post(self, url: str, *, headers: dict[str, str], json: dict[str, Any]):
        assert headers["Authorization"] == "Bearer test-embed-key"
        return FakeResponse(
            200,
            {
                "data": [
                    {"index": index, "embedding": [float(index)] * 384}
                    for index, _ in enumerate(json["input"])
                ]
            },
        )


def test_docs_embed_uses_litellm_and_upserts_dimension_checked_vectors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docs = [
        {
            "id": "DOC-CREDIT-01",
            "title": "Credit Policy",
            "category": "credit",
            "min_role": "viewer",
            "content": "Policy text",
            "revision": "revision-1",
        }
    ]
    monkeypatch.setattr(
        documents.lakehouse,
        "_read_delta",
        lambda path: pa.Table.from_pylist(docs),
    )
    monkeypatch.setattr(documents.httpx, "Client", lambda timeout: FakeHttpClient())
    monkeypatch.setenv("LITELLM_API_KEY", "test-embed-key")
    monkeypatch.setenv("QDRANT_API_KEY", "test-qdrant-key")
    monkeypatch.setenv("QDRANT_URL", "http://qdrant.test")

    requests: list[tuple[str, str, dict[str, Any] | None]] = []

    def fake_qdrant(client, method, path, *, json_body=None):
        requests.append((method, path, json_body))
        if method == "GET":
            return FakeResponse(404, {})
        if path.endswith("/points/scroll"):
            return FakeResponse(
                200,
                {"result": {"points": [], "next_page_offset": None}},
            )
        return FakeResponse(200, {"result": {"status": "ok"}})

    monkeypatch.setattr(documents, "_qdrant_request", fake_qdrant)

    result = documents.run_docs_embed()

    assert result == {"changed": True, "rows": 1, "deleted": 0}
    upsert = next(request for request in requests if request[1].startswith("/collections/docs/points?"))
    point = upsert[2]["points"][0]
    assert point["payload"]["doc_id"] == "DOC-CREDIT-01"
    assert len(point["vector"]) == 384
    assert any(request[1].endswith("/index?wait=true") for request in requests)


def test_docs_embed_rejects_vectors_with_wrong_dimension(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class WrongDimensionClient:
        def post(self, url, *, headers, json):
            return FakeResponse(
                200,
                {
                    "data": [
                        {"index": 0, "embedding": [0.0, 1.0]},
                    ]
                },
            )

    monkeypatch.setenv("LITELLM_API_KEY", "test-embed-key")

    with pytest.raises(RuntimeError, match="expected 384"):
        documents._embed_batch(WrongDimensionClient(), ["A policy"])
