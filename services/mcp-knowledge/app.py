"""MCP Knowledge Server: semantic document search and retrieval with Qdrant RBAC filtering."""

from __future__ import annotations

import contextvars
import os
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Request, Response
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from qdrant_client import QdrantClient
from qdrant_client.models import FieldCondition, Filter, MatchAny, MatchValue

from auth import (
    AuthError,
    ForbiddenError,
    MCP_TOOL_CALLS_TOTAL,
    allowed_doc_roles,
    require_tool_role,
    verify_token,
)

QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ.get("QDRANT_API_KEY", "")
QDRANT_COLLECTION = os.environ.get("QDRANT_COLLECTION", "docs")
LITELLM_BASE_URL = os.environ.get("LITELLM_BASE_URL", "http://litellm:4000").rstrip("/")
LITELLM_API_KEY = os.environ.get("LITELLM_API_KEY", "")
EMBED_MODEL = os.environ.get("EMBED_MODEL", "embed")
VALID_CATEGORIES = frozenset({"credit", "order", "data", "ops", "privacy", "agent", "vendor"})

_current_auth_header: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "current_auth_header", default=None
)


def _get_qdrant() -> QdrantClient:
    return QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY or None, timeout=10.0)


def _embed_query(text: str) -> list[float]:
    headers = {"Content-Type": "application/json"}
    if LITELLM_API_KEY:
        headers["Authorization"] = f"Bearer {LITELLM_API_KEY}"
    with httpx.Client(timeout=20.0) as client:
        resp = client.post(
            f"{LITELLM_BASE_URL}/v1/embeddings",
            headers=headers,
            json={"model": EMBED_MODEL, "input": [text]},
        )
        resp.raise_for_status()
        body = resp.json()
    data = body.get("data") or []
    if not data or "embedding" not in data[0]:
        raise RuntimeError("LiteLLM embeddings response missing vector data")
    vec = data[0]["embedding"]
    if len(vec) != 384:
        raise RuntimeError(f"Expected 384-dim embedding vector, got {len(vec)}")
    return vec


def _authorize(tool_name: str):
    claims = verify_token(_current_auth_header.get())
    require_tool_role(claims, tool_name)
    return claims


def _format_doc(payload: dict[str, Any], score: float | None = None) -> dict[str, Any]:
    doc_id = payload.get("doc_id") or payload.get("id")
    item: dict[str, Any] = {
        "doc_id": doc_id,
        "title": payload.get("title", ""),
        "category": payload.get("category", ""),
        "min_role": payload.get("min_role", "viewer"),
        "content": payload.get("content", ""),
    }
    if score is not None:
        item["score"] = round(float(score), 4)
    return item


mcp = FastMCP(
    "mcp-knowledge",
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


@mcp.tool()
def search_documents(
    query: str,
    top_k: int = 5,
    category: str | None = None,
) -> dict[str, Any]:
    """Tìm kiếm ngữ nghĩa trong kho tài liệu chính sách nội bộ (Qdrant collection `docs`).

    Dùng khi cần tra cứu quy định, điều kiện nâng hạn mức, trần theo phân khúc, quy trình duyệt, v.v.
    Quyền truy cập tài liệu (min_role) được lọc trực tiếp trong truy vấn Qdrant theo vai trò JWT.
    Tham số:
      - query: câu hỏi hoặc từ khóa tìm kiếm (tiếng Việt hoặc tiếng Anh).
      - top_k (mặc định 5, 1..20): số tài liệu trả về tối đa.
      - category (tùy chọn): credit|order|data|ops|privacy|agent|vendor.
    Quyền: viewer, analyst, admin, research.
    """
    try:
        claims = _authorize("search_documents")
        if not isinstance(query, str) or not query.strip():
            raise ValueError("query must be a non-empty string")
        if not isinstance(top_k, int) or top_k < 1 or top_k > 20:
            raise ValueError("top_k must be an integer between 1 and 20")
        if category is not None and category not in VALID_CATEGORIES:
            raise ValueError(
                f"Invalid category '{category}'. Expected one of: {sorted(VALID_CATEGORIES)}"
            )

        roles = allowed_doc_roles(claims.role)
        must_conditions: list[Any] = [
            FieldCondition(key="min_role", match=MatchAny(any=roles))
        ]
        if category:
            must_conditions.append(
                FieldCondition(key="category", match=MatchValue(value=category))
            )

        vector = _embed_query(query.strip())
        client = _get_qdrant()
        response = client.query_points(
            collection_name=QDRANT_COLLECTION,
            query=vector,
            query_filter=Filter(must=must_conditions),
            limit=top_k,
            with_payload=True,
        )
        hits = [_format_doc(pt.payload or {}, pt.score) for pt in response.points]
        MCP_TOOL_CALLS_TOTAL.labels(tool="search_documents", outcome="ok").inc()
        return {"query": query.strip(), "role": claims.role, "count": len(hits), "hits": hits}
    except (AuthError, ForbiddenError):
        MCP_TOOL_CALLS_TOTAL.labels(tool="search_documents", outcome="denied").inc()
        raise
    except Exception:
        MCP_TOOL_CALLS_TOTAL.labels(tool="search_documents", outcome="error").inc()
        raise


@mcp.tool()
def get_document(doc_id: str) -> dict[str, Any]:
    """Đọc toàn bộ nội dung một tài liệu chính sách theo mã doc_id (vd: DOC-CREDIT-01).

    Tài liệu chỉ được trả về nếu min_role <= vai trò của người gọi (lọc trong Qdrant).
    Tham số:
      - doc_id: mã tài liệu cần đọc.
    Quyền: viewer, analyst, admin, research.
    """
    try:
        claims = _authorize("get_document")
        if not isinstance(doc_id, str) or not doc_id.strip():
            raise ValueError("doc_id must be a non-empty string")
        target_id = doc_id.strip()
        roles = allowed_doc_roles(claims.role)

        qdrant_filter = Filter(
            must=[
                FieldCondition(key="min_role", match=MatchAny(any=roles)),
            ],
            should=[
                FieldCondition(key="doc_id", match=MatchValue(value=target_id)),
                FieldCondition(key="id", match=MatchValue(value=target_id)),
            ],
        )

        client = _get_qdrant()
        points, _ = client.scroll(
            collection_name=QDRANT_COLLECTION,
            scroll_filter=qdrant_filter,
            limit=1,
            with_payload=True,
            with_vectors=False,
        )
        if not points:
            raise ValueError(
                f"Document '{target_id}' not found or not accessible for role '{claims.role}'"
            )

        doc = _format_doc(points[0].payload or {})
        MCP_TOOL_CALLS_TOTAL.labels(tool="get_document", outcome="ok").inc()
        return {"document": doc}
    except (AuthError, ForbiddenError):
        MCP_TOOL_CALLS_TOTAL.labels(tool="get_document", outcome="denied").inc()
        raise
    except Exception:
        MCP_TOOL_CALLS_TOTAL.labels(tool="get_document", outcome="error").inc()
        raise


mcp_app = mcp.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="mcp-knowledge", lifespan=lifespan)


@app.middleware("http")
async def capture_auth_header(request: Request, call_next):
    token = _current_auth_header.set(request.headers.get("authorization"))
    try:
        return await call_next(request)
    finally:
        _current_auth_header.reset(token)


@app.get("/health")
async def health():
    return {"status": "ok", "service": "mcp-knowledge"}


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


app.mount("/", mcp_app)
