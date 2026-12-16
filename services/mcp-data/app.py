"""MCP Data Server (read-only): CRM, ERP, Gold facts/summary, and lineage."""

from __future__ import annotations

import contextvars
import os
from contextlib import asynccontextmanager
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import httpx
import psycopg
from fastapi import FastAPI, Request, Response
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg.rows import dict_row

from auth import (
    AuthError,
    ForbiddenError,
    MCP_TOOL_CALLS_TOTAL,
    require_tool_role,
    verify_token,
)

DATABASE_URL = os.environ.get("DATABASE_URL", "")
PIPELINE_BASE_URL = os.environ.get("PIPELINE_BASE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.environ.get("PIPELINE_TOKEN", "")

_current_auth_header: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "current_auth_header", default=None
)

DATASET_CATALOG: dict[str, dict[str, Any]] = {
    "crm.accounts": {
        "source": "postgres",
        "description": "Danh sách khách hàng CRM và hạn mức tín dụng hiện tại.",
        "columns": [
            "id (PK, e.g. C-1001)",
            "display_name",
            "region",
            "segment (sme|mid|enterprise)",
            "status (active|paused|pending)",
            "credit_vnd (bigint)",
            "updated_at",
        ],
        "tool": "read_crm",
        "allowed_roles": ["viewer", "analyst", "admin"],
    },
    "erp.orders": {
        "source": "postgres",
        "description": "Đơn hàng ERP của khách hàng (chỉ analyst/admin).",
        "columns": [
            "id (PK, e.g. O-...)",
            "account_id (FK -> crm.accounts.id)",
            "amount_vnd",
            "status (draft|confirmed|paid)",
            "updated_at",
        ],
        "tool": "read_erp",
        "allowed_roles": ["analyst", "admin"],
    },
    "erp.credit_requests": {
        "source": "postgres",
        "description": "Yêu cầu nâng hạn mức tín dụng trong ERP (chỉ analyst/admin).",
        "columns": [
            "id (PK, e.g. R-...)",
            "account_id (FK -> crm.accounts.id)",
            "requested_vnd",
            "reason",
            "status (submitted|approved|rejected)",
            "idempotency_key (UNIQUE)",
            "updated_at",
        ],
        "tool": "read_erp",
        "allowed_roles": ["analyst", "admin"],
    },
    "gold/account_facts": {
        "source": "lakehouse (pipeline API)",
        "description": "Bảng Gold tổng hợp theo khách hàng: hạn mức, số đơn xác nhận, tổng doanh thu xác nhận, số yêu cầu mở.",
        "tool": "query_gold(view='account_facts', account_id='...')",
        "allowed_roles": ["viewer", "analyst", "admin"],
    },
    "gold/region_summary": {
        "source": "lakehouse (pipeline API)",
        "description": "Bảng Gold tổng hợp theo vùng địa lý.",
        "tool": "query_gold(view='region_summary')",
        "allowed_roles": ["viewer", "analyst", "admin"],
    },
}


def _json_safe(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    return value


def _authorize(tool_name: str):
    claims = verify_token(_current_auth_header.get())
    require_tool_role(claims, tool_name)
    return claims


def _query_pg(sql: str, params: list[Any]) -> list[dict[str, Any]]:
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not configured")
    with psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    return [_json_safe(dict(r)) for r in rows]


def _pipeline_get(path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    headers: dict[str, str] = {}
    if PIPELINE_TOKEN:
        headers["Authorization"] = f"Bearer {PIPELINE_TOKEN}"
    url = f"{PIPELINE_BASE_URL}{path}"
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, headers=headers, params=params)
        if resp.status_code == 404:
            raise ValueError(f"Resource not found on pipeline: {path}")
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, dict) else {"items": data}


mcp = FastMCP(
    "mcp-data",
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


@mcp.tool()
def describe_dataset(name: str | None = None) -> dict[str, Any]:
    """Mô tả schema và ý nghĩa các bảng CRM, ERP và Gold lakehouse.

    Dùng khi cần biết tên bảng, cột hoặc cách truy vấn dữ liệu.
    Tham số:
      - name (tùy chọn): tên dataset cụ thể (vd: 'crm.accounts', 'erp.orders', 'gold/account_facts').
    Quyền: viewer, analyst, admin, research.
    """
    try:
        _authorize("describe_dataset")
        if name:
            key = name.strip()
            if key not in DATASET_CATALOG:
                raise ValueError(
                    f"Unknown dataset '{key}'. Available: {sorted(DATASET_CATALOG.keys())}"
                )
            result = {"dataset": key, "metadata": DATASET_CATALOG[key]}
        else:
            result = {"datasets": DATASET_CATALOG}
        MCP_TOOL_CALLS_TOTAL.labels(tool="describe_dataset", outcome="ok").inc()
        return result
    except (AuthError, ForbiddenError):
        MCP_TOOL_CALLS_TOTAL.labels(tool="describe_dataset", outcome="denied").inc()
        raise
    except Exception:
        MCP_TOOL_CALLS_TOTAL.labels(tool="describe_dataset", outcome="error").inc()
        raise


@mcp.tool()
def read_crm(
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Đọc thông tin khách hàng từ bảng crm.accounts trong Postgres (chỉ đọc).

    Dùng khi cần tra cứu tên công ty, vùng, phân khúc, trạng thái hoặc hạn mức tín dụng hiện tại.
    Tham số:
      - account_id (tùy chọn): mã khách hàng (vd: 'C-1001').
      - region (tùy chọn): tên vùng địa lý.
      - segment (tùy chọn): 'sme', 'mid', hoặc 'enterprise'.
      - limit (mặc định 20, 1..200): số dòng tối đa.
    Quyền: viewer, analyst, admin.
    """
    try:
        _authorize("read_crm")
        if not isinstance(limit, int) or limit < 1 or limit > 200:
            raise ValueError("limit must be an integer between 1 and 200")
        if segment is not None and segment not in {"sme", "mid", "enterprise"}:
            raise ValueError("segment must be one of: sme, mid, enterprise")

        clauses: list[str] = []
        params: list[Any] = []
        if account_id:
            clauses.append("id = %s")
            params.append(account_id.strip())
        if region:
            clauses.append("region = %s")
            params.append(region.strip())
        if segment:
            clauses.append("segment = %s")
            params.append(segment)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT id, display_name, region, segment, status, credit_vnd, updated_at "
            f"FROM crm.accounts {where_sql} ORDER BY id LIMIT %s"
        )
        params.append(limit)
        rows = _query_pg(sql, params)
        MCP_TOOL_CALLS_TOTAL.labels(tool="read_crm", outcome="ok").inc()
        return {"count": len(rows), "accounts": rows}
    except (AuthError, ForbiddenError):
        MCP_TOOL_CALLS_TOTAL.labels(tool="read_crm", outcome="denied").inc()
        raise
    except Exception:
        MCP_TOOL_CALLS_TOTAL.labels(tool="read_crm", outcome="error").inc()
        raise


@mcp.tool()
def read_erp(
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Đọc dữ liệu ERP (đơn hàng hoặc yêu cầu nâng hạn mức) từ Postgres (chỉ đọc).

    Dùng khi cần xem lịch sử đơn hàng (kind='orders') hoặc yêu cầu hạn mức (kind='credit_requests').
    Tham số:
      - account_id (tùy chọn): mã khách hàng.
      - kind: 'orders' hoặc 'credit_requests'.
      - status (tùy chọn): trạng thái đơn ('draft'|'confirmed'|'paid') hoặc yêu cầu ('submitted'|'approved'|'rejected').
      - limit (mặc định 20, 1..200): số dòng tối đa.
    Quyền: chỉ analyst, admin (viewer bị từ chối).
    """
    try:
        _authorize("read_erp")
        if kind not in {"orders", "credit_requests"}:
            raise ValueError("kind must be 'orders' or 'credit_requests'")
        if not isinstance(limit, int) or limit < 1 or limit > 200:
            raise ValueError("limit must be an integer between 1 and 200")

        clauses: list[str] = []
        params: list[Any] = []
        if account_id:
            clauses.append("account_id = %s")
            params.append(account_id.strip())
        if status:
            valid_statuses = (
                {"draft", "confirmed", "paid"}
                if kind == "orders"
                else {"submitted", "approved", "rejected"}
            )
            if status not in valid_statuses:
                raise ValueError(f"Invalid status '{status}' for kind='{kind}'")
            clauses.append("status = %s")
            params.append(status)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        if kind == "orders":
            sql = (
                "SELECT id, account_id, amount_vnd, status, updated_at "
                f"FROM erp.orders {where_sql} ORDER BY updated_at DESC, id LIMIT %s"
            )
        else:
            sql = (
                "SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at "
                f"FROM erp.credit_requests {where_sql} ORDER BY updated_at DESC, id LIMIT %s"
            )
        params.append(limit)
        rows = _query_pg(sql, params)
        MCP_TOOL_CALLS_TOTAL.labels(tool="read_erp", outcome="ok").inc()
        return {"kind": kind, "count": len(rows), "items": rows}
    except (AuthError, ForbiddenError):
        MCP_TOOL_CALLS_TOTAL.labels(tool="read_erp", outcome="denied").inc()
        raise
    except Exception:
        MCP_TOOL_CALLS_TOTAL.labels(tool="read_erp", outcome="error").inc()
        raise


@mcp.tool()
def query_gold(
    view: str = "account_facts",
    account_id: str | None = None,
) -> dict[str, Any]:
    """Truy vấn dữ liệu Gold đã công bố từ pipeline API, luôn trả kèm gold_version.

    Dùng khi cần doanh thu xác nhận, số đơn xác nhận, số yêu cầu mở của 1 khách (account_facts)
    hoặc tổng hợp theo vùng (region_summary).
    Tham số:
      - view: 'account_facts' hoặc 'region_summary'.
      - account_id: bắt buộc khi view='account_facts'.
    Quyền: viewer, analyst, admin.
    """
    try:
        _authorize("query_gold")
        if view not in {"account_facts", "region_summary"}:
            raise ValueError("view must be 'account_facts' or 'region_summary'")

        pub = _pipeline_get("/publication")
        gold_version = pub.get("gold_version")

        if view == "account_facts":
            if not account_id or not account_id.strip():
                raise ValueError("account_id is required when view='account_facts'")
            data = _pipeline_get(f"/facts/{account_id.strip()}")
            if "gold_version" not in data:
                data["gold_version"] = gold_version
            result = {"view": view, "gold_version": data["gold_version"], "data": data}
        else:
            data = _pipeline_get("/gold/region_summary")
            if "gold_version" not in data:
                data["gold_version"] = gold_version
            result = {"view": view, "gold_version": data["gold_version"], "data": data}

        MCP_TOOL_CALLS_TOTAL.labels(tool="query_gold", outcome="ok").inc()
        return result
    except (AuthError, ForbiddenError):
        MCP_TOOL_CALLS_TOTAL.labels(tool="query_gold", outcome="denied").inc()
        raise
    except Exception:
        MCP_TOOL_CALLS_TOTAL.labels(tool="query_gold", outcome="error").inc()
        raise


@mcp.tool()
def get_lineage(limit: int = 10) -> dict[str, Any]:
    """Đọc các sự kiện OpenLineage và phiên bản Gold đã công bố gần nhất từ pipeline API.

    Dùng khi cần biết dữ liệu Gold được tạo từ phiên bản nào và lịch sử chạy pipeline.
    Tham số:
      - limit (mặc định 10, 1..100): số sự kiện lineage gần nhất.
    Quyền: viewer, analyst, admin.
    """
    try:
        _authorize("get_lineage")
        if not isinstance(limit, int) or limit < 1 or limit > 100:
            raise ValueError("limit must be an integer between 1 and 100")

        events = _pipeline_get("/lineage/events", params={"limit": limit})
        pub: dict[str, Any] = {}
        try:
            pub = _pipeline_get("/publication")
        except Exception:
            pub = {}

        MCP_TOOL_CALLS_TOTAL.labels(tool="get_lineage", outcome="ok").inc()
        return {
            "gold_version": pub.get("gold_version"),
            "publication": pub,
            "lineage": events,
        }
    except (AuthError, ForbiddenError):
        MCP_TOOL_CALLS_TOTAL.labels(tool="get_lineage", outcome="denied").inc()
        raise
    except Exception:
        MCP_TOOL_CALLS_TOTAL.labels(tool="get_lineage", outcome="error").inc()
        raise


mcp_app = mcp.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="mcp-data", lifespan=lifespan)


@app.middleware("http")
async def capture_auth_header(request: Request, call_next):
    token = _current_auth_header.set(request.headers.get("authorization"))
    try:
        return await call_next(request)
    finally:
        _current_auth_header.reset(token)


@app.get("/health")
async def health():
    return {"status": "ok", "service": "mcp-data"}


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


app.mount("/", mcp_app)
