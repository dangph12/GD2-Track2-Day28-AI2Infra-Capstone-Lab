"""MCP Actions Server: idempotent ERP credit request creation with strict RBAC."""

from __future__ import annotations

import contextvars
import hashlib
import os
from contextlib import asynccontextmanager
from typing import Any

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
MAX_REQUESTED_VND = 5_000_000_000

_current_auth_header: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "current_auth_header", default=None
)


def _authorize(tool_name: str):
    claims = verify_token(_current_auth_header.get())
    require_tool_role(claims, tool_name)
    return claims


def _derive_request_id(idempotency_key: str) -> str:
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    num = int(digest[:10], 16) % 90_000_000 + 10_000_000
    return f"R-{num}"


mcp = FastMCP(
    "mcp-actions",
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


@mcp.tool()
def create_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    """Tạo yêu cầu nâng hạn mức tín dụng mới trong bảng erp.credit_requests (idempotent).

    Chỉ được gọi sau khi người dùng có quyền (analyst/admin) đã phê duyệt.
    Gọi lại với cùng idempotency_key sẽ trả về bản ghi cũ mà không tạo dòng trùng lặp.
    Tham số:
      - account_id: mã khách hàng tồn tại trong crm.accounts (vd: 'C-1001').
      - requested_vnd: số tiền hạn mức yêu cầu (0 < requested_vnd <= 5_000_000_000).
      - reason: lý do nâng hạn mức (không rỗng).
      - idempotency_key: khóa chống trùng lặp (độ dài 8..80 ký tự).
    Quyền: chỉ analyst, admin (viewer bị từ chối).
    """
    try:
        _authorize("create_credit_request")

        if not isinstance(account_id, str) or not account_id.strip():
            raise ValueError("account_id must be a non-empty string")
        if (
            isinstance(requested_vnd, bool)
            or not isinstance(requested_vnd, int)
            or requested_vnd <= 0
            or requested_vnd > MAX_REQUESTED_VND
        ):
            raise ValueError(
                f"requested_vnd must be an integer with 0 < requested_vnd <= {MAX_REQUESTED_VND}"
            )
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("reason must be a non-empty string")
        if (
            not isinstance(idempotency_key, str)
            or len(idempotency_key.strip()) < 8
            or len(idempotency_key.strip()) > 80
        ):
            raise ValueError("idempotency_key must be a string with length between 8 and 80")

        if not DATABASE_URL:
            raise RuntimeError("DATABASE_URL is not configured")

        acct = account_id.strip()
        clean_reason = reason.strip()
        clean_key = idempotency_key.strip()
        derived_id = _derive_request_id(clean_key)

        with psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM crm.accounts WHERE id = %s", (acct,))
                if cur.fetchone() is None:
                    raise ValueError(f"Account '{acct}' does not exist in crm.accounts")

                cur.execute(
                    """
                    INSERT INTO erp.credit_requests
                        (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                    VALUES
                        (%s, %s, %s, %s, 'submitted', %s, NOW())
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING id, status
                    """,
                    (derived_id, acct, requested_vnd, clean_reason, clean_key),
                )
                inserted = cur.fetchone()
                if inserted is not None:
                    conn.commit()
                    MCP_TOOL_CALLS_TOTAL.labels(tool="create_credit_request", outcome="ok").inc()
                    return {
                        "request_id": inserted["id"],
                        "status": inserted["status"],
                        "created": True,
                        "idempotent_replay": False,
                    }

                cur.execute(
                    "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s",
                    (clean_key,),
                )
                existing = cur.fetchone()
                conn.commit()
                if existing is None:
                    raise RuntimeError("Idempotency conflict occurred but existing row not found")

                MCP_TOOL_CALLS_TOTAL.labels(tool="create_credit_request", outcome="replay").inc()
                return {
                    "request_id": existing["id"],
                    "status": existing["status"],
                    "created": False,
                    "idempotent_replay": True,
                }
    except (AuthError, ForbiddenError):
        MCP_TOOL_CALLS_TOTAL.labels(tool="create_credit_request", outcome="denied").inc()
        raise
    except Exception:
        MCP_TOOL_CALLS_TOTAL.labels(tool="create_credit_request", outcome="error").inc()
        raise


mcp_app = mcp.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="mcp-actions", lifespan=lifespan)


@app.middleware("http")
async def capture_auth_header(request: Request, call_next):
    token = _current_auth_header.set(request.headers.get("authorization"))
    try:
        return await call_next(request)
    finally:
        _current_auth_header.reset(token)


@app.get("/health")
async def health():
    return {"status": "ok", "service": "mcp-actions"}


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


app.mount("/", mcp_app)
