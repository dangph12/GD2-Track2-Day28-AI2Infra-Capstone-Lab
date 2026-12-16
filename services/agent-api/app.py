"""Agent API (port 28101): Auth, Chat + HITL Resume, Threads, Direct Tool Call, Sandbox Probe, Metrics."""

from __future__ import annotations

import hmac
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from agent import (
    checkpointer_manager,
    get_thread_summary,
    resume_chat_turn,
    run_chat_turn,
)
from auth import (
    AuthError,
    Claims,
    ForbiddenError,
    extract_bearer_token,
    issue_token,
    verify_token,
)
from tools import SANDBOX_RUNNER_URL, call_tool_direct

ANALYST_PASSWORD = os.environ.get("ANALYST_PASSWORD", "")
VIEWER_PASSWORD = os.environ.get("VIEWER_PASSWORD", "")
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")

AGENT_CHATS_TOTAL = Counter(
    "day28_agent_chats_total",
    "Total number of /chat and /chat/resume requests",
    ["outcome"],
)

AGENT_CHAT_SECONDS = Histogram(
    "day28_agent_chat_seconds",
    "Latency of /chat and /chat/resume requests in seconds",
)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    checkpointer_manager.init()
    try:
        yield
    finally:
        checkpointer_manager.close()


app = FastAPI(title="agent-api", lifespan=lifespan)


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1)
    password: str = Field(..., min_length=1)


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=8000)
    thread_id: str | None = None


class ResumeRequest(BaseModel):
    thread_id: str = Field(..., min_length=1)
    approve: bool


class ToolCallRequest(BaseModel):
    tool: str = Field(..., min_length=1)
    args: dict[str, Any] = Field(default_factory=dict)


def _require_auth(authorization: str | None) -> tuple[Claims, str]:
    try:
        raw_jwt = extract_bearer_token(authorization)
        claims = verify_token(raw_jwt, is_header=False)
        return claims, raw_jwt
    except AuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except ForbiddenError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "agent-api"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
def login(req: LoginRequest) -> dict[str, str]:
    users = {
        "analyst": ("analyst", ANALYST_PASSWORD),
        "viewer": ("viewer", VIEWER_PASSWORD),
    }
    if ADMIN_PASSWORD:
        users["admin"] = ("admin", ADMIN_PASSWORD)

    entry = users.get(req.username.strip())
    if not entry:
        raise HTTPException(status_code=401, detail="Invalid credentials")

    role, expected_pw = entry
    if not expected_pw or not hmac.compare_digest(req.password, expected_pw):
        raise HTTPException(status_code=401, detail="Invalid credentials")

    token = issue_token(sub=req.username.strip(), role=role, ttl=3600)
    return {"access_token": token, "token_type": "bearer", "role": role}


@app.post("/chat")
def chat(
    req: ChatRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    claims, raw_jwt = _require_auth(authorization)
    thread_id = (req.thread_id or "").strip() or uuid.uuid4().hex[:16]
    started = time.monotonic()
    try:
        result = run_chat_turn(claims, raw_jwt, thread_id, req.message)
        AGENT_CHATS_TOTAL.labels(outcome=result.get("status", "done")).inc()
        return result
    except Exception as exc:
        AGENT_CHATS_TOTAL.labels(outcome="error").inc()
        raise HTTPException(status_code=500, detail=f"Chat failed: {exc}") from exc
    finally:
        AGENT_CHAT_SECONDS.observe(time.monotonic() - started)


@app.post("/chat/resume")
def chat_resume(
    req: ResumeRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    claims, raw_jwt = _require_auth(authorization)
    if claims.role not in {"analyst", "admin"}:
        raise HTTPException(
            status_code=403,
            detail=f"Role '{claims.role}' is not permitted to approve/resume actions",
        )
    started = time.monotonic()
    try:
        result = resume_chat_turn(claims, raw_jwt, req.thread_id.strip(), req.approve)
        AGENT_CHATS_TOTAL.labels(outcome=result.get("status", "done")).inc()
        return result
    except Exception as exc:
        AGENT_CHATS_TOTAL.labels(outcome="error").inc()
        raise HTTPException(status_code=500, detail=f"Resume failed: {exc}") from exc
    finally:
        AGENT_CHAT_SECONDS.observe(time.monotonic() - started)


@app.get("/threads/{thread_id}")
def get_thread(
    thread_id: str,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    claims, _ = _require_auth(authorization)
    summary = get_thread_summary(claims, thread_id.strip())
    if summary is None:
        raise HTTPException(status_code=404, detail="Thread not found")
    return summary


@app.post("/tools/call")
def tools_call(
    req: ToolCallRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    claims, raw_jwt = _require_auth(authorization)
    try:
        result = call_tool_direct(claims, raw_jwt, req.tool.strip(), req.args)
        return {"tool": req.tool.strip(), "result": result}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ForbiddenError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Tool call failed: {exc}") from exc


@app.get("/sandbox/probe")
def sandbox_probe(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _require_auth(authorization)
    try:
        with httpx.Client(timeout=10.0) as client:
            resp = client.get(f"{SANDBOX_RUNNER_URL}/probe")
            resp.raise_for_status()
            return resp.json()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Sandbox probe failed: {exc}") from exc
