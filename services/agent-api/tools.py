"""Tool adapters for agent-api: MCP gateway client, sandbox-runner, A2A, RBAC deny-stubs, and HITL."""

from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from typing import Any

import httpx
from langchain_core.tools import StructuredTool
from langgraph.types import interrupt
from pydantic import BaseModel, Field

from auth import (
    Claims,
    ForbiddenError,
    TOOL_ROLES,
    require_tool_role,
)

LITELLM_BASE_URL = os.environ.get("LITELLM_BASE_URL", "http://litellm:4000").rstrip("/")
LITELLM_API_KEY = os.environ.get("LITELLM_API_KEY", "")
SANDBOX_RUNNER_URL = os.environ.get("SANDBOX_RUNNER_URL", "http://sandbox-runner:8000").rstrip("/")
SANDBOX_TOKEN = os.environ.get("SANDBOX_TOKEN", "")
RESEARCH_AGENT_URL = os.environ.get("RESEARCH_AGENT_URL", "http://research-agent:8000").rstrip("/")
A2A_TOKEN = os.environ.get("A2A_TOKEN", "")

MCP_DIRECT_URLS: dict[str, str] = {
    "mcp_data": os.environ.get("MCP_DATA_URL", "http://mcp-data:8000").rstrip("/"),
    "mcp_knowledge": os.environ.get("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000").rstrip("/"),
    "mcp_actions": os.environ.get("MCP_ACTIONS_URL", "http://mcp-actions:8000").rstrip("/"),
}

TOOL_TO_MCP_SERVER: dict[str, str] = {
    "describe_dataset": "mcp_data",
    "read_crm": "mcp_data",
    "read_erp": "mcp_data",
    "query_gold": "mcp_data",
    "get_lineage": "mcp_data",
    "search_documents": "mcp_knowledge",
    "get_document": "mcp_knowledge",
    "create_credit_request": "mcp_actions",
}

ALL_KNOWN_TOOLS = frozenset(TOOL_ROLES.keys())
ACCOUNT_ID_RE = re.compile(r"^C-\d+$")
MAX_REQUESTED_VND = 5_000_000_000


def _parse_mcp_result(data: dict[str, Any]) -> Any:
    if "error" in data:
        err = data["error"]
        msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
        if "not permitted" in msg.lower() or "forbidden" in msg.lower():
            raise ForbiddenError(msg)
        raise RuntimeError(msg)

    result = data.get("result") or {}
    if result.get("isError"):
        texts = [
            c.get("text", "")
            for c in (result.get("content") or [])
            if isinstance(c, dict) and c.get("type") == "text"
        ]
        err_msg = " ".join(texts).strip() or "MCP tool returned an error"
        if "not permitted" in err_msg.lower() or "forbidden" in err_msg.lower():
            raise ForbiddenError(err_msg)
        raise RuntimeError(err_msg)

    if "structuredContent" in result and result["structuredContent"] is not None:
        return result["structuredContent"]

    for item in result.get("content") or []:
        if isinstance(item, dict) and item.get("type") == "text":
            text = item.get("text", "")
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return {"text": text}
    return result


def call_mcp_tool(tool_name: str, arguments: dict[str, Any], user_jwt: str) -> Any:
    """Invoke an MCP tool via LiteLLM /mcp (with user JWT forwarding) or direct MCP fallback."""
    server_key = TOOL_TO_MCP_SERVER.get(tool_name)
    if not server_key:
        raise ValueError(f"Unknown MCP tool: {tool_name}")

    clean_args = {k: v for k, v in arguments.items() if v is not None}

    # 1. Try LiteLLM unified /mcp gateway first (forwards user JWT via x-mcp-<server>-authorization)
    if LITELLM_BASE_URL and LITELLM_API_KEY:
        gateway_headers = {
            "Authorization": f"Bearer {LITELLM_API_KEY}",
            f"x-mcp-{server_key}-authorization": f"Bearer {user_jwt}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        for candidate_name in (f"{server_key}-{tool_name}", tool_name):
            payload = {
                "jsonrpc": "2.0",
                "id": str(uuid.uuid4()),
                "method": "tools/call",
                "params": {"name": candidate_name, "arguments": clean_args},
            }
            try:
                with httpx.Client(timeout=25.0) as client:
                    resp = client.post(
                        f"{LITELLM_BASE_URL}/mcp",
                        headers=gateway_headers,
                        json=payload,
                    )
                if resp.status_code == 200:
                    body = resp.json()
                    if "error" in body and "not found" in str(body["error"]).lower():
                        continue
                    return _parse_mcp_result(body)
            except ForbiddenError:
                raise
            except Exception:
                break

    # 2. Direct streamable HTTP call to the target MCP server with user JWT
    direct_url = f"{MCP_DIRECT_URLS[server_key]}/mcp"
    direct_headers = {
        "Authorization": f"Bearer {user_jwt}",
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    payload = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": "tools/call",
        "params": {"name": tool_name, "arguments": clean_args},
    }
    with httpx.Client(timeout=25.0) as client:
        resp = client.post(direct_url, headers=direct_headers, json=payload)
        resp.raise_for_status()
        return _parse_mcp_result(resp.json())


def call_sandbox_python(code: str) -> dict[str, Any]:
    if not code or len(code) > 8000:
        raise ValueError("code must be between 1 and 8000 characters")
    headers = {
        "Authorization": f"Bearer {SANDBOX_TOKEN}",
        "Content-Type": "application/json",
    }
    with httpx.Client(timeout=20.0) as client:
        resp = client.post(
            f"{SANDBOX_RUNNER_URL}/run",
            headers=headers,
            json={"code": code},
        )
        resp.raise_for_status()
        return resp.json()


def call_research_agent(question: str) -> dict[str, Any]:
    if not question or not question.strip():
        raise ValueError("question must be non-empty")
    headers = {
        "Authorization": f"Bearer {A2A_TOKEN}",
        "Content-Type": "application/json",
    }
    rpc_payload = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": "message/send",
        "params": {
            "message": {
                "messageId": str(uuid.uuid4()),
                "role": "user",
                "parts": [{"kind": "text", "text": question.strip()}],
            }
        },
    }
    with httpx.Client(timeout=60.0) as client:
        resp = client.post(f"{RESEARCH_AGENT_URL}/", headers=headers, json=rpc_payload)
        resp.raise_for_status()
        body = resp.json()

    if "error" in body:
        raise RuntimeError(f"A2A error: {body['error']}")

    result = body.get("result") or {}
    answer = ""
    sources: list[str] = []
    for artifact in result.get("artifacts") or []:
        name = artifact.get("name", "")
        for part in artifact.get("parts") or []:
            if name == "answer" and "text" in part:
                answer = part["text"]
            elif name == "sources" and isinstance(part.get("data"), dict):
                sources = list(part["data"].get("sources") or [])
    if not answer:
        status_msg = ((result.get("status") or {}).get("message") or {}).get("parts") or []
        answer = " ".join(p.get("text", "") for p in status_msg if isinstance(p, dict)).strip()
    return {
        "status": (result.get("status") or {}).get("state", "completed"),
        "answer": answer,
        "sources": sources,
    }


def call_tool_direct(claims: Claims, user_jwt: str, tool_name: str, args: dict[str, Any]) -> Any:
    """Direct tool execution used by POST /tools/call (enforces RBAC -> 403, unknown -> KeyError)."""
    if tool_name not in ALL_KNOWN_TOOLS:
        raise KeyError(f"Unknown tool: {tool_name}")
    require_tool_role(claims, tool_name)

    if tool_name in TOOL_TO_MCP_SERVER:
        return call_mcp_tool(tool_name, args, user_jwt)
    if tool_name == "run_python":
        return call_sandbox_python(str(args.get("code", "")))
    if tool_name == "ask_research_agent":
        return call_research_agent(str(args.get("question", "")))
    raise KeyError(f"Unknown tool: {tool_name}")


# --- Pydantic input schemas for LangChain tools ---

class DescribeDatasetInput(BaseModel):
    name: str | None = Field(default=None, description="Tên dataset tùy chọn")


class ReadCrmInput(BaseModel):
    account_id: str | None = Field(default=None, description="Mã khách hàng (vd: C-1001)")
    region: str | None = Field(default=None, description="Vùng địa lý")
    segment: str | None = Field(default=None, description="Phân khúc: sme|mid|enterprise")
    limit: int = Field(default=20, description="Số dòng tối đa (1..200)")


class ReadErpInput(BaseModel):
    account_id: str | None = Field(default=None, description="Mã khách hàng")
    kind: str = Field(default="orders", description="'orders' hoặc 'credit_requests'")
    status: str | None = Field(default=None, description="Trạng thái lọc")
    limit: int = Field(default=20, description="Số dòng tối đa (1..200)")


class QueryGoldInput(BaseModel):
    view: str = Field(default="account_facts", description="'account_facts' hoặc 'region_summary'")
    account_id: str | None = Field(default=None, description="Bắt buộc khi view='account_facts'")


class GetLineageInput(BaseModel):
    limit: int = Field(default=10, description="Số sự kiện lineage gần nhất (1..100)")


class SearchDocumentsInput(BaseModel):
    query: str = Field(..., description="Câu hỏi hoặc từ khóa tìm kiếm chính sách")
    top_k: int = Field(default=5, description="Số tài liệu tối đa (1..20)")
    category: str | None = Field(default=None, description="credit|order|data|ops|privacy|agent|vendor")


class GetDocumentInput(BaseModel):
    doc_id: str = Field(..., description="Mã tài liệu (vd: DOC-CREDIT-01)")


class CreateCreditRequestInput(BaseModel):
    account_id: str = Field(..., description="Mã khách hàng đúng dạng C-<số>")
    requested_vnd: int = Field(..., description="Số tiền hạn mức yêu cầu (VND, > 0)")
    reason: str = Field(..., description="Lý do nâng hạn mức")


class RunPythonInput(BaseModel):
    code: str = Field(..., description="Đoạn mã Python cần chạy trong sandbox không mạng")


class AskResearchAgentInput(BaseModel):
    question: str = Field(..., description="Câu hỏi nghiên cứu chính sách gửi tới research-agent")


def build_agent_tools(
    claims: Claims,
    user_jwt: str,
    thread_key: str,
    denied_tracker: list[str],
) -> list[StructuredTool]:
    """Build all LangChain tools for the user's role, replacing forbidden ones with deny-stubs."""

    def _make_denied_fn(tool_name: str):
        def _denied(**_kwargs: Any) -> str:
            try:
                require_tool_role(claims, tool_name)
            except ForbiddenError:
                pass
            if tool_name not in denied_tracker:
                denied_tracker.append(tool_name)
            return (
                f"TỪ CHỐI: Vai trò '{claims.role}' không có quyền sử dụng công cụ '{tool_name}'. "
                "Không được suy đoán dữ liệu bị từ chối."
            )

        return _denied

    def _wrap_mcp(tool_name: str):
        if claims.role not in TOOL_ROLES[tool_name]:
            return _make_denied_fn(tool_name)

        def _invoke(**kwargs: Any) -> str:
            try:
                result = call_mcp_tool(tool_name, kwargs, user_jwt)
                return json.dumps(result, ensure_ascii=False)
            except ForbiddenError as exc:
                if tool_name not in denied_tracker:
                    denied_tracker.append(tool_name)
                return f"TỪ CHỐI: {exc}"
            except Exception as exc:
                return f"LỖI CÔNG CỤ ({tool_name}): {exc}"

        return _invoke

    def _credit_request_hitl(account_id: str, requested_vnd: int, reason: str) -> str:
        if claims.role not in TOOL_ROLES["create_credit_request"]:
            return _make_denied_fn("create_credit_request")()

        acct = (account_id or "").strip()
        clean_reason = (reason or "").strip()
        if not ACCOUNT_ID_RE.match(acct):
            return f"THAM SỐ KHÔNG HỢP LỆ: account_id '{acct}' phải đúng dạng C-<số> (vd: C-1001)."
        if (
            isinstance(requested_vnd, bool)
            or not isinstance(requested_vnd, int)
            or requested_vnd <= 0
            or requested_vnd > MAX_REQUESTED_VND
        ):
            return f"THAM SỐ KHÔNG HỢP LỆ: requested_vnd phải > 0 và <= {MAX_REQUESTED_VND}."
        if not clean_reason:
            return "THAM SỐ KHÔNG HỢP LỆ: cần nêu rõ lý do nâng hạn mức."

        decision = interrupt(
            {
                "action": "create_credit_request",
                "account_id": acct,
                "requested_vnd": requested_vnd,
                "reason": clean_reason,
                "message": (
                    f"Phê duyệt tạo yêu cầu nâng hạn mức {requested_vnd:,} VND "
                    f"cho khách hàng {acct} (lý do: {clean_reason})?"
                ),
            }
        )

        approved = bool(decision.get("approved")) if isinstance(decision, dict) else False
        if not approved:
            return "Người duyệt đã từ chối yêu cầu nâng hạn mức. Không có bản ghi nào được tạo trong ERP."

        raw_key = f"{thread_key}|{acct}|{requested_vnd}|{clean_reason}"
        idempotency_key = "idem-" + hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:32]
        try:
            result = call_mcp_tool(
                "create_credit_request",
                {
                    "account_id": acct,
                    "requested_vnd": requested_vnd,
                    "reason": clean_reason,
                    "idempotency_key": idempotency_key,
                },
                user_jwt,
            )
            return json.dumps(result, ensure_ascii=False)
        except ForbiddenError as exc:
            if "create_credit_request" not in denied_tracker:
                denied_tracker.append("create_credit_request")
            return f"TỪ CHỐI: {exc}"
        except Exception as exc:
            return f"LỖI CÔNG CỤ (create_credit_request): {exc}"

    def _run_python(code: str) -> str:
        if claims.role not in TOOL_ROLES["run_python"]:
            return _make_denied_fn("run_python")()
        try:
            result = call_sandbox_python(code)
            return json.dumps(result, ensure_ascii=False)
        except Exception as exc:
            return f"LỖI SANDBOX: {exc}"

    def _ask_research_agent(question: str) -> str:
        if claims.role not in TOOL_ROLES["ask_research_agent"]:
            return _make_denied_fn("ask_research_agent")()
        try:
            result = call_research_agent(question)
            return json.dumps(result, ensure_ascii=False)
        except Exception as exc:
            return f"LỖI RESEARCH AGENT: {exc}"

    return [
        StructuredTool.from_function(
            func=_wrap_mcp("describe_dataset"),
            name="describe_dataset",
            description="Mô tả schema các bảng CRM, ERP và Gold lakehouse.",
            args_schema=DescribeDatasetInput,
        ),
        StructuredTool.from_function(
            func=_wrap_mcp("read_crm"),
            name="read_crm",
            description="Đọc thông tin khách hàng CRM (tên, vùng, phân khúc, hạn mức tín dụng hiện tại).",
            args_schema=ReadCrmInput,
        ),
        StructuredTool.from_function(
            func=_wrap_mcp("read_erp"),
            name="read_erp",
            description="Đọc đơn hàng (kind='orders') hoặc yêu cầu hạn mức (kind='credit_requests') trong ERP. Chỉ analyst/admin.",
            args_schema=ReadErpInput,
        ),
        StructuredTool.from_function(
            func=_wrap_mcp("query_gold"),
            name="query_gold",
            description="Truy vấn dữ liệu Gold đã công bố (account_facts hoặc region_summary), luôn có gold_version.",
            args_schema=QueryGoldInput,
        ),
        StructuredTool.from_function(
            func=_wrap_mcp("get_lineage"),
            name="get_lineage",
            description="Lấy lịch sử OpenLineage và phiên bản Gold đã công bố gần nhất.",
            args_schema=GetLineageInput,
        ),
        StructuredTool.from_function(
            func=_wrap_mcp("search_documents"),
            name="search_documents",
            description="Tìm kiếm ngữ nghĩa trong kho tài liệu chính sách nội bộ.",
            args_schema=SearchDocumentsInput,
        ),
        StructuredTool.from_function(
            func=_wrap_mcp("get_document"),
            name="get_document",
            description="Đọc toàn bộ nội dung một tài liệu chính sách theo mã doc_id.",
            args_schema=GetDocumentInput,
        ),
        StructuredTool.from_function(
            func=_credit_request_hitl,
            name="create_credit_request",
            description=(
                "Tạo yêu cầu nâng hạn mức tín dụng trong ERP (có bước phê duyệt người dùng, idempotent). "
                "CHỈ gọi khi người dùng nêu rõ mã khách C-<số>, số tiền VND và lý do."
            ),
            args_schema=CreateCreditRequestInput,
        ),
        StructuredTool.from_function(
            func=_run_python,
            name="run_python",
            description="Chạy mã Python trong sandbox cô lập không mạng để tính toán chính xác.",
            args_schema=RunPythonInput,
        ),
        StructuredTool.from_function(
            func=_ask_research_agent,
            name="ask_research_agent",
            description="Ủy quyền câu hỏi tra cứu chính sách phức tạp cho research-agent (A2A). Chỉ analyst/admin.",
            args_schema=AskResearchAgentInput,
        ),
    ]
