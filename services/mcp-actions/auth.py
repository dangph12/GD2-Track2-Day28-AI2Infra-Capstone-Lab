"""Shared JWT authentication, RBAC matrix, and metrics for CP4 services."""

from __future__ import annotations

import hmac
import os
import time
from dataclasses import dataclass
from typing import Iterable

import jwt
from jwt import InvalidTokenError
from prometheus_client import Counter

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"
VALID_ROLES = frozenset({"viewer", "analyst", "admin", "research"})

# Tool RBAC matrix matching docs/API-SPEC.md
TOOL_ROLES: dict[str, frozenset[str]] = {
    "describe_dataset": frozenset({"viewer", "analyst", "admin", "research"}),
    "read_crm": frozenset({"viewer", "analyst", "admin"}),
    "read_erp": frozenset({"analyst", "admin"}),
    "query_gold": frozenset({"viewer", "analyst", "admin"}),
    "get_lineage": frozenset({"viewer", "analyst", "admin"}),
    "search_documents": frozenset({"viewer", "analyst", "admin", "research"}),
    "get_document": frozenset({"viewer", "analyst", "admin", "research"}),
    "create_credit_request": frozenset({"analyst", "admin"}),
    "run_python": frozenset({"viewer", "analyst", "admin"}),
    "ask_research_agent": frozenset({"analyst", "admin"}),
}

# Document min_role hierarchy for Qdrant query-side filtering
DOC_MIN_ROLES: dict[str, list[str]] = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
}

TOOL_DENIED_TOTAL = Counter(
    "day28_agent_tool_denied_total",
    "Total number of denied tool calls due to RBAC",
    ["tool", "role"],
)

MCP_TOOL_CALLS_TOTAL = Counter(
    "day28_mcp_tool_calls_total",
    "Total number of MCP tool calls",
    ["tool", "outcome"],
)


class AuthError(Exception):
    """Raised when a JWT or bearer token is missing or invalid (HTTP 401)."""

    status_code = 401


class ForbiddenError(Exception):
    """Raised when an authenticated caller lacks permission (HTTP 403)."""

    status_code = 403


@dataclass(frozen=True)
class Claims:
    sub: str
    role: str
    iat: int
    exp: int


def _get_jwt_secret(secret: str | None = None) -> str:
    value = secret if secret is not None else os.environ.get("JWT_SECRET", "")
    if not value:
        raise RuntimeError("JWT_SECRET environment variable is not set")
    return value


def extract_bearer_token(auth_header: str | None) -> str:
    if not auth_header:
        raise AuthError("Missing Authorization header")
    parts = auth_header.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AuthError("Invalid Authorization header; expected 'Bearer <token>'")
    return parts[1].strip()


def issue_token(
    sub: str,
    role: str,
    ttl: int = 120,
    *,
    secret: str | None = None,
) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role: {role!r}")
    if not sub:
        raise ValueError("sub must be non-empty")
    now = int(time.time())
    payload = {
        "iss": JWT_ISSUER,
        "sub": sub,
        "role": role,
        "iat": now,
        "exp": now + ttl,
    }
    return jwt.encode(payload, _get_jwt_secret(secret), algorithm=JWT_ALGORITHM)


def verify_token(
    auth_header_or_token: str | None,
    *,
    is_header: bool = True,
    secret: str | None = None,
) -> Claims:
    token = (
        extract_bearer_token(auth_header_or_token)
        if is_header
        else (auth_header_or_token or "").strip()
    )
    if not token:
        raise AuthError("Empty JWT token")

    try:
        payload = jwt.decode(
            token,
            _get_jwt_secret(secret),
            algorithms=[JWT_ALGORITHM],
            issuer=JWT_ISSUER,
            options={"require": ["exp", "sub", "role"]},
        )
    except InvalidTokenError as exc:
        raise AuthError(f"Invalid JWT: {exc}") from exc

    sub = payload.get("sub")
    role = payload.get("role")
    if not isinstance(sub, str) or not sub.strip():
        raise AuthError("Invalid JWT: missing sub")
    if not isinstance(role, str) or role not in VALID_ROLES:
        raise ForbiddenError(f"Invalid role: {role!r}")

    return Claims(
        sub=sub,
        role=role,
        iat=int(payload.get("iat", 0)),
        exp=int(payload["exp"]),
    )


def require_tool_role(
    claims: Claims,
    tool_name: str,
    allowed_roles: Iterable[str] | None = None,
) -> None:
    allowed = (
        frozenset(allowed_roles)
        if allowed_roles is not None
        else TOOL_ROLES.get(tool_name, frozenset())
    )
    if claims.role not in allowed:
        TOOL_DENIED_TOTAL.labels(tool=tool_name, role=claims.role).inc()
        raise ForbiddenError(
            f"Role '{claims.role}' is not permitted to call tool '{tool_name}'"
        )


def allowed_doc_roles(role: str) -> list[str]:
    if role not in DOC_MIN_ROLES:
        raise ForbiddenError(f"Unknown role for document access: {role!r}")
    return list(DOC_MIN_ROLES[role])


def verify_static_bearer(auth_header: str | None, expected_token: str) -> None:
    if not expected_token:
        raise RuntimeError("Expected bearer token is not configured")
    token = extract_bearer_token(auth_header)
    if not hmac.compare_digest(token, expected_token):
        raise AuthError("Invalid bearer token")
