"""Hardened ephemeral Python sandbox runner backed by Docker SDK."""

from __future__ import annotations

import os
import platform
import time
from typing import Any

import docker
from docker.errors import APIError, DockerException
from fastapi import FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

from auth import AuthError, verify_static_bearer

SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_USER = os.environ.get("SANDBOX_USER", "65534:65534")
SANDBOX_TOKEN = os.environ.get("SANDBOX_TOKEN", "")
SANDBOX_TIMEOUT_SECONDS = int(os.environ.get("SANDBOX_TIMEOUT_SECONDS", "10"))
SANDBOX_MEM_LIMIT = os.environ.get("SANDBOX_MEM_LIMIT", "128m")
SANDBOX_PIDS_LIMIT = int(os.environ.get("SANDBOX_PIDS_LIMIT", "64"))
SANDBOX_NANO_CPUS = int(os.environ.get("SANDBOX_NANO_CPUS", "500000000"))

STDOUT_MAX_CHARS = 4000
STDERR_MAX_CHARS = 2000

SANDBOX_RUNS_TOTAL = Counter(
    "day28_sandbox_runs_total",
    "Total number of sandbox code executions",
    ["outcome"],
)

app = FastAPI(title="sandbox-runner")


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


def _get_docker_client() -> docker.DockerClient:
    return docker.from_env()


def _detect_runtime_and_kernel(client: docker.DockerClient) -> tuple[str, str]:
    info = client.info()
    runtimes = info.get("Runtimes") or {}
    runtime = "runsc" if "runsc" in runtimes else (info.get("DefaultRuntime") or "runc")
    kernel = str(info.get("KernelVersion") or platform.release())
    return runtime, kernel


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "sandbox-runner"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe")
def probe() -> dict[str, str]:
    try:
        client = _get_docker_client()
        runtime, kernel = _detect_runtime_and_kernel(client)
        return {"kernel": kernel, "runtime": runtime}
    except DockerException as exc:
        raise HTTPException(status_code=503, detail=f"Docker unavailable: {exc}") from exc


@app.post("/run")
def run_code(
    req: RunRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    try:
        verify_static_bearer(authorization, SANDBOX_TOKEN)
    except AuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc

    client = _get_docker_client()
    preferred_runtime, _ = _detect_runtime_and_kernel(client)

    create_kwargs: dict[str, Any] = {
        "image": SANDBOX_IMAGE,
        "command": ["python", "-I", "-c", req.code],
        "network_mode": "none",
        "read_only": True,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "user": SANDBOX_USER,
        "pids_limit": SANDBOX_PIDS_LIMIT,
        "mem_limit": SANDBOX_MEM_LIMIT,
        "memswap_limit": SANDBOX_MEM_LIMIT,
        "nano_cpus": SANDBOX_NANO_CPUS,
        "tmpfs": {"/tmp": "rw,noexec,nosuid,size=64m"},
        "detach": True,
    }
    if preferred_runtime == "runsc":
        create_kwargs["runtime"] = "runsc"

    container = None
    started = time.monotonic()
    timed_out = False
    exit_code = -1
    oom_killed = False
    actual_runtime = preferred_runtime
    stdout = ""
    stderr = ""

    try:
        container = client.containers.create(**create_kwargs)
        container.start()

        try:
            wait_result = container.wait(timeout=SANDBOX_TIMEOUT_SECONDS)
            exit_code = int(wait_result.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except APIError:
                pass

        try:
            container.reload()
            attrs = container.attrs or {}
            state = attrs.get("State") or {}
            oom_killed = bool(state.get("OOMKilled", False))
            host_runtime = (attrs.get("HostConfig") or {}).get("Runtime")
            if host_runtime:
                actual_runtime = str(host_runtime)
        except APIError:
            pass

        try:
            raw_out = container.logs(stdout=True, stderr=False)
            raw_err = container.logs(stdout=False, stderr=True)
            stdout = raw_out.decode("utf-8", errors="replace")[:STDOUT_MAX_CHARS]
            stderr = raw_err.decode("utf-8", errors="replace")[:STDERR_MAX_CHARS]
        except APIError:
            pass

        seconds = round(time.monotonic() - started, 3)
        if timed_out:
            outcome = "timeout"
        elif exit_code == 0 and not oom_killed:
            outcome = "ok"
        else:
            outcome = "error"
        SANDBOX_RUNS_TOTAL.labels(outcome=outcome).inc()

        return {
            "exit_code": exit_code,
            "timed_out": timed_out,
            "stdout": stdout,
            "stderr": stderr,
            "oom_killed": oom_killed,
            "runtime": actual_runtime,
            "seconds": seconds,
        }
    except DockerException as exc:
        SANDBOX_RUNS_TOTAL.labels(outcome="error").inc()
        raise HTTPException(status_code=500, detail=f"Sandbox execution failed: {exc}") from exc
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except DockerException:
                pass
