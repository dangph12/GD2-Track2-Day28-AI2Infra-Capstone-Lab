#!/usr/bin/env python3
"""Create required S3 buckets (lake, artifacts, langfuse) on RustFS/MinIO using SigV4 (stdlib only)."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import os
import urllib.error
import urllib.request
from pathlib import Path

BUCKETS = ("lake", "artifacts", "langfuse")


def load_dotenv(path: Path = Path(".env")) -> dict[str, str]:
    env: dict[str, str] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env


def sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def s3_put_bucket(endpoint: str, bucket: str, access_key: str, secret_key: str, region: str = "us-east-1") -> str:
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    host = endpoint.replace("http://", "").replace("https://", "").rstrip("/")
    canonical_uri = f"/{bucket}"
    payload_hash = hashlib.sha256(b"").hexdigest()

    canonical_headers = f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        ["PUT", canonical_uri, "", canonical_headers, signed_headers, payload_hash]
    )
    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    k_date = sign(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = sign(k_date, region)
    k_service = sign(k_region, "s3")
    k_signing = sign(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    auth_header = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    req = urllib.request.Request(
        f"{endpoint.rstrip('/')}{canonical_uri}",
        method="PUT",
        data=b"",
        headers={
            "Host": host,
            "x-amz-date": amz_date,
            "x-amz-content-sha256": payload_hash,
            "Authorization": auth_header,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return f"{bucket}: created (HTTP {resp.status})"
    except urllib.error.HTTPError as exc:
        if exc.code == 409:
            return f"{bucket}: already exists (HTTP 409)"
        body = exc.read().decode("utf-8", errors="replace")[:200]
        raise RuntimeError(f"Failed creating bucket {bucket}: HTTP {exc.code} {body}") from exc


def main() -> int:
    env = {**load_dotenv(), **os.environ}
    endpoint = env.get("S3_ENDPOINT_HOST", "http://127.0.0.1:28103")
    access_key = env["S3_ACCESS_KEY"]
    secret_key = env["S3_SECRET_KEY"]
    for bucket in BUCKETS:
        print(s3_put_bucket(endpoint, bucket, access_key, secret_key))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
