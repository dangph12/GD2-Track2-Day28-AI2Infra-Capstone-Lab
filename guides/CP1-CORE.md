# CP1 · Core setup

This repository is a capstone scaffold. Complete the local model download and provider credentials before starting the services. Never commit `.env`, `.llm.env`, API keys, or command output containing credentials.

## 1. Prepare local configuration

- Keep the local `.env` private. On a new checkout, copy `.env.example` to `.env`, then set every required secret to a unique random value.
- Use `.llm.env.example` as a reference when creating `.llm.env`. Set `LLM_MODEL` to a LiteLLM provider/model identifier (for example `openai/<model>` or `openrouter/<model>`) and set the matching provider key in `LLM_API_KEY`.
- Generate a LiteLLM master key and separate virtual keys for applications. Do not reuse the master key as an application key.
- Install the Hugging Face CLI (`huggingface_hub`), then download `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`:

  ```text
  make models
  ```

The vLLM container mounts `./models` read-only and has no published host port. Keep Docker Desktop's memory allocation at 12 GiB or higher.

## 2. Start the CP1 services

Use Docker Compose directly to start only the core services while developing CP1:

```text
docker compose up -d --wait postgres minio minio-init qdrant vllm-embedding litellm
docker compose ps
```

`minio-init` creates `lake`, `artifacts`, and `langfuse` once MinIO/RustFS is healthy. LiteLLM waits for Postgres and the embedding server. The model network is internal; LiteLLM can reach vLLM, but no host port is exposed for vLLM.

`make up` starts the entire capstone, not only CP1. Use it after the other phase services and their referenced files have been implemented.

## 3. Verify Postgres and storage

Run in PowerShell:

```powershell
docker compose exec -T postgres pg_isready -U postgres -d capstone
docker compose exec -T postgres psql -U postgres -d capstone -c "SHOW wal_level;"
docker compose exec -T postgres psql -U postgres -d capstone -c "SELECT extversion FROM pg_extension WHERE extname = 'vector';"
```

Expected: Postgres is accepting connections, `wal_level` is `logical`, and the final query returns the installed pgvector version. Confirm the three buckets in the local storage console at `http://127.0.0.1:28104`. The S3 API is at `http://127.0.0.1:28103`.

The SQL initialization script runs only when the Postgres data directory is empty. Schema changes to an existing volume need a migration; do not remove volumes containing data just to rerun initialization.

## 4. Verify Qdrant authentication

The Qdrant API is `http://127.0.0.1:28107`. A request to `/collections` without an `api-key` header must be rejected (401/403); the same request with the local `QDRANT_API_KEY` must succeed. Supply the key through a local secret prompt/tool, not in a shared transcript or evidence file.

## 5. Verify LiteLLM

Check `http://127.0.0.1:28108/health/liveliness`. Then test:

- Invalid bearer key to `/v1/chat/completions` returns 401.
- A valid virtual key calls model alias `llm` and records spend.
- A valid virtual key calls `/v1/embeddings` with `{"model":"embed","input":"Kiểm tra embedding tiếng Việt"}` and the returned embedding array has exactly 384 values.
- `http://127.0.0.1:28108/metrics/` contains `litellm_*` metrics. Keep the trailing slash.

Create virtual keys through the LiteLLM admin UI/API using the master key and set a maximum budget (for example, separate budgets for agent-api and research-agent). Store each resulting key only in the local `.env`, then verify a request succeeds and usage is charged to that key. Do not put generated keys in this guide or in Git.

## 6. Evidence

Save actual command results and timestamp in `evidence/cp1-core.txt`: Postgres readiness/WAL/pgvector, bucket names, Qdrant denied/allowed status, LiteLLM health, invalid-key 401, successful `llm` call, embedding dimension, spend, and metrics. Redact credentials and provider response data that may contain sensitive information.
