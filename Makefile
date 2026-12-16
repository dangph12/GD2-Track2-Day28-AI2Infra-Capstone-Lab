SHELL := /bin/bash
COMPOSE := docker compose

.PHONY: models up stop status verify test test-pipeline check-env wait-qdrant migrate-cdc-publication

models:
	@command -v hf >/dev/null 2>&1 || (echo "Thiếu Hugging Face CLI: cài huggingface_hub rồi chạy lại make models" && exit 1)
	@mkdir -p models/paraphrase-multilingual-MiniLM-L12-v2
	hf download sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2 .gitattributes config.json config_sentence_transformers.json model.safetensors modules.json sentence_bert_config.json special_tokens_map.json tokenizer.json tokenizer_config.json sentencepiece.bpe.model unigram.json 1_Pooling/config.json --local-dir models/paraphrase-multilingual-MiniLM-L12-v2

check-env:
	@test -f .env || (echo "Thiếu file .env" && exit 1)
	@test -f .llm.env || (echo "Thiếu file .llm.env" && exit 1)
	@chmod 600 .llm.env

migrate-cdc-publication:
	$(COMPOSE) exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -d capstone < infra/postgres/migrations/001-day28-publication.sql

wait-qdrant:
	@echo "==> Chờ Qdrant sẵn sàng tại 127.0.0.1:28107/readyz..."
	@for i in $$(seq 1 30); do \
		curl -sf http://127.0.0.1:28107/readyz >/dev/null && exit 0; \
		sleep 2; \
	done; \
	echo "Qdrant không sẵn sàng sau 60s" && exit 1

up: check-env
	@echo "==> [1/4] Khởi động hạ tầng lưu trữ lõi..."
	$(COMPOSE) up -d --wait postgres kafka minio minio-init qdrant
	@$(MAKE) wait-qdrant

	@echo "==> [2/4] Khởi động CDC, Airflow và Pipeline..."
	$(COMPOSE) up -d --wait connect register-cdc airflow-init airflow-webserver airflow-scheduler pipeline

	@echo "==> [3/4] Khởi động mặt phẳng Quan sát..."
	@LF_URL=$$(grep -E '^LANGFUSE_BASE_URL=' .env 2>/dev/null | tail -n1 | cut -d= -f2- | tr -d '\r"'"'"' '); \
	if [ -n "$$LF_URL" ]; then \
		echo "    Dùng Langfuse Cloud ($$LF_URL) — bỏ qua clickhouse/redis/langfuse local."; \
		$(COMPOSE) up -d --wait prometheus grafana; \
	else \
		$(COMPOSE) up -d --wait clickhouse redis langfuse-web langfuse-worker prometheus grafana; \
	fi

	@echo "==> [4/4] Khởi động mặt phẳng Agent..."
	$(COMPOSE) up -d --wait vllm-embedding litellm mcp-data mcp-knowledge mcp-actions research-agent sandbox-runner agent-api

	@echo "==> Hoàn tất khởi động vin-day28."

stop:
	@echo "==> Dừng toàn bộ service (giữ nguyên volume)..."
	$(COMPOSE) stop

status:
	@$(COMPOSE) ps
	@echo ""
	@echo "==> Kiểm tra cổng lắng nghe trên 127.0.0.1:"
	@ss -tlnp 2>/dev/null | grep -E '127\.0\.0\.1:281(0[1-9]|1[0-6])' || true

verify:
	@echo "==> Kiểm tra từng chặng..."
	@echo -n "  [Postgres WAL]      "; $(COMPOSE) exec -T postgres psql -U postgres -d capstone -tAc "SHOW wal_level;"
	@echo -n "  [pgvector]          "; $(COMPOSE) exec -T postgres psql -U postgres -d capstone -tAc "SELECT extversion FROM pg_extension WHERE extname='vector';"
	@echo -n "  [Debezium CDC]      "; curl -sf http://127.0.0.1:28115/connectors && echo ""
	@echo -n "  [Airflow]           "; curl -sf http://127.0.0.1:28102/health >/dev/null && echo "OK"
	@echo -n "  [MinIO/RustFS]      "; curl -sf http://127.0.0.1:28103/health >/dev/null && echo "OK"
	@echo -n "  [Qdrant]            "; curl -sf http://127.0.0.1:28107/readyz >/dev/null && echo "OK"
	@echo -n "  [vLLM embedding]    "; $(COMPOSE) exec -T vllm-embedding python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=5)" && echo "OK"
	@echo -n "  [Pipeline]          "; curl -sf http://127.0.0.1:28116/health >/dev/null && echo "OK"
	@echo -n "  [LiteLLM]           "; curl -sf http://127.0.0.1:28108/health/liveliness >/dev/null && echo "OK"
	@echo -n "  [MCP data/know/act] "; curl -sf http://127.0.0.1:28112/health >/dev/null && curl -sf http://127.0.0.1:28113/health >/dev/null && curl -sf http://127.0.0.1:28114/health >/dev/null && echo "OK"
	@echo -n "  [Research Agent]    "; curl -sf http://127.0.0.1:28111/health >/dev/null && echo "OK"
	@echo -n "  [Agent API]         "; curl -sf http://127.0.0.1:28101/health >/dev/null && echo "OK"
	@echo -n "  [Langfuse]          "; \
	LF_URL=$$(grep -E '^LANGFUSE_BASE_URL=' .env 2>/dev/null | tail -n1 | cut -d= -f2- | tr -d '\r"'"'"' '); \
	if [ -n "$$LF_URL" ]; then \
		curl -sf "$${LF_URL%/}/api/public/health" >/dev/null && echo "OK (Cloud: $$LF_URL)"; \
	else \
		curl -sf http://127.0.0.1:28109/api/public/health >/dev/null && echo "OK"; \
	fi
	@echo -n "  [Prometheus]        "; curl -sf http://127.0.0.1:28106/-/healthy >/dev/null && echo "OK"
	@echo -n "  [Grafana]           "; curl -sf http://127.0.0.1:28105/api/health >/dev/null && echo "OK"

test-pipeline:
	@echo "==> Chạy kiểm thử đơn vị pipeline..."
	@PY=$$(python -c "import sys" >/dev/null 2>&1 && echo python || echo python3); \
	$$PY -m pytest services/pipeline/tests -v

test:
	@echo "==> Chạy bộ test chấp nhận 10 case (tests/run_acceptance.py)..."
	@PY=$$(python -c "import sys" >/dev/null 2>&1 && echo python || echo python3); \
	$$PY tests/run_acceptance.py
