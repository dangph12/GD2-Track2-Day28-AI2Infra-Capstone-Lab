# Danh sách service, phiên bản, cổng

Phiên bản đã kiểm chứng. Dùng đúng tag (hoặc cao hơn nếu bạn tự kiểm chứng và ghi vào báo cáo). Apple Silicon: nhiều image có bản arm64, **riêng `vllm-embedding` có thể chỉ có amd64** (chạy qua giả lập, chậm hơn). Nếu không chạy được, thay bằng bất kỳ máy chủ embedding nào nói giao thức OpenAI `/v1/embeddings` (ví dụ Text Embeddings Inference), miễn alias `embed` và số chiều 384 giữ nguyên, rồi ghi vào báo cáo. Với image khác; nếu một image chỉ có amd64, dùng `platform: linux/amd64` và ghi vào báo cáo.

| Service | Image / nguồn | Cổng host (127.0.0.1) | Giới hạn RAM gợi ý | Healthcheck |
|---|---|---|---|---|
| postgres | `pgvector/pgvector:pg16`, bật `wal_level=logical` | không publish | 1 GiB | `pg_isready` |
| kafka | `apache/kafka:3.9.1` (KRaft, 1 node) | không | 1.2 GiB | list topics |
| connect | `quay.io/debezium/connect:3.2.0.Final` | 28115 | 1.3 GiB | `GET /connectors` |
| register-cdc | cùng image connect, chạy 1 lần | | | thoát mã 0 |
| airflow + scheduler | `apache/airflow:2.11.1-python3.11`, LocalExecutor, metadata trong Postgres db `airflow` | 28102 | 1.8 GiB mỗi cái | `/health` |
| pipeline | tự build (Python 3.12: FastAPI, DuckDB, Delta Lake, PyArrow, Kafka, S3, Postgres; gọi embed qua LiteLLM) | 28116 | 2 GiB | `/health` |
| minio | image S3-compatible bất kỳ ghim phiên bản (bucket `lake`, `artifacts`, `langfuse`) | 28103 / 28104 | 0.8 GiB | live |
| qdrant | `qdrant/qdrant:v1.20.3` (bật API key) | 28107 | 1 GiB | (image không có curl: dùng healthcheck bên ngoài) |
| vllm-embedding | `vllm/vllm-openai-cpu:v0.35.0` (hoặc bản CUDA nếu có GPU NVIDIA), `--runner pooling`, `--served-model-name embed`, `--max-model-len 128` (model `paraphrase-multilingual-MiniLM-L12-v2` khai báo `max_seq_length=128`), `/dev/shm` 256 MiB, mô hình đa ngôn ngữ 384 chiều mount từ `./models`, mạng nội bộ `models` | không publish | 5 GiB (đo ~3,5 GiB) | `GET /health` (khởi động chậm: `start_period` >= 30 s) |
| litellm | `ghcr.io/berriai/litellm:v1.111.0` (DB `litellm`) | 28108 | 2 GiB | `/health/liveliness` |
| mcp-data / mcp-knowledge / mcp-actions | tự build (Python, MCP SDK, streamable HTTP) | 28112 / 28113 / 28114 | 384 MiB | `/health` |
| research-agent | tự build (a2a-sdk) | 28111 | 384 MiB | `/health` |
| sandbox-runner | tự build (FastAPI + Docker SDK) | không | 384 MiB | `/health` |
| agent-api | tự build (FastAPI, LangChain `create_agent`, LangGraph checkpoint Postgres) | 28101 | 512 MiB | `/health` |
| clickhouse | `clickhouse/clickhouse-server:25.8.33.6-alpine` | không | 3 GiB (có thể giảm) | ping |
| redis | `redis:7.2.11-alpine` (có mật khẩu) | không | 256 MiB | ping |
| langfuse-web / worker | `langfuse/langfuse:3.227.1`, `langfuse/langfuse-worker:3.227.1` | 28109 / không | 3 GiB / 1.5 GiB | `/api/public/health` |
| prometheus | `prom/prometheus:v3.5.0` | 28106 | 512 MiB | |
| grafana | `grafana/grafana:12.1.1` | 28105 | 512 MiB | `/api/health` |

Tổng thực đo ~9–10 GiB sau 6 giờ chạy (vllm-embedding là service lớn nhất). Docker Desktop cấp **>= 12 GiB RAM, 6 CPU**; laptop 16 GiB là mức tối thiểu thực tế.

Pipeline dùng `PIPELINE_TOKEN` riêng cho các API ngoài `/health`. Dùng một LiteLLM virtual key riêng trong `PIPELINE_LITELLM_KEY` để gọi alias `embed`; không dùng master key. Bronze CDC lưu sự kiện trong Delta `bronze/cdc`, quarantine trong `quarantine/cdc` và checkpoint theo Kafka partition trong `bronze/checkpoints/cdc_offsets`. Các bước Silver, contract, Gold, publish và xử lý tài liệu được Airflow gọi qua API; routes Gold chỉ đọc version đã công bố trong manifest.

## Cơ sở dữ liệu và vai trò Postgres

DB: `capstone` (CRM/ERP/serving), `airflow`, `litellm`, `langfuse`, `agent`. Vai trò tối thiểu quyền: `cdc` (REPLICATION + SELECT nguồn), `ingest` (ghi `serving.*`), `agent_app` (đọc CRM/ERP/serving, **chỉ INSERT** `erp.credit_requests`), `airflow`, `litellm`, `langfuse`, `agent_state`. Script khởi tạo chỉ chạy khi volume rỗng: đổi schema = migration hoặc xóa volume.

## Mạng

`core-net` (db, kafka, minio), `agents-net`, `obs-net`, `sandbox-net` (nội bộ, chỉ sandbox-runner). Chỉ publish cổng ở bảng trên, **bind 127.0.0.1**.

## Mô hình ngôn ngữ

Một alias duy nhất `llm` trong LiteLLM, trỏ tới **mô hình của nhóm tự chọn** (OpenRouter, OpenAI, Anthropic... mọi nhà cung cấp LiteLLM hỗ trợ). **Giảng viên không cấp API key**: nhóm tự mua/đăng ký và tự chịu chi phí. Yêu cầu mô hình: hỗ trợ **tool/function calling**, hiểu tiếng Việt tốt, context >= 32k. Gợi ý: hạng nhỏ-rẻ như Claude Haiku, GPT-4o-mini hoặc tương đương (hệ tham chiếu dùng Claude Haiku). Mô hình quá yếu sẽ rớt các case 4, 5, 10. Khóa đặt trong `.llm.env` (quyền 600, gitignored), chỉ LiteLLM đọc. Mỗi service dùng **virtual key riêng** của LiteLLM có ngân sách (agent-api 1.0 USD, research-agent 0.5 USD là mức tham khảo). Chi phí mỗi lần chạy bộ test chấp nhận ~0.02–0.06 USD.

## Makefile bắt buộc (tên mục tiêu)

`make models` (tải mô hình embedding vào `./models`, chỉ một lần), `make up` (idempotent, khởi động theo thứ tự phụ thuộc, chờ sẵn sàng), `make test` (bộ chấp nhận), `make verify` (kiểm từng chặng), `make stop`, `make status`. Gọi lại `make up` trên hệ đang chạy không được làm hỏng gì.
