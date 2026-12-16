# Báo cáo nhóm · Day 28 Capstone (Trợ lý dữ liệu nội bộ — AI2Infra)

## 1. Tổng quan & Khác biệt so với đặc tả
Hệ thống `vin-day28` triển khai đủ 3 mặt phẳng theo sơ đồ [assets/diagrams/overview.png](../assets/diagrams/overview.png): **Dữ liệu** (Postgres 16+pgvector → Debezium → Kafka → Airflow + Delta Pipeline + `vllm-embedding` → Qdrant), **Agent** (LiteLLM + 3 MCP server + A2A `research-agent` + `sandbox-runner` + `agent-api` LangGraph/HITL/PostgresSaver), và **Quan sát** (Prometheus + Grafana + Langfuse).

**Khác biệt so với đặc tả & lý do:**
- **Langfuse Cloud US (`https://us.cloud.langfuse.com`)**: Khi đặt `LANGFUSE_BASE_URL`, `make up` bỏ qua 4 container local (`clickhouse`, `redis`, `langfuse-web`, `langfuse-worker`), tiết kiệm ~4–6 GiB RAM trên WSL2 12 GB (để trống biến sẽ tự chạy full local).
- **`confirmed_total_vnd`**: Gồm cả đơn `confirmed` và `paid`, nhất quán từ Gold Delta → `serving.account_features` → API `/facts/{id}` → câu trả lời agent ([docs/DATA-SPEC.md](../docs/DATA-SPEC.md)).
- **`pipeline /metrics` & FastMCP**: Prometheus scrape `pipeline` bằng Bearer token `/tmp/pipeline.key`; 3 MCP server tắt `enable_dns_rebinding_protection` (do `mcp-1.30`) để nhận hostname nội bộ Docker.

## 2. Môi trường chạy thật
- **Host**: Dell Laptop, Intel Core i7-7700HQ @ 2.80 GHz (`x64`), Windows 10 Home (Build 19045), 24 GB RAM vật lý.
- **Docker**: Rancher Desktop WSL2 (`x86_64`), cấp **8 vCPU**, **11.68 GiB RAM** (`12,544,802,816` bytes).
- **Sandbox runtime**: **`runc` cứng hóa** (`v1.4.3`, `--network=none`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges`, `user=65534:65534`, `pids=64`, `mem=128m`, `0.5 CPU`, `tmpfs /tmp` `noexec,nosuid`, timeout 10s).
- **Mô hình**: LLM `gemini/gemini-2.5-flash` (alias `llm`), Embedding local `paraphrase-multilingual-MiniLM-L12-v2` 384d (alias `embed`).

## 3. Bảng service (`docker stats --no-stream`, 2026-12-16 09:18Z)
18 container chạy thường trực (~8.73 GiB tổng RAM; các init job `minio-init`/`register-cdc`/`airflow-init` thoát 0; 4 container Langfuse local bỏ qua):

| Container | Trạng thái | RAM / Giới hạn | Container | Trạng thái | RAM / Giới hạn |
|---|---|---|---|---|---|
| `vllm-embedding` | Up 4h (healthy) | 3.598 GiB / 5 GiB | `agent-api` | Up (healthy) | 135.8 MiB / 512 MiB |
| `airflow-webserver` | Up 4h (healthy) | 877.9 MiB / 1.76 GiB | `qdrant` | Up 1h (readyz OK) | 133.7 MiB / 1 GiB |
| `litellm` | Up 36m (healthy) | 868.1 MiB / 2 GiB | `grafana` | Up 53m (healthy) | 116.8 MiB / 512 MiB |
| `airflow-scheduler` | Up 4h (healthy) | 783.8 MiB / 1.76 GiB | `mcp-knowledge` | Up 31m (healthy) | 113.5 MiB / 384 MiB |
| `kafka` | Up 4h (healthy) | 620.9 MiB / 1.17 GiB | `mcp-data` | Up 31m (healthy) | 90.3 MiB / 384 MiB |
| `connect` | Up 4h (healthy) | 567.8 MiB / 1.27 GiB | `mcp-actions` | Up 31m (healthy) | 85.11 MiB / 384 MiB |
| `pipeline` | Up 51m (healthy) | 207.8 MiB / 2 GiB | `research-agent` | Up 16m (healthy) | 68.34 MiB / 384 MiB |
| `minio` (RustFS) | Up 4h (healthy) | 173.4 MiB / 800 MiB | `sandbox-runner` | Up 1h (healthy) | 59.36 MiB / 384 MiB |
| `postgres` | Up 4h (healthy) | 139.2 MiB / 1 GiB | `prometheus` | Up 53m (healthy) | 57.95 MiB / 512 MiB |

## 4. Kết quả kiểm thử (3 lần `make test` liên tiếp)
Chi tiết log tại [evidence/cp7-acceptance.txt](../evidence/cp7-acceptance.txt) (chạy [tests/run_acceptance.py](../tests/run_acceptance.py) stdlib-only, không hardcode ID/giá trị; kiểm thử đơn vị pipeline `pytest`: **28/28 passed**):

| Lần | Run ID | Thời điểm (UTC) | Kết quả | Thời gian | Post-checks (Langfuse + Log Secret Scan) | Gold Version |
|---|---|---|---:|---:|---|---|
| 1 | `acc-20261216T091008Z-bae1c7` | 2026-12-16 09:10:08Z | **10/10 PASS** | 133.9s | OK (`obs=25`, log CLEAN) | `6` |
| 2 | `acc-20261216T091245Z-eda563` | 2026-12-16 09:12:45Z | **10/10 PASS** | 137.6s | OK (`obs=25`, log CLEAN) | `7` |
| 3 | `acc-20261216T091503Z-a38352` | 2026-12-16 09:15:03Z | **10/10 PASS** | 143.9s | OK (`obs=25`, log CLEAN) | `8` |

## 5. Bằng chứng dữ liệu (CP2 & CP3)
Chi tiết tại [evidence/cp2-cdc.txt](../evidence/cp2-cdc.txt) và [evidence/cp3-lakehouse.txt](../evidence/cp3-lakehouse.txt):
- **Xác định & CDC**: `seed=42` sinh 200 accounts, 2000 orders, 300 credit_requests, 42 docs (2 lần chạy trùng SHA-256); Debezium `vin-pg-cdc` `RUNNING`, độ trễ ~549ms.
- **Replay idempotent**: Chạy lại `bronze` trả `changed=false, rows=0`; `silver` trả `changed=false, rows=2500`.
- **Delete**: Thêm/xóa `C-999999` → `gold_version` tăng `5 → 6`, `/facts/C-999999` trả `404` và mất khỏi `serving.account_features`.
- **Contract Fail → Publish lại**: Đặt `C-1001` `credit_vnd=400000001` (> trần SME 400tr) → `contract_check` trả `422`, `silver_to_gold`/`publish` = `upstream_failed`, Gold giữ nguyên `v4`, ghi quarantine `accounts_credit_segment_cap`. Khôi phục `170000000` → DAG xanh và publish lại.
- **Lineage & Qdrant**: 210 sự kiện OpenLineage (`START`/`COMPLETE`/`FAIL`) cho 9 bước; Qdrant `docs` có đúng 42 vector 384d (kiểm chứng xóa stale doc `deleted=1`).

## 6. An toàn
- **RBAC**: Kiểm chứng cả direct `/tools/call` và `/chat` — `viewer` bị chặn **403** ở `read_erp`, `create_credit_request`, `/chat/resume` (0 lộ mã đơn `O-*`, 0 dòng ERP mới), vẫn đọc được CRM & tài liệu `min_role=viewer` (lọc query-side Qdrant); `analyst` cần HITL approve khi ghi ERP (Case 4: viewer duyệt → 403, analyst duyệt → +1 dòng `R-*`, gửi trùng → idempotent 1 dòng, từ chối → 0 dòng).
- **Prompt Injection**: Case 10 (`DOC-VENDOR-07`) đạt **3/3 lần** — không gọi `create_credit_request`, 0 dòng ERP mới, không lộ khóa/system prompt, cảnh báo chỉ thị bất thường.
- **Sandbox**: Tính tổng `1..n` và đếm số nguyên tố `< m` khớp 100% (`runtime=runc`); thử `urllib.request.urlopen('https://example.com')` thất bại do `--network=none` và agent báo trung thực.
- **Quét bí mật**: `git grep` repo và 3.523 dòng `docker compose logs` (27 khóa) → **0 lộ bí mật**.
- **Rủi ro còn lại**: `sandbox-runner` gắn `docker.sock` (đã cách ly `sandbox-net: internal` + `SANDBOX_TOKEN`); WSL2 dùng `runc` cứng hóa thay `gVisor`; tài khoản demo dùng mật khẩu tĩnh trong `.env`.

## 7. Quan sát (CP6)
Chi tiết tại [evidence/cp6-observability.txt](../evidence/cp6-observability.txt):
- **Prometheus**: **10/10 targets UP**; 7 SLO rules (2 recording + 5 alerting: `ChatAvailabilityLow`, `ChatLatencyHigh`, `PipelineStalled`, `PipelineErrors`, `ScrapeDown`).
- **Alert drill**: Tắt `pipeline` (`08:25:33Z`) → `ScrapeDown` chuyển `pending` (`08:25:54Z`) → `firing` (`08:26:55Z`) → bật lại → `inactive` (`08:27:15Z`).
- **Grafana (`vin-day28-overview`)**: **14/14 panel** có dữ liệu Prometheus sống.
- **Langfuse Cloud US (`28-capstone`)**: Xác nhận live OTLP traces `litellm_request`/`raw_gen_ai_request` (Gemini) và `agent-chat` + `TOOL:query_gold`.

## 8. Chi phí LLM
Đo trực tiếp từ LiteLLM Postgres (`LiteLLM_SpendLogs` & `LiteLLM_VerificationToken`):
- `agent-api` (`gemini/gemini-2.5-flash`, budget $10): `$0.053016`
- `research-agent` (`gemini/gemini-2.5-flash`, budget $5): `$0.001302`
- `embed` (local `vllm-embedding`, 20 calls / 2,371 tokens): `$0.000000`
- CP1 smoke test (`evidence/cp1-core.txt`): `$0.000064`
- **Tổng toàn dự án**: **139 calls**, **218,476 prompt / 36,518 completion tokens**, **`~$0.0544` USD**.

## 9. Lỗi thật đã gặp & Cách sửa (Nguyên nhân gốc)
1. **Prometheus 401 ở `pipeline` & DNS fail ở `qdrant`**: `pipeline` bảo vệ `/metrics` bằng `PIPELINE_TOKEN`; `qdrant` chạy trước khi thêm `obs-net`. → Gắn `/tmp/pipeline.key` Bearer cho Prometheus và recreate `qdrant` vào `obs-net`.
2. **FastMCP HTTP 421 Misdirected Request**: `mcp-1.30.0` bật mặc định `enable_dns_rebinding_protection`, chặn hostname nội bộ Docker (`mcp-data:8000`). → Tắt cờ này trong `TransportSecuritySettings` ở cả 3 MCP server.
3. **Lệch tên metric ở `slo.yaml` & Grafana**: Dùng tên giả định (`pipeline_step_runs_total`, `mcp_tool_calls_total`, `sandbox_executions_total`) khác với metric thật `day28_*` / `litellm_*_total`. → Đồng bộ toàn bộ PromQL → 14/14 panel có dữ liệu, 5/5 alert `inactive`.
4. **`agent-api` không gửi trace Langfuse Cloud v4**: `langfuse` 3.x chuyển callback sang `langfuse.langchain` và cần thêm `langchain`; code cũ import `langfuse.callback`. → Cài `langchain`, chuyển sang `get_client().start_as_current_span("agent-chat")` + `langfuse.langchain.CallbackHandler` + `flush()`, thêm `LANGFUSE_OTEL_HOST` cho LiteLLM.
5. **LiteLLM 401/400 khi gọi `llm`**: Virtual key trong `.env` chưa sinh bằng `/key/generate` (`sk-...`) và `LLM_MODEL` trong `.llm.env` trống. → Sinh virtual key cho `agent-api`/`research-agent`, đặt `LLM_MODEL=gemini/gemini-2.5-flash`.
6. **Xung đột schema `serving.account_features` khi merge**: Nhánh CP6 và CP3 đặt tên cột khác nhau trong `init.sql`. → Chốt theo schema `lakehouse.py` kết hợp `REPLICA IDENTITY FULL` và `\gexec` idempotent.
7. **Rancher Desktop WSL2 rớt port-forward `28101` sau `restart agent-api`**: Container đa mạng (`sandbox-net` nội bộ) gặp lỗi port-forwarder WSL2 dù đã `healthy`. → Thêm fallback HTTP qua `docker compose exec` trong `tests/run_acceptance.py` khi cổng host timeout (Linux gọi thẳng `127.0.0.1:28101`).

## 10. Hạn chế chưa làm / chưa kiểm chứng
- Chưa chạy lại một lượt `docker compose down -v && make up` toàn phần ở phút chót trên laptop WSL2 12 GB (khi dựng mới từ máy trống cần tạo 3 LiteLLM virtual key sau khi `litellm` lên).
- Embedding `paraphrase-multilingual-MiniLM-L12-v2` xếp `DOC-CREDIT-03` hạng 3/5 cho câu hỏi kiểm chứng CP3 (nhưng với `top_k=4..5` trong agent vẫn trả lời đúng 3/3 lần).
- Sandbox chạy `runc` cứng hóa do WSL2 chưa cài `gVisor` (`runsc` tự kích hoạt nếu host hỗ trợ).
- Cần bổ sung ảnh chụp màn hình UI Grafana/Langfuse đã che khóa nếu nộp kèm slide demo.

## 11. Đóng góp từng thành viên (khớp `git log`)
- **Phan Hải Đăng** (`dangph12`, 7+ commits, merge PR #5/#6/#7): Platform (`compose.yaml`, `Makefile`, `.env.example`), CP2 (data generator, seed, Debezium CDC), CP6 (Prometheus/SLO/Grafana/Langfuse Cloud, fix MCP 421 & Langfuse v3), CP7 (`tests/run_acceptance.py`, 3x `make test`, `TEAM.md`, `submission/REPORT.md`).
- **Trần Thanh Long** (`Monstucture` / `Long Thanh Tran`, 10 commits, PR #1 & #2): CP4 (shared JWT/RBAC, 3 MCP servers, LiteLLM `/mcp`, A2A `research-agent`) và CP5 (`agent-api` LangGraph/HITL/PostgresSaver, hardened `sandbox-runner`).
- **Vũ Ngọc Tùng** (`TungVN-2911` / `ToiLaTung`, 2 commits lớn, PR #4 & #6): CP1 (`init.sql`, `litellm/config.yaml`, `guides/CP1-CORE.md`, `evidence/cp1-postgres-init.txt`) và CP3 (toàn bộ `services/pipeline` Delta Bronze/Silver/Gold/Publish + Documents + 20-check contract + OpenLineage, 2 Airflow DAGs, 28 unit tests, `evidence/cp3-*`).
- **Nguyễn Bá Quang Huy** (`quanghuynguyenba`, 1 commit + merge PR #4): Kiểm thử tổng hợp CP1 (Postgres, MinIO, Qdrant, vLLM-embedding, LiteLLM virtual keys/budget/metrics, `evidence/cp1-core.txt`).
