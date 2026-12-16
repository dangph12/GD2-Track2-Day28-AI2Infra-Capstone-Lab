# Pseudo code · pipeline (Bronze -> Silver -> Gold -> publish)

Mọi bước: **idempotent**, trạng thái chỉ trong Delta/MinIO, bao quanh bởi lineage START/COMPLETE(FAIL).

```
STEP bronze(run_id):
    lineage(START)
    đọc checkpoint theo topic/partition từ bronze/checkpoints/cdc_offsets
    batch = đọc Kafka từ checkpoint (hoặc đầu topic lần đầu), giới hạn 500 bản ghi
    với mỗi bản ghi: kiểm tra key/envelope, op và ID theo topic
        tombstone -> ghi op=t để Silver bỏ qua
        sai envelope -> upsert quarantine/cdc; KHÔNG ghi vào bronze/cdc
    hợp lệ -> merge bronze/cdc theo offset_id để retry không nhân đôi
    sau khi Bronze và quarantine đã lưu bền vững:
        cập nhật checkpoint theo topic/partition
        commit Kafka offset
    nếu batch rỗng: trả {changed:false}
    trả {changed:true, rows:len(batch)}

STEP silver(run_id):
    với mỗi bảng nguồn (accounts, orders, credit_requests):
        sự_kiện = bronze/cdc lọc theo topic
        mới_nhất = với mỗi key_id lấy dòng có offset_id lớn nhất          # DuckDB: ROW_NUMBER() OVER (PARTITION BY key ORDER BY offset DESC)
        bỏ dòng có op = 'd' (xóa) và tombstone
        parse after_json -> cột có kiểu; ghi silver/<bảng> (overwrite, tạo version mới)

STEP contract(run_id):
    hợp_đồng = đọc YAML
    với mỗi dataset, mỗi check: n = chạy SQL trên view Silver ; nếu n > 0 -> ghi vào danh sách vi phạm
    ghi báo cáo vào contracts/
    nếu có vi phạm: ghi quarantine, lineage(FAIL), trả HTTP 422 {message, failed:[...]}   # Airflow KHÔNG retry
    ngược lại trả {ok:true, checks:n}

STEP gold(run_id):
    account_facts = accounts LEFT JOIN tổng hợp orders (đếm đơn xác nhận, tổng tiền) LEFT JOIN đếm yêu cầu mở
    region_summary = GROUP BY region
    ghi 2 bảng Gold (Delta) -> ghi nhận version mới ; lineage COMPLETE kèm rowCount

STEP publish(run_id):
    v = version mới nhất của gold/account_facts
    trong MỘT transaction Postgres: upsert serving.account_features (kèm gold_version = v) cho mọi khách
    ghi manifests/latest.json {gold_version:v, published_at, cdc_delay}
    cập nhật gauge metrics (published_seconds, gold_version, cdc_delay)
```

Thứ tự DAG: `cdc_to_bronze(ShortCircuit: changed?) -> bronze_to_silver -> contract_check -> silver_to_gold -> publish`, lịch mỗi phút, `max_active_runs=1`, `retries=2` nhưng **không retry khi 422**.

## Các bất biến phải đúng (giảng viên sẽ thử phá)

- Chạy lại cùng một lượt (replay) -> bronze không trùng dòng, Gold không đổi.
- Sự kiện sai hợp đồng (vd. hạn mức vượt trần) -> Gold **giữ nguyên** phiên bản đã công bố; sửa nguồn xong -> Gold công bố lại.
- Xóa một dòng nguồn -> biến mất khỏi Silver/Gold.
- Giá trị agent trả lời = giá trị Gold tại `gold_version` mà câu trả lời nêu.
