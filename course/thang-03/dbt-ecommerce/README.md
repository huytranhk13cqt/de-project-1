# dbt project — e-commerce (Tuần 12)

dbt biến đổi dữ liệu **bên trong warehouse** (Postgres `dwh`): `raw` → staging (view) → marts (table), kèm **tests** tự động. Đây là chữ "T" của ELT.

> ✅ **Đã kiểm chứng:** `dbt run` tạo 3 view staging + 1 bảng mart; `dbt test` PASS 10/10 (not_null, unique, relationships). Bảng `analytics_marts.revenue_by_month_category` loại đúng đơn `cancelled`, áp đúng `(1-discount)`.

## Cấu trúc
```
dbt-ecommerce/
├── dbt_project.yml          # cấu hình project (staging=view, marts=table)
├── profiles.yml             # kết nối Postgres (localhost:5432/dwh, deuser/depass)
├── requirements.txt         # ⚠️ pin dbt 1.9 (xem cảnh báo Fusion bên dưới)
├── _seed_raw.sql            # dữ liệu raw NHỎ để chạy thử cục bộ
└── models/
    ├── staging/   _sources.yml, stg_orders.sql, stg_order_items.sql, stg_products.sql, _schema.yml
    └── marts/     revenue_by_month_category.sql, _schema.yml
```

## Chạy
```bash
# 0) Postgres phải đang chạy (thang-03/docker). Nạp dữ liệu raw nhỏ để thử:
docker compose -f ../docker/docker-compose.yml exec -T postgres psql -U deuser -d dwh < _seed_raw.sql

# 1) Cài dbt (PIN bản 1.9 — xem cảnh báo)
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2) Chạy models + tests
dbt run  --profiles-dir .
dbt test --profiles-dir .

# 3) Xem kết quả
docker compose -f ../docker/docker-compose.yml exec -T postgres psql -U deuser -d dwh \
  -c "SELECT * FROM analytics_marts.revenue_by_month_category;"
```

## ⚠️ Cảnh báo "dbt Fusion"
`pip install dbt-postgres` **không pin** sẽ kéo **dbt 2.0-alpha (dbt Fusion)** — engine Rust mới, **chưa hỗ trợ Postgres** → `dbt run` báo `dbt1005: 'postgres' adapter is not yet supported by dbt Fusion`. Luôn cài theo `requirements.txt` (dbt 1.9 classic).

## Khái niệm dbt được dạy (Tuần 12)
- `source()` (bảng raw) và `ref()` (model phụ thuộc) → dbt tự suy ra DAG.
- Materializations: `view` (staging) vs `table` (marts) vs `incremental`.
- Tests dựng sẵn: `not_null`, `unique`, `relationships`, `accepted_values`.
- Layering staging → marts (medallion trong warehouse).
- Với Azure (Tuần 11): đổi adapter sang `dbt-databricks` — cùng model, khác warehouse.
