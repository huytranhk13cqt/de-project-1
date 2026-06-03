# Lab Tuần 12 — dbt (Analytics Engineering) + Data Governance

> Đi kèm `giao-an.md`. Hai phần:
> - **Phần A (dbt):** dựng project `dbt-ecommerce/` **từng bước** — nạp raw → khai báo `source` → staging (view) → mart (table) → schema tests; `dbt run` + `dbt test` (đối chiếu **PASS 10/10**, mart **loại đơn cancelled**); `dbt docs generate && dbt docs serve` xem **lineage**.
> - **Phần B (Governance):** viết vài `GRANT` (**RBAC**) trên Postgres; thêm **một test `accepted_values`** cho `order_status` (→ 11/11); thảo luận **lineage** qua dbt DAG + Iceberg snapshots; viết **checklist governance** cho pipeline.
>
> ### ✅ Trạng thái kiểm chứng — đọc TRƯỚC khi làm
> - **Phần dbt ĐÃ chạy thật & xác minh** trên warehouse `dwh` (máy biên soạn): `dbt run` → **3 view staging + 1 table mart** ; `dbt test` → **PASS 10/10** ; bảng `analytics_marts.revenue_by_month_category` ra **4 dòng / tổng 6.730.000 VND**, **loại đúng đơn `cancelled`**. **Test `accepted_values` (Phần B) cũng đã verify → 11/11**, và `dbt docs generate` sinh `catalog.json` OK. Đây là số bạn dùng để **đối chiếu**.
> - **Bẫy dbt Fusion đã verify thật:** `pip install dbt-postgres` *không pin* kéo về `dbt-core-2.0.0a1` (Fusion, chưa hỗ trợ Postgres). **Luôn cài qua `requirements.txt` pin 1.9.**
> - Project mẫu `thang-03/dbt-ecommerce/` đã có sẵn đầy đủ file (đó là "đáp án"). Lab này hướng dẫn bạn **tự xây lại từng bước để hiểu**, rồi đối chiếu với bản mẫu. Phần GRANT/Iceberg là cú pháp chuẩn **bạn tự chạy & quan sát** trên hạ tầng đã có.

## Mục tiêu lab

1. Cài **dbt 1.9** (pin, tránh Fusion); nạp dữ liệu raw nhỏ vào warehouse.
2. Dựng project dbt **từng bước**: `dbt_project.yml`, `profiles.yml`, `source`, staging (view), mart (table), schema tests.
3. `dbt run` + `dbt test` → đối chiếu **4 dòng / 6.730.000 VND** & **PASS 10/10**; kiểm tra mart loại đơn cancelled.
4. `dbt docs generate && dbt docs serve` → xem **lineage graph**.
5. **Governance:** viết `GRANT` (RBAC) để analyst chỉ đọc marts; thêm test `accepted_values` (→11/11); soi lineage qua dbt DAG + **Iceberg snapshots**; viết **checklist governance**.

**Ước lượng thời gian**: ~6h (xem bảng cuối lab).

---

## Bước 0 — Chuẩn bị: warehouse `dwh` đang chạy

> Phần A chỉ cần **Postgres warehouse `dwh`** (`localhost:5432`). Phần B (Iceberg snapshots) cần thêm Spark — nhưng đó chỉ là *quan sát*, không bắt buộc dựng lại.

```bash
cd thang-03/docker
docker compose up -d postgres            # đủ cho dbt; (hoặc up -d cả stack nếu muốn Iceberg)
docker compose ps                        # postgres phải "running"/"healthy"
```

> 🔎 **Self-check:** `docker compose exec -T postgres psql -U deuser -d dwh -c "SELECT 1;"` phải in `1`. Nếu lỗi kết nối → xem `thang-03/docker/README-setup.md`.

---

# PHẦN A — Dựng project dbt từng bước

## Bước 1 — Cài dbt 1.9 (PIN — tránh bẫy Fusion)

> ⚠️ **Đây là cạm bẫy thật.** Làm đúng theo file pin; đừng `pip install dbt-postgres` trần.

### 1.1 Tạo `requirements.txt` (nếu xây mới) & cài trong venv

Trong thư mục project dbt (dùng `thang-03/dbt-ecommerce/` có sẵn, hoặc thư mục mới của bạn), tạo `requirements.txt`:

```text
dbt-core==1.9.4
dbt-postgres==1.9.0
```

```bash
cd thang-03/dbt-ecommerce
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
dbt --version            # KỲ VỌNG: Core 1.9.4 ; postgres 1.9.0
```

> ✅ **Self-check:** `dbt --version` phải hiện `installed: 1.9.4` và plugin `postgres: 1.9.0`.
>
> ⚠️ **Nếu bạn lỡ chạy `pip install dbt-postgres` (không pin):** pip kéo về **`dbt-core 2.0.0a1`** (dbt Fusion) → ngay khi `dbt run` sẽ báo `dbt1005: 'postgres' adapter is not yet supported by dbt Fusion`. Khắc phục: `pip uninstall -y dbt-core dbt-postgres && pip install -r requirements.txt`.

---

## Bước 2 — Nạp dữ liệu raw nhỏ + khai báo `source`

### 2.1 Nạp `_seed_raw.sql` vào schema `raw` của warehouse

`_seed_raw.sql` (đã có trong project) tạo schema `raw` với 4 bảng nhỏ (`orders`, `order_items`, `products`, `customers`). Đây *giả lập* dữ liệu do pipeline ingest đổ về (**không phải** dbt seed):

```bash
cd thang-03/docker
docker compose exec -T postgres psql -U deuser -d dwh < ../dbt-ecommerce/_seed_raw.sql
```

> 🔎 **Self-check:**
> ```bash
> docker compose exec -T postgres psql -U deuser -d dwh -c \
>   "SELECT order_id, order_status FROM raw.orders ORDER BY order_id;"
> ```
> Kỳ vọng **4 đơn**: #1,#2,#4 = `completed`; **#3 = `cancelled`** (đơn này mart phải loại).

### 2.2 Khai báo nguồn raw cho `source()` — `models/staging/_sources.yml`

```yaml
version: 2
sources:
  - name: raw
    schema: raw                # các bảng thô nằm trong schema raw của warehouse dwh
    description: "Dữ liệu thô e-commerce (nạp từ pipeline ingest)"
    tables:
      - name: orders
      - name: order_items
      - name: products
      - name: customers
```

> 💡 Khai báo này cho phép model viết `{{ source('raw', 'orders') }}`. Nếu bảng raw đổi schema, bạn chỉ sửa **một chỗ** ở đây.

---

## Bước 3 — Cấu hình project & kết nối

### 3.1 `dbt_project.yml` — materialization theo thư mục

```yaml
name: 'ecommerce'
version: '1.0.0'
profile: 'ecommerce'              # phải khớp tên ở profiles.yml

model-paths: ["models"]
clean-targets: ["target", "dbt_packages"]

models:
  ecommerce:
    staging:
      +materialized: view         # staging → VIEW (nhẹ, không nhân bản dữ liệu)
      +schema: staging            #   → schema analytics_staging
    marts:
      +materialized: table        # marts → TABLE (đọc nhanh cho phân tích/BI)
      +schema: marts              #   → schema analytics_marts
```

### 3.2 `profiles.yml` — kết nối Postgres (đặt trong thư mục project cho tiện học)

```yaml
ecommerce:                        # khớp 'profile' trong dbt_project.yml
  target: dev
  outputs:
    dev:
      type: postgres
      host: localhost             # dbt chạy trên HOST → Postgres ở localhost:5432
      port: 5432
      user: deuser
      password: depass
      dbname: dwh
      schema: analytics           # → analytics_staging / analytics_marts
      threads: 4
```

> ⚠️ Vì `profiles.yml` để *trong* thư mục project (không phải `~/.dbt/`), mọi lệnh dbt thêm cờ **`--profiles-dir .`**.
>
> 🔎 **Self-check kết nối:**
> ```bash
> cd thang-03/dbt-ecommerce && source .venv/bin/activate
> dbt debug --profiles-dir .
> ```
> Kỳ vọng dòng cuối **`All checks passed!`** (xác nhận dbt kết nối được warehouse).

---

## Bước 4 — Viết model staging (view)

Mỗi nguồn raw → **một model staging**, chuẩn hóa nhẹ. Tạo 3 file trong `models/staging/`:

**`stg_orders.sql`** (ép kiểu ngày, đọc từ `source`):

```sql
-- Staging: chuẩn hóa nhẹ bảng orders (ép kiểu ngày, đổi tên rõ ràng)
select
    order_id,
    customer_id,
    cast(order_date as date) as order_date,
    order_status,
    payment_method,
    ship_city
from {{ source('raw', 'orders') }}
```

**`stg_order_items.sql`** (thêm cột doanh thu — *cùng công thức Tuần 7*):

```sql
-- Staging: order_items + cột doanh thu = quantity * unit_price * (1 - discount)
select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    discount,
    quantity * unit_price * (1 - discount) as revenue
from {{ source('raw', 'order_items') }}
```

**`stg_products.sql`**:

```sql
-- Staging: products
select
    product_id,
    product_name,
    category,
    subcategory,
    unit_price,
    cost
from {{ source('raw', 'products') }}
```

> 💡 Cả ba dùng `source()` → phụ thuộc thẳng vào bảng raw. Chưa có `ref()` ở đây vì staging là tầng đầu tiên trong dbt.

---

## Bước 5 — Viết model mart (table) — dùng `ref()`

`models/marts/revenue_by_month_category.sql` — join 3 staging bằng `ref()`, lọc `completed`, tổng hợp:

```sql
-- Mart (gold): doanh thu theo tháng × category, chỉ đơn completed.
-- CÙNG định nghĩa với job Spark etl_ecommerce.py (Tuần 7) -> đối chiếu được logic.
with items    as (select * from {{ ref('stg_order_items') }}),
     orders   as (select * from {{ ref('stg_orders') }}),
     products as (select * from {{ ref('stg_products') }})

select
    to_char(o.order_date, 'YYYY-MM') as order_month,
    p.category,
    round(sum(i.revenue))            as revenue,
    count(distinct o.order_id)       as orders
from items i
join orders   o on i.order_id   = o.order_id
join products p on i.product_id = p.product_id
where o.order_status = 'completed'    -- ◀ loại đơn cancelled (order #3)
group by 1, 2
order by 1, 2
```

> 🔑 Nhờ 3 lời gọi `ref()`, dbt **tự biết** phải tạo 3 view staging *trước*, rồi mới tạo bảng mart. Bạn **không** khai báo thứ tự — đó là sức mạnh DAG của dbt.

---

## Bước 6 — Khai báo tests (schema tests)

Tests là **data quality khai báo** (thay cho `assert_dq` thủ công Tuần 7). Tạo 2 file `_schema.yml`:

**`models/staging/_schema.yml`:**

```yaml
version: 2
models:
  - name: stg_orders
    description: "Đơn hàng đã chuẩn hóa"
    columns:
      - name: order_id
        tests: [not_null, unique]          # completeness + uniqueness
  - name: stg_order_items
    description: "Dòng hàng + doanh thu"
    columns:
      - name: order_item_id
        tests: [not_null, unique]
      - name: order_id
        tests:
          - relationships:                 # integrity: order_id phải tồn tại ở stg_orders
              to: ref('stg_orders')
              field: order_id
  - name: stg_products
    columns:
      - name: product_id
        tests: [not_null, unique]
```

**`models/marts/_schema.yml`:**

```yaml
version: 2
models:
  - name: revenue_by_month_category
    description: "Doanh thu completed theo tháng × ngành hàng (gold)"
    columns:
      - name: order_month
        tests: [not_null]
      - name: category
        tests: [not_null]
      - name: revenue
        tests: [not_null]
```

> **Đếm test:** staging = 7 (3 cặp `not_null`+`unique` = 6, + 1 `relationships`) ; marts = 3 `not_null` → **tổng 10**. Đây chính là PASS 10/10 sắp thấy.

---

## Bước 7 — `dbt run` + `dbt test` (đối chiếu kết quả đã verify)

### 7.1 Chạy models

```bash
cd thang-03/dbt-ecommerce && source .venv/bin/activate
dbt run --profiles-dir .
```

> ✅ **Self-check:** dòng cuối phải là `Done. PASS=4 WARN=0 ERROR=0 SKIP=0 TOTAL=4` — gồm **3 view** (`analytics_staging.stg_*`) + **1 table** (`analytics_marts.revenue_by_month_category`). Model mart in `... [SELECT 4 in ...]` (4 dòng).

### 7.2 Chạy tests

```bash
dbt test --profiles-dir .
```

> ✅ **Self-check:** dòng cuối `Done. PASS=10 WARN=0 ERROR=0 SKIP=0 TOTAL=10`. Bạn thấy tên các test: `not_null_*`, `unique_*`, `relationships_stg_order_items_order_id__order_id__ref_stg_orders_`.

### 7.3 Xem bảng mart & đối chiếu (loại đơn cancelled)

```bash
cd ../docker
docker compose exec -T postgres psql -U deuser -d dwh -c \
  "SELECT * FROM analytics_marts.revenue_by_month_category ORDER BY order_month, category;"
docker compose exec -T postgres psql -U deuser -d dwh -c \
  "SELECT count(*) AS rows, sum(revenue) AS total_revenue FROM analytics_marts.revenue_by_month_category;"
```

> ✅ **Đối chiếu với số đã verify** — kỳ vọng **4 dòng**:
>
> | order_month | category | revenue | orders |
> |---|---|---|---|
> | 2024-06 | Books | 360000 | 1 |
> | 2024-06 | Electronics | 5000000 | 1 |
> | 2024-06 | Fashion | 800000 | 1 |
> | 2024-07 | Books | 570000 | 1 |
>
> và **`rows = 4`, `total_revenue = 6730000`**.
>
> 🔎 **Bằng chứng mart loại đơn cancelled:** đơn #3 (`cancelled`, 2024-07, Electronics 5.000.000) **KHÔNG** xuất hiện. Nếu nó xuất hiện (vd có dòng `2024-07 | Electronics`) → bạn quên `where o.order_status = 'completed'`. Đối chiếu nhanh: trong `raw`, order_item #4 thuộc đơn #3 trị giá 5.000.000 — nó *biến mất* ở mart là đúng.
>
> 📌 **Đừng nhầm:** **4 dòng / 6.730.000 VND** là trên **seed nhỏ (4 đơn)**. Con số Tuần 7–8 (**95 dòng / 29.614.586.702.600 VND**) là trên **1.000.000 đơn**. *Cùng logic, khác quy mô* — đó là chủ ý: bạn vừa làm lại bảng gold lần thứ ba (Spark → Airflow → **dbt**).

### 7.4 (Tùy chọn) `dbt build` — run + test xen kẽ

```bash
cd ../dbt-ecommerce && dbt build --profiles-dir .
```

> `dbt build` chạy model **rồi test ngay theo DAG**; nếu một test fail, các model phụ thuộc **không chạy** → đúng tinh thần "DQ làm cổng" (Tuần 8).

### 7.5 Bảng xử lý lỗi thường gặp (Phần A)

| Triệu chứng | Khắc phục |
|---|---|
| `dbt1005: 'postgres' adapter not supported by dbt Fusion` | Cài nhầm dbt 2.0-alpha → `pip uninstall -y dbt-core dbt-postgres && pip install -r requirements.txt` (Bước 1) |
| `Could not find profile named 'ecommerce'` | Thiếu `--profiles-dir .`, hoặc `profile:` trong `dbt_project.yml` không khớp tên ở `profiles.yml` |
| `connection ... refused` khi `dbt debug` | Postgres chưa chạy / sai host-port → Bước 0; host phải là `localhost`, port `5432` |
| `relation "raw.orders" does not exist` | Chưa nạp seed → chạy lại Bước 2.1 |
| `Compilation Error ... depends on a node named ... which was not found` | Sai tên trong `ref()`/`source()` (vd `ref('stg_order')` thay vì `stg_orders`) |
| `dbt test` ERROR ở `relationships` | Có `order_id` ở `order_items` không tồn tại trong `orders` → dữ liệu raw hỏng; kiểm tra seed |

---

## Bước 8 — `dbt docs`: xem lineage trực quan

```bash
cd thang-03/dbt-ecommerce && source .venv/bin/activate
dbt docs generate --profiles-dir .       # sinh target/manifest.json + target/catalog.json (= METADATA)
dbt docs serve --profiles-dir .          # mở web ở http://localhost:8080
```

Trong trang web:
1. Tìm model `revenue_by_month_category` → đọc `description`, danh sách cột & **tests** gắn vào.
2. Bấm nút **lineage graph** (góc dưới phải) → thấy sơ đồ:
   ```
   raw.orders ───▶ stg_orders ──────┐
   raw.order_items ─▶ stg_order_items ─┼─▶ revenue_by_month_category
   raw.products ──▶ stg_products ───┘
   ```
3. Bấm vào `stg_orders` → xem **downstream** (ai phụ thuộc nó) = `revenue_by_month_category`.

> ✅ **Self-check Bước 8:** mở được web docs; thấy lineage graph 3 staging → 1 mart; `target/catalog.json` tồn tại (`ls target/catalog.json`). **Đây là *metadata + lineage tự sinh*** — ta dùng lại ý này ngay ở Phần B.
>
> 💡 Nếu cổng 8080 bận, chạy `dbt docs serve --port 8081 --profiles-dir .`. Dừng server bằng `Ctrl+C`.

> ✅ **Tiêu chí hoàn thành Phần A:** `dbt run` PASS=4, `dbt test` PASS=10/10, mart **4 dòng / 6.730.000 VND** (loại đơn cancelled), xem được lineage trong `dbt docs`.

---

# PHẦN B — Data Governance (thực hành)

> Bốn việc: **(1)** GRANT (RBAC) · **(2)** thêm test `accepted_values` (validity) · **(3)** soi lineage (dbt DAG + Iceberg snapshots) · **(4)** checklist governance.

## Bước 9 — RBAC: viết `GRANT` trên Postgres (least privilege)

Mục tiêu: role `analyst` **chỉ đọc** marts, **không** đụng `raw` (vì `raw.customers` chứa **PII**: tên, email).

### 9.1 Tạo role & cấp quyền

```bash
cd thang-03/docker
docker compose exec -T postgres psql -U deuser -d dwh <<'SQL'
-- 1) Vai trò "nhóm quyền" (chưa đăng nhập trực tiếp)
CREATE ROLE analyst NOLOGIN;

-- 2) Cho "thấy" schema marts; KHÔNG cấp gì trên raw / analytics_staging
GRANT USAGE ON SCHEMA analytics_marts TO analyst;

-- 3) Chỉ SELECT trên mọi bảng marts hiện có
GRANT SELECT ON ALL TABLES IN SCHEMA analytics_marts TO analyst;

-- 4) Áp cho cả bảng marts TƯƠNG LAI (dbt tạo thêm sau này)
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics_marts GRANT SELECT ON TABLES TO analyst;

-- 5) User thật, kế thừa quyền của role analyst
CREATE ROLE bi_user LOGIN PASSWORD 'doi_mat_khau';
GRANT analyst TO bi_user;
SQL
```

### 9.2 Kiểm chứng least privilege (bằng chứng quyền hoạt động)

```bash
# (a) bi_user ĐỌC ĐƯỢC marts:
docker compose exec -T postgres psql -U bi_user -d dwh -c \
  "SELECT count(*) FROM analytics_marts.revenue_by_month_category;"     # kỳ vọng: 4

# (b) bi_user BỊ TỪ CHỐI đọc raw (chứa PII):
docker compose exec -T postgres psql -U bi_user -d dwh -c \
  "SELECT * FROM raw.customers LIMIT 1;"                                 # kỳ vọng: permission denied
```

> ✅ **Self-check Bước 9:** (a) trả về `4`; (b) báo **`ERROR: permission denied for schema raw`** (hoặc cho bảng `customers`). **Đó là least privilege hoạt động:** analyst xem được *số liệu tổng hợp* nhưng *không* chạm PII khách hàng.
>
> 🔁 **Liên hệ dbt:** vì dbt tạo bảng vào `analytics_marts` (tên schema biết trước), bạn cấp quyền *chính xác theo tầng*. Data engineer thì cần thêm `analytics_staging` + `raw`; analyst chỉ marts.
>
> ⚠️ **ABAC?** Postgres **không** có GRANT kiểu ABAC. Nếu cần "analyst chỉ xem dòng `country='Vietnam'`", đó là **Row-Level Security** (`CREATE POLICY ... USING (...)`) — *khái niệm*, không bắt buộc làm ở đây.

### 9.3 (Dọn role để chạy lại sạch — tùy chọn)

```bash
docker compose exec -T postgres psql -U deuser -d dwh <<'SQL'
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics_marts REVOKE SELECT ON TABLES FROM analyst;
REVOKE ALL ON ALL TABLES IN SCHEMA analytics_marts FROM analyst;
REVOKE ALL ON SCHEMA analytics_marts FROM analyst;
DROP ROLE IF EXISTS bi_user;
DROP ROLE IF EXISTS analyst;
SQL
```

---

## Bước 10 — Thêm test `accepted_values` cho `order_status` (validity → 11/11)

Thêm test **validity**: `order_status` chỉ được nhận các giá trị hợp lệ.

### 10.1 Sửa `models/staging/_schema.yml`

Thêm khối `order_status` dưới `stg_orders`:

```yaml
  - name: stg_orders
    description: "Đơn hàng đã chuẩn hóa"
    columns:
      - name: order_id
        tests: [not_null, unique]
      - name: order_status                 # ◀ THÊM khối này
        tests:
          - accepted_values:
              values: ['completed', 'cancelled']   # chỉ 2 giá trị này có trong dữ liệu
```

> ⚠️ **Dùng đúng `['completed', 'cancelled']`** — đó là **hai** giá trị duy nhất trong seed. Nếu bỏ sót `cancelled` (vd chỉ để `['completed']`), test **fail** vì đơn #3 là `cancelled`.

### 10.2 Chạy lại test

```bash
cd thang-03/dbt-ecommerce && source .venv/bin/activate
dbt test --profiles-dir .
```

> ✅ **Self-check (đã verify):** giờ là `Done. PASS=11 ... TOTAL=11`; xuất hiện test `accepted_values_stg_orders_order_status__completed__cancelled ... PASS`.
>
> 🧪 **Thử cho test FAIL (thấy "cổng" data quality):** tạm đổi thành `values: ['completed']` → `dbt test` báo **ERROR** ở test đó (vì có dòng `cancelled`). Đây đúng là *validity* bị vi phạm. **Nhớ đổi lại** `['completed', 'cancelled']` sau khi thử.
>
> 🔗 **Nối governance:** test này thực thi **dimension *validity*** (giao-an mục 6) — y hệt `check_in_set` Tuần 7, nhưng khai báo gọn.

---

## Bước 11 — Lineage: dbt DAG + Iceberg snapshots

> Mục tiêu: *thấy* hai loại lineage thật và phân biệt chúng. Không viết code mới — **quan sát & ghi nhận**.

### 11.1 Lineage NGANG (giữa bảng) — dbt DAG

Mở lại `dbt docs serve` (Bước 8), xem lineage graph. Trả lời (ghi vào ghi chú nộp):
- Nếu **bảng `raw.orders` đổi schema**, theo DAG thì **model nào** bị ảnh hưởng? (gợi ý: lần theo mũi tên downstream)
- `revenue_by_month_category` **phụ thuộc trực tiếp** những model nào?

### 11.2 Lineage DỌC (theo thời gian) — Iceberg snapshots

> Cần stack Spark+Iceberg (Tuần 9). Nếu không bật, **đọc kết quả đã verify** dưới đây và ghi nhận khái niệm.

Mỗi lần ghi vào bảng Iceberg tạo một **snapshot** bất biến — đây là **audit + lineage theo thời gian**. Chạy lại smoke test Tuần 9 rồi soi `.snapshots`:

```bash
cd thang-03/docker
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/spark/jobs/iceberg_test.py
```

Trong job đó (đã verify Tuần 9) có truy vấn lineage theo phiên bản:

```sql
SELECT snapshot_id, committed_at, operation
FROM   lakehouse.db.orders.snapshots
ORDER  BY committed_at;
```

> ✅ **Kết quả đã verify (Tuần 9):** **2 snapshot** — một `append` (sau INSERT) rồi một (sau MERGE/overwrite); time-travel đọc lại snapshot đầu cho **3 dòng** (trước MERGE). Đây là bằng chứng "bảng *này* đã thay đổi thế nào qua thời gian" — phục vụ audit & truy nguồn.

### 11.3 Phân biệt (ghi vào ghi chú nộp)

| | dbt DAG | Iceberg snapshots |
|---|---|---|
| Trả lời câu hỏi | Dữ liệu *chảy* qua model nào? | Bảng này *đổi* thế nào theo thời gian? |
| Hướng lineage | Ngang (giữa các bảng) | Dọc (theo phiên bản) |
| Dùng để | Đánh giá tác động khi đổi nguồn | Audit, time-travel, khôi phục |

> 🔗 **Vì sao governance cần CẢ HAI:** để xử lý một yêu cầu GDPR "xóa khách hàng X", bạn cần dbt DAG (X chảy vào *bảng nào*) **và** snapshots (đã *từng* lưu X ở phiên bản nào).

---

## Bước 12 — Checklist Data Governance cho pipeline

Tổng kết Phần B thành một **checklist tái dùng được** (bạn nộp bản này, điền ✅/⬜ cho pipeline e-commerce của khóa):

```text
CHECKLIST GOVERNANCE — pipeline e-commerce (dwh)
[ ] Data Quality
    [ ] Khóa chính có test not_null + unique (completeness, uniqueness)
    [ ] Khóa ngoại có test relationships (integrity)
    [ ] Cột phân loại có test accepted_values (validity)   ← Bước 10
    [ ] dbt build chặn dữ liệu xấu (test fail -> dừng nhánh)
[ ] Metadata & Lineage
    [ ] Mỗi model/cột có description trong _schema.yml
    [ ] dbt docs generate sinh catalog (metadata tự động)   ← Bước 8
    [ ] Lineage xem được (dbt DAG ngang + Iceberg snapshots dọc)  ← Bước 11
[ ] Access Control
    [ ] RBAC: analyst chỉ SELECT analytics_marts, KHÔNG đụng raw (least privilege)  ← Bước 9
    [ ] Không hard-code mật khẩu trong code/Git (dùng profiles/secrets)
    [ ] (Nếu cần lọc theo dòng) cân nhắc RLS/ABAC
[ ] Encryption
    [ ] In-transit: kết nối DB qua TLS (sslmode) ở production
    [ ] At-rest: bật mã hóa đĩa/bucket (SSE/TDE) ở production
    [ ] Trường nhạy cảm (PII) mã hóa mức cột (vd Fernet); khóa trong secrets manager
[ ] Compliance
    [ ] Biết bảng nào chứa PII (vd raw.customers: full_name, email)
    [ ] Có cách xóa dữ liệu một cá nhân (GDPR right-to-be-forgotten) — dựa trên lineage
    [ ] Audit log truy cập dữ liệu nhạy cảm (HIPAA-style) ở production
```

> ✅ **Tiêu chí hoàn thành Phần B:** chạy được GRANT và *chứng minh* least privilege (đọc marts OK, đọc raw bị từ chối); thêm `accepted_values` → 11/11 và chứng minh nó làm "cổng"; phân biệt được 2 loại lineage; nộp checklist đã điền.

---

## Bài tập tự làm

Làm trên project `dbt-ecommerce/`. Cố gắng tự làm trước khi xem gợi ý.

1. **Mart thứ hai (`ref` + reuse):** thêm model `marts/orders_by_payment.sql` đếm số đơn `completed` theo `payment_method` (dùng `ref('stg_orders')`). `dbt run` và kiểm tra nó tự xếp sau staging trong DAG.
2. **Test chặt hơn:** thêm vào `marts/_schema.yml` test để `orders` (số đơn) **không âm**. (Gợi ý: 4 test dựng sẵn không có "không âm" — hãy dùng gói **`dbt-utils`** với `dbt_utils.accepted_range`, hoặc viết một **singular test** SQL trả về dòng `orders < 0`.)
3. **`incremental` (khái niệm → thử):** đổi một model thành `materialized='incremental'` với `unique_key` + khối `is_incremental()`; chạy `dbt run` **hai lần**, quan sát lần hai chỉ xử lý phần mới. (Trên seed nhỏ khó thấy rõ — mục tiêu là *hiểu cơ chế*.)
4. **RBAC tầng engineer:** tạo thêm role `data_engineer` được SELECT cả `analytics_staging` **và** `raw`; chứng minh role này đọc được `raw.customers` còn `analyst` thì không. Suy nghĩ: vì sao tách hai role?
5. **(Nâng cao) PII masking bằng dbt:** viết model `marts/customers_safe.sql` từ `source('raw','customers')` nhưng **che email** (vd `left(email,2) || '***'` hoặc `md5(email)`), chỉ lộ `city/country/segment`. Đây là **anonymization/pseudonymization** mức transformation — analyst dùng `customers_safe` thay vì `raw.customers`.

<details>
<summary><b>Lời giải gợi ý (bấm để mở)</b></summary>

**Bài 1 — mart thứ hai:**
```sql
-- models/marts/orders_by_payment.sql
select payment_method, count(*) as orders
from {{ ref('stg_orders') }}
where order_status = 'completed'
group by 1 order by 2 desc
```
`dbt run` → DAG tự đặt nó sau `stg_orders`.

**Bài 2 — orders không âm (singular test):**
```sql
-- tests/orders_non_negative.sql  (singular test: 0 dòng = pass)
select * from {{ ref('revenue_by_month_category') }} where orders < 0
```
*(Hoặc cài `dbt-utils` rồi dùng `dbt_utils.accepted_range: {min_value: 0}` trong `_schema.yml`.)*

**Bài 3 — incremental:**
```sql
{{ config(materialized='incremental', unique_key='order_id') }}
select order_id, customer_id, cast(order_date as date) as order_date, order_status
from {{ source('raw','orders') }}
{% if is_incremental() %}
  where order_date > (select max(order_date) from {{ this }})
{% endif %}
```

**Bài 4 — role engineer:**
```sql
CREATE ROLE data_engineer NOLOGIN;
GRANT USAGE ON SCHEMA raw, analytics_staging, analytics_marts TO data_engineer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw TO data_engineer;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics_staging TO data_engineer;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics_marts TO data_engineer;
```
*Tách role:* analyst không cần (và không nên) thấy PII trong raw → least privilege.

**Bài 5 — che PII:**
```sql
-- models/marts/customers_safe.sql
select
    customer_id,
    left(email, 2) || '***@***' as email_masked,   -- pseudonymize (không lộ email thật)
    city, country, segment, signup_date
from {{ source('raw', 'customers') }}
```
*Lưu ý:* `left()` là một dạng *masking*; `md5(email)` là hash một chiều (anonymization). Dưới GDPR, masking đảo-ngược-được vẫn là PII.

</details>

---

## Nộp gì

1. **Project dbt** (`dbt_project.yml`, `profiles.yml`, `_sources.yml`, 3 model staging, 1 model mart, 2 `_schema.yml` — **đã thêm `accepted_values`**).
2. **Kết quả chạy** (dán/chụp): `dbt run` (PASS=4) ; `dbt test` (**PASS=11/11** sau Bước 10) ; truy vấn mart ra **4 dòng / 6.730.000 VND** ; ảnh **lineage graph** trong `dbt docs`.
3. **Bằng chứng RBAC** (Bước 9.2): `bi_user` đọc marts ra `4`, đọc `raw` bị **permission denied**.
4. **Ghi chú ngắn:** *(a)* mart loại đơn cancelled — bạn kiểm chứng thế nào? *(b)* phân biệt dbt DAG lineage vs Iceberg snapshots; *(c)* vì sao analyst **không** nên đọc `raw` (liên hệ PII/GDPR).
5. **Checklist governance** (Bước 12) đã điền cho pipeline e-commerce.

> ✅ **Tiêu chí đạt:** dbt chạy thật (PASS=4 / test 11/11, mart **4 dòng / 6.730.000 VND**, loại đơn cancelled, xem được lineage); RBAC chứng minh được least privilege; thêm `accepted_values` và chứng minh "cổng" DQ; phân biệt 2 loại lineage; nộp checklist. **Trình bày trung thực:** ghi rõ những gì *bạn quan sát thật* trên máy mình (kể cả lỗi đã gặp & cách gỡ theo bảng Bước 7.5).

## Ước lượng thời gian

| Bước | Nội dung | Thời gian |
|---|---|---|
| Bước 0–1 | Warehouse + cài dbt 1.9 (tránh Fusion) | ~30 phút |
| Bước 2–3 | Nạp raw, khai báo source, cấu hình project + profile (`dbt debug`) | ~45 phút |
| Bước 4–6 | Viết staging (view), mart (table), schema tests | ~1h |
| Bước 7 | `dbt run` + `dbt test`, đối chiếu 4 dòng / 6.730.000 / loại cancelled | ~45 phút |
| Bước 8 | `dbt docs` — lineage graph | ~30 phút |
| Bước 9 | RBAC GRANT + chứng minh least privilege | ~45 phút |
| Bước 10 | Thêm `accepted_values` (→11/11), thử fail | ~30 phút |
| Bước 11–12 | Lineage (dbt DAG + Iceberg snapshots) + checklist | ~45 phút |
| Bài tập | 5 bài + đối chiếu lời giải | ~1h |
| **Tổng** | | **~6h** |

---

> **Tiếp theo — Capstone:** đây là tuần dạy cuối. Ở **dự án capstone**, bạn ráp tất cả: ingest → Lakehouse (Iceberg, Tuần 9) / Streaming (Tuần 10) → **transformation bằng dbt trong warehouse** (tuần này) → điều phối Airflow (Tuần 8) → **kèm governance** (data quality tests, RBAC, lineage, checklist). Project `dbt-ecommerce/` và bộ test/RBAC ở đây chính là khung lớp transformation + governance bạn sẽ mở rộng cho capstone.
