# Tuần 12 — dbt (Analytics Engineering) + Data Governance

> **Tháng 3 — Lakehouse, Streaming & Nền tảng dữ liệu · Khóa Beginner → Junior Data Engineer**
> Đây là **tuần dạy cuối cùng trước capstone**. Hãy nhìn lại chặng đường: Tuần 7 bạn viết một job **ETL PySpark** tính bảng gold doanh thu (raw → silver → gold, có `assert_dq` thủ công); Tuần 8 bạn **điều phối** chính job đó bằng Airflow; Tuần 9–11 bạn mở rộng sang Lakehouse (Iceberg), Streaming (Kafka/Flink) và Cloud (Databricks). Tuần này ta đóng lại hai mảnh ghép mà mọi DE *junior* được kỳ vọng phải biết: **(A) dbt** — cách làm biến đổi (chữ "T" của ELT) **ngay trong warehouse** bằng SQL có version-control, có test, có docs; và **(B) Data Governance** — chất lượng dữ liệu, metadata/lineage/catalog, kiểm soát truy cập (RBAC/ABAC), mã hóa, và tuân thủ (GDPR/HIPAA). Hai phần này gắn chặt nhau: **dbt tests chính là công cụ *thực thi* chất lượng dữ liệu**, và **dbt DAG + Iceberg snapshots chính là *lineage thật* bạn nhìn thấy được**.

## Thời lượng (~20–25h)

| Khối | Phần | Nội dung | Thời gian gợi ý |
|---|---|---|---|
| Lý thuyết A1 | dbt | dbt là gì, vì sao; ELT & chữ "T" trong warehouse; vai trò *analytics engineer* | ~2h |
| Lý thuyết A2 | dbt | `source()` & `ref()` → DAG tự dựng; cấu trúc project (`dbt_project.yml`, `profiles.yml`, `models/`) | ~2.5h |
| Lý thuyết A3 | dbt | **Materializations**: view / table / **incremental** (khi nào dùng cái nào) | ~2h |
| Lý thuyết A4 | dbt | **Tests dựng sẵn**: `not_null`, `unique`, `relationships`, `accepted_values` — DQ bài bản (liên hệ `assert_dq` Tuần 7) | ~2h |
| Lý thuyết A5 | dbt | Layering staging → marts (medallion trong warehouse); `dbt docs` (DAG + lineage); cài đặt (**pin 1.9**, bẫy Fusion) | ~2h |
| Lý thuyết B1 | Governance | **Data quality**: các *dimension* (completeness/uniqueness/validity…) — dbt tests là công cụ thực thi | ~1.5h |
| Lý thuyết B2 | Governance | **Metadata management & Data Catalog** (Hive Metastore/Glue/Atlas); **data lineage** (dbt DAG + Iceberg snapshots) | ~2h |
| Lý thuyết B3 | Governance | **Access control**: RBAC vs ABAC (+ SQL `GRANT` Postgres); **encryption** (at-rest/in-transit) | ~2h |
| Lý thuyết B4 | Governance | **Compliance**: GDPR (right-to-be-forgotten), HIPAA; PII & anonymization | ~1.5h |
| Thực hành | A+B | `lab.md`: dựng project dbt từng bước → `run`/`test`/`docs`; rồi GRANT, thêm test, lineage, checklist | ~6h |
| Tự kiểm tra & bài tập | — | Câu hỏi ôn + bài tập mở rộng | ~2h |

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Giải thích dbt là gì và vì sao nó tồn tại**: phân biệt **ETL** (biến đổi *trước* khi nạp) với **ELT** (nạp thô rồi biến đổi *trong* warehouse), và nêu được dbt lo chữ **"T"** thế nào — SQL + version control + test + docs. Mô tả vai trò **analytics engineer**.
2. **Dùng `source()` và `ref()`** để khai báo phụ thuộc, và giải thích vì sao nhờ đó **dbt tự dựng DAG** (không cần khai báo thứ tự chạy thủ công).
3. **Đọc hiểu cấu trúc một dbt project**: `dbt_project.yml` (cấu hình + materialization), `profiles.yml` (kết nối warehouse), thư mục `models/` (staging, marts).
4. **Chọn đúng materialization**: `view` (nhẹ, luôn tươi), `table` (đọc nhanh), **`incremental`** (chỉ xử lý dữ liệu mới) — và nêu *khi nào* dùng cái nào.
5. **Viết tests dựng sẵn của dbt** (`not_null`, `unique`, `relationships`, `accepted_values`) và giải thích vì sao đây là **data quality bài bản**, kế thừa tư duy `assert_dq` thủ công ở Tuần 7 nhưng khai báo gọn hơn.
6. **Tổ chức model theo tầng** staging → marts (medallion *bên trong* warehouse) và sinh **`dbt docs`** để xem **DAG + lineage** trực quan.
7. **Cài dbt đúng cách** (pin `dbt-core==1.9.4` + `dbt-postgres==1.9.0`) và **tránh bẫy dbt Fusion** (bản 2.0-alpha chưa hỗ trợ Postgres → lỗi `dbt1005`).
8. **Định nghĩa các trụ cột Data Governance**: data quality (các dimension), metadata/catalog, lineage, access control (RBAC vs ABAC), encryption (at-rest/in-transit), compliance (GDPR/HIPAA), PII/anonymization.
9. **Viết câu `GRANT` (RBAC) trên Postgres** để cấp quyền theo vai trò (analyst chỉ đọc marts, không đọc raw), và phân biệt khi nào RBAC đủ, khi nào cần **ABAC**.
10. **Kết nối ba ý tưởng**: *dbt test* (thực thi DQ) ↔ *DQ dimension* (lý thuyết governance) ↔ *lineage* (dbt DAG + Iceberg snapshots) — và viết một **checklist governance** cho pipeline.

## Kiến thức cần có trước

- **Tuần 7 (ETL PySpark):** đã viết job `etl_ecommerce.py` (medallion raw→silver→gold) với hàm **`assert_dq`** thủ công (`check_not_null`, `check_unique`, `check_in_range`, `check_in_set`). Tuần này ta sẽ **thay tư duy assertion đó bằng dbt tests khai báo** — cùng ý nghĩa, gọn hơn.
- **Tuần 8 (Airflow):** hiểu DAG, idempotency, DQ làm "cổng". dbt cũng dựng DAG (theo phụ thuộc dữ liệu) và `dbt build` cũng dừng khi test fail — rất quen thuộc.
- **Tuần 9 (Iceberg):** đã thấy `.snapshots` / time-travel (smoke test `iceberg_test.py`). Tuần này ta dùng lại nó làm **ví dụ lineage/audit thật**.
- **SQL** vững (Tuần 3): dbt **chính là SQL** + một lớp mỏng Jinja (`{{ }}`). `GRANT`/role là SQL thuần.
- **Hạ tầng Tháng 3 đang chạy** (xem `thang-03/docker/README-setup.md`): cần **Postgres warehouse `dwh`** ở `localhost:5432` (deuser/depass) cho phần dbt; Spark+Iceberg cho phần lineage. Python 3.10+ cho dbt.

> **✅ Lưu ý trung thực (đọc kỹ — tin tốt):** Khác với Tuần 8 (phần Airflow chưa chạy trên máy biên soạn), **phần dbt của tuần này ĐÃ được chạy thật & kiểm chứng** trên warehouse `dwh`: `dbt run` tạo **3 view staging + 1 bảng mart**, `dbt test` **PASS 10/10**, bảng `analytics_marts.revenue_by_month_category` có **4 dòng / tổng 6.730.000 VND** (loại đúng đơn `cancelled`). Project mẫu là `thang-03/dbt-ecommerce/`. **Bẫy dbt Fusion cũng đã kiểm chứng thật:** `pip install dbt-postgres` *không pin* kéo về `dbt-core-2.0.0a1`. Những phần chỉ là **khái niệm** (incremental, ABAC, encryption/Fernet, GDPR/HIPAA) hoặc **bạn tự làm ở lab** (GRANT, thêm test `accepted_values`, `dbt docs serve`) sẽ được ghi rõ — bạn là người chạy và quan sát.

---

# PHẦN A — dbt (Analytics Engineering)

## 1. dbt là gì? Vì sao nó tồn tại?

### 1.1 Câu chuyện mở đầu: chữ "T" lưu lạc

Quay lại Tuần 7. Bạn viết một job PySpark đọc CSV thô từ MinIO, **biến đổi** (làm sạch, tính `revenue`, lọc `completed`, tổng hợp theo tháng × category) rồi nạp bảng gold xuống Postgres. Đó là **ETL**: **E**xtract → **T**ransform → **L**oad. Phép biến đổi (**T**) xảy ra **bên ngoài** kho đích, trong một engine riêng (Spark).

Nhưng warehouse hiện đại (Postgres, Snowflake, BigQuery, Databricks SQL…) **bản thân nó đã là một engine SQL rất mạnh**. Vậy tại sao không **nạp dữ liệu thô vào warehouse trước**, rồi **biến đổi ngay trong đó bằng SQL**? Đó là **ELT**: **E**xtract → **L**oad → **T**ransform. Chữ "T" chuyển vào trong warehouse.

```
ETL (Tuần 7):   nguồn ──Extract──▶ Spark ──Transform──▶ Load ──▶ warehouse (chỉ chứa kết quả)
ELT (Tuần 12):  nguồn ──Extract──▶ Load ──▶ warehouse(raw) ──Transform (SQL trong warehouse)──▶ warehouse(marts)
                                                            └────────── dbt lo phần này ──────────┘
```

**dbt (data build tool)** chính là công cụ chuẩn để làm chữ **"T" của ELT**: nó **không** di chuyển dữ liệu (không Extract, không Load); nó **chỉ biến đổi dữ liệu *đã có* trong warehouse**, bằng các câu `SELECT` mà bạn viết, và dbt biến mỗi `SELECT` thành một `VIEW` hoặc `TABLE`.

> **Một câu để nhớ:** *dbt = "T" của ELT.* Bạn viết `SELECT`, dbt lo việc `CREATE VIEW/TABLE`, theo đúng thứ tự phụ thuộc, có test và tài liệu.

### 1.2 Vì sao không chỉ viết SQL thuần?

Bạn *có thể* mở pgAdmin và gõ một đống `CREATE VIEW ... AS SELECT ...`. Vấn đề: SQL thuần thiếu hết những thứ mà kỹ sư phần mềm coi là hiển nhiên. dbt bù đúng những thiếu sót đó:

| SQL thuần (gõ tay trong pgAdmin) | Với dbt |
|---|---|
| Thứ tự tạo view/table phải tự nhớ và tự chạy đúng thứ tự | dbt **tự suy ra DAG** từ `ref()`/`source()` và chạy đúng thứ tự |
| Không version control: ai đổi view nào, khi nào? | Mỗi model là **một file `.sql` trong Git** → review, revert được |
| Kiểm tra chất lượng phải tự viết, tự nhớ chạy | **Tests khai báo** (`not_null`, `unique`…), chạy bằng một lệnh |
| Tài liệu (cột này là gì, lấy từ đâu) nằm rời rạc | `dbt docs` sinh **website tài liệu + sơ đồ lineage** tự động |
| Khó tái sử dụng logic (copy-paste SQL) | **Jinja + macro + `ref()`** để tái dùng, tham số hóa |

> **📚 Ánh xạ nguồn:** xem hộp 📚 cuối **Phần A**. Tóm tắt: **dbt là phần bổ sung hoàn toàn** — không cuốn sách nguồn nào dạy dbt; nhưng đây là **kỹ năng chuẩn của DE/analytics-engineer junior** ngày nay.

### 1.3 Analytics Engineer — vai trò mới mà dbt tạo ra

dbt phổ biến đến mức sinh ra hẳn một vai trò: **analytics engineer** — người nằm *giữa* data engineer và data analyst.

- **Data engineer** lo **đưa dữ liệu *vào* warehouse** (ingestion, pipeline, hạ tầng — phần E và L; chính là Tuần 5–11).
- **Analytics engineer** lo **biến dữ liệu thô trong warehouse thành các bảng sạch, đáng tin, có tài liệu** để analyst/BI dùng (phần T — chính là dbt).
- **Data analyst** dùng các bảng đó để ra dashboard, insight.

> **Tư duy DE:** bạn không cần đổi nghề thành analytics engineer. Nhưng **biết dbt khiến hồ sơ junior DE của bạn mạnh hơn hẳn** — vì rất nhiều công ty dùng dbt cho lớp transformation, và DE thường là người dựng/bảo trì nền tảng dbt cho cả team.

---

## 2. `source()`, `ref()` và cấu trúc project

### 2.1 Hai hàm cốt lõi: `source()` và `ref()`

Toàn bộ "phép màu DAG" của dbt nằm ở **hai hàm Jinja** bạn viết trong các câu `SELECT`:

- **`{{ source('<nhóm>', '<bảng>') }}`** — trỏ tới một **bảng nguồn (raw)** *đã có sẵn* trong warehouse (do pipeline ingest tạo ra; **dbt không tạo bảng raw**). Khai báo nhóm nguồn trong file `_sources.yml`.
- **`{{ ref('<tên_model>') }}`** — trỏ tới **một model khác của dbt** (một file `.sql` trong `models/`). Đây là cách bạn nói "model này phụ thuộc model kia".

Ví dụ thật từ project (`models/staging/stg_orders.sql`):

```sql
-- Staging: chuẩn hóa nhẹ bảng orders (ép kiểu ngày, đổi tên rõ ràng)
select
    order_id,
    customer_id,
    cast(order_date as date) as order_date,
    order_status,
    payment_method,
    ship_city
from {{ source('raw', 'orders') }}     -- ◀ đọc từ bảng RAW (ngoài dbt)
```

Và mart (`models/marts/revenue_by_month_category.sql`) thì `ref()` các model staging:

```sql
with items    as (select * from {{ ref('stg_order_items') }}),   -- ◀ phụ thuộc model khác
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
where o.order_status = 'completed'    -- ◀ chỉ đơn completed (loại cancelled)
group by 1, 2
order by 1, 2
```

### 2.2 Nhờ `ref()`/`source()`, dbt **tự dựng DAG**

Bạn **không** khai báo "chạy `stg_orders` trước, rồi `revenue_by_month_category` sau". dbt **đọc các lời gọi `ref()`** trong từng file và **tự suy ra đồ thị phụ thuộc** — y hệt cách Airflow suy ra phụ thuộc từ luồng dữ liệu (Tuần 8), nhưng ở đây tín hiệu là `ref()`:

```
   source('raw','orders')      ─▶ stg_orders ─────┐
   source('raw','order_items') ─▶ stg_order_items ─┼─▶ revenue_by_month_category (mart)
   source('raw','products')    ─▶ stg_products ────┘
        (bảng RAW, ngoài dbt)      (view staging)        (table mart)
```

Khi chạy `dbt run`, dbt **tự sắp thứ tự**: tạo 3 view staging trước, rồi mới tạo bảng mart (vì mart `ref()` cả ba). Đây là điểm khiến dbt khác hẳn "gõ SQL tay": **bạn mô tả *quan hệ*, dbt lo *thứ tự*.**

> **🔑 Phân biệt quan trọng:** `source()` ≠ **dbt seed**. `source()` trỏ tới bảng raw **đã có** trong warehouse (ở đây nạp bằng `_seed_raw.sql` qua `psql`, *giả lập* dữ liệu do pipeline ingest đổ về). dbt **cũng có** tính năng `seed` riêng (nạp file CSV trong thư mục `seeds/` thành bảng) nhưng project này **không** dùng nó — đừng nhầm hai khái niệm. Trong thực tế, bảng raw đến từ pipeline (Airbyte/Fivetran/Spark…), không phải seed.

### 2.3 Cấu trúc một dbt project

Đây là cấu trúc thật của `thang-03/dbt-ecommerce/`:

```
dbt-ecommerce/
├── dbt_project.yml          # cấu hình project: tên, materialization mặc định theo thư mục
├── profiles.yml             # KẾT NỐI tới warehouse (host, user, password, dbname)
├── requirements.txt         # ⚠️ pin dbt 1.9 (xem mục 5.3 — bẫy Fusion)
├── _seed_raw.sql            # dữ liệu raw NHỎ để chạy thử (nạp bằng psql, không phải dbt seed)
└── models/
    ├── staging/             # tầng "bạc": chuẩn hóa nhẹ từng nguồn → VIEW
    │   ├── _sources.yml     #   khai báo nguồn raw cho source()
    │   ├── _schema.yml      #   mô tả model + TESTS
    │   ├── stg_orders.sql
    │   ├── stg_order_items.sql
    │   └── stg_products.sql
    └── marts/               # tầng "vàng": bảng phân tích/BI → TABLE
        ├── _schema.yml
        └── revenue_by_month_category.sql
```

**`dbt_project.yml`** — trái tim cấu hình. Để ý phần `models:` đặt **materialization mặc định theo thư mục**:

```yaml
name: 'ecommerce'
version: '1.0.0'
profile: 'ecommerce'              # khớp tên profile trong profiles.yml

model-paths: ["models"]
clean-targets: ["target", "dbt_packages"]

models:
  ecommerce:
    staging:
      +materialized: view         # mọi model trong models/staging → VIEW
      +schema: staging            #   tạo trong schema analytics_staging
    marts:
      +materialized: table        # mọi model trong models/marts → TABLE
      +schema: marts              #   tạo trong schema analytics_marts
```

**`profiles.yml`** — *kết nối* tới warehouse (tách riêng khỏi logic, giống connection của Airflow):

```yaml
ecommerce:                        # khớp 'profile' trong dbt_project.yml
  target: dev
  outputs:
    dev:
      type: postgres              # adapter: postgres
      host: localhost             # dbt chạy trên HOST → Postgres ở localhost:5432
      port: 5432
      user: deuser
      password: depass
      dbname: dwh
      schema: analytics           # prefix schema → analytics_staging / analytics_marts
      threads: 4
```

> **Vì sao tách `profiles.yml`?** Cùng lý do tách connection trong Airflow: đổi warehouse (dev↔prod) không phải sửa code model; mật khẩu không nằm lẫn trong logic. Trong project này `profiles.yml` để *trong* thư mục cho tiện học, nên ta chạy `dbt run --profiles-dir .`. (Mặc định dbt tìm `profiles.yml` ở `~/.dbt/`.)

> 💡 **`schema: analytics` + `+schema: staging`** → dbt ghép thành **`analytics_staging`**. Tương tự marts → **`analytics_marts`**. Đây là lý do bảng gold nằm ở `analytics_marts.revenue_by_month_category` (sẽ gặp lại ở phần GRANT, mục B3).

---

## 3. Materializations — view / table / incremental

**Materialization** = *cách* dbt biến câu `SELECT` của bạn thành đối tượng vật lý trong warehouse. Đổi một dòng cấu hình là đổi cách vật chất hóa — **logic SQL giữ nguyên**. Ba loại quan trọng nhất:

### 3.1 `view` — nhẹ, luôn tươi

dbt tạo một `VIEW`. Không lưu dữ liệu; mỗi lần truy vấn, warehouse chạy lại câu `SELECT` bên dưới.

- **Ưu:** không tốn chỗ; dữ liệu **luôn mới nhất** (phản ánh bảng nguồn ngay).
- **Nhược:** truy vấn **chậm hơn** nếu logic nặng (mỗi lần đọc đều tính lại).
- **Khi nào dùng:** tầng **staging** (chuẩn hóa nhẹ, sẽ bị tầng trên đọc lại) — đúng như project đặt `staging: +materialized: view`.

### 3.2 `table` — đọc nhanh, "đông cứng" kết quả

dbt chạy `SELECT` *một lần* và lưu kết quả vào một `TABLE` thật (`CREATE TABLE AS SELECT`). Mỗi lần `dbt run`, bảng được **dựng lại từ đầu** (drop + create).

- **Ưu:** đọc **nhanh** (dữ liệu đã tính sẵn) — hợp cho dashboard/BI.
- **Nhược:** tốn chỗ; dữ liệu chỉ mới tới *lần `dbt run` gần nhất*; build lại toàn bộ mỗi lần (tốn nếu bảng lớn).
- **Khi nào dùng:** tầng **marts** (bảng kết quả cho phân tích) — project đặt `marts: +materialized: table`.

> 🔁 **Liên hệ idempotency (Tuần 8):** `table` dựng lại từ đầu mỗi lần → chạy `dbt run` bao nhiêu lần kết quả vẫn thế, **không nhân đôi dữ liệu**. Đây chính là *idempotency* mà bạn đã học — giống job Spark dùng `.mode("overwrite")`.

### 3.3 `incremental` — chỉ xử lý dữ liệu MỚI (khái niệm)

Với bảng **rất lớn** (hàng trăm triệu dòng), dựng lại toàn bộ mỗi lần là lãng phí. **Incremental** giải quyết: lần đầu dbt dựng cả bảng; những lần sau **chỉ xử lý và chèn dòng mới** (theo một điều kiện thời gian/khóa), không đụng dữ liệu cũ.

Khung một model incremental (đây là **khái niệm** — project mẫu chỉ verify view+table, nên đoạn dưới là *minh họa cú pháp*, không phải model đã chạy):

```sql
{{ config(materialized='incremental', unique_key='order_id') }}

select order_id, customer_id, order_date, order_status, revenue
from {{ source('raw', 'orders') }}

{% if is_incremental() %}
  -- CHỈ chạy khi bảng đã tồn tại (các lần sau lần đầu):
  -- chỉ lấy dòng mới hơn dữ liệu đã có → không xử lý lại quá khứ
  where order_date > (select max(order_date) from {{ this }})
{% endif %}
```

Hai mảnh cần hiểu:
- **`is_incremental()`** đúng khi bảng *đã tồn tại* và đang chạy ở chế độ incremental → khối `where` chỉ lọc dòng mới.
- **`{{ this }}`** trỏ tới chính bảng đang xây (để lấy `max(order_date)` đã nạp).

| | `view` | `table` | `incremental` |
|---|---|---|---|
| Lưu dữ liệu? | Không | Có (dựng lại mỗi lần) | Có (chỉ thêm dòng mới) |
| Tốc độ đọc | Chậm hơn | Nhanh | Nhanh |
| Độ tươi | Luôn mới | Tới `dbt run` cuối | Tới `dbt run` cuối |
| Chi phí build | ~0 | Cao nếu bảng lớn | **Thấp** (chỉ phần mới) |
| Hợp cho | staging | marts vừa/nhỏ | **bảng sự kiện rất lớn** (log, event) |

> **Tư duy DE — khi nào dùng incremental:** dùng khi (1) bảng **lớn**, (2) dữ liệu **chỉ thêm vào** (append) hoặc cập nhật theo khóa, và (3) dựng lại toàn bộ quá tốn. Với bảng nhỏ/vừa, **cứ dùng `table`** cho đơn giản — đừng tối ưu sớm. (Đây cũng là tinh thần Iceberg `MERGE` ở Tuần 9: chỉ đụng phần thay đổi.)

---

## 4. Tests dựng sẵn — Data Quality bài bản

### 4.1 Từ `assert_dq` thủ công (Tuần 7) → tests khai báo (dbt)

Ở Tuần 7, bạn tự viết hàm Python để kiểm tra chất lượng dữ liệu sau mỗi tầng:

```python
# Tuần 7 — assert_dq THỦ CÔNG (PySpark)
check_not_null(fact, ["order_id", "product_id", "category", "revenue"], "silver.fact")
check_unique(orders, ["order_id"], "raw.orders")
check_in_set(orders, "order_status", {"completed","cancelled",...}, "raw.orders")
```

Cách đó **đúng và dạy được tư duy fail-fast**, nhưng mỗi check là code phải tự viết, tự nhớ chạy. dbt biến mỗi check thành một **dòng khai báo trong YAML** — gọn hơn nhiều, và **chạy hàng loạt bằng một lệnh** (`dbt test`):

```yaml
# dbt — cùng ý nghĩa, KHAI BÁO trong _schema.yml
- name: order_id
  tests: [not_null, unique]
```

### 4.2 Bốn test dựng sẵn (generic tests)

dbt có sẵn **4 test phổ biến nhất**, gắn vào *cột* trong file `_schema.yml`:

| Test | Kiểm tra | Tương ứng `assert_dq` Tuần 7 | DQ dimension (mục B1) |
|---|---|---|---|
| **`not_null`** | Cột không có giá trị NULL | `check_not_null` | **Completeness** (đầy đủ) |
| **`unique`** | Mọi giá trị trong cột là duy nhất | `check_unique` | **Uniqueness** (duy nhất) |
| **`relationships`** | Mọi giá trị tồn tại ở cột bảng khác (khóa ngoại) | — (mới) | **Integrity** (toàn vẹn tham chiếu) |
| **`accepted_values`** | Cột chỉ nhận các giá trị trong danh sách cho trước | `check_in_set` | **Validity** (hợp lệ) |

Đây là phần `_schema.yml` thật của staging (**đã verify** — chạy ra đúng các test này):

```yaml
version: 2
models:
  - name: stg_orders
    description: "Đơn hàng đã chuẩn hóa"
    columns:
      - name: order_id
        tests: [not_null, unique]              # 2 test
  - name: stg_order_items
    description: "Dòng hàng + doanh thu"
    columns:
      - name: order_item_id
        tests: [not_null, unique]              # 2 test
      - name: order_id
        tests:
          - relationships:                     # toàn vẹn: order_id phải tồn tại ở stg_orders
              to: ref('stg_orders')
              field: order_id
  - name: stg_products
    columns:
      - name: product_id
        tests: [not_null, unique]              # 2 test
```

Và marts (`models/marts/_schema.yml`): `not_null` trên `order_month`, `category`, `revenue` (3 test).

> **Đếm cho khớp:** staging = 7 test (3 cặp `not_null`+`unique` = 6, + 1 `relationships`) ; marts = 3 test `not_null`. **Tổng = 10 test.** Đây chính là **`dbt test` → PASS 10/10** đã kiểm chứng. (Ở **lab**, bạn sẽ **thêm `accepted_values`** cho `order_status` → thành **11/11**.)

### 4.3 Test fail thì sao? — `dbt test` & `dbt build`

- **`dbt test`**: chạy mọi test; nếu một test **fail** (có dòng vi phạm), dbt báo **ERROR** và liệt kê test fail.
- **`dbt build`**: chạy **xen kẽ** model **và** test theo DAG — model xong thì test của nó chạy ngay; nếu test fail, dbt **không chạy tiếp các model phụ thuộc** (chặn dữ liệu xấu lan xuống).

> 🔁 **Đây chính là "DQ làm cổng" của Tuần 8, nhưng tích hợp sẵn:** ở Airflow bạn phải tự thêm task `SQLColumnCheckOperator`; trong dbt, test là **công dân hạng nhất** — `dbt build` tự dừng khi dữ liệu sai. Cùng triết lý: *pipeline chỉ "xanh" khi cả quá trình lẫn dữ liệu đều ổn.*

> **Mở rộng (biết để khỏi bỡ ngỡ):** ngoài 4 test dựng sẵn, dbt cho viết **test tùy biến** (một câu SQL trả về các dòng "xấu"; 0 dòng = pass), và có gói **`dbt-utils`** với hàng chục test sẵn (vd `accepted_range`, `not_negative`…). Không cần học sâu tuần này — chỉ cần biết nó tồn tại.

---

## 5. Layering, `dbt docs`, và cài đặt (pin 1.9)

### 5.1 Staging → Marts: medallion *bên trong* warehouse

Bạn đã quen medallion **bronze → silver → gold** với Spark/MinIO (Tuần 7) và Lakehouse (Tuần 9). dbt áp đúng tư duy đó nhưng **mọi tầng là model SQL trong warehouse**:

```
   raw (bronze)          staging (silver)              marts (gold)
   bảng thô từ ingest  ─▶ stg_* : VIEW, chuẩn hóa   ─▶ revenue_by_month_category : TABLE
   (source(), ngoài dbt)   nhẹ từng nguồn, 1-1         join + tổng hợp, sẵn cho BI
```

- **Staging (silver):** **một model cho một bảng nguồn**, chuẩn hóa nhẹ (ép kiểu, đổi tên, tính cột cơ bản như `revenue`). Materialize **view**. Đây là "lớp đệm" để mọi tầng trên dùng dữ liệu *đã sạch* thay vì đọc thẳng raw.
- **Marts (gold):** **bảng hướng nghiệp vụ** (join nhiều staging, tổng hợp). Materialize **table**. Đây là cái analyst/BI thực sự truy vấn.

> **Vì sao tách tầng?** (1) **Tái sử dụng:** nhiều mart cùng `ref('stg_orders')` thay vì mỗi mart tự làm sạch lại. (2) **Dễ test & debug:** lỗi ở tầng nào thấy ngay tầng đó. (3) **Đọc dễ:** mỗi model làm *một* việc. Đây là cùng nguyên tắc "tách `check_*` rồi gộp theo tầng" bạn đã thấy ở Tuần 7.

### 5.2 `dbt docs` — DAG + lineage trực quan, gần như miễn phí

Vì dbt **đã biết** mọi `ref()`/`source()` và mọi mô tả trong `_schema.yml`, nó có thể **sinh website tài liệu tự động**:

```bash
dbt docs generate --profiles-dir .   # sinh catalog.json + manifest (metadata mọi model/cột/test)
dbt docs serve --profiles-dir .      # mở web ở http://localhost:8080
```

Trên website đó bạn thấy:
- **Mọi model & cột**, kèm `description` bạn viết trong `_schema.yml`.
- **Danh sách test** gắn vào từng cột.
- **🌟 Lineage graph (DAG):** sơ đồ mũi tên `source → staging → mart`, bấm vào một model thấy nó **phụ thuộc gì** (upstream) và **ai phụ thuộc nó** (downstream).

> Đây là **lineage thật, tự động** — không phải vẽ tay. Nó là một trong những lý do team thích dbt: tài liệu **không bao giờ lỗi thời** vì sinh thẳng từ code. (Ta sẽ nối ý này với *data lineage* trong governance — mục B2.)

### 5.3 Cài đặt dbt — ⚠️ **PHẢI pin bản 1.9** (bẫy dbt Fusion)

dbt cài bằng `pip`, **mỗi warehouse một adapter** (`dbt-postgres`, `dbt-snowflake`, `dbt-bigquery`, `dbt-databricks`…). Với Postgres:

```text
# requirements.txt — PIN CỨNG bản 1.x "classic"
dbt-core==1.9.4
dbt-postgres==1.9.0
```

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
dbt --version          # kỳ vọng: Core 1.9.4, postgres 1.9.0
```

> **⚠️⚠️ BẪY THẬT — dbt Fusion (đã kiểm chứng trên máy biên soạn):** nếu bạn chạy `pip install dbt-postgres` **không pin**, pip kéo về **`dbt-core 2.0.0a1`** — đó là **dbt Fusion** (engine mới viết bằng Rust). **Fusion CHƯA hỗ trợ Postgres** (mới hỗ trợ Snowflake/BigQuery/Databricks/Redshift) → ngay khi `dbt run` bạn gặp:
>
> ```
> dbt1005: The 'postgres' adapter is not yet supported by dbt Fusion
> ```
>
> Cách tránh: **luôn cài qua `requirements.txt` đã pin 1.9**. Nếu lỡ dính, gỡ rồi cài lại bản pin: `pip uninstall -y dbt-core dbt-postgres && pip install -r requirements.txt`.

### 5.4 Ba lệnh dbt cần thuộc

| Lệnh | Tác dụng |
|---|---|
| `dbt run --profiles-dir .` | Chạy mọi **model** → tạo view/table theo DAG (không chạy test) |
| `dbt test --profiles-dir .` | Chạy mọi **test** trên các model đã tồn tại |
| `dbt build --profiles-dir .` | **run + test xen kẽ theo DAG** (model xong → test ngay → fail thì dừng nhánh) |

> ✅ **Đã kiểm chứng trên `dwh`:** `dbt run` → `PASS=4` (3 view staging + 1 table mart) ; `dbt test` → `PASS=10/10` ; bảng `analytics_marts.revenue_by_month_category` ra **4 dòng** (2024-06: Electronics 5.000.000 / Books 360.000 / Fashion 800.000 ; 2024-07: Books 570.000), **tổng 6.730.000 VND**, **loại đúng đơn `cancelled`** (order #3).
>
> 📌 **Đừng nhầm con số:** 4 dòng / 6.730.000 VND là kết quả trên **dữ liệu seed nhỏ** (`_seed_raw.sql`, 4 đơn). Nó **khác** con số Tuần 7–8 (**95 dòng / 29.614.586.702.600 VND**) vì Tuần 7 chạy trên **1.000.000 đơn**. Điểm hay: **cùng một logic nghiệp vụ** (lọc `completed`, `revenue = qty*price*(1-discount)`, group theo tháng×category) được viết **ba lần bằng ba công cụ** — Spark (Tuần 7) → điều phối Airflow (Tuần 8) → **dbt trong warehouse (tuần này)** — và sẽ hội tụ ở **capstone**.

---

## 📚 Ánh xạ nguồn (Source mapping) — Phần A: dbt

> 🔴 **BỔ SUNG HOÀN TOÀN — không có trong sách.** Cả hai cuốn nguồn **không** dạy dbt. Ta thêm vào vì:
> - **dbt là kỹ năng chuẩn của DE/analytics-engineer junior:** rất nhiều công ty dùng dbt cho toàn bộ lớp transformation (chữ "T" của ELT). Tin tuyển dụng DE nhắc dbt dày đặc.
> - **Khớp triết lý cả khóa:** dbt = SQL (Tuần 3) + version control (Tuần 1) + DAG/idempotency (Tuần 8) + medallion (Tuần 7, 9) + data quality (Tuần 7). Nó **buộc các mảnh đã học lại với nhau**, *trong warehouse*.
> - **Chuyển giao được:** học dbt trên Postgres xong, lên Snowflake/BigQuery/**Databricks** (Tuần 11) chỉ là **đổi adapter** (`dbt-databricks`) — model giữ nguyên.
>
> **Định vị:** đây là cách thứ ba làm cùng bảng gold doanh thu (sau Spark/Tuần 7 và Airflow/Tuần 8). Mục tiêu tuần này là cho bạn thấy **transformation không nhất thiết cần Spark** — khi dữ liệu đã ở trong warehouse, **SQL + dbt thường là lựa chọn gọn và đúng**.

---

# PHẦN B — Data Governance

> **Cầu nối A→B:** Phần A cho bạn *công cụ* (dbt tests, dbt DAG). Phần B cho bạn *bức tranh lớn* — **Data Governance**: tập hợp **chính sách + quy trình + công cụ** để dữ liệu trong tổ chức **đáng tin, an toàn, đúng luật, và truy được nguồn gốc**. Bốn trụ cột ta học: **chất lượng**, **metadata/lineage/catalog**, **kiểm soát truy cập + mã hóa**, **tuân thủ**. Bạn sẽ thấy *nhiều thứ đã làm ở Phần A chính là governance trong thực tế*.

## 6. Data Quality — các dimension

**Data quality** = dữ liệu có **đủ tốt để tin và dùng** hay không. Người ta chẻ "tốt" thành các **dimension (chiều)** đo được — đây là từ vựng chuẩn bạn sẽ gặp khi đọc tài liệu/đi phỏng vấn:

| Dimension | Câu hỏi | dbt test thực thi |
|---|---|---|
| **Completeness** (đầy đủ) | Có thiếu giá trị không? | `not_null` |
| **Uniqueness** (duy nhất) | Có bị trùng (vd khóa chính) không? | `unique` |
| **Validity** (hợp lệ) | Giá trị có nằm trong tập/định dạng cho phép? | `accepted_values` |
| **Integrity** (toàn vẹn tham chiếu) | Khóa ngoại có trỏ tới bản ghi tồn tại? | `relationships` |
| **Accuracy** (chính xác) | Có khớp thực tế? | (cần đối chiếu nguồn ngoài) |
| **Timeliness** (kịp thời) | Dữ liệu có đủ mới? | (theo dõi độ trễ/freshness) |
| **Consistency** (nhất quán) | Cùng dữ liệu, mọi nơi có khớp? | (so chéo các bảng) |

> **🔗 Điểm chốt của cả tuần:** **bốn test dựng sẵn của dbt = công cụ *thực thi* bốn dimension đầu tiên.** Lý thuyết governance nói "phải đảm bảo completeness/uniqueness/validity/integrity"; dbt là *cách bạn làm điều đó* — tự động, theo lịch, chặn dữ liệu xấu. Đây cũng đúng là tư duy `assert_dq` Tuần 7, giờ có tên gọi chuẩn ngành.

> **📚 Ánh xạ nguồn:** **Cuốn 2, Chương 7** trình bày data quality (kèm **hàm kiểm tra DQ bằng PySpark**) — chính là tư duy bạn đã code ở Tuần 7. Ta **giữ khái niệm của sách**, và chỉ ra **dbt tests** là cách thực thi gọn hơn *khi dữ liệu đã ở trong warehouse*.

---

## 7. Metadata, Data Catalog & Data Lineage

### 7.1 Metadata — "dữ liệu về dữ liệu"

**Metadata** là thông tin *mô tả* dữ liệu, chứ không phải bản thân dữ liệu. Ví dụ về bảng `revenue_by_month_category`: tên bảng, tên & kiểu các cột, ai tạo, tạo khi nào, lấy từ nguồn nào, mỗi cột nghĩa là gì. Quản lý metadata tốt = ai cũng **hiểu** và **tìm được** dữ liệu mình cần.

> **Bạn đã sinh metadata ở Phần A!** Các `description` trong `_schema.yml` và file `manifest.json`/`catalog.json` mà `dbt docs generate` tạo ra **chính là metadata**.

### 7.2 Data Catalog — "mục lục" dữ liệu của tổ chức

Khi công ty có hàng nghìn bảng, cần một nơi tập trung để **đăng ký, tìm kiếm, tra cứu** metadata — đó là **Data Catalog**. Vài hệ phổ biến (**khái niệm** — không cài tuần này):

| Công cụ | Vai trò |
|---|---|
| **Hive Metastore** | Kho metadata kinh điển của hệ Hadoop/Spark: lưu schema bảng, vị trí file, partition. (Spark đọc bảng "có tên" là nhờ nó.) |
| **AWS Glue Data Catalog** | "Hive Metastore của AWS" — Glue/Athena/EMR dùng chung; tự crawl schema từ S3. |
| **Apache Atlas** | Catalog + **governance** (lineage, phân loại, gắn nhãn PII) cho hệ Hadoop. |
| (dbt docs) | Với phạm vi một dbt project, **`dbt docs` đóng vai một catalog nhỏ**: tra cứu model/cột + lineage. |

> 💡 **Bạn đã chạm Hive Metastore khái niệm rồi:** ở Tuần 9, catalog Iceberg `lakehouse` (JDBC, metadata trong Postgres) đóng đúng vai một *metastore* — nơi lưu "bảng nào, schema gì, dữ liệu ở đâu trên MinIO". Catalog là *registry metadata* để engine biết bảng tồn tại.

### 7.3 Data Lineage — truy nguồn gốc dữ liệu

**Data lineage** (phả hệ dữ liệu) = **dữ liệu này đến từ đâu, đã qua biến đổi nào, ai/cái gì sinh ra nó**. Quan trọng vì: debug ("cột revenue sai — lỗi từ tầng nào?"), đánh giá tác động ("đổi bảng raw này thì *mart* nào hỏng?"), và **tuân thủ** ("dữ liệu PII của khách hàng X chảy qua những bảng nào?").

**Trong khóa này bạn có HAI ví dụ lineage THẬT, nhìn thấy được:**

**(a) dbt DAG** — lineage ở **mức bảng/model**. Sơ đồ `dbt docs` cho thấy `source('raw','orders') → stg_orders → revenue_by_month_category`. Đổi `stg_orders`? Nhìn DAG biết ngay `revenue_by_month_category` bị ảnh hưởng. Đây là lineage **tự sinh từ `ref()`** — không vẽ tay.

**(b) Iceberg snapshots** — lineage/audit ở **mức phiên bản dữ liệu (theo thời gian)**. Mỗi lần ghi (INSERT/MERGE/overwrite), Iceberg tạo một **snapshot** bất biến. Truy vấn lịch sử thay đổi (đã verify ở Tuần 9, `iceberg_test.py`):

```sql
-- Lịch sử mọi lần ghi vào bảng: ai/khi nào/thao tác gì (= audit + lineage theo thời gian)
SELECT snapshot_id, committed_at, operation
FROM   lakehouse.db.orders.snapshots
ORDER  BY committed_at;
-- (Tuần 9 verify: 2 snapshot — 'append' rồi 'overwrite'; time-travel đọc lại snapshot cũ)
```

> **🔗 Phân biệt để nhớ:** **dbt DAG** = "dữ liệu *chảy* qua những model nào" (lineage **ngang**, giữa các bảng). **Iceberg snapshots** = "bảng *này* đã thay đổi thế nào qua thời gian" (lineage/audit **dọc**, theo phiên bản). Một hệ governance thật cần **cả hai**.

> **📚 Ánh xạ nguồn:** **Cuốn 2, Chương 7** bàn metadata management, data catalog và lineage ở mức khái niệm. Ta minh họa bằng **hai thứ đã chạy thật trong khóa** (dbt DAG + Iceberg snapshots) thay vì chỉ nói lý thuyết.

---

## 8. Access Control & Encryption

### 8.1 RBAC — kiểm soát truy cập theo **vai trò**

**RBAC (Role-Based Access Control)**: gán quyền cho **vai trò (role)**, rồi gán role cho **người dùng**. Đổi quyền cả nhóm = đổi ở role, không sửa từng người. Đây là mô hình phổ biến nhất, và **Postgres hỗ trợ thẳng bằng SQL** (`role` + `GRANT`).

Ví dụ thật cho warehouse `dwh` (bạn sẽ chạy ở **lab B**): tạo role `analyst` chỉ được **đọc marts**, **không** đụng raw:

```sql
-- 1) Tạo vai trò (chưa cho đăng nhập trực tiếp — role "nhóm quyền")
CREATE ROLE analyst NOLOGIN;

-- 2) Cho phép "nhìn thấy" schema marts; KHÔNG cấp gì trên schema raw
GRANT USAGE ON SCHEMA analytics_marts TO analyst;

-- 3) Chỉ SELECT (đọc) trên mọi bảng marts hiện có
GRANT SELECT ON ALL TABLES IN SCHEMA analytics_marts TO analyst;

-- 4) Áp cho cả bảng marts TƯƠNG LAI (dbt sẽ tạo thêm) — đỡ phải GRANT lại
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics_marts GRANT SELECT ON TABLES TO analyst;

-- 5) Tạo user thật & cho kế thừa quyền của role
CREATE ROLE bi_user LOGIN PASSWORD 'doi_mat_khau';
GRANT analyst TO bi_user;        -- bi_user giờ đọc được analytics_marts, KHÔNG đọc raw
```

> **Nguyên tắc đặc quyền tối thiểu (least privilege):** chỉ cấp **vừa đủ** để làm việc. Analyst cần *số liệu tổng hợp* (marts) → **không** cho đụng `raw` (có thể chứa PII như email/tên khách hàng trong `raw.customers`). Đây là governance ở dạng *thực thi được bằng SQL*.

> 🔁 **Liên hệ dbt:** dbt tạo bảng vào `analytics_staging`/`analytics_marts` (mục 2.3). Vì biết tên schema, bạn cấp quyền **chính xác theo tầng**: BI/analyst → `analytics_marts`; data engineer → thêm `analytics_staging` + `raw`.

### 8.2 ABAC — kiểm soát theo **thuộc tính** (khái niệm)

**ABAC (Attribute-Based Access Control)**: quyền quyết định bởi **thuộc tính** của (người dùng × dữ liệu × ngữ cảnh) chứ không chỉ "vai trò". Ví dụ: *"user phòng VN chỉ xem được đơn có `country='Vietnam'`"*, hay *"chỉ xem dữ liệu giờ hành chính"*. ABAC **linh hoạt và mịn hơn** RBAC nhưng **phức tạp hơn** để quản lý.

| | **RBAC** | **ABAC** |
|---|---|---|
| Quyết định theo | Vai trò người dùng | Thuộc tính (user, dữ liệu, ngữ cảnh) |
| Độ mịn | Theo bảng/schema | Tới từng **dòng/giá trị** |
| Độ phức tạp | Đơn giản, dễ kiểm toán | Linh hoạt nhưng khó quản lý |
| Ví dụ | "analyst đọc được marts" | "chỉ đọc dòng `country='Vietnam'`" |

> **⚠️ Thực tế Postgres:** Postgres **không có cú pháp `GRANT` kiểu ABAC**. Gần nhất là **Row-Level Security (RLS)** — `CREATE POLICY ... USING (country = current_setting('app.country'))` để lọc theo dòng. **Đừng bịa cú pháp GRANT ABAC.** Tuần này ta **làm thật RBAC** (GRANT), còn **ABAC để mức khái niệm** (biết khi nào cần, biết RLS là hướng hiện thực).

### 8.3 Encryption — mã hóa (khái niệm)

Kiểm soát truy cập trả lời *"ai được vào?"*; mã hóa trả lời *"nếu dữ liệu bị lấy mất thì sao?"*. Hai dạng:

- **At-rest (lưu trữ):** mã hóa dữ liệu **trên đĩa** (file warehouse, object trên S3/MinIO, backup). Kẻ lấy được đĩa/file vẫn không đọc được. Thực tế: TDE của DB, **SSE** của S3/cloud storage.
- **In-transit (đường truyền):** mã hóa dữ liệu **khi di chuyển** trên mạng (client↔warehouse). Thực tế: **TLS/SSL** (vd `sslmode=require` khi kết nối Postgres).

Với **dữ liệu nhạy cảm ở mức cột** (vd số CMND, thẻ), người ta mã hóa *từng giá trị*. Sách (Cuốn 2 Ch7) minh họa bằng **Fernet** (thư viện `cryptography` của Python) — **khái niệm**:

```python
# Khái niệm: mã hóa mức ứng dụng một trường nhạy cảm (vd trước khi ghi vào DB)
from cryptography.fernet import Fernet
key = Fernet.generate_key()            # khóa bí mật — quản lý qua secrets manager, KHÔNG hard-code
f = Fernet(key)
token = f.encrypt(b"0123456789")       # ciphertext lưu vào DB
plain = f.decrypt(token)               # chỉ ai có khóa mới giải mã được
```

> **Tư duy DE:** at-rest + in-transit thường là **cấu hình hạ tầng** (bật TDE/SSE, ép TLS) — DE cần *biết bật và yêu cầu nó*. Mã hóa mức cột (Fernet) dùng cho **trường nhạy cảm cụ thể**, và **khóa phải nằm trong secrets manager** (Vault/KMS), không bao giờ trong code/Git (nhắc lại bài học secret của Tuần 8).

---

## 9. Compliance — Tuân thủ (GDPR, HIPAA, PII)

Luật bảo vệ dữ liệu cá nhân buộc cách ta lưu/xử lý dữ liệu phải tuân thủ. Hai khung hay gặp (**khái niệm**):

- **GDPR** (EU — General Data Protection Regulation): luật bảo vệ dữ liệu cá nhân của EU. Điểm DE phải nhớ nhất là **"right to be forgotten"** (**quyền được xóa**): cá nhân có quyền yêu cầu tổ chức **xóa sạch** dữ liệu của họ. Hệ quả kỹ thuật: pipeline phải biết **dữ liệu của một người nằm ở những bảng nào** (→ cần **lineage**!) để xóa triệt để — kể cả bản sao ở data lake/backup.
- **HIPAA** (Mỹ — y tế): bảo vệ thông tin sức khỏe (**PHI**). Ràng buộc nghiêm về truy cập, mã hóa, **audit log** (ai xem hồ sơ nào, khi nào).

**PII (Personally Identifiable Information)** = thông tin định danh cá nhân (tên, email, điện thoại, địa chỉ, CMND…). Trong project, `raw.customers` chứa PII (`full_name`, `email`). Hai kỹ thuật xử lý:

- **Anonymization (ẩn danh):** loại bỏ định danh **không thể đảo ngược** (xóa hẳn email, hoặc thay bằng hash một chiều) → dữ liệu **hết là PII**, dùng phân tích thoải mái.
- **Pseudonymization (giả danh):** thay định danh bằng **token có thể đảo ngược** (vd mã hóa Fernet) → vẫn nối lại được khi có khóa; *vẫn coi là PII* dưới GDPR.

> **🔗 Mọi thứ nối lại — vì sao governance là một hệ thống:** để đáp ứng một yêu cầu GDPR "xóa tôi đi", bạn cần: **lineage** (tìm mọi bảng chứa dữ liệu người đó — dbt DAG + Iceberg) → **access control** (chỉ người được phép mới chạy việc xóa — RBAC) → **encryption** (PII vốn đã được mã hóa khi lưu) → **data quality** (sau khi xóa, test xác nhận không còn sót). Đây là lý do bốn trụ cột Phần B **không rời rạc** — chúng phục vụ cùng mục tiêu: *dữ liệu đáng tin, an toàn, đúng luật, truy được nguồn*.

> **📚 Ánh xạ nguồn:** **Cuốn 2, Chương 7 (tr.495–565)** là nguồn chính của toàn Phần B — RBAC/ABAC (có code RBAC SQL), encryption (Fernet), GDPR/HIPAA, metadata/lineage/catalog, data quality (hàm PySpark). Ta **bám sát sách** và **gắn dbt tests** (Phần A) vào đúng câu chuyện *data quality/governance* để lý thuyết có công cụ thực thi cụ thể.

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| dbt (data build tool) | Công cụ làm chữ "T" của ELT: biến đổi dữ liệu *trong* warehouse bằng SQL |
| ETL / ELT | Extract-Transform-Load (T ngoài kho) / Extract-Load-Transform (T trong kho) |
| Analytics Engineer | Vai trò giữa DE & analyst, lo lớp transformation (thường bằng dbt) |
| `source()` | Hàm dbt trỏ tới bảng **raw** (ngoài dbt) đã có trong warehouse |
| `ref()` | Hàm dbt trỏ tới **model khác** → khai báo phụ thuộc, dbt tự dựng DAG |
| Model | Một file `.sql` (`SELECT`) → dbt biến thành view/table |
| Materialization | Cách vật chất hóa model: `view` / `table` / `incremental` |
| `incremental` | Materialization chỉ xử lý dòng MỚI (cho bảng rất lớn) |
| `is_incremental()` / `{{ this }}` | Cờ "đang chạy incremental" / trỏ tới chính bảng đang xây |
| Generic test | Test dựng sẵn: `not_null`, `unique`, `relationships`, `accepted_values` |
| `dbt run` / `dbt test` / `dbt build` | Chạy model / chạy test / chạy xen kẽ model+test theo DAG |
| `dbt docs` | Sinh website tài liệu + **lineage graph** từ metadata project |
| dbt Fusion | Engine dbt 2.0-alpha (Rust); **chưa hỗ trợ Postgres** → lỗi `dbt1005` |
| Data Governance | Chính sách+quy trình+công cụ để dữ liệu đáng tin, an toàn, đúng luật, truy nguồn được |
| Data Quality dimension | Chiều đo chất lượng: completeness, uniqueness, validity, integrity, accuracy… |
| Metadata | "Dữ liệu về dữ liệu" (schema, mô tả cột, nguồn, thời điểm tạo…) |
| Data Catalog | "Mục lục" tập trung để đăng ký/tìm/tra metadata (Hive Metastore, Glue, Atlas) |
| Data Lineage | Phả hệ dữ liệu: đến từ đâu, qua biến đổi nào (dbt DAG + Iceberg snapshots) |
| RBAC | Kiểm soát truy cập theo **vai trò** (Postgres: role + GRANT) |
| ABAC | Kiểm soát theo **thuộc tính** (Postgres: gần nhất là RLS/policy) |
| Least privilege | Nguyên tắc đặc quyền tối thiểu — cấp vừa đủ |
| Encryption at-rest / in-transit | Mã hóa khi lưu (đĩa/backup) / khi truyền (TLS) |
| Fernet | Thư viện mã hóa đối xứng (Python `cryptography`) — mã hóa mức cột |
| GDPR / right to be forgotten | Luật bảo vệ dữ liệu EU / quyền yêu cầu **xóa** dữ liệu cá nhân |
| HIPAA / PHI | Luật bảo vệ thông tin y tế (Mỹ) / thông tin sức khỏe được bảo vệ |
| PII | Thông tin định danh cá nhân (tên, email, SĐT, CMND…) |
| Anonymization / Pseudonymization | Ẩn danh (không đảo ngược) / Giả danh (token đảo ngược được) |

---

## Tóm tắt

- **dbt = chữ "T" của ELT:** biến đổi dữ liệu *trong* warehouse bằng `SELECT`; dbt lo `CREATE VIEW/TABLE`, version control, test, docs. Sinh ra vai trò **analytics engineer**.
- **`source()`** (bảng raw, ngoài dbt) và **`ref()`** (model khác) → dbt **tự dựng DAG** và chạy đúng thứ tự. Cấu trúc: `dbt_project.yml` (cấu hình + materialization), `profiles.yml` (kết nối), `models/` (staging→marts). `source()` **khác** dbt seed.
- **Materializations:** `view` (staging, nhẹ, luôn tươi) · `table` (marts, đọc nhanh, idempotent) · `incremental` (bảng rất lớn, chỉ xử lý dòng mới).
- **Tests dựng sẵn** (`not_null`/`unique`/`relationships`/`accepted_values`) = **data quality bài bản**, kế thừa `assert_dq` Tuần 7; `dbt build` chặn dữ liệu xấu (DQ làm "cổng", như Tuần 8). **Đã verify: PASS 10/10.**
- **Layering staging→marts** = medallion trong warehouse; **`dbt docs`** sinh DAG + **lineage** tự động. **Cài: pin `dbt-core==1.9.4`+`dbt-postgres==1.9.0`**, tránh **bẫy Fusion** (`pip install dbt-postgres` không pin → `dbt-core 2.0.0a1` → `dbt1005`).
- **Governance — 4 trụ:** (1) **Data quality** (các dimension; dbt tests thực thi). (2) **Metadata/Catalog/Lineage** (Hive/Glue/Atlas khái niệm; dbt DAG + Iceberg snapshots là lineage thật). (3) **Access control**: **RBAC** (GRANT trên Postgres, least privilege) vs **ABAC** (thuộc tính; Postgres dùng RLS); **encryption** at-rest/in-transit + Fernet mức cột. (4) **Compliance**: GDPR (right-to-be-forgotten), HIPAA; **PII** + anonymization/pseudonymization.
- **Sợi chỉ xuyên suốt:** dbt test ↔ DQ dimension ↔ lineage (dbt DAG + Iceberg) — bốn trụ governance phục vụ cùng mục tiêu; để xóa một người theo GDPR cần *cả bốn* phối hợp.

## Tự kiểm tra

1. Phân biệt **ETL** và **ELT**. dbt lo chữ nào, và *bên trong* đâu? Vì sao warehouse hiện đại làm ELT khả thi?
2. `source()` và `ref()` khác nhau thế nào? Nhờ chúng, dbt **tự** làm được điều gì mà gõ SQL tay trong pgAdmin không có? Cho ví dụ từ project (`stg_orders`, `revenue_by_month_category`).
3. **`source()` có phải dbt seed không?** Giải thích. Trong project này bảng raw được nạp bằng cách nào?
4. So sánh `view`, `table`, `incremental` (lưu dữ liệu? tốc độ đọc? chi phí build? hợp cho tầng nào?). Project mẫu đặt staging và marts là loại nào, vì sao?
5. **Khi nào** nên dùng `incremental`? `is_incremental()` và `{{ this }}` có vai trò gì trong model incremental?
6. Liệt kê **4 test dựng sẵn** của dbt và **DQ dimension** tương ứng. Mỗi cái liên hệ với hàm `check_*` nào ở Tuần 7?
7. Project verify **10 test PASS**. Hãy **đếm** 10 test đó nằm ở đâu (staging mấy, marts mấy). Nếu thêm `accepted_values` cho `order_status` thì thành mấy?
8. `dbt test` và `dbt build` khác nhau ra sao? Vì sao `dbt build` giống "DQ làm cổng" của Airflow (Tuần 8)?
9. **Bẫy dbt Fusion:** điều gì xảy ra nếu `pip install dbt-postgres` *không pin*? Lỗi gì khi `dbt run`? Cách tránh?
10. `dbt docs` sinh ra gì? Nó là *metadata* và *lineage* ở chỗ nào? Vì sao tài liệu kiểu này "không lỗi thời"?
11. Kể tên **3 dimension** của data quality và ý nghĩa. dbt tests thực thi được những dimension nào, dimension nào cần cách khác (vd accuracy)?
12. Phân biệt **dbt DAG lineage** và **Iceberg snapshots** — mỗi cái cho biết điều gì về dữ liệu? Vì sao governance cần *cả hai*?
13. **RBAC vs ABAC:** quyết định quyền dựa vào gì? Viết (bằng lời) một quy tắc RBAC và một quy tắc ABAC cho warehouse `dwh`. Postgres hiện thực ABAC gần nhất bằng gì?
14. Viết câu `GRANT` để role `analyst` **chỉ đọc** `analytics_marts` và **không** đụng `raw`. Vì sao đây là *least privilege* và liên quan gì tới PII?
15. Phân biệt **encryption at-rest** và **in-transit**, mỗi cái một ví dụ công nghệ. Khóa Fernet nên cất ở đâu, vì sao **không** trong Git?
16. **GDPR "right to be forgotten":** để xóa triệt để dữ liệu một người, vì sao bạn cần **lineage**, **access control**, **encryption** *và* **data quality** cùng lúc? (Nối 4 trụ governance.)
17. Phân biệt **anonymization** và **pseudonymization**. Cái nào vẫn bị coi là PII dưới GDPR, vì sao?
18. Đúng/Sai và giải thích: *"Bảng mart dbt ra 95 dòng / 29.614.586.702.600 VND giống Tuần 7."* (Gợi ý: phân biệt dữ liệu seed nhỏ với dữ liệu 1M đơn — cùng *logic*, khác *quy mô*.)
