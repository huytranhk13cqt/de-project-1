# Dự án 1 — Mini Data Warehouse cho E-commerce (cuối Tháng 1)

> **Loại:** Dự án tổng hợp (capstone) Tháng 1 — tích hợp Tuần 1→4.
> **Thời lượng đề xuất:** 12–18 giờ (bắt đầu từ Tuần 4, hoàn thiện sau đó).
> **Hình thức:** 1 Git repository nộp lên GitHub (hoặc nén .zip nếu chưa có GitHub).

---

## 1. Bối cảnh (business scenario)

Bạn vừa gia nhập một công ty thương mại điện tử với vai trò **Junior Data Engineer**. Hiện dữ liệu bán hàng đang nằm rải rác ở các file CSV xuất ra từ hệ thống giao dịch (OLTP). Đội phân tích phàn nàn: truy vấn trực tiếp trên các file thô vừa chậm vừa khó, và **không trả lời được câu hỏi lịch sử** (ví dụ: "khi khách A mua đơn này thì lúc đó họ thuộc phân khúc nào, ở thành phố nào?").

Nhiệm vụ của bạn: xây một **mini data warehouse** chạy hoàn toàn trên máy (Docker-local) đi theo đúng luồng một pipeline dữ liệu thật:

```
   File CSV thô          Data Lake (MinIO)         Staging (Postgres)        Warehouse (star schema)        Phân tích
  ┌────────────┐        ┌─────────────────┐       ┌──────────────────┐      ┌───────────────────────┐     ┌──────────┐
  │ customers  │        │  bucket: raw/   │       │  stg_customers   │      │ fact_sales            │     │  10 câu  │
  │ products   │ ──W2──▶│  *.csv (đối     │ ─W2──▶│  stg_products    │ ─W4─▶│ dim_customer (SCD2)   │ ─W3▶│  hỏi     │
  │ orders     │ boto3  │   tượng/object) │ load  │  stg_orders      │ SQL  │ dim_product           │ SQL │  phân    │
  │ order_items│        │                 │       │  stg_order_items │      │ dim_date              │     │  tích    │
  └────────────┘        └─────────────────┘       └──────────────────┘      └───────────────────────┘     └──────────┘
        │                                                                                                       │
        └──────────────────────────── Toàn bộ versioned trong Git (Tuần 1) ─────────────────────────────────────┘
```

> Đây chính là phiên bản thu nhỏ của mô hình kho phân lớp **raw → staging → marts** (tương ứng ODS/DWD/DWS/ADS bạn học ở Tuần 4). Ở Tháng 3, bạn sẽ thay MinIO bằng S3/GCS và Postgres bằng Redshift/BigQuery — *kiến trúc giữ nguyên, chỉ đổi nhà cung cấp*.

---

## 2. Mục tiêu (bạn chứng minh được gì)

Hoàn thành dự án = bạn chứng minh đã đạt mức **junior-ready** cho Tháng 1:

- **(Tuần 1)** Tổ chức một repo Git sạch, có `.gitignore` đúng, commit history rõ ràng, README chuyên nghiệp.
- **(Tuần 2)** Viết code Python sạch (hàm tách bạch, logging, xử lý lỗi) để **đưa dữ liệu lên data lake** và **nạp vào staging**.
- **(Tuần 4)** Thiết kế & hiện thực một **star schema** đúng chuẩn, có **SCD Type 2** cho `dim_customer`.
- **(Tuần 3)** Viết **truy vấn phân tích** (JOIN, GROUP BY, window function) trên star schema để trả lời câu hỏi kinh doanh.
- Làm cho toàn bộ pipeline **chạy lại được (reproducible)** chỉ bằng vài lệnh.

---

## 3. Yêu cầu kỹ thuật (bắt buộc)

### 3.1. Cấu trúc repo (gợi ý)
```
du-an-01-ten-cua-ban/
├── README.md                 # mô tả dự án, kiến trúc, cách chạy, ERD, findings
├── .gitignore                # bỏ .venv/, output/, .env, __pycache__/
├── requirements.txt
├── docker-compose.yml        # tái dùng từ khóa học (Postgres + MinIO)
├── .env.example
├── src/
│   ├── 01_upload_to_lake.py  # CSV -> MinIO bucket raw/ (boto3)
│   ├── 02_load_staging.py    # MinIO raw/ -> Postgres stg_* (pandas/sqlalchemy)
│   └── run_pipeline.py        # (tùy chọn) chạy toàn bộ theo thứ tự
├── sql/
│   ├── 01_schema_staging.sql # DDL các bảng stg_*
│   ├── 02_schema_star.sql    # DDL star schema (fact_sales + dim_*)
│   ├── 03_load_dims_fact.sql # ELT: staging -> star (INSERT...SELECT), gồm SCD2
│   └── 04_analytics.sql      # 10 truy vấn phân tích
└── docs/
    └── findings.md           # trả lời 10 câu hỏi + nhận xét ngắn
```

### 3.2. Pipeline phải làm đủ 4 chặng
1. **Ingest → Data Lake:** dùng Python + `boto3` đẩy 4 file CSV (`customers/products/orders/order_items`) lên bucket `raw/` của MinIO. (Endpoint `http://localhost:9000`, key `minioadmin/minioadmin`.)
2. **Load → Staging:** đọc lại các object từ MinIO, nạp vào 4 bảng `stg_*` trong Postgres (giữ nguyên kiểu thô, chưa biến đổi). Phải **idempotent** (chạy 2 lần không nhân đôi dữ liệu — gợi ý: `TRUNCATE` trước khi nạp, hoặc `CREATE TABLE IF NOT EXISTS` + xóa).
3. **Transform → Star schema:** bằng SQL, nạp `dim_product`, `dim_date`, `dim_customer` (**SCD2**, dùng `customer_updates`), rồi `fact_sales` (grain = 1 dòng order_item, gắn surrogate key của các dimension *đúng theo thời điểm đặt hàng*).
4. **Analyze:** viết 10 truy vấn trả lời các câu hỏi ở §4.

### 3.3. Star schema (theo đúng thiết kế Tuần 4)
- `fact_sales(sales_sk, order_id, customer_sk, product_sk, date_sk, quantity, gross_amount, discount_amount, net_amount, order_status)`
- `dim_customer(customer_sk, customer_id, full_name, city, country, segment, effective_date, expiry_date, is_current)` — **SCD2**
- `dim_product(product_sk, product_id, product_name, category, subcategory, unit_price, cost)`
- `dim_date(date_sk, full_date, year, quarter, month, month_name, day, day_of_week, is_weekend)`

---

## 4. Câu hỏi phân tích cần trả lời (file `sql/04_analytics.sql` + `docs/findings.md`)

Mỗi câu = 1 truy vấn trên **star schema** (không truy vấn trên bảng raw/staging):

1. Tổng **doanh thu thuần** (`net_amount`) của các đơn `completed`, theo từng `category`. *(Tự kiểm: tổng 5 category phải ra **139.754.922.500 VND**.)*
2. **Top 10 sản phẩm** theo doanh thu thuần (chỉ `completed`).
3. **Doanh thu theo tháng** (dùng `dim_date`), kèm **doanh thu lũy kế** (window `SUM OVER`).
4. **Tăng trưởng tháng-qua-tháng** (%) của doanh thu (window `LAG`).
5. **Top 3 sản phẩm theo doanh thu trong MỖI category** (`ROW_NUMBER`/`RANK` + `PARTITION BY`).
6. **Xếp hạng khách hàng** theo tổng chi tiêu; lấy top 20.
7. **Average Order Value (AOV)** theo `segment` của khách.
8. Tỉ lệ đơn `cancelled` + `returned` theo tháng (dùng `CASE`).
9. **Phân tích lịch sử nhờ SCD2:** với một khách đã đổi thông tin (gợi ý: `customer_id = 75`), cho thấy doanh thu được quy về **thành phố/phân khúc tại thời điểm mua** (không phải giá trị hiện tại). Giải thích tại sao SCD2 làm được điều này còn SCD1 thì không.
10. **Một câu hỏi do bạn tự đặt** (sáng tạo): nêu câu hỏi kinh doanh + truy vấn trả lời.

---

## 5. Nộp gì (deliverables)

- [ ] Link GitHub repo (hoặc file .zip) theo cấu trúc §3.1.
- [ ] `README.md` gồm: mô tả, **sơ đồ kiến trúc + ERD star schema** (ASCII hoặc ảnh), cách chạy từ đầu (`docker compose up` → chạy script → chạy SQL), và phần "Kết quả nổi bật".
- [ ] Code Python (`src/`) chạy được, có logging & xử lý lỗi.
- [ ] SQL (`sql/`) tạo & nạp được staging + star schema (gồm SCD2).
- [ ] `docs/findings.md` trả lời 10 câu hỏi (truy vấn + kết quả + 1–2 câu nhận xét/câu).
- [ ] Commit history ≥ 8 commit có ý nghĩa (không phải 1 commit "final" duy nhất).

---

## 6. Rubric chấm điểm (100 điểm)

| Hạng mục | Tiêu chí | Điểm |
|---|---|---|
| **Git & tổ chức (Tuần 1)** | Repo sạch, `.gitignore` đúng (không lỡ commit `output/`, `.env`, `.venv/`), commit history rõ ràng, README chuyên nghiệp | **15** |
| **Ingest → Data Lake (Tuần 2)** | Script Python đẩy đủ 4 CSV lên MinIO `raw/`; code có hàm, logging, xử lý lỗi | **15** |
| **Load → Staging (Tuần 2)** | Nạp đúng 4 bảng `stg_*` từ MinIO; **idempotent** (chạy lại không nhân đôi); đúng số dòng (500/100/5000/14858) | **15** |
| **Star schema (Tuần 4)** | DDL đúng (fact + 3 dim, surrogate keys, FK); `fact_sales` đúng grain & đúng số dòng (**14.858**); `dim_date` sinh đầy đủ | **20** |
| **SCD Type 2 (Tuần 4)** | `dim_customer` triển khai SCD2 đúng (effective/expiry/is_current không chồng lấp); fact gắn `customer_sk` đúng theo thời điểm mua | **15** |
| **Truy vấn phân tích (Tuần 3)** | 10 câu chạy đúng; dùng JOIN + GROUP BY + ≥3 window function; câu 1 khớp self-check 139.75 tỷ | **15** |
| **Tài liệu & reproducibility** | `findings.md` rõ ràng; README cho phép người khác chạy lại từ con số 0 | **5** |
| **Điểm thưởng (bonus)** | Stretch goal ở §8 (tối đa +10) | +10 |

**Ngưỡng "đạt" (junior-ready):** ≥ **70/100**, trong đó *bắt buộc* có: star schema đúng số dòng, SCD2 hoạt động, và ≥ 7/10 truy vấn đúng.

---

## 7. Gợi ý & cạm bẫy thường gặp

- **Surrogate key theo thời điểm (SCD2):** khi gắn `customer_sk` vào `fact_sales`, phải JOIN theo điều kiện `order_date BETWEEN effective_date AND expiry_date` (không phải lấy `is_current = true`). Đây là điểm dễ sai nhất — và cũng là lý do SCD2 tồn tại.
- **Idempotent:** nếu bạn `INSERT` lại mà không `TRUNCATE`, dữ liệu sẽ nhân đôi. Luôn thiết kế script chạy lại được.
- **Tiền tệ:** dùng kiểu `NUMERIC` cho tiền, đừng dùng `float` (sai số). Phân biệt rõ **gross vs net**:
  - tổng `gross_amount` toàn bộ (mọi status, *chưa* trừ giảm giá) = **217.301.328.000**
  - tổng `net_amount` toàn bộ (mọi status, *đã* trừ giảm giá) = **206.535.492.400**
  - chênh lệch chính là tổng `discount_amount`. Nếu `net_amount` của bạn lại ra **217.3 tỷ**, bạn đã quên áp `(1 - discount)`; nếu `gross_amount` ra **206.5 tỷ**, bạn đã nhầm net thành gross.
- **MinIO endpoint:** với `boto3`, nhớ `endpoint_url='http://localhost:9000'` và `region_name='us-east-1'` (giả lập).
- **Đừng commit dữ liệu lớn / bí mật:** `output/` và `.env` phải nằm trong `.gitignore`.

---

## 8. Stretch goals (tùy chọn, +điểm)

- Gói toàn pipeline vào 1 lệnh `make` hoặc `run_pipeline.py` (chạy tuần tự ingest → load → transform).
- Thêm **kiểm tra chất lượng dữ liệu** (data quality checks) sau khi nạp: không NULL ở khóa, không trùng PK, số dòng khớp (đây là nền cho Tuần 12).
- Vẽ 1–2 biểu đồ từ kết quả phân tích bằng matplotlib (doanh thu theo tháng).
- Viết script tạo `dim_date` bằng Python thay vì SQL `generate_series`.

---

## 9. Liên hệ các tuần

| Bạn dùng kỹ năng từ | Cho phần nào của dự án |
|---|---|
| Tuần 1 (Linux/Git) | Tổ chức repo, `.gitignore`, commit, README, chạy lệnh shell |
| Tuần 2 (Python) | `src/01_upload_to_lake.py`, `src/02_load_staging.py` (pandas, boto3, sqlalchemy, logging) |
| Tuần 3 (SQL) | `sql/04_analytics.sql` — toàn bộ truy vấn phân tích |
| Tuần 4 (Modeling) | `sql/02_schema_star.sql`, `sql/03_load_dims_fact.sql` — star schema + SCD2 |

> Hoàn thành Dự án 1 nghĩa là bạn đã có **dự án portfolio đầu tiên**: một mini data warehouse end-to-end. Tháng 2 sẽ nâng cấp nó bằng Spark + Airflow; Tháng 3 đưa lên cloud.
