# Dự án 2 — Nâng cấp Pipeline E-commerce lên Spark + Airflow (cuối Tháng 2)

> **Loại:** Capstone Tháng 2 — tích hợp Tuần 5→8.
> **Thời lượng đề xuất:** 16–22 giờ (bắt đầu từ Tuần 8, hoàn thiện sau đó).
> **Tiền đề:** đã hoàn thành **Dự án 1** (mini warehouse + star schema bằng SQL) và dựng được hạ tầng Tháng 2.

---

## 1. Bối cảnh

Công ty e-commerce của bạn (Dự án 1) đã tăng trưởng: dữ liệu giờ ở mức **hàng triệu dòng**. Pipeline cũ — nạp CSV rồi transform bằng SQL trên một Postgres — bắt đầu **chậm và thủ công** (phải chạy tay từng bước mỗi sáng). Nhiệm vụ: **tái kiến trúc** pipeline thành một quy trình **phân tán (Spark)** đọc từ data lake, dựng lại mô hình chiều, nạp vào warehouse, và **chạy tự động theo lịch (Airflow)** — đúng cách một đội DE thật vận hành.

```
  raw CSV (3M+ dòng)      Data Lake (MinIO)            Cụm Spark              Warehouse (Postgres)
  ┌──────────────┐       ┌─────────────────┐      ┌──────────────────┐     ┌────────────────────┐
  │ generate_big │──W7──▶│ raw/ (bronze)    │─W6/7▶│ silver: Parquet  │─W7─▶│ fact_sales         │
  │ _data.py     │ upload│ processed/(silver)│Spark │ gold: tổng hợp   │JDBC │ dim_* + gold tables│
  └──────────────┘       │ curated/ (gold)  │      └────────┬─────────┘     └────────────────────┘
                         └─────────────────┘               │
                                          ┌────────────────▼─────────────────┐
                                          │ Airflow DAG (W8): ingest → Spark  │
                                          │ ETL → data-quality check, @daily  │
                                          └───────────────────────────────────┘
```

---

## 2. Mục tiêu (chứng minh được gì)

- **(Tuần 5–6)** Đọc/ghi dữ liệu quy mô triệu dòng trên **cụm Spark**, dùng DataFrame API, **broadcast join**, ghi **Parquet phân vùng** lên data lake.
- **(Tuần 7)** Xây pipeline **ETL medallion** (bronze→silver→gold) đầy đủ, **idempotent**, có **data-quality checks**; nạp **mô hình chiều** (fact + dim) xuống warehouse bằng JDBC.
- **(Tuần 8)** **Điều phối** toàn bộ bằng **Airflow DAG** (SparkSubmitOperator + DQ check), có lịch, retry, idempotency.
- Tái hiện star schema của Dự án 1 nhưng **bằng Spark ở quy mô lớn** thay vì SQL thủ công.

---

## 3. Yêu cầu kỹ thuật (bắt buộc)

### 3.1 Chuẩn bị dữ liệu
- Sinh dữ liệu lớn: `python datasets/generate_big_data.py` (mặc định 1M đơn / ~3M dòng hàng).
- Upload 4 CSV lên `s3a://raw/` (MinIO) — xem `docker/README-setup.md` §4.

### 3.2 Pipeline Spark (medallion)
1. **Bronze→Silver:** đọc raw từ MinIO → cast kiểu, `dropDuplicates`, tính `revenue = quantity*unit_price*(1-discount)`, lọc/đánh dấu trạng thái → ghi Parquet `s3a://processed/` (partition theo `order_month`).
2. **Silver→Gold (mô hình chiều):** dựng và nạp xuống Postgres:
   - `dim_product` (từ products), `dim_date` (sinh từ order_date), `dim_customer` (từ customers — **SCD Type 1/snapshot là đủ** cho dự án này; SCD2 là stretch goal).
   - `fact_sales` (grain = 1 dòng order_item; đo: `quantity`, `gross_amount`, `discount_amount`, `net_amount`; FK tới các dim) — chỉ đơn `completed`.
   - Một vài bảng **gold tổng hợp** (vd `revenue_by_month_category`).
3. Dùng **broadcast join** cho các dim nhỏ; ghi Parquet hợp lý (tránh small-files: `repartition` trước khi `partitionBy`).

### 3.3 Data Quality (bắt buộc)
- Hàm assertion (PySpark/SQL) chạy ở các tầng: row-count>0, null ở khóa, uniqueness khóa, range (`quantity` 1–4), domain (`order_status`). Pipeline **dừng** nếu DQ fail.

### 3.4 Điều phối bằng Airflow (Astro)
- DAG (TaskFlow + SparkSubmitOperator): `ingest_check → spark_etl → dq_check`. `catchup=False`, `retries`, `@daily`.
- Dùng project `airflow-astro/` đã cho làm điểm khởi đầu (xem `README-astro.md`); mở rộng job/DAG cho mô hình chiều.

### 3.5 Idempotent & tái lập
- Chạy pipeline 2 lần liên tiếp → kết quả không nhân đôi (overwrite/truncate partition; JDBC `overwrite`+`truncate`).

---

## 4. Câu hỏi/kết quả cần có (file `docs/findings.md`)
1. Tổng `net_amount` các đơn `completed` theo `category` và theo tháng — **tự kiểm: tổng = 29.614.586.702.600 VND, bảng tháng×category = 95 dòng** (với seed mặc định).
2. Top 10 sản phẩm theo doanh thu (truy vấn trên `fact_sales` đã nạp Postgres).
3. Doanh thu lũy kế theo tháng (window trong Spark hoặc SQL).
4. Số dòng `fact_sales` = số dòng order_items thuộc đơn completed (nêu con số bạn đo được).
5. Bằng chứng pipeline **idempotent** (chạy 2 lần, số dòng không đổi).
6. So sánh thời gian: transform trên Spark (cụm) vs ý tưởng làm thủ công SQL ở Dự án 1 — nhận xét khi nào nên dùng cái nào.

---

## 5. Nộp gì (deliverables)
- [ ] Git repo: `src/` (job PySpark), `airflow/` (DAG + include/jobs), `sql/` (DDL warehouse nếu cần), `docs/findings.md`, `README.md`.
- [ ] `README.md`: **sơ đồ kiến trúc** (raw→silver→gold→warehouse + Airflow), cách chạy từ đầu (up stack → generate → upload → astro dev start → trigger DAG).
- [ ] Job Spark chạy được trên cụm (đọc MinIO, ghi Parquet + Postgres), có DQ.
- [ ] Airflow DAG điều phối job + DQ check (kèm ảnh chụp Airflow UI 8080 + Spark UI 8090 khi chạy).
- [ ] Bằng chứng idempotent + `docs/findings.md`.
- [ ] ≥ 8 commit có ý nghĩa.

---

## 6. Rubric chấm điểm (100 điểm)

| Hạng mục | Tiêu chí | Điểm |
|---|---|---|
| **Spark ETL & medallion (T5–7)** | Job đọc raw từ MinIO, transform đúng (revenue, dedupe), ghi Parquet phân vùng `processed/curated`; dùng broadcast join; không `collect()` trên dữ liệu lớn | **25** |
| **Mô hình chiều trong warehouse (T7)** | `fact_sales` (đúng grain, đúng đo lường) + `dim_*` nạp Postgres qua JDBC; `fact_sales` ≈ số order_items completed; gold khớp **95 dòng / 29.6 tỷ** | **20** |
| **Airflow orchestration (T8)** | DAG chạy job Spark qua SparkSubmitOperator + DQ check; `catchup=False`, retry; chạy được trên máy (ảnh chụp UI) | **20** |
| **Data Quality (T7)** | ≥4 loại check ở đúng tầng; pipeline dừng khi fail | **15** |
| **Idempotency & tái lập** | Chạy lại không nhân đôi; README cho phép dựng lại từ con số 0 | **10** |
| **Git & tài liệu** | Repo sạch, README + sơ đồ kiến trúc, findings rõ | **10** |
| **Bonus** | Stretch §8 | +10 |

**Ngưỡng "đạt":** ≥ **70/100**, bắt buộc có: job Spark chạy trên cụm + nạp được warehouse, và DAG Airflow điều phối được job (dù chỉ chạy local trên máy bạn).

---

## 7. Gợi ý & cạm bẫy (đã được kiểm chứng trong khóa)
- **LUÔN submit job TRONG container master** (`docker compose exec spark-master spark-submit ...`) — chạy driver từ host sẽ treo (client mode, executor cần gọi ngược về driver).
- **JDBC `overwrite` mặc định DROP bảng** → mất index/constraint. Dùng `.option("truncate","true")` nếu muốn giữ schema.
- **Tránh small-files:** `repartition("order_month")` trước khi `partitionBy("order_month")`.
- **Đừng `collect()`/`toPandas()`** trên 3M dòng → OOM driver. Chỉ collect kết quả tổng hợp nhỏ.
- **Trình tự Airflow:** stack `docker` up TRƯỚC (tạo network `de_shared`), rồi `astro dev start`. Đổi `postgres.port` của Astro sang 5435 (tránh đụng warehouse 5432).
- **Tham chiếu file đã verify:** `docker/jobs/etl_ecommerce.py` (job mẫu đã chạy) và `airflow-astro/dags/ecommerce_etl_dag.py` (DAG mẫu).

---

## 8. Stretch goals (+điểm)
- **SCD Type 2** cho `dim_customer` (như Dự án 1, nhưng làm trong Spark) — cần sinh thêm `customer_updates`.
- Thêm một bảng gold thứ hai (vd RFM/khách hàng theo segment) + window functions.
- Tham số hóa job theo ngày (`--run-date`) để Airflow chạy backfill từng ngày (idempotent theo partition).
- Thêm `SQLColumnCheckOperator` (null/unique/min) ngoài `SQLTableCheckOperator`.

---

## 9. Liên hệ các tuần
| Kỹ năng từ | Dùng cho |
|---|---|
| Tuần 5 (Spark Foundations) | Hiểu driver/executor/lazy, chạy job trên cụm, đọc Spark UI |
| Tuần 6 (Spark cho DE) | DataFrame/Spark SQL, Parquet/partition, broadcast join, window |
| Tuần 7 (ETL Pipeline) | Medallion, ETL đầy đủ, data quality, nạp warehouse |
| Tuần 8 (Airflow) | Đóng gói job + DAG, scheduling/retry, DQ check |
| Dự án 1 (Tháng 1) | Mô hình chiều (fact/dim) — nay dựng lại bằng Spark ở quy mô lớn |

> Hoàn thành Dự án 2 = bạn có **dự án portfolio thứ hai**: một batch pipeline phân tán, tự động, end-to-end. Tháng 3 sẽ thêm streaming (Kafka), kiến trúc Lakehouse, cloud, và dbt.
