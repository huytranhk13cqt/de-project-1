# Tháng 2 — Xử lý & Pipeline (Spark → ETL/ELT → Airflow)

> Tháng 2 đưa bạn từ "thao tác dữ liệu trên 1 máy" (Tháng 1) lên **xử lý phân tán quy mô triệu dòng** và **điều phối pipeline tự động**. Kết thúc tháng: tự xây được một batch pipeline end-to-end chạy trên cụm Spark, điều phối bằng Airflow.

## Điều kiện trước khi bắt đầu
- Đã xong **Tháng 1** (Linux/Git, Python, SQL, data modeling).
- Đọc kỹ **`docker/README-setup.md`** và dựng được hạ tầng (cụm Spark + MinIO + Postgres).

## Hạ tầng Tháng 2 (đã kiểm chứng chạy thật)
```
        Data Lake (MinIO, S3A)              Cụm Spark standalone            Warehouse (Postgres)
        ┌──────────────────┐         ┌───────────────────────────┐        ┌──────────────────┐
  CSV ─▶│ raw/ processed/  │◀───────▶│ master + worker×2 (4 core) │───────▶│ bảng gold/fact   │
  3M+   │ curated/         │  S3A    │ apache/spark:3.5.8 + jar    │  JDBC  │ dwh              │
        └──────────────────┘         └─────────────┬─────────────┘        └──────────────────┘
                                                    │ điều phối
                                          ┌─────────▼──────────┐
                                          │ Airflow (Astro CLI)│  DAG: ingest→Spark ETL→DQ check
                                          └────────────────────┘
```

## Cấu trúc thư mục
```
thang-02/
├── docker/                       # ⭐ Hạ tầng: Dockerfile (Spark) + compose (Spark+MinIO+Postgres)
│   ├── Dockerfile · docker-compose.yml · .env.example
│   ├── README-setup.md           # ĐỌC TRƯỚC — build/up/ports/troubleshooting (đã verify)
│   └── jobs/                      # smoke_test.py, etl_ecommerce.py (đã chạy trên cụm)
├── datasets/
│   └── generate_big_data.py      # sinh ~1M đơn / ~3M dòng hàng (streaming, ~12s, RAM ~18MB)
├── airflow-astro/                # ⭐ Dự án Astro (Airflow 3.x) điều phối Spark
│   ├── Dockerfile · requirements.txt · packages.txt · airflow_settings.yaml
│   ├── docker-compose.override.yml   # gắn Airflow vào network de_shared
│   ├── dags/ecommerce_etl_dag.py
│   ├── include/jobs/etl_ecommerce.py
│   └── README-astro.md           # cài astro, chạy, fallback (xem trạng thái kiểm chứng)
├── tuan-05-spark-foundations/    giao-an.md + lab.md
├── tuan-06-spark-de/             giao-an.md + lab.md
├── tuan-07-etl-pipeline/         giao-an.md + lab.md
├── tuan-08-airflow/              giao-an.md + lab.md
└── du-an-02/de-bai.md            # Capstone: nâng cấp Dự án 1 → Spark + Airflow
```

## Lộ trình 4 tuần
| Tuần | Chủ đề | Trọng tâm | Nguồn |
|---|---|---|---|
| 5 | Spark Foundations | Vì sao phân tán; kiến trúc Spark (driver/executor); RDD vs DataFrame; lazy eval; AQE | Cuốn 2 Ch3 |
| 6 | Spark cho DE | DataFrame API, Spark SQL, đọc/ghi Parquet, partition, **broadcast join**, đọc MinIO | Cuốn 2 Ch3 |
| 7 | ETL/ELT Pipeline | Medallion (bronze/silver/gold), ETL PySpark đầy đủ, **data quality bằng assertion** | Cuốn 2 Ch4 |
| 8 | Orchestration (Airflow) | DAG, SparkSubmitOperator, scheduling/retry/idempotency, DQ check | 🔴 Bổ sung (sách dạy DolphinScheduler) |

**🎯 Dự án 2:** nâng cấp pipeline e-commerce của Dự án 1 sang PySpark + điều phối bằng Airflow.

## Dữ liệu Tháng 2 (số liệu đã kiểm chứng — dùng làm self-check)
Sinh bằng `generate_big_data.py` (seed 42, mặc định 1M đơn):
- `customers` 50.000 · `products` 5.000 · `orders` 1.000.000 · `order_items` 2.999.770
- Sau ETL (chỉ đơn `completed`): bảng gold `revenue_by_month_category` = **95 dòng** (19 tháng × 5 category), **tổng doanh thu = 29.614.586.702.600 VND**.

## Khác biệt quan trọng so với nguồn (ánh xạ & hiện đại hóa)
- **Spark-first:** Cuốn 2 dạy cả Hadoop/MapReduce — ta học Spark là chính, MapReduce chỉ điểm qua như lịch sử (Tuần 5).
- **Airflow thay DolphinScheduler:** Cuốn 2 điều phối bằng DolphinScheduler; ta dùng **Airflow** (chuẩn thị trường toàn cầu) — giữ *khái niệm* orchestration của sách, đổi *công cụ*.
- **Data quality:** dạy bằng assertion PySpark/SQL đơn giản (Tuần 7); dbt để dành Tháng 3; chỉ *nhắc* Great Expectations (1.0 nặng cho người mới).

## Tiếp theo
Tháng 3: kiến trúc (Lake/Lakehouse/Lambda-Kappa), streaming (Kafka), **cloud thực hành**, **dbt** + governance, và Capstone cuối khóa.
