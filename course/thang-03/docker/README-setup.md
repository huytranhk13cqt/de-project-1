# ⭐ Hạ tầng Tháng 3 — Spark+Iceberg · Kafka · Flink · Postgres · MinIO

> Mọi cấu hình dưới đây **đã chạy thật & kiểm chứng** trên máy biên soạn (xem mục "Đã kiểm chứng"). Riêng **Azure Databricks (Tuần 11) là cloud thật — KHÔNG kiểm chứng tại đây** (xem `../tuan-11-azure-databricks/`).

Tháng 3 mở rộng stack Tháng 2 thêm: **Apache Iceberg** (jar trong ảnh Spark), **Kafka** (KRaft), **Flink** (PyFlink). Tất cả trên network `de_shared`.

## 0. Yêu cầu
- Docker + Compose v2+. ~10–12 GB RAM trống (Spark cluster + Kafka + Flink + MinIO + Postgres). Đĩa ~5 GB ảnh.
- Python 3.10+ cho generator & dbt.

## 1. Build & khởi động
```bash
cd thang-03/docker
cp .env.example .env
docker build -t de-spark:3.5.8 .            # Spark + Iceberg + Kafka jar (superset của Tháng 2)
docker build -t de-flink:1.20.4 ./flink     # Flink + PyFlink + Kafka connector
docker compose up -d
docker compose ps                            # tất cả running/healthy
```

## 2. Cổng host
| Service | Vai trò | Host | Trong network |
|---|---|---|---|
| Postgres | Warehouse + Iceberg JDBC catalog | `localhost:5432` | `postgres:5432` |
| pgAdmin | GUI SQL | http://localhost:5050 | — |
| MinIO API / Console | Data Lake (S3) | `localhost:9000` / `:9001` | `minio:9000` |
| Spark Master UI / RPC | | http://localhost:8090 / `:7077` | `spark://spark-master:7077` |
| **Kafka** | Streaming bus | `localhost:9094` (host) | `kafka:9092` (in-net) |
| **Flink UI** | | http://localhost:8089 | `flink-jobmanager:8081` |

## 3. Iceberg (Tuần 9) — JDBC catalog + S3FileIO
Cấu hình SparkSession đã verify (catalog `lakehouse`, metadata trong Postgres, dữ liệu trên MinIO):
```python
.config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
.config("spark.sql.catalog.lakehouse","org.apache.iceberg.spark.SparkCatalog")
.config("spark.sql.catalog.lakehouse.type","jdbc")
.config("spark.sql.catalog.lakehouse.uri","jdbc:postgresql://postgres:5432/dwh")
.config("spark.sql.catalog.lakehouse.jdbc.user","deuser")
.config("spark.sql.catalog.lakehouse.jdbc.password","depass")
.config("spark.sql.catalog.lakehouse.warehouse","s3://warehouse/iceberg")
.config("spark.sql.catalog.lakehouse.io-impl","org.apache.iceberg.aws.s3.S3FileIO")
.config("spark.sql.catalog.lakehouse.s3.endpoint","http://minio:9000")
.config("spark.sql.catalog.lakehouse.s3.path-style-access","true")
.config("spark.sql.catalog.lakehouse.s3.access-key-id","minioadmin")
.config("spark.sql.catalog.lakehouse.s3.secret-access-key","minioadmin")
.config("spark.sql.catalog.lakehouse.client.region","us-east-1")
.config("spark.sql.defaultCatalog","lakehouse")
```
Chạy smoke test: `docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/iceberg_test.py`

## 4. Kafka (Tuần 10)
```bash
# tạo topic
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --topic events --partitions 1 --replication-factor 1
# produce/consume console
docker compose exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic events
docker compose exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic events --from-beginning
```
**Quy tắc địa chỉ Kafka:** trong network → `kafka:9092`; từ host → `localhost:9094`. (bootstrap phải khớp advertised listener theo nơi client chạy.)

## 5. Spark Streaming + Kafka / Flink
- Spark: submit trong container master; connector `spark-sql-kafka-0-10` đã bake. Checkpoint để ở `/opt/spark/checkpoints` (volume local, **KHÔNG** để trên s3a — rename không atomic).
- Flink (PyFlink): `docker compose exec flink-jobmanager flink run -py /opt/flink/jobs/<job>.py`. Connector Kafka đã bake trong `de-flink`.

## 6. dbt (Tuần 12)
Xem `../dbt-ecommerce/README.md`. **Pin dbt 1.9** (bản không pin kéo dbt Fusion 2.0-alpha, chưa hỗ trợ Postgres).

## 7. Xử lý sự cố (các lỗi đã gặp khi build/verify)
| Triệu chứng | Khắc phục |
|---|---|
| `bind host port 9001 ... in use` | Cổng host bị chiếm → đổi map `"9011:9001"` trong compose hoặc tắt tiến trình chiếm |
| Build `de-flink` lỗi `no such option: --break-system-packages` | pip cũ trong ảnh flink → bỏ flag đó (Dockerfile đã sửa) |
| `de-flink` apt "are you root?" | Ảnh flink chạy non-root → Dockerfile có `USER root` trước apt (đã có) |
| Iceberg `NoClassDefFound ...awssdk...S3Exception` | Thiếu `iceberg-aws-bundle` (SDK v2) → đã bake; đừng tưởng aws-sdk v1 thay được |
| Iceberg lỗi parse `MERGE/VERSION AS OF` | Thiếu `spark.sql.extensions` → đã có trong config §3 |
| dbt `dbt1005 postgres not supported by Fusion` | Cài nhầm dbt 2.0-alpha → `pip install -r requirements.txt` (pin 1.9) |
| pgAdmin restart "not a valid email" | Dùng domain hợp lệ (compose đã đặt `admin@example.com`) |

## ✅ Đã kiểm chứng (máy biên soạn, 2026-06)
- Build `de-spark:3.5.8` (superset: +Iceberg 1.10.2 +Kafka connector) & `de-flink:1.20.4` (PyFlink + Kafka connector) OK.
- **Iceberg:** CREATE/INSERT/**MERGE upsert**/**time-travel** (2 snapshot) trên JDBC catalog (Postgres) + S3FileIO (MinIO) — PASS.
- **Kafka + Spark Structured Streaming:** đọc 5 message, windowed agg đúng (u1:2/40, u2:2/70, u3:1/40) — PASS.
- **PyFlink + Kafka:** Table API TUMBLE event-time window, in `+I[...]` ra TaskManager — PASS.
- **dbt 1.9:** `dbt run` (3 view + 1 table mart) + `dbt test` PASS 10/10; mart loại đúng đơn cancelled.
