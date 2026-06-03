# Airflow trên Astro CLI — điều phối Spark (Tuần 8)

> **Trạng thái kiểm chứng (đọc kỹ):** Job PySpark mà DAG này gọi (`include/jobs/etl_ecommerce.py`) **đã được chạy thật và xác minh trên cụm Spark** (xem `../docker/README-setup.md`). Phần *cấu hình Astro/Airflow* dưới đây được dựng **theo đúng tài liệu chính chủ Astronomer/Airflow (đã research, có nguồn)** nhưng **chưa chạy trên máy biên soạn vì chưa cài `astro` CLI**. Khi bạn cài `astro` và `astro dev start`, hãy theo phần "Nếu gặp lỗi" bên dưới — đó là các điểm vướng đã được lường trước.

## 1. Cài Astro CLI
```bash
# macOS/Linux:
curl -sSL https://install.astronomer.io | sudo bash
astro version          # kỳ vọng dòng 1.42.x trở lên (Airflow 3.x)
```

## 2. Kiến trúc tích hợp (vì sao cần override mạng)
```
   ┌─ Astro compose (network: airflow) ─┐        ┌─ Stack khóa học (network: de_shared) ─┐
   │ api-server · scheduler · triggerer │        │ spark-master · spark-worker ×2        │
   │ dag-processor · postgres(metadata) │        │ minio · postgres(dwh) · pgadmin       │
   └───────────────┬────────────────────┘        └───────────────┬───────────────────────┘
                   │   docker-compose.override.yml gắn scheduler/triggerer/...           │
                   └──────────────────  vào CHUNG network de_shared  ───────────────────┘
   SparkSubmitOperator: driver chạy TRONG `scheduler` (client mode) → submit tới spark://spark-master:7077,
   executor trên cụm Spark kết nối ngược về scheduler (cùng network de_shared).
```

## 3. Chạy (đúng trình tự)
```bash
# B1: stack Spark/MinIO/Postgres phải chạy TRƯỚC (nó tạo network de_shared)
cd ../docker && docker build -t de-spark:3.5.8 . && docker compose up -d && cd -

# B2: tránh đụng cổng — Airflow UI mặc định 8080; Postgres metadata của Astro mặc định 5432 (đụng warehouse)
astro config set api-server.port 8080     # giữ Airflow UI ở 8080 (Spark UI đã ở 8090 nên không đụng)
astro config set postgres.port 5435       # ĐỔI Postgres metadata của Astro sang 5435 (warehouse dùng 5432)

# B3: khởi động Astro (tự build Dockerfile: Astro Runtime + Java + Spark client + jar)
astro dev start

# B4: nạp connections (spark_default, postgres_dwh) từ airflow_settings.yaml
astro dev object import
```
Mở **http://localhost:8080** → bật DAG `ecommerce_etl` → Trigger. Theo dõi task `spark_etl` ở Spark UI (http://localhost:8090).

## 4. DAG làm gì
`dags/ecommerce_etl_dag.py`: `start → spark_etl (SparkSubmitOperator) → dq_check (SQLTableCheckOperator)`.
- `spark_etl` gọi `include/jobs/etl_ecommerce.py` trên cụm Spark (đã verify chạy được độc lập).
- `dq_check` xác nhận bảng `public.revenue_by_month_category` có dữ liệu sau ETL.

## 5. Nếu gặp lỗi (các điểm vướng đã lường trước)
| Triệu chứng | Khắc phục |
|---|---|
| `astro dev start` báo cổng 8080/5432 bận | `astro config set api-server.port ...` / `astro config set postgres.port 5435` (B2) |
| Task `spark_etl`: `Connection refused spark-master` | Quên gắn network: đảm bảo stack `de_shared` chạy TRƯỚC, và `docker-compose.override.yml` có `external: true`. Kiểm tra: `docker exec <project>_scheduler nc -zv spark-master 7077` |
| Executor: `Failed to connect to driver` | DAG **đã bật sẵn** `spark.driver.host=scheduler` + `spark.driver.bindAddress=0.0.0.0` (driver trong `scheduler` đa-mạng airflow+de_shared). Nếu vẫn gặp: xác nhận `scheduler` ở chung `de_shared` (`docker exec <scheduler> nc -zv spark-master 7077`) |
| `spark-submit: command not found` | Ảnh chưa có Spark client → `astro dev restart` để rebuild Dockerfile (đã cài Spark 3.5.8) |
| `ClassNotFoundException S3AFileSystem` ở driver | Jar đã bake trong Dockerfile (`$SPARK_HOME/jars`); nếu vẫn lỗi, thêm `packages="org.apache.hadoop:hadoop-aws:3.3.4"` vào SparkSubmitOperator |
| Tên service sai khi gắn network | Astro Runtime 3.x dùng `scheduler/dag-processor/api-server/triggerer` (KHÔNG có `webserver`) |

## 6. Phương án dự phòng (nếu tích hợp SparkSubmitOperator quá khó trên máy bạn)
Đơn giản hơn cho việc học (đánh đổi: kém "chuẩn" hơn): dùng **BashOperator** gọi `spark-submit` *bên trong* container master qua docker exec — cần mount docker socket vào scheduler. Hoặc dùng **Apache Livy + LivyOperator** (chuẩn production, nhưng nặng cho khóa nhập môn). Tuần 8 trình bày SparkSubmitOperator là chính; hai phương án này nêu để bạn biết đường lui.
