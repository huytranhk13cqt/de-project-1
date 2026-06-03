# ⭐ Thiết lập hạ tầng Tháng 2 — Spark cluster + MinIO + Postgres

> Toàn bộ cấu hình dưới đây **đã được kiểm chứng chạy thật** (build ảnh, dựng cụm, chạy job đọc/ghi MinIO + Postgres thành công). Xem mục "Đã kiểm chứng" ở cuối.

Tháng 2 nâng cấp hạ tầng Tháng 1 thêm **cụm Spark standalone (1 master + 2 worker)**. Tất cả service nằm trên MỘT network `de_shared` để Airflow (Astro, Tuần 8) gắn vào được.

## 0. Yêu cầu
- Docker + Docker Compose v2+ (bản này verify trên Docker 29 / Compose v5).
- ~8 GB RAM trống (cụm Spark + MinIO + Postgres). Đĩa ~3 GB cho ảnh Spark.
- Python 3.10+ (cho generator dữ liệu).

## 1. Vì sao các lựa chọn này (đừng đổi tùy tiện)
| Quyết định | Lựa chọn | Lý do |
|---|---|---|
| Ảnh Spark | **`apache/spark:3.5.8`** (chính chủ) + jar tự bake | **`bitnami/spark` đã bị Broadcom gỡ khỏi Docker Hub miễn phí (2025)** — mọi compose cũ dùng bitnami sẽ `ErrImagePull` |
| Phiên bản | **Spark 3.5.8** (không 4.x) | Java 11/17, AWS SDK **v1** (đa số tài liệu MinIO theo v1), ANSI tắt mặc định, LTS tới 11/2027 |
| Jar S3A | `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` | **PHẢI khớp Hadoop 3.3.4** mà Spark 3.5.8 đóng gói — lệch phiên bản → `NoSuchMethodError` |
| JDBC | `postgresql:42.7.4` | driver Postgres |

## 2. Khởi động (đúng trình tự)
```bash
cd thang-02/docker
cp .env.example .env
docker build -t de-spark:3.5.8 .      # build ảnh Spark tùy biến (lần đầu ~vài phút)
docker compose up -d                  # dựng postgres + minio + pgadmin + spark master/2 worker
docker compose ps                     # tất cả phải "running"/"healthy"
```
Mở **http://localhost:8090** → Spark Master UI phải hiển thị **2 worker ALIVE**.

## 3. Bản đồ cổng (host)
| Service | Vai trò | Host | Trong network |
|---|---|---|---|
| Postgres | Warehouse `dwh` | `localhost:5432` | `postgres:5432` |
| pgAdmin | GUI SQL | http://localhost:5050 | — |
| MinIO API | Data Lake (S3) | `localhost:9000` | `minio:9000` |
| MinIO Console | Xem file | http://localhost:9001 | — |
| **Spark Master UI** | Theo dõi job | **http://localhost:8090** | — |
| Spark Master RPC | submit/đăng ký | `localhost:7077` | `spark://spark-master:7077` |
| Spark Worker UI | | 8081, 8082 | — |

> ⚠️ **Spark Master UI ở 8090, KHÔNG phải 8080** — để tránh đụng Airflow UI (8080) của Astro ở Tuần 8.
> Đăng nhập: Postgres `deuser/depass`, pgAdmin `admin@example.com/admin`, MinIO `minioadmin/minioadmin`.

## 4. Nạp dữ liệu vào Data Lake (MinIO)
```bash
# Sinh dữ liệu lớn (1 lần) — xem thang-02/datasets/
cd ../datasets && python generate_big_data.py && cd ../docker
# Upload 4 CSV lên bucket raw/ bằng mc (mạng de_shared):
docker run --rm --network de_shared -v "$(pwd)/../datasets/output:/data:ro" --entrypoint sh minio/mc -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin && mc cp /data/*.csv local/raw/ && mc ls local/raw/"
```

## 5. Chạy một job Spark (LUÔN submit TRONG container master)
```bash
# Smoke test (kiểm tra cụm + S3A + JDBC):
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/smoke_test.py

# ETL e-commerce thật (đọc raw → silver/gold Parquet → nạp Postgres):
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/etl_ecommerce.py
```
> 🔑 **Vì sao submit TRONG container master?** Standalone + PySpark chỉ chạy **client mode**: driver chạy nơi gọi `spark-submit`, và executor phải kết nối *ngược* về driver. Chạy trong container master ⇒ driver & executor cùng network `de_shared`, phân giải nhau bằng tên service. Chạy driver từ host (`spark://localhost:7077`) sẽ làm executor không gọi ngược về được → job treo.

## 6. Kết nối từ code (tên service, KHÔNG phải localhost — trong network)
- Spark master: `spark://spark-master:7077`
- MinIO (S3A): `fs.s3a.endpoint = http://minio:9000`, `path.style.access = true`, `ssl.enabled = false`
- Postgres (JDBC): `jdbc:postgresql://postgres:5432/dwh`, user `deuser`, pass `depass`, driver `org.postgresql.Driver`
- **Từ host** (DBeaver/trình duyệt): dùng `localhost` + cổng đã map ở §3.

## 7. Vòng đời
```bash
docker compose stop / start          # tạm dừng / chạy lại (giữ dữ liệu)
docker compose down                  # xóa container (volume còn)
docker compose down -v               # ⚠️ xóa cả dữ liệu
docker compose logs -f spark-master  # xem log master
```

## 8. Xử lý sự cố
| Triệu chứng | Nguyên nhân | Khắc phục |
|---|---|---|
| `ErrImagePull bitnami/spark` | Dùng ảnh bitnami (đã bị gỡ 2025) | Dùng `apache/spark` như Dockerfile này |
| `bind host port 9001 address already in use` | Cổng host bị tiến trình khác chiếm | Đổi cổng trái trong compose, vd `"9011:9001"`; hoặc tắt tiến trình đang chiếm |
| pgAdmin restart, log "not a valid email" | pgAdmin 4 v8 từ chối domain `.local` | Dùng email domain hợp lệ (compose này đã đặt `admin@example.com`) |
| `ClassNotFoundException: S3AFileSystem` | Thiếu jar hadoop-aws | Đã bake trong ảnh; nếu dùng ảnh gốc thì thêm `--packages org.apache.hadoop:hadoop-aws:3.3.4 --conf spark.jars.ivy=/tmp/.ivy2` |
| `NoSuchMethodError` khi đọc s3a | Lệch phiên bản hadoop-aws ≠ 3.3.4 | Giữ đúng `hadoop-aws:3.3.4` cho Spark 3.5.x |
| MinIO 403 khi đọc/ghi | Thiếu `path.style.access=true` hoặc sai key | Đặt `path.style.access=true`, `endpoint=http://minio:9000`, đúng key/secret |
| Job Spark treo, executor "Failed to connect to driver" | Chạy driver từ host | Submit TRONG container master (§5) |
| JDBC `overwrite` làm mất index bảng | Mode overwrite mặc định DROP bảng | Thêm `.option("truncate","true")` để chỉ TRUNCATE |

## ✅ Đã kiểm chứng (trên máy biên soạn, 2026-06)
- Build `de-spark:3.5.8` OK (apache/spark 3.5.8 + 3 jar tải từ Maven Central).
- `docker compose up -d`: 6 container chạy, **2 worker đăng ký với master** (mỗi worker 2 core / 2 GiB).
- `smoke_test.py`: ✅ ghi/đọc Parquet trên MinIO (S3A) + ghi/đọc Postgres (JDBC).
- `etl_ecommerce.py` trên dữ liệu thật (1.000.000 đơn / 2.999.770 dòng hàng): đọc raw → broadcast join → ghi Parquet phân vùng → nạp Postgres. Bảng `public.revenue_by_month_category` = **95 dòng, tổng doanh thu completed = 29.614.586.702.600 VND**.
