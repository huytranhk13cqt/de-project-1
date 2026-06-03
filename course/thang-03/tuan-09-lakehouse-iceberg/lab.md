# Lab Tuần 9 — Xây bảng Iceberg trên cụm Spark + MinIO: CREATE · MERGE · time travel · evolution

> Đi kèm `giao-an.md`. Học lý thuyết tới đâu, mở lab gõ tới đó. **Toàn bộ pattern dưới đây bám sát `iceberg_test.py` đã chạy thật trên cụm** (đã PASS: CREATE hidden partitioning + INSERT + MERGE upsert + time-travel 2 snapshot). Số liệu của bạn sẽ **trùng khớp** vì dùng dữ liệu mẫu cố định: INSERT **3 dòng** → MERGE → **4 dòng**, `bob.status = PAID`, **≥ 2 snapshot**, time-travel snapshot đầu = **3 dòng**.
>
> **Iceberg là kỹ năng "tay": chỉ vào đầu khi bạn tự gõ, submit, và đọc kết quả `.snapshots`.** Đọc không đủ.

## Mục tiêu lab

1. **Bật cụm** Tháng 3 và **chạy smoke test** `iceberg_test.py` để xác nhận hạ tầng Iceberg OK.
2. Tự dựng **SparkSession đầy đủ** (cả khối **S3FileIO** cho Iceberg **lẫn** khối **S3A** cho Parquet thường).
3. Tạo **bảng Iceberg** `lakehouse.db.orders` cho dữ liệu e-commerce với **hidden partitioning** (`days(ts)`); `INSERT` 3 đơn.
4. **MERGE INTO** (upsert): cập nhật một đơn + chèn một đơn mới → đối chiếu **4 dòng**, `bob = PAID`.
5. **Time travel**: đọc dữ liệu **trước/sau MERGE** (`VERSION AS OF`), xem `lakehouse.db.orders.snapshots` & `.history`.
6. **Schema evolution** (`ADD/RENAME COLUMN`) + **partition evolution** (`ADD PARTITION FIELD`).
7. **So sánh** với ghi **Parquet thường** (không ACID) ra `s3a://processed/`.

Cuối lab: tự làm **5 bài tập** (có lời giải `<details>`) và nộp **1 file `.py`** chạy được trên cụm.

**Ước lượng thời gian**: ~10–14h (Chuẩn bị ~1.5h · Bước 1–7 ~7–9h · Bài tập tự làm ~2–3h).

---

## Chuẩn bị

### Bước 0 — Bật cụm Tháng 3 & chạy smoke test Iceberg

```bash
cd thang-03/docker
cp .env.example .env                 # nếu chưa có .env
docker build -t de-spark:3.5.8 .     # nếu chưa build (đã có Iceberg 1.10.2 + iceberg-aws-bundle)
docker compose up -d
docker compose ps                    # postgres + minio + minio-init + spark master/2 worker "running"/"healthy"
```

Mở **http://localhost:8090** → Spark Master UI phải thấy **2 worker ALIVE** (tổng 4 core). Bucket `warehouse` được service `minio-init` tạo sẵn (cùng `raw/ processed/ curated/`).

**Chạy smoke test hạ tầng** (nó tự CREATE/DROP `lakehouse.db.orders`, INSERT, MERGE, time-travel rồi `assert` — phải in `🎉 ICEBERG TEST PASSED`):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/iceberg_test.py
```

> ✅ **Checkpoint 0** — kết thúc bằng `🎉 ICEBERG TEST PASSED — JDBC catalog + S3FileIO(MinIO) + MERGE + time-travel OK.` Nếu lỗi `NoClassDefFound ...S3Exception` (thiếu `iceberg-aws-bundle`) hoặc lỗi parse `MERGE/VERSION AS OF` (thiếu `spark.sql.extensions`) → xem bảng sự cố trong `README-setup.md §7`. Smoke test này chỉ để **xác nhận hạ tầng**; bạn sẽ tự dựng lại bảng từ đầu ở Bước 2.

> ⚠️ **Luôn submit job TRONG container master** (driver phải cùng network `de_shared` với executor). Đừng chạy `spark://localhost:7077` từ host → job treo.

### Bước 1 — Khung file job & SparkSession (HAI khối config)

Tạo file **`thang-03/docker/jobs/lab09.py`**. **Điểm mấu chốt:** SparkSession cần **CẢ HAI** khối config — khối **catalog/S3FileIO** (cho bảng Iceberg) **và** khối **`spark.hadoop.fs.s3a.*`** (cho lệnh ghi Parquet thường ở Bước 7). `iceberg_test.py` chỉ có khối đầu vì nó không ghi Parquet thường.

```python
"""Lab Tuần 9 — Iceberg trên cụm Spark + MinIO: CREATE/INSERT/MERGE/time-travel/evolution + so với Parquet."""
from pyspark.sql import SparkSession

def build_spark():
    return (
        SparkSession.builder.appName("lab09-iceberg")
        # ===== Khối 1: Iceberg catalog `lakehouse` (JDBC Postgres + S3FileIO MinIO) — ĐÃ VERIFY =====
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "jdbc")
        .config("spark.sql.catalog.lakehouse.uri", "jdbc:postgresql://postgres:5432/dwh")
        .config("spark.sql.catalog.lakehouse.jdbc.user", "deuser")
        .config("spark.sql.catalog.lakehouse.jdbc.password", "depass")
        .config("spark.sql.catalog.lakehouse.warehouse", "s3://warehouse/iceberg")
        .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.sql.catalog.lakehouse.s3.access-key-id", "minioadmin")
        .config("spark.sql.catalog.lakehouse.s3.secret-access-key", "minioadmin")
        .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
        .config("spark.sql.defaultCatalog", "lakehouse")
        # ===== Khối 2: S3A — CHO LỆNH GHI PARQUET THƯỜNG Ở BƯỚC 7 (giống Tuần 6) =====
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )

def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    # ... các Bước 2–7 dán vào đây ...
    spark.stop()

if __name__ == "__main__":
    main()
```

Submit:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/lab09.py
```

> 💡 **Mẹo học nhanh:** để gõ tương tác (xem kết quả từng lệnh SQL), mở PySpark shell trong container rồi **dán nguyên hàm `build_spark()`**, gọi `spark.stop()` (đóng session mặc định) rồi `spark = build_spark()`:
> ```bash
> docker compose exec spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077
> ```
> (Session mặc định của shell **chưa** có config Iceberg/S3A; phải tạo lại bằng `build_spark()`.)

---

## Bước 2 — Tạo bảng Iceberg + hidden partitioning + INSERT

Ta dựng lại bảng `lakehouse.db.orders` từ đầu (smoke test đã drop nó, nhưng cứ `DROP IF EXISTS` cho chắc — idempotent).

```python
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.db")
spark.sql("DROP TABLE IF EXISTS lakehouse.db.orders")
spark.sql("""
CREATE TABLE lakehouse.db.orders (
  order_id bigint,
  customer string,
  amount   double,
  status   string,
  ts       timestamp
) USING iceberg
PARTITIONED BY (days(ts))
""")

spark.sql("""INSERT INTO lakehouse.db.orders VALUES
  (1,'alice',100.0,'NEW',TIMESTAMP '2026-06-01 10:00:00'),
  (2,'bob',  50.0,'NEW',TIMESTAMP '2026-06-01 11:30:00'),
  (3,'carol',220.0,'NEW',TIMESTAMP '2026-06-02 09:15:00')""")

cnt_v1 = spark.table("lakehouse.db.orders").count()
print(f"Sau INSERT: {cnt_v1} dòng")
spark.table("lakehouse.db.orders").orderBy("order_id").show(truncate=False)
```

> ✅ **Checkpoint 2** — `Sau INSERT: 3 dòng`, bảng có 3 đơn (alice/bob/carol), tất cả `status=NEW`. `PARTITIONED BY (days(ts))` là **hidden partitioning** — bảng **không** có thêm cột `dt`; phân vùng theo ngày được Iceberg suy ra từ `ts`.

**Xem cách hidden partitioning prune (lọc cột gốc `ts`, không cần biết partition):**

```python
spark.sql("""SELECT * FROM lakehouse.db.orders
             WHERE ts >= TIMESTAMP '2026-06-02 00:00:00'""").show(truncate=False)
```

> ✅ **Checkpoint 2b** — trả **1 dòng** (carol, ngày 06-02). Bạn lọc trên **`ts`** (cột gốc), Iceberg tự ánh xạ sang phân vùng `days(ts)` và bỏ qua thư mục ngày 06-01 — **không** phải viết `WHERE dt = ...` như Hive.

---

## Bước 3 — MERGE INTO (upsert: cập nhật đơn + thêm đơn)

Tình huống e-commerce kinh điển: đơn của **bob** vừa thanh toán (`amount 50→75`, `status NEW→PAID`), và có **đơn mới** của **dave**. MERGE làm cả hai trong **một transaction**.

```python
spark.sql("""CREATE OR REPLACE TEMP VIEW staging AS SELECT * FROM VALUES
  (2,'bob', 75.0,'PAID',TIMESTAMP '2026-06-01 11:30:00'),
  (4,'dave',300.0,'NEW', TIMESTAMP '2026-06-03 14:00:00') AS s(order_id,customer,amount,status,ts)""")

spark.sql("""
MERGE INTO lakehouse.db.orders t
USING staging s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

cnt_v2 = spark.table("lakehouse.db.orders").count()
bob = spark.sql("SELECT status, amount FROM lakehouse.db.orders WHERE order_id = 2").first()
print(f"Sau MERGE: {cnt_v2} dòng | bob.status={bob['status']} amount={bob['amount']}")
spark.table("lakehouse.db.orders").orderBy("order_id").show(truncate=False)
```

> ✅ **Checkpoint 3 (BẮT BUỘC khớp)** — `Sau MERGE: 4 dòng | bob.status=PAID amount=75.0`. Bảng có 4 đơn: alice(NEW), **bob(PAID,75)**, carol(NEW), **dave(NEW,300)**. `WHEN MATCHED` cập nhật bob; `WHEN NOT MATCHED` chèn dave. Đây chính là `MERGE` SQL của Tháng 1, nay chạy trên data lake **atomic** (không như ghi đè Parquet thủ công).

---

## Bước 4 — Time travel: đọc dữ liệu trước/sau MERGE

Sau INSERT (snapshot #1) và MERGE (snapshot #2), bảng có **≥ 2 snapshot**. Ta xem lịch sử rồi đọc lại snapshot **trước MERGE**.

### 4.1 Bảng metadata `.snapshots` và `.history`

```python
print("=== .snapshots ===")
spark.sql("""SELECT snapshot_id, committed_at, operation
             FROM lakehouse.db.orders.snapshots ORDER BY committed_at""").show(truncate=False)

print("=== .history ===")
spark.sql("SELECT * FROM lakehouse.db.orders.history").show(truncate=False)
```

> ✅ **Checkpoint 4.1** — `.snapshots` có **≥ 2 dòng**: dòng đầu `operation=append` (INSERT), dòng sau `operation=overwrite` (MERGE). `.history` cho dòng thời gian `made_current_at` + `snapshot_id`. Đây là **bảng metadata ảo** Iceberg sinh ra, truy vấn như bảng thường.

### 4.2 Đọc lại snapshot đầu tiên (trước MERGE) — `VERSION AS OF`

```python
snaps = spark.sql("""SELECT snapshot_id, committed_at
                     FROM lakehouse.db.orders.snapshots ORDER BY committed_at""").collect()
first_id = snaps[0]["snapshot_id"]
first_ts = snaps[0]["committed_at"]

# Cách chính (chắc chắn): VERSION AS OF <snapshot_id>
n_before = spark.sql(f"SELECT count(*) AS c FROM lakehouse.db.orders VERSION AS OF {first_id}").first()["c"]
print(f"VERSION AS OF {first_id} → {n_before} dòng (kỳ vọng 3 — trước MERGE)")

# Cách tương đương dạng API (như iceberg_test.py)
old_df = spark.read.format("iceberg").option("snapshot-id", first_id).load("lakehouse.db.orders")
print("snapshot-id option →", old_df.count(), "dòng")
old_df.orderBy("order_id").show(truncate=False)   # bob vẫn NEW/50.0, CHƯA có dave

# TIMESTAMP AS OF: dùng committed_at của snapshot #1 (KHÔNG hardcode mốc tùy ý)
n_ts = spark.sql(f"SELECT count(*) AS c FROM lakehouse.db.orders TIMESTAMP AS OF '{first_ts}'").first()["c"]
print(f"TIMESTAMP AS OF '{first_ts}' → {n_ts} dòng (kỳ vọng 3)")
```

> ✅ **Checkpoint 4.2** — cả ba cách trả **3 dòng** (trạng thái **trước MERGE**: bob vẫn `NEW`/50.0, **chưa** có dave). So với bảng hiện tại (4 dòng) → bạn vừa "**du hành thời gian**" về quá khứ.
> ⚠️ **Vì sao lấy `committed_at` cho `TIMESTAMP AS OF` thay vì hardcode?** Hai snapshot commit cách nhau vài **mili-giây**; một mốc thời gian tùy ý dễ rơi vào **giữa** hai commit (trả sai snapshot, hoặc lỗi "no snapshot before timestamp"). Lấy đúng `committed_at` của snapshot #1 → trả đúng snapshot #1. Để demo "trước MERGE", **`VERSION AS OF <id>`** là cách rõ ràng & an toàn nhất.

---

## Bước 5 — Schema evolution (ADD / RENAME COLUMN)

Nghiệp vụ đổi: cần thêm cột **`channel`** (kênh đặt hàng) và đổi tên `customer` → `customer_name`. Iceberg làm an toàn nhờ **cột-ID**.

```python
spark.sql("ALTER TABLE lakehouse.db.orders ADD COLUMNS (channel string)")
spark.sql("ALTER TABLE lakehouse.db.orders RENAME COLUMN customer TO customer_name")

spark.sql("DESCRIBE TABLE lakehouse.db.orders").show(truncate=False)
spark.table("lakehouse.db.orders").orderBy("order_id").show(truncate=False)
```

> ✅ **Checkpoint 5** — `DESCRIBE` cho thấy cột mới `channel` và cột đã đổi tên `customer_name` (không còn `customer`). Dữ liệu **cũ KHÔNG ghi lại**: cột `channel` trên 4 dòng cũ = **null** (đúng kỳ vọng), và `customer_name` vẫn giữ alice/bob/carol/dave. **Vì sao an toàn?** Mỗi cột có **ID nội bộ cố định**; `RENAME` chỉ đổi nhãn, ID giữ nguyên → file cũ (lưu theo ID) map đúng, không hỏng.

> 💡 (Tùy chọn) Ghi một đơn mới **có** `channel` để thấy cột mới hoạt động:
> ```python
> spark.sql("""INSERT INTO lakehouse.db.orders VALUES
>   (5,'erin',80.0,'NEW',TIMESTAMP '2026-06-03 16:00:00','mobile')""")
> ```
> (Lưu ý: sau RENAME, thứ tự cột là `order_id, customer_name, amount, status, ts, channel`.)

---

## Bước 6 — Partition evolution (ADD PARTITION FIELD)

Giả sử dữ liệu tăng mạnh, muốn phân vùng **mịn hơn theo giờ**. Iceberg đổi **partition spec** mà **không** ghi lại dữ liệu cũ.

```python
spark.sql("ALTER TABLE lakehouse.db.orders ADD PARTITION FIELD hours(ts)")

# Xem partition spec hiện hành + các transform của bảng
spark.sql("SELECT * FROM lakehouse.db.orders.partitions").show(truncate=False)
```

> ✅ **Checkpoint 6** — lệnh chạy **không lỗi** (cú pháp `ADD PARTITION FIELD` parse được nhờ `spark.sql.extensions`). Bảng `.partitions` cho thấy các partition hiện có. **File cũ giữ spec `days(ts)`, file ghi mới sẽ theo `hours(ts)`** — Iceberg theo dõi từng file thuộc spec nào. **Không một byte dữ liệu cũ nào bị rewrite** (trái ngược Hive: đổi partition = ghi lại toàn bảng).

---

## Bước 7 — So sánh với Parquet thường (không ACID)

Để **thấy** giá trị Iceberg, ghi cùng dữ liệu ra **Parquet thường** (qua **S3A** — đây là lý do SparkSession cần khối `spark.hadoop.fs.s3a.*` ở Bước 1).

```python
df = spark.table("lakehouse.db.orders")
df.write.mode("overwrite").parquet("s3a://processed/orders_plain_parquet/")
print("Đã ghi Parquet thường ra s3a://processed/orders_plain_parquet/")

back = spark.read.parquet("s3a://processed/orders_plain_parquet/")
print("Đọc lại Parquet thường:", back.count(), "dòng")   # = số dòng hiện tại
```

Kiểm tra trên lake:

```bash
docker run --rm --network de_shared --entrypoint sh minio/mc -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin && \
   echo '--- ICEBERG (có metadata + data) ---' && mc ls -r local/warehouse/iceberg/db/orders/ | head && \
   echo '--- PARQUET THƯỜNG (chỉ file part) ---' && mc ls local/processed/orders_plain_parquet/"
```

> ✅ **Checkpoint 7** — đọc lại Parquet thường ra đúng số dòng hiện tại. Quan sát khác biệt trên lake: thư mục Iceberg `warehouse/iceberg/db/orders/` có **`metadata/` (snapshots, manifest .avro/.json)** *và* **`data/` (*.parquet)**; còn `processed/orders_plain_parquet/` **chỉ có file `part-*.parquet` + `_SUCCESS`** — **không có lớp metadata** nào.
>
> ⚠️ **Nếu bước này lỗi `403` / không tìm thấy bucket** → SparkSession của bạn **thiếu khối `spark.hadoop.fs.s3a.*`** (Bước 1, Khối 2). Iceberg ghi qua **S3FileIO**, nhưng `df.write.parquet("s3a://…")` đi qua **S3A** — cần khối config riêng.

**Đối chiếu khái niệm (điền vào hiểu biết, không cần code):**

| Nhu cầu | Parquet thường | Iceberg (bạn vừa làm) |
|---|---|---|
| Cập nhật bob | Đọc → sửa → ghi đè cả thư mục (không atomic) | **Bước 3** `MERGE INTO` — 1 commit atomic |
| Xem dữ liệu trước khi sửa | Không thể (đã mất bản cũ) | **Bước 4** `VERSION AS OF` → 3 dòng |
| Thêm cột `channel` | Tự lo tương thích file cũ–mới | **Bước 5** `ADD COLUMNS` — file cũ → null |
| Đổi phân vùng | Rewrite toàn bộ | **Bước 6** `ADD PARTITION FIELD` — không rewrite |

---

## Bài tập tự làm

> Tự viết trước, chạy, rồi mới mở "Lời giải gợi ý". Lưu mọi lời giải vào file nộp (xem §Nộp gì).

**BT1.** Đọc bảng `.snapshots`, in ra **số snapshot** hiện tại và **kích thước thay đổi** mỗi lần ghi. *(Gợi ý: cột `summary` là map; thử `summary['added-records']`, `summary['deleted-records']`.)*

<details><summary>Lời giải gợi ý</summary>

```python
snaps = spark.sql("""
  SELECT snapshot_id, operation,
         summary['added-records']   AS added,
         summary['deleted-records'] AS deleted
  FROM lakehouse.db.orders.snapshots ORDER BY committed_at""")
snaps.show(truncate=False)
print("Số snapshot:", snaps.count())
```
*Kỳ vọng:* `append` (added=3) rồi `overwrite` (MERGE ghi lại file partition của bob → có added/deleted). Số snapshot **≥ 2** (sẽ là 3+ nếu bạn đã làm INSERT tùy chọn ở Bước 5). Con số added/deleted của MERGE phụ thuộc cách Iceberg ghi lại file, miễn hiểu **mỗi dòng = một lần ghi**.
</details>

**BT2.** Dùng **MERGE** có nhánh **DELETE**: nếu staging báo một đơn `status='CANCELLED'` thì **xóa** đơn đó khỏi bảng (thay vì update). Hủy đơn của **carol** (order_id=3).

<details><summary>Lời giải gợi ý</summary>

```python
spark.sql("""CREATE OR REPLACE TEMP VIEW cancel_stg AS SELECT * FROM VALUES
  (3,'carol',0.0,'CANCELLED',TIMESTAMP '2026-06-02 09:15:00') AS s(order_id,customer_name,amount,status,ts)""")
spark.sql("""
MERGE INTO lakehouse.db.orders t USING cancel_stg s ON t.order_id = s.order_id
WHEN MATCHED AND s.status = 'CANCELLED' THEN DELETE
""")
print("Sau MERGE-DELETE:", spark.table("lakehouse.db.orders").count(), "dòng")
spark.sql("SELECT * FROM lakehouse.db.orders WHERE order_id = 3").show()   # rỗng
```
*Kỳ vọng:* carol bị **xóa**; số dòng giảm 1. Tạo thêm **một snapshot mới** (operation `delete`/`overwrite`). Sau đó bạn vẫn **time-travel** về trước khi xóa được — đó là sức mạnh của Iceberg.
*(Lưu ý: staging dùng cột `customer_name` vì Bước 5 đã rename.)*
</details>

**BT3.** Sau BT2, dùng **time travel** so sánh số dòng **trước và sau** khi xóa carol: lấy snapshot ngay **trước** lần delete và đếm.

<details><summary>Lời giải gợi ý</summary>

```python
snaps = spark.sql("SELECT snapshot_id, committed_at, operation FROM lakehouse.db.orders.snapshots ORDER BY committed_at").collect()
before_delete_id = snaps[-2]["snapshot_id"]   # snapshot kề trước snapshot mới nhất (delete)
now_id           = snaps[-1]["snapshot_id"]
n_before = spark.sql(f"SELECT count(*) c FROM lakehouse.db.orders VERSION AS OF {before_delete_id}").first()["c"]
n_now    = spark.sql(f"SELECT count(*) c FROM lakehouse.db.orders VERSION AS OF {now_id}").first()["c"]
print(f"trước delete = {n_before} dòng | sau delete = {n_now} dòng")
```
*Kỳ vọng:* `trước delete` nhiều hơn `sau delete` đúng **1 dòng** (carol). Minh họa time-travel để **audit** một thao tác xóa.
</details>

**BT4.** Tạo bảng Iceberg **thứ hai** `lakehouse.db.order_items` (order_item_id, order_id, product, qty, price) phân vùng `bucket(4, order_id)`, INSERT vài dòng, rồi **JOIN** với `lakehouse.db.orders` để tính doanh thu mỗi đơn. *(Gợi ý: `bucket(N, col)` là transform hash — hợp cho khóa high-cardinality như `order_id`.)*

<details><summary>Lời giải gợi ý</summary>

```python
spark.sql("DROP TABLE IF EXISTS lakehouse.db.order_items")
spark.sql("""CREATE TABLE lakehouse.db.order_items (
  order_item_id bigint, order_id bigint, product string, qty int, price double
) USING iceberg PARTITIONED BY (bucket(4, order_id))""")
spark.sql("""INSERT INTO lakehouse.db.order_items VALUES
  (1,1,'Phone',1,100.0),(2,1,'Case',2,10.0),(3,2,'Book',3,25.0),(4,4,'Laptop',1,300.0)""")

rev = spark.sql("""
  SELECT o.order_id, o.customer_name, ROUND(SUM(i.qty * i.price), 2) AS revenue
  FROM lakehouse.db.orders o
  JOIN lakehouse.db.order_items i ON o.order_id = i.order_id
  GROUP BY o.order_id, o.customer_name ORDER BY o.order_id""")
rev.show(truncate=False)
```
*Kỳ vọng:* doanh thu mỗi đơn (vd order 1 = 1×100 + 2×10 = **120**). `bucket(4, order_id)` phân vùng theo **hash** order_id thành 4 bucket — tránh small-files khi khóa high-cardinality (khác `days(ts)` cho cột thời gian). *(Số đơn join được phụ thuộc bạn đã làm BT2 chưa — nếu carol bị xóa thì order 3 không có bên `orders`.)*
</details>

**BT5.** *(Thử thách)* Ghi bảng `lakehouse.db.orders` hiện tại ra **Parquet thường** `s3a://processed/orders_snapshot_now/`, rồi **đọc lại**. Giải thích trong comment: nếu sau đó bạn `MERGE` thêm vào bảng **Iceberg**, thì file Parquet vừa ghi có **tự cập nhật** không? Vì sao?

<details><summary>Lời giải gợi ý</summary>

```python
spark.table("lakehouse.db.orders").write.mode("overwrite").parquet("s3a://processed/orders_snapshot_now/")
back = spark.read.parquet("s3a://processed/orders_snapshot_now/")
print("Parquet thường:", back.count(), "dòng")
# Giải thích: KHÔNG. Parquet thường chỉ là 'ảnh chụp tĩnh' các file part tại thời điểm ghi —
# không có lớp metadata/transaction. MERGE vào bảng Iceberg tạo snapshot MỚI trong metadata Iceberg,
# hoàn toàn KHÔNG đụng tới thư mục Parquet đã ghi. Muốn cập nhật phải GHI ĐÈ lại (đọc-sửa-ghi thủ công).
# Đây chính là khác biệt cốt lõi: Iceberg = bảng sống (có transaction), Parquet thường = ảnh chụp chết.
```
*Kỳ vọng:* hiểu rằng Parquet thường **không** liên kết với bảng Iceberg; nó là bản sao tĩnh. Mọi ACID/MERGE/time-travel chỉ tồn tại ở **lớp table format**, không ở file Parquet trần.
</details>

---

## Nộp gì

- **1 file `lab09.py`** đặt trong `thang-03/docker/jobs/`, gồm:
  1. Hàm `build_spark()` với **đủ HAI khối config** (Iceberg/S3FileIO + S3A) — Bước 1.
  2. Bước 2–7 chạy được (CREATE+INSERT, MERGE, time-travel, schema evolution, partition evolution, so sánh Parquet).
  3. Lời giải đầy đủ **5 bài tập** (BT1–BT5), mỗi bài có comment `# BTx: <đề bài>` phía trên.
- File phải **chạy trọn từ đầu đến cuối** trên cụm:
  ```bash
  docker compose exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 /opt/spark/jobs/lab09.py
  ```
- (Khuyến khích) ghi chú ngắn trả lời: *"Vì sao job cần CẢ khối S3FileIO lẫn S3A?"* và *"Time travel khác gì so với việc tự backup Parquet mỗi ngày?"*

> ✅ **Tiêu chí đạt:** (1) job chạy không lỗi trên cụm; (2) **INSERT 3 dòng → MERGE 4 dòng**, `bob.status=PAID`; (3) `.snapshots` có **≥ 2 dòng**, time-travel snapshot đầu = **3 dòng**; (4) `ADD/RENAME COLUMN` + `ADD PARTITION FIELD` chạy được, cột `channel` cũ = null; (5) ghi & đọc lại được **Parquet thường** ra `s3a://processed/` (chứng tỏ khối S3A có hiệu lực) và **chỉ rõ** Parquet thường không có lớp metadata.

## Ước lượng thời gian

| Bước | Nội dung | Thời gian |
|---|---|---|
| Chuẩn bị | Bật cụm, chạy smoke test, khung file + 2 khối config | ~1.5h |
| Bước 2 | CREATE hidden partitioning + INSERT + prune theo `ts` | ~1.5h |
| Bước 3 | MERGE INTO upsert (bob PAID, +dave) | ~1.5h |
| Bước 4 | Time travel: `.snapshots`/`.history` + `VERSION/TIMESTAMP AS OF` | ~2h |
| Bước 5 | Schema evolution (ADD/RENAME COLUMN) | ~1h |
| Bước 6 | Partition evolution (ADD PARTITION FIELD) | ~1h |
| Bước 7 | So sánh Parquet thường (S3A) + xem lake bằng `mc` | ~1.5h |
| Bài tập | 5 bài + đối chiếu lời giải | ~2–3h |
