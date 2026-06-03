# Lab Tuần 6 — Spark cho DE: từ raw CSV trên MinIO → Parquet phân vùng

> Đi kèm `giao-an.md`. Học lý thuyết tới đâu, mở lab gõ tới đó. **Toàn bộ pipeline dưới đây bám sát `etl_ecommerce.py` đã chạy thật trên cụm** — số liệu của bạn sẽ **trùng khớp** (seed 42): tổng doanh thu `completed` = **29.614.586.702.600 VND**, bảng gold tháng × category = **95 dòng**.
>
> **Spark là kỹ năng "tay": chỉ vào đầu khi bạn tự gõ, submit, và đọc Spark UI.** Đọc không đủ.

## Mục tiêu lab

1. Đọc **3 bảng** raw từ `s3a://raw/`, **join** `order_items + orders + products`, tính `revenue`.
2. Lọc `completed`, **gom nhóm** theo `category` và theo `order_month` — **đối chiếu** tổng **29.614.586.702.600 VND** và **95 dòng** tháng × category.
3. **Broadcast** `products`, **nhìn** khác biệt trong `.explain()` / Spark UI.
4. **Ghi** kết quả ra `s3a://processed/...` dạng **Parquet `partitionBy("order_month")`**.
5. **Window**: top-3 sản phẩm theo doanh thu mỗi category; doanh thu **lũy kế** theo tháng.
6. So sánh **`repartition` vs `coalesce`**.

Cuối lab: tự làm **5 bài tập** (có lời giải `<details>`) và nộp **1 file `.py`** chạy được trên cụm.

**Ước lượng thời gian**: ~10–14h (Chuẩn bị ~1h · Bước 1–6 ~7–9h · Bài tập tự làm ~2–3h).

---

## Chuẩn bị

### Bước 0 — Bật cụm & xác nhận dữ liệu trên lake

```bash
cd thang-02/docker
docker compose up -d                  # postgres + minio + pgadmin + spark master/2 worker
docker compose ps                     # tất cả "running"/"healthy"
```

Mở **http://localhost:8090** → Spark Master UI phải thấy **2 worker ALIVE** (mỗi worker 2 core → tổng **4 core**).

Xác nhận 4 CSV đã có trên bucket `raw/` (nếu chưa, xem `README-setup.md` §4 để sinh & upload bằng `mc`):

```bash
docker run --rm --network de_shared --entrypoint sh minio/mc -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin && mc ls local/raw/"
# Kỳ vọng: customers.csv  products.csv  orders.csv  order_items.csv
```

> ⚠️ **Lab này submit job TRONG container master** (driver phải cùng network `de_shared` với executor — xem `README-setup.md` §5). Đừng chạy `spark://localhost:7077` từ host → job sẽ treo.

### Bước 1 — Khung file job & SparkSession (chép đúng config S3A)

Tạo file **`thang-02/docker/jobs/lab06.py`** với khung sau. **Khối config S3A phải y hệt** (đã verify):

```python
"""Lab Tuần 6 — DataFrame/SQL, Parquet, broadcast, window trên dữ liệu thật ở MinIO."""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import broadcast
from pyspark.sql.window import Window

def build_spark():
    return (
        SparkSession.builder.appName("lab06-spark-de")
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
    # ... các Bước 2–6 dán vào đây ...
    spark.stop()

if __name__ == "__main__":
    main()
```

Submit (chạy bất cứ lúc nào để kiểm tra; nhường tài nguyên bằng `spark.cores.max=1` nếu cần):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/lab06.py
```

> 💡 **Mẹo học nhanh:** thay vì submit lại mỗi lần, mở **PySpark shell** trong container để gõ tương tác:
> ```bash
> docker compose exec spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077
> ```
> rồi dán khối config + lệnh. (Trong shell, biến `spark` đã có sẵn — nhưng nó **chưa** có config S3A; hãy `spark.stop()` rồi tạo lại bằng `build_spark()`, hoặc đặt config qua `--conf`.)

---

## Bước 2 — Đọc 3 bảng, JOIN, tính `revenue`

### 2.1 Đọc raw CSV

```python
orders   = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/orders.csv")
items    = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/order_items.csv")
products = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/products.csv")

print(f"orders={orders.count():,}  items={items.count():,}  products={products.count():,}")
```

> ✅ **Checkpoint 2.1** — phải in ra **`orders=1,000,000  items=2,999,770  products=5,000`**. (Đây là số dòng raw, đã verify.)

### 2.2 Tính `revenue` TRƯỚC khi join (tránh đụng `unit_price`)

```python
items = items.withColumn(
    "revenue",
    F.col("quantity") * F.col("unit_price") * (1 - F.col("discount"))   # dùng unit_price của order_items
)
```

> ⚠️ **Vì sao tính trước?** `products` cũng có cột `unit_price` (giá niêm yết). Doanh thu phải dùng `order_items.unit_price` (giá bán tại thời điểm mua). Tính `revenue` **trước** khi join → lúc này chỉ một `unit_price`, không nhập nhằng. Khi join `products`, ta **chỉ lấy** `product_id, category`.

### 2.3 JOIN ba bảng (khóa dạng chuỗi)

```python
fact = (items
    .join(orders.select("order_id", "order_date", "order_status"), "order_id", "inner")
    .join(products.select("product_id", "category"), "product_id", "inner"))

fact.select("order_id", "product_id", "category", "quantity", "revenue", "order_status").show(5)
```

> ✅ **Checkpoint 2.3** — `fact` có các cột `order_id, product_id, quantity, unit_price, discount, revenue, order_date, order_status, category` và **chỉ một** cột `order_id`/`product_id` (nhờ join bằng chuỗi `"order_id"`/`"product_id"`). Nếu thấy lỗi *ambiguous column* → bạn đã lỡ join bằng `==`; sửa lại thành khóa chuỗi.

---

## Bước 3 — Lọc `completed`, gom nhóm & đối chiếu số liệu

### 3.1 Lọc + tạo `order_month`

```python
fact = (fact
    .filter(F.col("order_status") == "completed")
    .withColumn("order_month", F.date_format("order_date", "yyyy-MM")))
```

### 3.2 Gom theo `category`

```python
by_cat = (fact.groupBy("category")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue"),
         F.countDistinct("order_id").alias("orders"))
    .orderBy(F.col("revenue").desc()))
by_cat.show()
```

> ✅ **Checkpoint 3.2** — đúng **5 dòng**, mỗi category một dòng: **Electronics, Home, Fashion, Books, Sports**. (Electronics có doanh thu cao nhất do đơn giá lớn.)

### 3.3 Gom theo `order_month × category` — bảng GOLD & đối chiếu

```python
gold = (fact.groupBy("order_month", "category")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue"))
    .orderBy("order_month", "category"))

print(f"Số dòng gold (tháng × category) = {gold.count()}")
tong = gold.agg(F.sum("revenue")).first()[0]
print(f"Tổng doanh thu completed       = {tong:,.0f}")
```

> ✅ **Checkpoint 3.3 (BẮT BUỘC khớp)** —
> - Số dòng gold = **95**  (= **19 tháng** [T6/2023 → T12/2024] × **5 category**)
> - Tổng doanh thu = **29.614.586.702.600**
>
> ⚠️ **Phải tính tổng theo bảng gold như trên** (cộng các `round(sum(revenue))` theo từng nhóm). Nếu bạn `fact.agg(F.sum("revenue"))` thẳng trên ~3 triệu dòng, có thể lệch **vài chục VND + có thập phân** — không phải lỗi, chỉ là thứ tự làm tròn khác.

### 3.4 (Tùy chọn) Cùng kết quả bằng Spark SQL

```python
items.createOrReplaceTempView("order_items")
orders.createOrReplaceTempView("orders")
products.createOrReplaceTempView("products")

gold_sql = spark.sql("""
    SELECT date_format(o.order_date, 'yyyy-MM') AS order_month,
           p.category,
           ROUND(SUM(oi.quantity * oi.unit_price * (1 - oi.discount)), 0) AS revenue
    FROM order_items oi
    JOIN orders   o ON oi.order_id   = o.order_id
    JOIN products p ON oi.product_id = p.product_id
    WHERE o.order_status = 'completed'
    GROUP BY 1, 2
    ORDER BY 1, 2
""")
print(f"gold_sql = {gold_sql.count()} dòng")          # cũng 95
```

> ✅ **Checkpoint 3.4** — `gold_sql` cũng **95 dòng**, tổng cũng **29.614.586.702.600**. Chứng tỏ **DataFrame API và Spark SQL ra cùng kết quả** (cùng kế hoạch Catalyst).

---

## Bước 4 — Broadcast join: nhìn thấy khác biệt

`products` (5.000 dòng) nhỏ hơn ngưỡng 10MB rất nhiều → Spark **vốn đã tự broadcast**. Để **thấy** sự khác biệt, ta **tắt** auto-broadcast rồi so `.explain()`.

```python
# 1) TẮT auto-broadcast → join mặc định = Sort-Merge (shuffle cả hai)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
print("=== KHÔNG broadcast (Sort-Merge) ===")
items.join(products.select("product_id", "category"), "product_id").explain()

# 2) Ép broadcast bằng hint → Broadcast Hash Join (không shuffle bảng lớn)
print("=== CÓ broadcast (Broadcast Hash Join) ===")
items.join(broadcast(products.select("product_id", "category")), "product_id").explain()

# 3) Trả ngưỡng về mặc định 10MB
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)
```

> ✅ **Checkpoint 4** — trong output `.explain()`:
> - Bản (1) chứa **`SortMergeJoin`** và hai node **`Exchange`** (shuffle) ở hai nhánh.
> - Bản (2) chứa **`BroadcastHashJoin`** và một **`BroadcastExchange`** ở nhánh `products` (không shuffle nhánh `items`).
>
> 👀 **Trên Spark UI** (http://localhost:8090 → tab **SQL** sau khi chạy một action như `.count()` cho mỗi cách): join Sort-Merge có **stage shuffle to**; broadcast có **BroadcastExchange nhỏ** + ít stage hơn. Đây chính là lý do broadcast nhanh hơn khi một bên đủ nhỏ.

---

## Bước 5 — Ghi Parquet `partitionBy("order_month")`

```python
# Repartition theo CÙNG cột phân vùng → mỗi thư mục gọn (tránh small-files)
(fact.select("order_id", "product_id", "category", "quantity", "revenue", "order_date", "order_month")
    .repartition("order_month")
    .write.mode("overwrite").partitionBy("order_month")
    .parquet("s3a://processed/fact_sales/"))

# Ghi bảng gold (nhỏ) gộp về 1 file cho gọn
gold.coalesce(1).write.mode("overwrite").parquet("s3a://processed/revenue_by_month_category/")
print("Đã ghi Parquet lên s3a://processed/")
```

Kiểm tra cấu trúc phân vùng đã sinh trên lake:

```bash
docker run --rm --network de_shared --entrypoint sh minio/mc -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin && mc ls local/processed/fact_sales/"
```

> ✅ **Checkpoint 5** — dưới `processed/fact_sales/` có **19 thư mục** `order_month=2023-06/` … `order_month=2024-12/` (mỗi thư mục một/ vài file Parquet + file `_SUCCESS`). Đọc lại không cần `inferSchema`:
> ```python
> back = spark.read.parquet("s3a://processed/fact_sales/")
> back.printSchema()                 # schema được giữ nguyên trong Parquet
> # partition pruning: chỉ đọc 1 thư mục
> back.filter(F.col("order_month") == "2024-12").count()
> ```
> ⚠️ **Vì sao `order_month` mà không `order_id`?** `order_month` chỉ **19 giá trị** (low-cardinality) → 19 thư mục gọn. `order_id` có **1 triệu** giá trị → 1 triệu thư mục file tí hon = small-files thảm họa. **Đừng bao giờ** `partitionBy` cột high-cardinality.

---

## Bước 6 — Window functions

### 6.1 Top-3 sản phẩm theo doanh thu trong MỖI category

```python
prod_rev = (fact.groupBy("category", "product_id")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue")))

w_cat = Window.partitionBy("category").orderBy(F.col("revenue").desc())
top3 = (prod_rev
    .withColumn("rnk", F.row_number().over(w_cat))
    .filter(F.col("rnk") <= 3)
    .orderBy("category", "rnk"))
top3.show(15, truncate=False)
```

> ✅ **Checkpoint 6.1** — đúng **15 dòng** (3 sản phẩm × 5 category), cột `rnk` chạy 1→3 trong mỗi category. (Dùng `row_number` để chắc chắn đúng 3 dòng/nhóm kể cả khi đồng doanh thu.)

### 6.2 Doanh thu lũy kế theo tháng + tăng trưởng so tháng trước

```python
monthly = (fact.groupBy("order_month")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue")))

w_cum = Window.orderBy("order_month").rowsBetween(Window.unboundedPreceding, Window.currentRow)
w_lag = Window.orderBy("order_month")
monthly = (monthly
    .withColumn("revenue_luy_ke", F.sum("revenue").over(w_cum))
    .withColumn("revenue_thang_truoc", F.lag("revenue", 1).over(w_lag))
    .withColumn("tang_truong_pct",
        F.round((F.col("revenue") - F.col("revenue_thang_truoc"))
                / F.col("revenue_thang_truoc") * 100, 1)))
monthly.orderBy("order_month").show(19, truncate=False)
```

> ✅ **Checkpoint 6.2** — **19 dòng** (T6/2023 → T12/2024). Cột `revenue_luy_ke` **tăng dần**, và **giá trị lũy kế ở tháng cuối (2024-12) = 29.614.586.702.600** (đúng tổng toàn kỳ). Tháng đầu (2023-06): `revenue_thang_truoc` và `tang_truong_pct` = **null** (không có tháng trước — đúng).
> ⚠️ **Cảnh báo lành tính:** window chỉ có `orderBy` (không `partitionBy`) in *"Moving all data to a single partition"*. Với **19 dòng** → vô hại (ta muốn lũy kế toàn cục). Trên dữ liệu lớn mới đáng lo.

---

## Bước 7 — `repartition` vs `coalesce` (quan sát)

```python
print("Số partition của fact hiện tại:", fact.rdd.getNumPartitions())

r = fact.repartition(8)        # chia ĐỀU thành 8 (CÓ shuffle)
print("repartition(8) →", r.rdd.getNumPartitions())

c = fact.coalesce(2)           # GỘP giảm xuống 2 (KHÔNG shuffle)
print("coalesce(2)    →", c.rdd.getNumPartitions())
```

> ✅ **Checkpoint 7** — `repartition(8)` cho **8** partition; `coalesce(2)` cho **≤ 2**. Trên Spark UI, job có `repartition` xuất hiện **stage Exchange (shuffle)**; job `coalesce` **không** có shuffle. **Quy tắc:** cần ĐỀU/TĂNG → `repartition`; chỉ cần GIẢM file nhanh → `coalesce`.

---

## Bài tập tự làm

> Tự viết trước, chạy, rồi mới mở "Lời giải gợi ý". Lưu mọi lời giải vào file nộp (xem §Nộp gì). Mọi bài chỉ tính trên đơn **`completed`** trừ khi nói khác.

**BT1.** Đếm số đơn theo **`order_status`** (cả completed/cancelled/returned) — không lọc — bằng `groupBy().agg()`. Tỉ lệ `completed` xấp xỉ bao nhiêu %?

<details><summary>Lời giải gợi ý</summary>

```python
by_status = (orders.groupBy("order_status")
    .agg(F.count("*").alias("so_don"))
    .withColumn("pct", F.round(F.col("so_don") / orders.count() * 100, 1))
    .orderBy(F.col("so_don").desc()))
by_status.show()
```
*Kỳ vọng:* 3 dòng; `completed` ≈ **67%** (sinh theo tỉ lệ `["completed"]*4 + ["cancelled","returned"]`), `cancelled` ≈ `returned` ≈ 16–17% mỗi loại. (Con số % là **xấp xỉ**, không cần khớp chính xác.)
</details>

**BT2.** Dùng **`left` join** kiểm tra **tính toàn vẹn**: có dòng `order_items` nào trỏ tới `product_id` **không tồn tại** trong `products` không? Đếm số dòng mồ côi.

<details><summary>Lời giải gợi ý</summary>

```python
mo_coi = (items.join(products.select("product_id", F.lit(1).alias("ok")), "product_id", "left")
                .filter(F.col("ok").isNull()))
print("Số dòng order_items mồ côi (product không tồn tại):", mo_coi.count())
```
*Kỳ vọng:* **0** — dữ liệu seed sạch, mọi `product_id` đều có trong `products`. (Trên dữ liệu thật, đây là một phép **data quality** kinh điển để bắt FK gãy.)
</details>

**BT3.** Tính **lợi nhuận (profit) theo category** cho đơn `completed`. Lợi nhuận một dòng = `quantity * (unit_price * (1 - discount) - cost)`, với `cost` lấy từ `products`. Sắp giảm dần. *(Gợi ý: lần này phải lấy thêm `cost` từ products; cẩn thận `unit_price` — dùng của `order_items`.)*

<details><summary>Lời giải gợi ý</summary>

```python
# Lấy cost (và category) từ products; revenue đã tính trên order_items.unit_price từ trước
f = (items
    .join(orders.select("order_id", "order_status"), "order_id", "inner")
    .join(products.select("product_id", "category", "cost"), "product_id", "inner")
    .filter(F.col("order_status") == "completed")
    .withColumn("profit", F.col("quantity") * (F.col("unit_price") * (1 - F.col("discount")) - F.col("cost"))))

profit_cat = (f.groupBy("category")
    .agg(F.round(F.sum("profit"), 0).alias("profit"))
    .orderBy(F.col("profit").desc()))
profit_cat.show()
```
*Lưu ý:* `unit_price` trong biểu thức là của `order_items` (giá bán), `cost` là của `products` (giá vốn). Vì ta `select` riêng `cost` từ products (không lấy `products.unit_price`), không có nhập nhằng.
</details>

**BT4.** Với **mỗi category**, tìm **tháng có doanh thu cao nhất** (category, order_month, revenue). *(Gợi ý: window `partitionBy("category").orderBy(revenue desc)` + `row_number()==1`.)*

<details><summary>Lời giải gợi ý</summary>

```python
cm = (fact.groupBy("category", "order_month")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue")))
w = Window.partitionBy("category").orderBy(F.col("revenue").desc())
best = (cm.withColumn("rnk", F.row_number().over(w))
          .filter(F.col("rnk") == 1)
          .select("category", "order_month", "revenue")
          .orderBy("category"))
best.show()
```
*Kỳ vọng:* **5 dòng** (mỗi category đúng 1 tháng đỉnh).
</details>

**BT5.** *(Thử thách)* Ghi bảng `monthly` (Bước 6.2 — có `revenue`, `revenue_luy_ke`, `tang_truong_pct`) ra **`s3a://processed/monthly_revenue/`** dạng Parquet, **gộp về 1 file**. Sau đó **đọc lại** và in `printSchema()` để xác nhận Parquet giữ nguyên kiểu (kể cả cột có null).

<details><summary>Lời giải gợi ý</summary>

```python
(monthly.orderBy("order_month")
    .coalesce(1)                                    # 1 file: bảng nhỏ (19 dòng)
    .write.mode("overwrite")
    .parquet("s3a://processed/monthly_revenue/"))

back = spark.read.parquet("s3a://processed/monthly_revenue/")
back.printSchema()                                  # các cột số giữ nguyên kiểu; null vẫn là null
print("Đọc lại:", back.count(), "dòng")             # 19
```
*Lưu ý:* dùng `coalesce(1)` (không `repartition(1)`) vì chỉ **giảm** số file, không cần shuffle. Parquet đọc lại **không cần** `inferSchema` — schema nằm sẵn trong file (khác hẳn CSV).
</details>

---

## Nộp gì

- **1 file `lab06.py`** đặt trong `thang-02/docker/jobs/`, gồm:
  1. Khung SparkSession (Bước 1) + Bước 2–7 chạy được.
  2. Lời giải đầy đủ **5 bài tập** (BT1–BT5), mỗi bài có comment `# BTx: <đề bài>` phía trên.
- File phải **chạy trọn từ đầu đến cuối** trên cụm:
  ```bash
  docker compose exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 /opt/spark/jobs/lab06.py
  ```
- (Khuyến khích) một đoạn ghi chú ngắn trả lời: *"Trong `.explain()`, đâu là dấu hiệu nhận biết Sort-Merge vs Broadcast?"* và *"Vì sao `partitionBy('order_id')` là sai?"*

> ✅ **Tiêu chí đạt:** (1) job chạy không lỗi trên cụm; (2) **gold = 95 dòng**, **tổng = 29.614.586.702.600**; (3) ghi ra `s3a://processed/fact_sales/` đúng **19 thư mục** phân vùng; (4) `.explain()` cho thấy chuyển Sort-Merge → Broadcast khi bật/tắt ngưỡng; (5) top-3 mỗi category = **15 dòng**, lũy kế tháng cuối = tổng toàn kỳ.

## Ước lượng thời gian

| Bước | Nội dung | Thời gian |
|---|---|---|
| Chuẩn bị | Bật cụm, xác nhận lake, khung file + config | ~1h |
| Bước 2 | Đọc 3 bảng, join, tính revenue | ~1.5h |
| Bước 3 | Lọc completed, group, đối chiếu 95 dòng / 29.6T | ~1.5h |
| Bước 4 | Broadcast: `.explain()` + Spark UI | ~1.5h |
| Bước 5 | Ghi Parquet partitionBy + kiểm tra phân vùng | ~1.5h |
| Bước 6 | Window: top-3, lũy kế, lag | ~1.5h |
| Bước 7 | repartition vs coalesce (quan sát) | ~0.5h |
| Bài tập | 5 bài + đối chiếu lời giải | ~2–3h |
