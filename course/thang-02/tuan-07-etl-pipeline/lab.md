# Lab Tuần 7 — Xây ETL Pipeline e-commerce (PySpark) với Data Quality & Idempotency

> Bạn sẽ **tự xây từng bước** một ETL pipeline hoàn chỉnh: đọc dữ liệu thô từ MinIO (`raw`/bronze) → làm sạch & tính doanh thu, ghi Parquet phân vùng (`processed`/silver) → tổng hợp doanh thu theo tháng × category (`curated`/gold) → nạp bảng gold xuống Postgres (JDBC). Trên đường đi, bạn thêm **hàm `assert_dq`** chạy DQ sau mỗi tầng và làm pipeline **idempotent** (chạy lại không nhân đôi).
>
> **Sản phẩm cuối = file `etl_ecommerce.py`** — chính là job mà **Tuần 8 (Airflow)** sẽ điều phối. File tham chiếu `thang-02/docker/jobs/etl_ecommerce.py` **đã chạy kiểm chứng trên cụm**; lab này hướng dẫn bạn **xây lại nó từ đầu** và **bổ sung DQ**.
>
> **Số liệu tự-kiểm (đã kiểm chứng, seed 42, 1M đơn):** sau lọc `completed`, bảng gold `revenue_by_month_category` có **95 dòng** (19 tháng × 5 category) và **tổng doanh thu = 29.614.586.702.600 VND**. Đây là **kết quả kỳ vọng** để đối chiếu.

## Mục tiêu lab

1. Viết khung job PySpark (`build_spark()` + `main()`) cấu hình S3A cho MinIO, có entry point để Airflow gọi lại.
2. **Extract:** đọc `orders`, `order_items`, `products` từ `s3a://raw/`.
3. **Transform → silver:** khử trùng lặp, tính `revenue`, **broadcast join** products, lọc `completed`, thêm `order_month`, ghi Parquet phân vùng lên `s3a://processed/`.
4. **Gold:** tổng hợp doanh thu theo tháng × category, ghi `s3a://curated/` + **nạp Postgres** qua JDBC.
5. Viết bộ helper **`check_*` + `assert_dq`**, ghép **đúng tầng**; pipeline **fail-fast** khi DQ sai.
6. Làm pipeline **idempotent** (chạy lại 2 lần, kết quả không đổi) và **đối chiếu 95 dòng / 29.614.586.702.600 VND**.

## Chuẩn bị

**1) Hạ tầng đang chạy** (xem `thang-02/docker/README-setup.md`):

```bash
cd thang-02/docker
docker compose ps     # spark-master, spark-worker-1, spark-worker-2, minio, postgres đều "running/healthy"
```

**2) Dữ liệu đã nằm trên `s3a://raw/`.** Nếu chưa, sinh + nạp (xem README-setup; tóm tắt):

```bash
# sinh dữ liệu lớn (seed 42 mặc định: 50k KH, 5k SP, 1M đơn, ~3M dòng hàng)
python ../datasets/generate_big_data.py
# rồi upload 4 CSV lên bucket raw bằng mc/console MinIO (xem README-setup.md)
```

**3) Kiểm tra MinIO console** tại http://localhost:9001 (user/pass `minioadmin`): bucket `raw/` có `orders.csv`, `order_items.csv`, `products.csv`, `customers.csv`; các bucket `processed/`, `curated/` đã tồn tại (rỗng cũng được).

**4) Lược đồ CSV** (cần để ép kiểu / chọn cột):

```
orders.csv      : order_id, customer_id, order_date, order_status, payment_method, ship_city
order_items.csv : order_item_id, order_id, product_id, quantity, unit_price, discount
products.csv    : product_id, product_name, category, subcategory, unit_price, cost
```

> **Cách làm việc:** vừa làm vừa chép từng khối code vào **một file duy nhất** `etl_ecommerce.py`. Cuối lab bạn nộp file đó (xem "Nộp gì"). Đặt file vào `thang-02/docker/jobs/` để submit được.

> **Lưu ý quan trọng — chạy Spark là TÙY CHỌN.** Hạ tầng và pattern này **đã được kiểm chứng**, nên bạn **không bắt buộc** phải chạy cả pipeline (mỗi lần submit + đọc 3M dòng tốn vài phút). Mục tiêu chính là **viết đúng code** và **hiểu từng bước**. Nếu muốn chạy thử, thêm `--conf spark.cores.max=1` để nhẹ cụm. Mọi số liệu trong lab là **kết quả kỳ vọng** đã verify.

---

## Bước 1 — Khung job: `build_spark()` + `main()`

Mở `etl_ecommerce.py`, bắt đầu bằng khung. **Tách `build_spark()`** (gom cấu hình S3A) và **`main()`** (luồng ETL), kết bằng entry point — để **Tuần 8** Airflow gọi lại đúng file này.

```python
"""
ETL e-commerce bằng PySpark — đọc MinIO (S3A), ghi MinIO + Postgres, có Data Quality.
Luồng medallion:  raw (CSV) ──▶ silver (Parquet sạch) ──▶ gold (Parquet + bảng Postgres)

Chạy độc lập:
  docker compose exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 /opt/spark/jobs/etl_ecommerce.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import broadcast


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("etl-ecommerce")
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
    # ... (Bước 2–6 sẽ điền vào đây) ...
    spark.stop()
    print("✅ ETL hoàn tất.")


if __name__ == "__main__":
    main()
```

> 🔑 **Vì sao cấu hình S3A như vậy** (ôn Tuần 6): `path.style.access=true` (MinIO không dùng virtual-host kiểu AWS), `connection.ssl.enabled=false` (MinIO nội bộ chạy HTTP), `SimpleAWSCredentialsProvider` (dùng access/secret key tĩnh `minioadmin/minioadmin`).

---

## Bước 2 — Bộ helper Data Quality (viết trước, dùng sau)

Trước khi viết ETL, ta định nghĩa các **helper DQ nhỏ, tham số hóa**. Đặt **ngay trên `main()`** (cùng file). Mỗi helper là một phép tính **phân tán** (`filter().count()`) và `assert` → **fail-fast**.

```python
# ============ Data Quality helpers (phân tán, fail-fast) ============
def check_row_count(df, name):
    n = df.count()
    assert n > 0, f"[DQ] {name}: RỖNG (row_count=0)"
    print(f"[DQ] {name}: row_count={n:,} OK")

def check_not_null(df, cols, name):
    for c in cols:
        bad = df.filter(F.col(c).isNull()).count()
        assert bad == 0, f"[DQ] {name}: cột '{c}' có {bad} null"
    print(f"[DQ] {name}: không null ở {cols} OK")

def check_unique(df, keys, name):
    total = df.count()
    distinct = df.dropDuplicates(keys).count()
    assert total == distinct, f"[DQ] {name}: trùng {total - distinct} dòng theo {keys}"
    print(f"[DQ] {name}: unique theo {keys} OK")

def check_range(df, col, lo, hi, name):
    bad = df.filter(~F.col(col).between(lo, hi)).count()
    assert bad == 0, f"[DQ] {name}: {bad} dòng '{col}' ngoài [{lo},{hi}]"
    print(f"[DQ] {name}: '{col}' trong [{lo},{hi}] OK")

def check_domain(df, col, allowed, name):
    bad = df.filter(~F.col(col).isin(allowed)).count()
    assert bad == 0, f"[DQ] {name}: {bad} dòng '{col}' ngoài {allowed}"
    print(f"[DQ] {name}: '{col}' thuộc {allowed} OK")
```

Cuối cùng, gói các helper thành **một hàm `assert_dq_*` cho mỗi tầng** — đây chính là "hàm `assert_dq` chạy DQ sau mỗi tầng". Mỗi hàm chỉ **ghép** đúng phép kiểm hợp lệ cho tầng đó:

```python
# ============ assert_dq theo TẦNG (ghép các check_* ở trên) ============
def assert_dq_raw(orders, items, products):
    # uniqueness + range + null + domain PHẢI kiểm ở RAW (trước khi biến đổi/lọc)
    check_unique(items, ["order_item_id"], "raw.order_items")
    check_range(items, "quantity", 1, 4, "raw.order_items")
    check_not_null(items, ["order_item_id", "order_id", "product_id"], "raw.order_items")
    check_not_null(orders, ["order_id", "customer_id"], "raw.orders")
    check_domain(orders, "order_status", ["completed", "cancelled", "returned"], "raw.orders")
    check_not_null(products, ["product_id"], "raw.products")

def assert_dq_silver(fact):
    check_row_count(fact, "silver.fact")
    check_not_null(fact, ["order_id", "product_id", "category", "revenue"], "silver.fact")

def assert_dq_gold(gold):
    check_row_count(gold, "gold.revenue_by_month_category")
```

> 💡 **Vì sao tách `check_*` rồi GỘP thành `assert_dq_<tầng>` thay vì một `assert_dq(df)` to?** Vì **các cột không cùng tồn tại ở mọi tầng**, và một số phép kiểm chỉ **có ý nghĩa ở đúng một tầng** (xem Bước 4). Lớp `check_*` (tham số hóa, ~30 dòng) là "viên gạch"; lớp `assert_dq_<tầng>` là "bức tường" ghép đúng gạch cho đúng tầng. Tách hai lớp này giúp `main()` đọc gọn (`assert_dq_silver(fact)`) mà vẫn linh hoạt. Cả bộ vẫn đủ nhẹ để hiểu trọn — đó là lý do người mới nên bắt đầu ở đây thay vì framework nặng (GX/Soda).

> ⚠️ **`assert` → fail-fast:** khi một phép kiểm sai, `AssertionError` được ném ra, job **dừng ngay** với exit code khác 0. Ở **Tuần 8**, đó chính là tín hiệu để Airflow đánh dấu task **failed → retry**.

---

## Bước 3 — EXTRACT: đọc raw từ MinIO + DQ trên nguồn

Điền vào trong `main()`. Đọc 3 bảng (không cần `customers` — bảng gold không dùng tới).

```python
    # ---------- 1) EXTRACT: đọc raw CSV từ MinIO (bronze) ----------
    orders = (spark.read.option("header", True).option("inferSchema", True)
              .csv("s3a://raw/orders.csv"))
    items = (spark.read.option("header", True).option("inferSchema", True)
             .csv("s3a://raw/order_items.csv"))
    products = (spark.read.option("header", True).option("inferSchema", True)
                .csv("s3a://raw/products.csv"))
    # cache: ta sẽ đếm/kiểm nhiều lần (DQ + count) → cache để KHỎI đọc lại MinIO mỗi action
    orders.cache(); items.cache()
    print(f"[extract] orders={orders.count():,} items={items.count():,} products={products.count():,}")

    # ---------- DQ trên RAW (đặt ĐÚNG tầng: trước khi biến đổi) ----------
    assert_dq_raw(orders, items, products)
```

> 💡 **Vì sao `.cache()`?** Mỗi `check_*` là một **action** (`.count()`) — không cache thì Spark **đọc lại CSV từ MinIO** mỗi lần (6+ lần trên `order_items` ~3M dòng → rất chậm khi chạy thật). `cache()` giữ DataFrame trong bộ nhớ executor sau action đầu (ôn Tuần 5). Đây là lý do pattern "nhiều check mỗi tầng" cần cache, khác với job mẫu chỉ `count()` một lần.

`assert_dq_raw` chạy đúng 6 phép kiểm — **tất cả ở tầng raw, trước biến đổi/lọc**:

**Kết quả kỳ vọng (log):**

```
[extract] orders=1,000,000 items=2,999,770 products=5,000
[DQ] raw.order_items: unique theo ['order_item_id'] OK
[DQ] raw.order_items: 'quantity' trong [1,4] OK
[DQ] raw.order_items: không null ở ['order_item_id', 'order_id', 'product_id'] OK
[DQ] raw.orders: không null ở ['order_id', 'customer_id'] OK
[DQ] raw.orders: 'order_status' thuộc ['completed', 'cancelled', 'returned'] OK
[DQ] raw.products: không null ở ['product_id'] OK
```

> 💡 **`inferSchema` vs ép kiểu tường minh:** `inferSchema=True` tiện cho học (Spark tự đoán: `quantity`→`int`/`long`, `unit_price`/`discount`→`double`, `order_date`→`date`/`string`). Trong production người ta khai `StructType` tường minh (đọc nhanh hơn, chống trôi schema). Bước 4 sẽ **ép kiểu tường minh** các cột số để chắc chắn — nhưng **giữ đúng kiểu số học** (long/double), **không** đổi sang `decimal` (sẽ làm lệch cách làm tròn ở gold).

---

## Bước 4 — TRANSFORM → silver: làm sạch, tính revenue, join, phân vùng

### 4.1 Khử trùng lặp + ép kiểu tường minh + tính `revenue`

```python
    # ---------- 2) TRANSFORM (silver): làm sạch + tính doanh thu ----------
    items_clean = (items
        .dropDuplicates(["order_item_id"])                       # idempotency + làm sạch
        # ép kiểu tường minh (giữ ĐÚNG kiểu số học — KHÔNG dùng decimal):
        .withColumn("quantity",   F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("discount",   F.col("discount").cast("double"))
        # doanh thu/dòng = quantity * unit_price * (1 - discount) — built-in, KHÔNG UDF:
        .withColumn("revenue", F.col("quantity") * F.col("unit_price") * (1 - F.col("discount"))))
```

> ⚠️ **Giữ nguyên công thức & kiểu `revenue`.** Số tự-kiểm (tổng doanh thu) phụ thuộc chính xác vào `quantity*unit_price*(1-discount)` (double) rồi `round(...,0)` ở gold. **Đừng** cast tiền sang `decimal/numeric` ở đây — sẽ đổi cách làm tròn và **lệch tổng 29.614.586.702.600**.

### 4.2 Join (broadcast products) + lọc completed + thêm `order_month`

```python
    fact = (items_clean
        .join(orders.select("order_id", "order_date", "order_status"), "order_id", "inner")
        .join(broadcast(products.select("product_id", "category")), "product_id", "inner")  # products nhỏ → broadcast
        .filter(F.col("order_status") == "completed")
        .withColumn("order_month", F.date_format("order_date", "yyyy-MM")))
    fact.cache()   # dùng lại cho: ghi silver, DQ silver, gold groupBy → cache 1 lần
```

> 🔎 **Vì sao `broadcast(products)`** (Tuần 6): `products` chỉ 5k dòng → broadcast tới mọi executor, join **không shuffle** bảng lớn `order_items`. Nếu broadcast một bảng quá lớn → executor OOM; chỉ broadcast bảng **nhỏ** (mặc định ngưỡng ~10MB, ta chủ động ép bằng `broadcast()`).
>
> ⚠️ **Vì sao kiểm `domain(order_status)` ở Bước 3 (raw) chứ KHÔNG ở đây:** sau `.filter(order_status=="completed")`, **mọi** dòng còn lại đều là `completed`. Nếu kiểm domain *sau* bộ lọc, phép kiểm **luôn pass nhưng vô nghĩa** — không bao giờ bắt được status lạ. Phải kiểm **trên `orders` thô**, trước khi lọc.

### 4.3 Ghi silver — Parquet phân vùng theo tháng (né small-files)

```python
    # Ghi silver (Parquet, phân vùng theo tháng) lên MinIO
    (fact.select("order_id", "product_id", "category", "quantity", "revenue", "order_date", "order_month")
        .repartition("order_month")                              # gom cùng tháng → ít file lớn (né small-files)
        .write.mode("overwrite").partitionBy("order_month")      # overwrite → idempotent
        .parquet("s3a://processed/fact_sales/"))
    print("[silver] đã ghi s3a://processed/fact_sales/ (Parquet, partition theo order_month)")

    # ---------- DQ trên SILVER ----------
    assert_dq_silver(fact)
```

**Kết quả kỳ vọng (log):**

```
[silver] đã ghi s3a://processed/fact_sales/ (Parquet, partition theo order_month)
[DQ] silver.fact: row_count=... OK         (≈ 2 triệu dòng completed)
[DQ] silver.fact: không null ở ['order_id', 'product_id', 'category', 'revenue'] OK
```

> 💡 **`repartition("order_month")` trước `partitionBy`:** gom dữ liệu cùng tháng về cùng (ít) task → **mỗi partition ra ít file lớn** thay vì hàng trăm file tí hon → đọc lại nhanh. Đây là cách **né small-files problem** trên object storage.

---

## Bước 5 — GOLD: tổng hợp + DQ + nạp Postgres (Load)

### 5.1 Tổng hợp doanh thu theo tháng × category

```python
    # ---------- 3) GOLD: tổng hợp doanh thu theo tháng × category ----------
    gold = (fact.groupBy("order_month", "category")
        .agg(F.round(F.sum("revenue"), 0).alias("revenue"),
             F.countDistinct("order_id").alias("orders"))
        .orderBy("order_month", "category"))

    gold.write.mode("overwrite").parquet("s3a://curated/revenue_by_month_category/")

    # ---------- DQ trên GOLD ----------
    assert_dq_gold(gold)

    total = gold.agg(F.sum("revenue")).first()[0]               # .first()[0] = chỉ kéo 1 SỐ về driver (an toàn)
    print(f"[gold] doanh thu completed (tổng) = {total:,.0f} | {gold.count()} dòng (tháng×category)")
```

**Kết quả kỳ vọng (log) — đây là số TỰ-KIỂM:**

```
[DQ] gold.revenue_by_month_category: row_count=95 OK
[gold] doanh thu completed (tổng) = 29,614,586,702,600 | 95 dòng (tháng×category)
```

> ✅ **Đối chiếu:** **95 dòng** (19 tháng × 5 category: Electronics, Home, Fashion, Books, Sports) và **tổng = 29.614.586.702.600 VND**. Nếu lệch → kiểm lại: (a) có lọc `completed` chưa, (b) công thức `revenue` đúng chưa, (c) có lỡ cast `decimal` làm đổi làm tròn không.
>
> 💡 **Chú ý `.first()[0]`** chỉ kéo **một con số** về driver — an toàn. Tuyệt đối **không** `gold.collect()` rồi cộng tay (dù gold nhỏ, đây là thói quen tốt; xem Bài tập 4 về phản ví dụ trên `fact`).

### 5.2 Load — nạp bảng gold xuống Postgres (JDBC)

```python
    # ---------- 4) LOAD: nạp bảng gold xuống Postgres (warehouse) ----------
    (gold.write.format("jdbc")
        .option("url", "jdbc:postgresql://postgres:5432/dwh")
        .option("dbtable", "public.revenue_by_month_category")
        .option("user", "deuser").option("password", "depass")
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite").option("truncate", "false")          # overwrite mặc định DROP bảng
        .save())
    print("[load] đã nạp public.revenue_by_month_category vào Postgres")
```

> ⚠️ **`mode("overwrite")` + `truncate="false"`:** `overwrite` **mặc định DROP** bảng rồi tạo lại (mất index/kiểu tự định nghĩa, Spark suy ra kiểu mới). Nếu bạn đã tạo sẵn bảng với index/kiểu chuẩn và muốn **giữ**, đổi sang `.option("truncate", "true")` (TRUNCATE giữ "vỏ" bảng). Ở đây bảng gold đơn giản nên `false` là ổn — nhưng **hiểu mình chọn gì**.
>
> ❌ **KHÔNG dùng `.mode("append")`** cho bảng gold: chạy lại sẽ **nhân đôi/ba** dữ liệu (không idempotent).

Đến đây file `etl_ecommerce.py` đã hoàn chỉnh (khung Bước 1 + helper Bước 2 + E/T/L Bước 3–5).

---

## Bước 6 — Chạy & kiểm chứng idempotency

> Nhắc lại: **chạy là tùy chọn**. Nếu chạy, dùng cờ nhẹ cụm.

### 6.1 Submit job (trong container master)

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.cores.max=1 \
    /opt/spark/jobs/etl_ecommerce.py
```

> 🔑 **Vì sao submit TRONG container master** (ôn README-setup): standalone + PySpark chỉ chạy **client mode** — driver chạy nơi gọi `spark-submit`, executor kết nối ngược về. Chạy trong container master ⇒ driver & executor cùng network, phân giải nhau bằng tên service.

### 6.2 Kiểm chứng kết quả trên Postgres

```bash
docker compose exec postgres psql -U deuser -d dwh -c \
  "SELECT count(*) AS rows, sum(revenue)::bigint AS total FROM public.revenue_by_month_category;"
```

Kỳ vọng:

```
 rows |      total
------+------------------
   95 | 29614586702600
```

Xem thử vài dòng + tổng theo category:

```bash
docker compose exec postgres psql -U deuser -d dwh -c \
  "SELECT category, sum(revenue)::bigint AS revenue FROM public.revenue_by_month_category
   GROUP BY category ORDER BY revenue DESC;"
```

### 6.3 Chứng minh idempotency — chạy LẠI lần 2

Chạy **đúng lệnh ở 6.1 lần thứ hai**, rồi đếm lại 6.2. **Kết quả phải Y HỆT: 95 dòng / 29.614.586.702.600.**

```bash
# (chạy lại 6.1) ... rồi:
docker compose exec postgres psql -U deuser -d dwh -c \
  "SELECT count(*) FROM public.revenue_by_month_category;"   -- vẫn 95, KHÔNG phải 190
```

> ✅ **Đây là bằng chứng idempotency:** nhờ `overwrite` (lake + JDBC) và `dropDuplicates`, chạy bao nhiêu lần kết quả vẫn một bản. Nếu bạn đổi gold sang `.mode("append")` rồi chạy 2 lần → sẽ thấy **190 dòng** và tổng **gấp đôi** — hãy thử để thấy tận mắt rồi đổi lại.

---

## Bài tập tự làm

Làm trên cùng pipeline vừa xây. Tự viết trước khi xem gợi ý.

1. **DQ "doanh thu không âm" ở silver:** thêm một phép kiểm bảo đảm `revenue >= 0` trên `fact`. Đặt nó ở **tầng nào**, và dùng helper nào (gợi ý: `check_range` với `hi` rất lớn, hoặc viết `check_non_negative`)?
2. **Thêm bảng gold thứ hai (top sản phẩm):** từ `fact`, tạo `gold_top_products(product_id, category, units, revenue)` gom theo `product_id` (kèm `category` — mỗi sản phẩm thuộc đúng một category nên gom thêm `category` không làm tách dòng), ghi `s3a://curated/top_products/` + nạp Postgres `public.top_products`. (Đây là **tái dùng silver** cho một mart khác — không đọc lại raw.)
3. **Partition overwrite động:** đọc tài liệu về `spark.sql.sources.partitionOverwriteMode=dynamic`. Giải thích: nếu chỉ muốn **ghi lại tháng `2024-07`** mà **giữ** các tháng khác trong `processed/fact_sales/`, ta cần cấu hình gì và ghi thế nào? Vì sao `overwrite` thường (static) **không** làm được điều đó?
4. **Phản ví dụ OOM (chỉ giải thích, ĐỪNG chạy trên cụm thật):** vì sao đoạn sau nguy hiểm với ~2 triệu dòng `fact`, và viết lại bằng phép tính phân tán?
   ```python
   rows = fact.collect()                          # ❌
   total = sum(r.revenue for r in rows)
   ```
5. **(Nâng cao) Làm DQ "ngừng mềm":** thay vì `assert` (dừng cứng), gom kết quả các phép kiểm vào một list `(check_name, passed, detail)`, in **báo cáo DQ** cuối job, rồi mới `raise` nếu có phép kiểm fail. So sánh: khi nào "fail-fast ngay" tốt hơn, khi nào "chạy hết rồi báo cáo" tốt hơn?

<details>
<summary><b>Lời giải gợi ý (bấm để mở)</b></summary>

**Bài 1 — DQ doanh thu không âm (đặt ở silver, sau khi tính `revenue`):**
```python
def check_non_negative(df, col, name):
    bad = df.filter(F.col(col) < 0).count()
    assert bad == 0, f"[DQ] {name}: {bad} dòng '{col}' < 0"
    print(f"[DQ] {name}: '{col}' >= 0 OK")

# trong Bước 4.3, cạnh các DQ silver khác:
check_non_negative(fact, "revenue", "silver.fact")
```
Đặt ở **silver** vì `revenue` chỉ tồn tại sau Transform. (Cách khác: `check_range(fact, "revenue", 0, 10**15, "silver.fact")`.)

**Bài 2 — bảng gold thứ hai từ silver:**
```python
gold_top = (fact.groupBy("product_id", "category")
    .agg(F.sum("quantity").alias("units"),
         F.round(F.sum("revenue"), 0).alias("revenue"))
    .orderBy(F.col("revenue").desc()))

check_row_count(gold_top, "gold.top_products")
gold_top.write.mode("overwrite").parquet("s3a://curated/top_products/")
(gold_top.write.format("jdbc")
    .option("url", "jdbc:postgresql://postgres:5432/dwh")
    .option("dbtable", "public.top_products")
    .option("user", "deuser").option("password", "depass")
    .option("driver", "org.postgresql.Driver")
    .mode("overwrite").option("truncate", "false").save())
# Lưu ý: dùng LẠI `fact` (silver) — không đọc lại raw. Đó là lợi ích phân tầng.
```

**Bài 3 — partition overwrite động:**
```python
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
# rồi ghi BÌNH THƯỜNG với partitionBy; chỉ các partition CÓ trong dữ liệu mới bị ghi đè:
(fact_thang_07.write.mode("overwrite").partitionBy("order_month")
    .parquet("s3a://processed/fact_sales/"))
```
- **`static` (mặc định):** `overwrite` xóa **toàn bộ** thư mục đích `processed/fact_sales/` rồi ghi lại → các tháng khác **bị xóa** nếu dữ liệu mới chỉ có 1 tháng.
- **`dynamic`:** chỉ ghi đè **những thư mục partition (`order_month=...`) xuất hiện trong dữ liệu mới**, giữ nguyên các partition khác. Hợp cho **backfill/incremental** một vài tháng. (Vẫn idempotent cho đúng các tháng được ghi lại.)

**Bài 4 — phản ví dụ OOM:**
`fact.collect()` kéo **toàn bộ ~2 triệu dòng** từ executor về **driver** (RAM hữu hạn) → **OOM driver**, job chết. Viết lại phân tán — chỉ kéo về **một số**:
```python
total = fact.agg(F.sum("revenue")).first()[0]   # ✅ tính trên cụm, trả 1 số
```

**Bài 5 — DQ "ngừng mềm" (gom báo cáo rồi raise):**
```python
def run_checks(checks):
    """checks: list các (name, callable trả None nếu OK, raise/AssertionError nếu fail)."""
    results, failed = [], []
    for name, fn in checks:
        try:
            fn(); results.append((name, "PASS", ""))
        except AssertionError as e:
            results.append((name, "FAIL", str(e))); failed.append(name)
    print("\n===== BÁO CÁO DQ =====")
    for name, status, detail in results:
        print(f"  [{status}] {name} {detail}")
    if failed:
        raise AssertionError(f"DQ thất bại: {failed}")

# dùng: bọc mỗi check trong lambda để hoãn chạy
run_checks([
    ("raw.items.unique", lambda: check_unique(items, ["order_item_id"], "raw.order_items")),
    ("raw.items.range",  lambda: check_range(items, "quantity", 1, 4, "raw.order_items")),
    # ...
])
```
- **Fail-fast ngay** tốt khi: phép kiểm sau **phụ thuộc** phép kiểm trước (vd null khóa → join vô nghĩa), hoặc muốn **tiết kiệm** thời gian chạy.
- **Chạy hết rồi báo cáo** tốt khi: muốn thấy **tất cả** vấn đề trong một lần (debug nhanh hơn), các phép kiểm **độc lập** nhau, và mỗi phép kiểm rẻ.

</details>

---

## Nộp gì

1. **`etl_ecommerce.py`** — file PySpark chạy được từ đầu đến cuối, gồm: `build_spark()` + bộ helper `check_*` + 3 hàm `assert_dq_raw/silver/gold` + `main()` (Extract → `assert_dq_raw` → Transform/silver → `assert_dq_silver` → gold → `assert_dq_gold` → Load Postgres), **idempotent** (dùng `overwrite`). Đặt tại `thang-02/docker/jobs/etl_ecommerce.py`.
2. **`ket-qua.md`** (ảnh chụp hoặc copy log) chứng minh: (a) log `[gold] ... = 29,614,586,702,600 | 95 dòng`, **hoặc** (b) kết quả `SELECT count(*), sum(revenue)` trên Postgres = `95 | 29614586702600`. *(Nếu không chạy Spark: chép phần code + giải thích từng bước thay cho log.)*
3. (Khuyến khích) ghi chú ngắn trả lời: *"Mỗi phép kiểm DQ đặt ở tầng nào, vì sao `domain(order_status)` phải đặt trước bộ lọc `completed`?"* và *"Pipeline của tôi idempotent nhờ những cơ chế nào?"*

> ✅ **Tiêu chí đạt:**
> - Pipeline chạy ra (hoặc giải thích đúng) **gold = 95 dòng / 29.614.586.702.600 VND**.
> - DQ đặt **đúng tầng**: `unique/range/null` ở raw `order_items`, `domain(order_status)` ở raw `orders` **trước** filter, `row_count` ở gold.
> - Dùng `overwrite` (lake + JDBC) → **chạy lại 2 lần vẫn 95 dòng** (không 190).
> - Mọi biến đổi & DQ dùng **built-in / phép tính phân tán**, không `collect()`/`toPandas()`.

## Ước lượng thời gian

| Bước | Nội dung | Thời gian |
|---|---|---|
| Chuẩn bị | Kiểm hạ tầng, dữ liệu trên `raw/`, đọc lược đồ CSV | ~20 phút |
| Bước 1 | Khung job (`build_spark` + `main` + entry point) | ~30 phút |
| Bước 2 | Bộ helper DQ (`check_*`) | ~45 phút |
| Bước 3 | Extract + DQ trên raw (đặt đúng tầng) | ~1h |
| Bước 4 | Transform → silver (dedup, revenue, broadcast join, partition) + DQ | ~1.5h |
| Bước 5 | Gold (tổng hợp + DQ) + Load Postgres | ~1h |
| Bước 6 | (Tùy chọn) chạy trên cụm + kiểm chứng idempotency + đối chiếu 95/29.6T | ~1h |
| Bài tập | 5 bài + đối chiếu lời giải | ~2h |
| **Tổng** | | **~6–8h** |

> **Tiếp theo (Tuần 8):** chính file `etl_ecommerce.py` này sẽ được **Airflow** gọi qua `SparkSubmitOperator`, chạy theo lịch `@daily` với `retries`, và một task `dq_check` kiểm `COUNT(*) > 0` trên bảng gold ở Postgres. Bạn sẽ thấy: vì job đã **idempotent + fail-fast + log rõ**, việc điều phối chỉ là "quấn một lớp DAG" quanh nó.
