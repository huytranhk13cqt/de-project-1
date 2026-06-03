# Tuần 6 — Spark cho Data Engineering (DataFrame API, Spark SQL, Parquet & join)

> **Tháng 2 — Xử lý & Pipeline · Tuần 6/8 · Khóa Beginner → Junior Data Engineer**
> Tuần 5 bạn đã hiểu *vì sao* phân tán, kiến trúc Spark (driver/executor), RDD vs DataFrame và **lazy evaluation**. Tuần 6 là tuần **làm việc thật**: dùng **DataFrame API** và **Spark SQL** để biến đổi dữ liệu **triệu dòng** đang nằm trên data lake (MinIO), ghi ra **Parquet** phân vùng, và nắm hai "vũ khí" quan trọng nhất của DE khi xử lý dữ liệu lớn — **broadcast join** và **window functions**. Mọi thứ chạy trên **cụm Spark thật** với bộ dữ liệu e-commerce **1 triệu đơn / ~3 triệu dòng hàng**.
>
> Đây cũng là tuần biến kỹ năng **SQL của Tháng 1** thành kỹ năng **Spark**: cùng một tư duy `JOIN`/`GROUP BY`/window, giờ chạy phân tán. File `lab.md` đi kèm sẽ dựng lại đúng pipeline tham chiếu `etl_ecommerce.py` (đã chạy thật trên cụm) — học tới đâu, mở lab gõ tới đó.

## Thời lượng (~20–25h)

| Buổi | Nội dung | Thời lượng gợi ý |
|---|---|---|
| 1 | DataFrame API sâu: `select/filter/where/withColumn/drop`, `F.col`, `when/otherwise`, xử lý null, hàm ngày | 4–5h |
| 2 | `groupBy().agg()`, `orderBy`, `distinct/dropDuplicates`; các kiểu **JOIN** (inner/left/right/outer) | 4–5h |
| 3 | **Spark SQL**: `createOrReplaceTempView` + `spark.sql(...)` — viết SQL trên DataFrame | 2–3h |
| 4 | **Parquet & data lake**: vì sao Parquet > CSV; đọc/ghi `s3a://`; `partitionBy`; small-files; `repartition` vs `coalesce` | 4–5h |
| 5 | **Broadcast join** (`broadcast`, `autoBroadcastJoinThreshold`); `cache()/persist()`; **AQE** | 3–4h |
| 6 | **Window functions**: `Window.partitionBy().orderBy()`, `row_number/rank`, `sum().over()`, `lag/lead` | 3–4h |

> **Tư duy chủ đạo của tuần:** *"DataFrame là một kế hoạch (plan), không phải dữ liệu."* Mọi `select/join/groupBy` chỉ **dựng kế hoạch**; chỉ khi gặp **action** (`count`, `show`, `write`, `collect`) Spark mới chạy. Đây là chìa khóa để hiểu vì sao đặt `filter` sớm, `broadcast` bảng nhỏ, hay `cache` đúng chỗ lại quan trọng.

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Biến đổi dữ liệu bằng DataFrame API**: chọn/loại cột (`select`/`drop`), lọc (`filter`/`where`), tạo cột dẫn xuất (`withColumn` + `F.col`), phân nhánh logic (`when/otherwise`), và xử lý giá trị thiếu (`na.fill`/`na.drop`).
2. **Tổng hợp** bằng `groupBy().agg()` với nhiều hàm tổng hợp một lúc, sắp xếp (`orderBy`), khử trùng (`distinct`/`dropDuplicates`).
3. **Chọn đúng kiểu JOIN** (inner / left / right / outer) cho từng tình huống, và hiểu vì sao dùng **khóa dạng chuỗi** (`on="order_id"`) tránh được cột trùng.
4. **Viết Spark SQL**: đăng ký DataFrame thành temp view rồi `spark.sql(...)` — tái dùng nguyên kỹ năng SQL Tháng 1 trên dữ liệu phân tán.
5. **Giải thích vì sao Parquet hơn CSV** (lưu theo cột, nén, giữ schema, predicate/column pushdown), và **đọc/ghi Parquet trên `s3a://`** có `partitionBy` đúng cách (chọn cột **low-cardinality**).
6. **Phân biệt `repartition` và `coalesce`**, hiểu **small-files problem** và cách tránh.
7. **Dùng broadcast join** cho cặp "bảng nhỏ × bảng lớn", giải thích **vì sao nó tránh được shuffle**, và đọc được điều đó trong `.explain()` / Spark UI.
8. **Dùng `cache()/persist()` đúng chỗ** (và biết khi nào **không** nên), hiểu **AQE** bật mặc định ở Spark 3.5 làm gì.
9. **Áp dụng window functions** trong Spark: xếp hạng (`row_number`/`rank`), doanh thu **lũy kế** (`sum().over(...)`), so sánh kỳ trước (`lag`/`lead`).

## Kiến thức cần có trước

- **Tuần 5 (Spark Foundations):** kiến trúc driver/executor, partition là gì, **transformation vs action**, **lazy evaluation**, RDD vs DataFrame, sơ lược AQE. Biết submit job lên cụm.
- **Tháng 1 — SQL (Tuần 3) & Data Modeling (Tuần 4):** `JOIN`, `GROUP BY`, hàm tổng hợp, `CASE WHEN`, **window functions** (`ROW_NUMBER`, `SUM() OVER`, `LAG`), và khái niệm fact/dimension, grain, medallion (raw → silver → gold).
- **Hạ tầng Tháng 2 đang chạy** (xem `thang-02/docker/README-setup.md`): cụm Spark standalone **1 master + 2 worker** (ảnh `de-spark:3.5.8`, tổng **4 core**), **MinIO** (S3A) ở `minio:9000`, **Postgres** `dwh`. Spark Master UI: **http://localhost:8090** (KHÔNG phải 8080).
- **Dữ liệu lớn đã nạp lên `s3a://raw/`** (sinh bằng `datasets/generate_big_data.py`, seed 42): `customers` 50.000 · `products` 5.000 · `orders` 1.000.000 · `order_items` 2.999.770. **Seed cố định ⇒ số liệu của bạn trùng khớp giáo án.**

> **Cách chạy code tuần này.** Hạ tầng + pattern đã được kiểm chứng chạy thật, nên **chạy Spark là tùy chọn** — bạn có thể đọc-hiểu trước rồi chạy lab sau. Khi chạy, **luôn submit TRONG container master** (driver phải cùng network với executor):
> ```bash
> docker compose exec spark-master /opt/spark/bin/spark-submit \
>     --master spark://spark-master:7077 /opt/spark/jobs/<file>.py
> ```
> Cụm chỉ có 4 core; nếu chạy nhiều job song song hoặc muốn nhường tài nguyên, thêm `--conf spark.cores.max=1`.

---

## 1. Khởi tạo SparkSession & đọc dữ liệu từ MinIO (S3A)

### 1.1 SparkSession — điểm vào duy nhất

Ở Spark hiện đại, mọi thứ bắt đầu từ một **`SparkSession`**. Khi đọc dữ liệu trên data lake (MinIO), ta phải khai báo cho Spark biết "kho S3 nằm ở đâu và đăng nhập thế nào" qua các config `fs.s3a.*`. Dùng **đúng** khối config sau (đã verify chạy trên cụm — giống hệt `etl_ecommerce.py`):

```python
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("tuan06-spark-de")
    # --- MinIO / S3A: dùng tên service `minio` (trong network), http, path-style ---
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")   # bớt log INFO ồn ào
```

> **Vì sao từng dòng quan trọng?** `path.style.access=true` và `endpoint=http://minio:9000` là **bắt buộc cho MinIO** (S3 "thật" của AWS dùng virtual-host style; MinIO cần path-style). Thiếu chúng → lỗi **403** hoặc không phân giải được bucket. `connection.ssl.enabled=false` vì MinIO nội bộ chạy `http`. (Chi tiết jar/phiên bản: xem `README-setup.md` — `hadoop-aws:3.3.4` phải khớp Hadoop của Spark 3.5.)

### 1.2 Đọc CSV thô — và một cảnh báo về `inferSchema`

```python
orders = (spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("s3a://raw/orders.csv"))

orders.printSchema()        # xem Spark đoán kiểu cột thế nào
orders.show(5, truncate=False)
print(f"orders = {orders.count():,}")     # 1,000,000
```

`inferSchema=True` tiện cho học tập, nhưng nó khiến Spark **quét file một lượt chỉ để đoán kiểu** (một job phụ). Trên dữ liệu lớn/production, ta thường **khai báo schema tường minh** (`StructType`) để vừa nhanh hơn vừa chắc chắn về kiểu. Tuần này dùng `inferSchema` cho gọn; hãy nhớ đánh đổi này.

> **CSV không giữ schema.** Đây là điểm yếu cốt lõi của CSV mà ta sẽ giải quyết bằng **Parquet** ở mục 5: Parquet **nhúng sẵn schema** trong file, đọc lại không cần đoán.

---

## 2. DataFrame API sâu — biến đổi dữ liệu

DataFrame là một **bảng phân tán** có schema. Mọi phép biến đổi đều trả về một **DataFrame mới** (bất biến — *immutable*) và **lười** (chỉ dựng kế hoạch). Ta đi qua các phép thường dùng nhất của DE.

### 2.1 `select`, `drop`, `F.col`

```python
# Chọn cột (giống SELECT trong SQL)
orders.select("order_id", "customer_id", "order_status").show(3)

# F.col(...) là cách tham chiếu cột "chính tắc" — cho phép biểu thức
from pyspark.sql import functions as F
orders.select(F.col("order_id"), F.col("order_status").alias("status")).show(3)

# Bỏ cột không cần
orders.drop("payment_method", "ship_city").printSchema()
```

> **Vì sao hay dùng `F.col("x")` thay vì chuỗi `"x"`?** Vì `F.col` cho phép viết **biểu thức** (`F.col("a") * F.col("b")`, `F.col("x") > 10`), gọi method (`.alias`, `.cast`, `.isNull`), và tránh nhập nhằng khi hai DataFrame có cột trùng tên (xem 3.4).

### 2.2 `filter` / `where` — lọc dòng

`filter` và `where` **giống hệt nhau** (where là alias cho dễ đọc với người quen SQL):

```python
orders.filter(F.col("order_status") == "completed").count()
orders.where("order_status = 'completed'").count()          # chuỗi kiểu SQL cũng được
orders.filter((F.col("order_status") == "completed") & (F.col("ship_city") == "Hà Nội")).count()
```

> **Quy tắc vàng cho dữ liệu lớn:** **lọc càng sớm càng tốt.** Mỗi dòng bị loại sớm là một dòng không phải shuffle/join/aggregate về sau. Spark (qua **predicate pushdown** + AQE) thường tự đẩy filter xuống, nhưng đặt filter sớm trong code giúp kế hoạch rõ ràng và nhẹ hơn.
> ⚠️ **Toán tử Spark, KHÔNG phải Python:** dùng `&` `|` `~` (không phải `and` `or` `not`), và **bọc mỗi điều kiện trong ngoặc đơn** vì `&` có độ ưu tiên cao.

### 2.3 `withColumn` — tạo/đổi cột dẫn xuất

Đây là phép quan trọng nhất của ETL: tính ra cột mới. **Doanh thu một dòng hàng = `quantity * unit_price * (1 - discount)`**:

```python
items = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/order_items.csv")

items = items.withColumn(
    "revenue",
    F.col("quantity") * F.col("unit_price") * (1 - F.col("discount"))
)
items.select("order_item_id", "quantity", "unit_price", "discount", "revenue").show(3)
```

> **⚠️ Bẫy `unit_price` (rất hay gặp — đọc kỹ):** cả `order_items` **và** `products` đều có cột tên `unit_price`. Doanh thu phải dùng **`order_items.unit_price`** (giá bán tại thời điểm mua), KHÔNG phải giá niêm yết trong `products`. Vì vậy ta **tính `revenue` TRƯỚC khi join** với `products` — lúc này chỉ có một `unit_price`, không nhập nhằng. Khi join products về sau, ta **chỉ lấy** `product_id, category` (bỏ `unit_price` của products). Đây chính là cách `etl_ecommerce.py` làm, và là một quyết định thiết kế có chủ đích, không phải ngẫu nhiên.

### 2.4 `when / otherwise` — logic phân nhánh (giống CASE WHEN)

```python
orders = orders.withColumn(
    "status_group",
    F.when(F.col("order_status") == "completed", "thành công")
     .when(F.col("order_status") == "cancelled", "huỷ")
     .otherwise("trả hàng")
)
```

Có thể lồng nhiều `when`; nhánh không khớp nào rơi vào `otherwise`. Nếu thiếu `otherwise`, các dòng không khớp sẽ nhận `null`.

### 2.5 Xử lý giá trị thiếu: `na.fill`, `na.drop`

Dữ liệu thật hay có ô trống. Hai cách xử lý:

```python
df.na.fill(0, subset=["discount"])                  # điền 0 cho discount bị null
df.na.fill({"discount": 0, "ship_city": "UNKNOWN"}) # điền theo từng cột
df.na.drop(subset=["order_id"])                      # bỏ dòng thiếu khóa quan trọng
```

> **Khi nào fill, khi nào drop?** *Fill* khi giá trị thiếu có "mặc định hợp lý" (discount thiếu = 0). *Drop* khi thiếu **khóa** thì dòng đó vô nghĩa cho phân tích (thiếu `order_id` thì không join được). **Ghi rõ quyết định này trong code** — đây là một bước **data quality** ta sẽ đào sâu ở Tuần 7.
> *Lưu ý dữ liệu khóa học:* bộ dữ liệu seed **không có null** (sinh đầy đủ), nên các lệnh trên ở đây mang tính **minh họa**; chúng sẽ cần thật khi bạn gặp dữ liệu bẩn ngoài đời.

### 2.6 Hàm ngày: `to_date`, `date_format`

```python
# Nếu cột ngày đang là chuỗi, ép về kiểu date:
orders = orders.withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))

# Rút "tháng" (yyyy-MM) để gom nhóm / phân vùng theo tháng:
orders = orders.withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
orders.select("order_date", "order_month").show(3)
```

`order_month` (dạng `"2024-03"`) sẽ là **cột phân vùng** lý tưởng ở mục 5 — chỉ **19 giá trị** (T6/2023 → T12/2024), tức **low-cardinality**.

---

## 3. Tổng hợp & JOIN

### 3.1 `groupBy().agg()` — tổng hợp nhiều chỉ số một lúc

```python
revenue_by_cat = (fact
    .groupBy("category")
    .agg(
        F.round(F.sum("revenue"), 0).alias("revenue"),
        F.countDistinct("order_id").alias("orders"),
        F.avg("quantity").alias("avg_qty"),
    )
    .orderBy(F.col("revenue").desc()))
revenue_by_cat.show()
```

> **`agg` nhận nhiều biểu thức cùng lúc** — gọn hơn nhiều so với gọi từng hàm. Các hàm hay dùng: `F.sum`, `F.count`, `F.countDistinct`, `F.avg`, `F.min/max`, `F.round`. Luôn `.alias(...)` để cột kết quả có tên đẹp (mặc định là `sum(revenue)`...).

`orderBy` sắp xếp kết quả (`F.col("x").desc()` để giảm dần). Đây là một **action gây shuffle** khi cần sắp xếp toàn cục — đừng `orderBy` rồi `count()` vô ích.

### 3.2 `distinct` vs `dropDuplicates`

```python
orders.select("order_status").distinct().show()        # các trạng thái duy nhất
items.dropDuplicates(["order_item_id"]).count()         # khử trùng theo KHÓA cụ thể
```

- `distinct()` xét **toàn bộ các cột** của DataFrame.
- `dropDuplicates([cols])` khử trùng theo **một tập cột khóa** (linh hoạt hơn, hay dùng để **chống dòng lặp** trong ETL — giống `etl_ecommerce.py` làm với `order_item_id`).

### 3.3 Các kiểu JOIN

Spark hỗ trợ đủ các kiểu JOIN như SQL. Cú pháp: `left.join(right, on, how)`.

| `how` | Giữ lại dòng | Dùng khi |
|---|---|---|
| `inner` (mặc định) | Chỉ dòng **khớp ở cả hai bên** | Ghép fact với dimension *chắc chắn tồn tại* (đa số ETL) |
| `left` (left_outer) | **Mọi dòng trái** + khớp phải (không khớp → null) | Giữ toàn bộ fact, kể cả khi dimension thiếu (phát hiện "mồ côi") |
| `right` (right_outer) | **Mọi dòng phải** + khớp trái | Ít dùng; thường viết lại thành `left` cho dễ đọc |
| `outer` (full_outer) | **Mọi dòng cả hai bên** | Đối chiếu hai tập dữ liệu, tìm lệch hai phía |

```python
# inner: ghép order_items đã có revenue với orders rồi với products
fact = (items                                  # items đã có cột revenue (mục 2.3)
    .join(orders.select("order_id", "order_date", "order_status"), "order_id", "inner")
    .join(products.select("product_id", "category"), "product_id", "inner"))

# left: kiểm tra có dòng hàng nào trỏ tới product KHÔNG tồn tại không (mồ côi FK)
mo_coi = (items.join(products.select("product_id", "category"), "product_id", "left")
                .filter(F.col("category").isNull()))   # category null = product không khớp -> rác
```

> **⚠️ Dùng khóa dạng CHUỖI (`"order_id"`), KHÔNG dùng `df.a == df.b`.** Khi viết `on="order_id"`, Spark **gộp** thành **một** cột `order_id` trong kết quả. Nếu viết `on=items.order_id == orders.order_id`, kết quả có **hai** cột `order_id` trùng tên → mọi tham chiếu `select("order_id")` về sau **báo lỗi ambiguous**. Đây là lỗi số 1 của người mới chuyển từ SQL sang Spark.

### 3.4 Đối chiếu số liệu (self-check quan trọng)

Sau khi `join` đủ ba bảng, **lọc `completed`** rồi tính tháng và gom nhóm — đây là pipeline tham chiếu của khóa:

```python
fact = (fact
    .filter(F.col("order_status") == "completed")
    .withColumn("order_month", F.date_format("order_date", "yyyy-MM")))

gold = (fact.groupBy("order_month", "category")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue"))
    .orderBy("order_month", "category"))

print(f"Số dòng gold (tháng × category) = {gold.count()}")            # ⇒ 95
print(f"Tổng doanh thu completed = {gold.agg(F.sum('revenue')).first()[0]:,.0f}")  # ⇒ 29,614,586,702,600
```

> **Số liệu phải khớp:** **95 dòng** (= **19 tháng × 5 category**: T6/2023→T12/2024; category = Electronics/Home/Fashion/Books/Sports) và **tổng doanh thu = 29.614.586.702.600 VND**.
> ⚠️ **Tính tổng đúng cách:** tổng đã verify được lấy bằng cách **làm tròn `sum(revenue)` theo từng nhóm** (`F.round(..., 0)`) rồi **mới cộng 95 dòng đó**. Nếu bạn `fact.agg(F.sum("revenue"))` thẳng trên ~3 triệu dòng (không làm tròn theo nhóm), kết quả có thể **lệch vài chục VND và còn phần thập phân** — đó **không phải lỗi của bạn**, chỉ là thứ tự làm tròn khác. Hãy đối chiếu theo **bảng gold** như trên.

---

## 4. Spark SQL — viết SQL trên DataFrame

Nếu bạn đã quen SQL (Tháng 1), Spark cho phép dùng lại nguyên kỹ năng đó: **đăng ký DataFrame thành một "view"** rồi viết SQL.

```python
items.createOrReplaceTempView("order_items")
orders.createOrReplaceTempView("orders")
products.createOrReplaceTempView("products")

gold_sql = spark.sql("""
    SELECT date_format(o.order_date, 'yyyy-MM')          AS order_month,
           p.category,
           ROUND(SUM(oi.quantity * oi.unit_price * (1 - oi.discount)), 0) AS revenue
    FROM order_items oi
    JOIN orders   o ON oi.order_id   = o.order_id
    JOIN products p ON oi.product_id = p.product_id
    WHERE o.order_status = 'completed'
    GROUP BY 1, 2
    ORDER BY 1, 2
""")
gold_sql.show(10)        # cùng kết quả 95 dòng, tổng 29.614.586.702.600
```

> **DataFrame API và Spark SQL là HAI MẶT của một đồng xu.** Cả hai biên dịch xuống **cùng một kế hoạch** (qua Catalyst optimizer) → **hiệu năng như nhau**. Chọn cái nào là **gu code**: SQL gọn cho phép tổng hợp/join quen thuộc; DataFrame API mạnh khi cần lắp ghép động (vòng lặp Python, hàm tái dùng). DE thường **trộn cả hai**.
> `createOrReplaceTempView` tạo view **tạm trong session** (mất khi session đóng). Tên view chính là tên bảng trong SQL.

---

## 5. Parquet & Data Lake — vì sao Parquet thắng CSV

### 5.1 CSV vs Parquet

CSV là định dạng **theo dòng** (row-oriented), văn bản thuần. Parquet là định dạng **theo cột** (columnar), nhị phân, sinh ra cho phân tích. Khác biệt rất lớn:

| Tiêu chí | CSV | **Parquet** |
|---|---|---|
| Bố cục | Theo **dòng**, văn bản | Theo **cột**, nhị phân |
| Schema | **Không** (phải đoán) | **Nhúng sẵn** trong file |
| Nén | Kém (text) | **Tốt** (mã hóa theo cột: RLE, dictionary) — thường nhỏ hơn 5–10× |
| Đọc 3/30 cột | Phải đọc **cả dòng** | **Chỉ đọc 3 cột** (column pruning) |
| Lọc `WHERE x>10` | Quét hết | **Predicate pushdown** (bỏ qua cả block nhờ min/max thống kê) |
| Hợp cho | Trao đổi dữ liệu thô, người đọc | **Phân tích, data lake** (lớp silver/gold) |

> **Predicate pushdown & column pruning** là hai lý do Parquet **nhanh** cho phân tích: Parquet lưu **thống kê (min/max)** cho từng nhóm dòng (row group), nên khi bạn lọc `revenue > 1000000`, Spark **bỏ qua** nguyên block không thỏa, không cần đọc. Và vì lưu theo cột, đọc `SELECT category, revenue` chỉ chạm **2 cột** trên đĩa thay vì cả bảng. CSV không làm được điều nào trong hai điều này.

### 5.2 Đọc / ghi Parquet trên `s3a://`

```python
# Ghi Parquet (mặc định nén snappy) — ghi đè nếu đã tồn tại
(gold.write.mode("overwrite").parquet("s3a://processed/revenue_by_month_category/"))

# Đọc lại — KHÔNG cần inferSchema, schema nằm sẵn trong file
back = spark.read.parquet("s3a://processed/revenue_by_month_category/")
back.printSchema()       # kiểu cột được giữ nguyên y như lúc ghi
```

> **`mode`:** `overwrite` (ghi đè), `append` (nối thêm), `error` (lỗi nếu tồn tại — mặc định), `ignore` (bỏ qua nếu tồn tại). ETL idempotent thường dùng `overwrite`.

### 5.3 `partitionBy` — phân vùng theo cột (và bẫy cardinality)

```python
(fact
    .write.mode("overwrite")
    .partitionBy("order_month")            # cột LOW-cardinality (19 giá trị)
    .parquet("s3a://processed/fact_sales/"))
```

`partitionBy` ghi mỗi giá trị cột thành **một thư mục con** trên data lake:

```
s3a://processed/fact_sales/
├── order_month=2023-06/   part-....parquet
├── order_month=2023-07/   part-....parquet
├── ...
└── order_month=2024-12/   part-....parquet        (19 thư mục)
```

Lợi ích: truy vấn `WHERE order_month = '2024-12'` chỉ đọc **một thư mục** (**partition pruning**) — không quét cả lake.

> **⚠️ Bẫy lớn — chọn cột phân vùng đúng:** phân vùng theo cột **low-cardinality** (ít giá trị: `order_month`, `category`, `country`). **TUYỆT ĐỐI KHÔNG** phân vùng theo cột **high-cardinality** như `order_id` (1 triệu giá trị) hay `customer_id` (50.000) — sẽ sinh **hàng trăm nghìn thư mục, mỗi thư mục một file tí hon** → **small-files problem** (xem 5.4), driver quá tải metadata, đọc cực chậm. Quy tắc thô: số partition nên ở mức **chục đến vài trăm**, không phải chục nghìn.

### 5.4 `repartition` vs `coalesce` & small-files problem

Số **partition** trong bộ nhớ quyết định số **file** khi ghi (mỗi partition → 1 file/thư mục đích). Hai phép điều chỉnh:

| | `repartition(n)` / `repartition("col")` | `coalesce(n)` |
|---|---|---|
| Tác dụng | Chia lại thành **đúng n** partition (hoặc theo cột) | **Gộp giảm** xuống ≤ n partition |
| Shuffle? | **CÓ** (xáo toàn bộ qua mạng) | **KHÔNG** (chỉ gộp partition local) |
| Phân bố | **Đều** | Có thể **lệch** (gộp nên to nhỏ khác nhau) |
| Tăng được số partition? | **Có** (tăng/giảm) | **Không** (chỉ giảm) |
| Dùng khi | Cần phân bố đều / chuẩn bị join lớn / chia theo cột phân vùng | **Giảm số file output** trước khi ghi (rẻ, không shuffle) |

```python
# Trước khi ghi, gộp về ít file hơn cho gọn (giảm partition → KHÔNG shuffle):
gold.coalesce(1).write.mode("overwrite").parquet("s3a://processed/gold_one_file/")

# Khi ghi partitionBy, repartition theo CÙNG cột giúp mỗi thư mục gọn 1 file:
(fact.repartition("order_month")
     .write.mode("overwrite").partitionBy("order_month")
     .parquet("s3a://processed/fact_sales/"))
```

> **Small-files problem là gì?** Khi data lake có **quá nhiều file nhỏ** (vài KB mỗi file), mỗi file là một task + một lượt metadata → đọc chậm thê thảm, tốn bộ nhớ driver. Nguyên nhân phổ biến: phân vùng theo cột high-cardinality, hoặc nhiều partition rỗng/bé khi ghi. **Cách tránh:** `coalesce`/`repartition` về số file hợp lý trước khi ghi; phân vùng đúng cardinality.
> **Mẹo nhớ:** *cần ĐỀU hoặc TĂNG → `repartition` (chịu shuffle); chỉ cần GIẢM file nhanh → `coalesce` (không shuffle).*

---

## 6. Broadcast join — tránh shuffle cho "bảng nhỏ × bảng lớn"

### 6.1 Vì sao join thường tốn kém

JOIN mặc định trên dữ liệu lớn là **Sort-Merge Join**: Spark phải **shuffle** (xáo qua mạng) **cả hai** bảng sao cho cùng khóa về cùng partition, rồi sort, rồi merge. Shuffle là thao tác **đắt nhất** trong Spark (qua đĩa + mạng). Với `order_items` (~3M dòng) join `products` (5k dòng), shuffle cả 3M dòng là lãng phí — vì `products` **bé tí**.

### 6.2 Broadcast join: gửi bản sao bảng nhỏ tới mọi executor

**Ý tưởng:** nếu một bên **đủ nhỏ để nhét vào RAM**, Spark **gửi nguyên bản sao** bảng nhỏ tới **mọi executor**, rồi mỗi executor join **cục bộ** với phần `order_items` của nó — **KHÔNG cần shuffle bảng lớn**.

```
   Sort-Merge Join (mặc định, shuffle CẢ HAI)        Broadcast Hash Join (chỉ phát bảng nhỏ)
   ─────────────────────────────────────────         ──────────────────────────────────────────
   order_items(3M)      products(5k)                  order_items(3M, ĐỨNG YÊN)   products(5k)
        │  shuffle           │  shuffle                     │                          │ broadcast
        ▼  (qua mạng)        ▼  (qua mạng)                  │                          ▼ (gửi bản sao)
   ┌─────────────┐    ┌─────────────┐                 ┌────┴───────────────────────────────┐
   │ partition theo khóa, sort, merge │                │ executor join CỤC BỘ với bản products │
   └─────────────┘    └─────────────┘                 └──────────────────────────────────────┘
        ❗ đắt: xáo 3M dòng qua mạng                       ✅ rẻ: chỉ gửi 5k dòng 1 lần, KHÔNG xáo 3M
```

```python
from pyspark.sql.functions import broadcast

fact = (items
    .join(orders.select("order_id", "order_date", "order_status"), "order_id", "inner")
    .join(broadcast(products.select("product_id", "category")), "product_id", "inner"))
```

### 6.3 `autoBroadcastJoinThreshold` — và cách *nhìn thấy* khác biệt

Spark **tự động** broadcast khi một bên **nhỏ hơn ngưỡng** `spark.sql.autoBroadcastJoinThreshold` (mặc định **10MB**). `products` (5k dòng) **nhỏ hơn 10MB rất nhiều**, nên Spark **đã tự broadcast** kể cả khi bạn không gọi `broadcast()`.

> **⚠️ Điểm dễ hiểu lầm:** vì auto-broadcast đang bật, gọi `broadcast(products)` hay không **cho cùng một kế hoạch** (`BroadcastHashJoin`). Muốn **nhìn thấy** sự khác biệt để học, hãy **tắt** auto-broadcast rồi so sánh `.explain()`:

```python
# 1) TẮT auto-broadcast để thấy join mặc định = Sort-Merge (có shuffle)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
items.join(products.select("product_id", "category"), "product_id").explain()
#   → kế hoạch chứa  *SortMergeJoin*  + Exchange (shuffle) ở cả hai nhánh

# 2) Ép broadcast bằng hint → quay lại Broadcast Hash Join (không shuffle bảng lớn)
items.join(broadcast(products.select("product_id", "category")), "product_id").explain()
#   → kế hoạch chứa  *BroadcastHashJoin*  + BroadcastExchange ở nhánh products

# 3) Trả ngưỡng về mặc định (10MB)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)
```

Trên **Spark UI** (http://localhost:8090 → tab SQL/Stages): join Sort-Merge hiện **các stage Exchange to** (shuffle nhiều dữ liệu); Broadcast hiện một **BroadcastExchange nhỏ** và **ít stage hơn**.

> **Tóm lại:** broadcast giúp **bỏ shuffle bảng lớn** → nhanh hơn nhiều khi một bên đủ nhỏ. Nhưng **đừng broadcast bảng to** (vượt RAM executor → OOM). Ngưỡng 10MB là "đủ nhỏ". `dim` nhỏ (products, customers) là ứng viên broadcast kinh điển.

---

## 7. `cache()/persist()` và AQE

### 7.1 `cache()` / `persist()` — khi nào nên, khi nào không

Vì DataFrame **lười**, nếu bạn dùng **lại** một DataFrame nhiều lần (nhiều action), Spark sẽ **tính lại từ đầu mỗi lần**. `cache()` (hoặc `persist()`) bảo Spark **giữ kết quả trong bộ nhớ** sau lần tính đầu, các lần sau dùng lại.

```python
fact.cache()                 # = persist(MEMORY_AND_DISK) — lưu lại
fact.count()                 # action ĐẦU TIÊN: tính và nạp vào cache
# ... từ đây nhiều phép trên fact sẽ đọc từ cache, không tính lại
fact.unpersist()             # giải phóng khi không cần nữa
```

`persist(StorageLevel...)` cho chọn mức lưu (chỉ RAM, RAM+đĩa, có/không serialize). `cache()` = `persist(MEMORY_AND_DISK)`.

> **Khi nào NÊN cache?** Khi một DataFrame (thường là kết quả join/biến đổi tốn kém) được **dùng lại ≥ 2 lần** (ví dụ `fact` vừa group theo category, vừa group theo tháng, vừa làm window). **Khi nào KHÔNG nên?** (1) Dùng **một lần** rồi thôi — cache vô ích, còn tốn RAM. (2) DataFrame **quá lớn** so với RAM cụm → tràn xuống đĩa, có khi chậm hơn tính lại. (3) Quên `unpersist` → rò rỉ bộ nhớ. **Cache không miễn phí** — nó chiếm RAM lẽ ra để xử lý.

### 7.2 AQE (Adaptive Query Execution) — bật mặc định ở Spark 3.5

**AQE** để Spark **điều chỉnh kế hoạch *trong lúc chạy*** dựa trên thống kê **thật** của dữ liệu (thay vì chỉ ước lượng trước). Ở **Spark 3.5, AQE bật mặc định** (`spark.sql.adaptive.enabled=true`). Ba việc chính AQE làm:

1. **Gộp partition sau shuffle** (coalesce shuffle partitions): tự giảm số partition nhỏ sau shuffle → ít file/task thừa, đỡ small-files.
2. **Đổi chiến lược join** lúc chạy: nếu thấy một bên thực ra nhỏ, AQE có thể **tự chuyển sang broadcast** dù ước lượng ban đầu không broadcast.
3. **Xử lý lệch dữ liệu (skew join):** tách partition khóa "nóng" quá to thành nhiều phần để chạy song song.

> **Hệ quả thực tế:** với AQE, bạn **bớt phải chỉnh tay** `spark.sql.shuffle.partitions` hay ép broadcast. Cứ để AQE bật (mặc định). Khi đọc `.explain()`, bạn có thể thấy nhãn `AdaptiveSparkPlan` — đó là AQE đang làm việc.

---

## 8. Window functions trong Spark

Window functions tính một giá trị cho **mỗi dòng** dựa trên một **"cửa sổ" các dòng liên quan** — mà **không gộp** dòng lại (khác `groupBy`). Bạn đã dùng chúng trong SQL (Tuần 3); Spark có API tương đương qua `pyspark.sql.Window`.

### 8.1 Khung cửa sổ: `partitionBy` + `orderBy`

```python
from pyspark.sql.window import Window

# Cửa sổ: trong mỗi category, sắp theo doanh thu giảm dần
w_cat = Window.partitionBy("category").orderBy(F.col("revenue").desc())
```

- `partitionBy("category")` = chia dữ liệu thành các nhóm độc lập (giống `PARTITION BY` SQL — **không liên quan** tới partition vật lý của Spark!).
- `orderBy(...)` = thứ tự trong mỗi nhóm.

### 8.2 `row_number` / `rank` — xếp hạng & top-N mỗi nhóm

```python
# Top-3 sản phẩm theo doanh thu trong MỖI category
prod_rev = (fact.groupBy("category", "product_id")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue")))

top3 = (prod_rev
    .withColumn("rnk", F.row_number().over(w_cat))
    .filter(F.col("rnk") <= 3)
    .orderBy("category", "rnk"))
top3.show()
```

> **`row_number` vs `rank` vs `dense_rank`:** `row_number` = số thứ tự **duy nhất** (đồng hạng vẫn 1,2,3); `rank` = đồng hạng **cùng số**, nhảy bậc (1,1,3); `dense_rank` = đồng hạng cùng số, **không nhảy** (1,1,2). Lấy "top-N mỗi nhóm" thường dùng **`row_number`** để chắc chắn đúng N dòng.

### 8.3 `sum().over(...)` — doanh thu lũy kế (running total)

```python
# Doanh thu mỗi tháng, kèm lũy kế từ đầu kỳ
monthly = (fact.groupBy("order_month")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue")))

w_cum = Window.orderBy("order_month").rowsBetween(Window.unboundedPreceding, Window.currentRow)
monthly = monthly.withColumn("revenue_luy_ke", F.sum("revenue").over(w_cum))
monthly.orderBy("order_month").show()
```

> ⚠️ **Cảnh báo lành tính:** một window **chỉ có `orderBy`** mà **không `partitionBy`** sẽ khiến Spark in cảnh báo *"No Partition Defined for Window operation! Moving all data to a single partition"* — nghĩa là toàn bộ dữ liệu dồn về **một partition**. Với bảng `monthly` chỉ **19 dòng** thì **hoàn toàn vô hại** (đó đúng là điều ta muốn: lũy kế toàn cục). Trên dữ liệu **lớn** mà window không partitionBy thì mới đáng lo (dồn hết về 1 máy).

### 8.4 `lag` / `lead` — so sánh kỳ trước / kỳ sau

```python
w_lag = Window.orderBy("order_month")
monthly = (monthly
    .withColumn("revenue_thang_truoc", F.lag("revenue", 1).over(w_lag))
    .withColumn("tang_truong",
        F.round((F.col("revenue") - F.col("revenue_thang_truoc"))
                / F.col("revenue_thang_truoc") * 100, 1)))   # % tăng so tháng trước
monthly.orderBy("order_month").show()
```

`lag(col, n)` lấy giá trị **n dòng trước**, `lead(col, n)` lấy **n dòng sau** (trong cửa sổ đã sắp). Tháng đầu tiên không có "tháng trước" → `lag` trả `null` (nên tăng trưởng tháng đó là null — đúng).

---

## 📚 Ánh xạ nguồn (Source mapping)

> **Cuốn 2 — Chương 3 "Spark DataFrame & Spark SQL" (tr.231–244):** phần lõi của tuần — DataFrame API (`select/filter/groupBy/join`), Spark SQL (`createOrReplaceTempView` + `spark.sql`) lấy từ đây. **BT1 "RDD vs DataFrame" (tr.267)** được nối tiếp ở mục 2 (vì sao DataFrame + Catalyst > RDD thô).
>
> **Bổ sung ngoài sách (trên dữ liệu thật ở MinIO — sách chỉ minh họa ngắn, không có cụm + S3A):**
> - **Parquet / `partitionBy` / small-files / `repartition` vs `coalesce`** — kiến thức **data lake** bắt buộc của DE, sách trình bày sơ; ta đào sâu trên `s3a://` thật.
> - **Broadcast join + `autoBroadcastJoinThreshold`** — kỹ thuật tối ưu join lõi; minh họa bằng `.explain()` và Spark UI trên cặp `order_items × products`.
> - **`cache/persist`** và **AQE (bật mặc định 3.5)** — nối tiếp phần lazy eval/AQE đã giới thiệu ở **Tuần 5**.
> - **Window functions trong Spark** — ánh xạ trực tiếp từ **window SQL (Tháng 1, Tuần 3)** sang `pyspark.sql.Window`.
>
> **Pattern tham chiếu đã verify:** `airflow-astro/include/jobs/etl_ecommerce.py` (đọc raw → broadcast join → ghi Parquet `partitionBy("order_month")` → nạp Postgres). Mọi config S3A, công thức doanh thu, và số liệu (**95 dòng**, **29.614.586.702.600 VND**) trong giáo án **khớp file này**.

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| DataFrame | Bảng phân tán có schema (bất biến, lười) |
| Transformation / Action | Phép biến đổi (lười, dựng kế hoạch) / Phép kích hoạt (chạy thật: `count`/`show`/`write`) |
| `select` / `drop` / `withColumn` | Chọn cột / Bỏ cột / Thêm-sửa cột dẫn xuất |
| `filter` / `where` | Lọc dòng (hai tên cho cùng một phép) |
| `F.col("x")` | Tham chiếu cột chính tắc (cho phép biểu thức) |
| `when / otherwise` | Phân nhánh logic (giống `CASE WHEN`) |
| `na.fill` / `na.drop` | Điền giá trị thiếu / Bỏ dòng thiếu |
| `to_date` / `date_format` | Ép chuỗi → ngày / Định dạng ngày thành chuỗi |
| `groupBy().agg()` | Gom nhóm + tổng hợp nhiều chỉ số |
| `distinct` / `dropDuplicates` | Khử trùng toàn bộ cột / Khử trùng theo tập khóa |
| Join: inner / left / right / outer | Kết trong / trái / phải / đầy đủ |
| Temp view | Khung nhìn tạm trong session (cho Spark SQL) |
| Catalyst optimizer | Bộ tối ưu kế hoạch của Spark SQL (chung cho API & SQL) |
| Parquet | Định dạng cột, nhị phân, nhúng schema (cho phân tích) |
| Columnar / Row-oriented | Lưu theo cột / theo dòng |
| Predicate pushdown | Đẩy điều kiện lọc xuống tầng đọc (bỏ qua block nhờ min/max) |
| Column pruning | Chỉ đọc các cột cần |
| `partitionBy` | Phân vùng dữ liệu theo cột (thành thư mục con) |
| Partition pruning | Chỉ đọc thư mục phân vùng khớp điều kiện |
| Cardinality (low/high) | Số lượng giá trị phân biệt của cột (ít / nhiều) |
| Small-files problem | Vấn đề quá nhiều file nhỏ → đọc chậm, tốn metadata |
| `repartition` / `coalesce` | Chia lại (shuffle, đều) / Gộp giảm (không shuffle) |
| Shuffle | Xáo dữ liệu qua mạng giữa các executor (thao tác đắt nhất) |
| Broadcast join | Phát bản sao bảng nhỏ tới mọi executor để join cục bộ |
| `autoBroadcastJoinThreshold` | Ngưỡng auto-broadcast (mặc định 10MB) |
| Sort-Merge Join / Broadcast Hash Join | Join mặc định (shuffle cả hai) / Join phát bảng nhỏ (không shuffle bảng lớn) |
| `cache` / `persist` / `unpersist` | Giữ kết quả trong bộ nhớ / Giữ (chọn mức) / Giải phóng |
| AQE (Adaptive Query Execution) | Tối ưu kế hoạch lúc chạy (bật mặc định 3.5) |
| Skew join | Join lệch (một khóa quá nhiều dòng) |
| Window function | Hàm cửa sổ (tính theo nhóm dòng, không gộp) |
| `Window.partitionBy().orderBy()` | Khung cửa sổ: nhóm + thứ tự |
| `row_number` / `rank` / `dense_rank` | Số thứ tự duy nhất / Hạng nhảy bậc / Hạng không nhảy |
| `sum().over(...)` | Tổng lũy kế (running total) trên cửa sổ |
| `lag` / `lead` | Giá trị dòng trước / dòng sau trong cửa sổ |

---

## Tóm tắt

- **DataFrame là kế hoạch lười, bất biến.** `select/filter/withColumn/when/na.*` biến đổi cột-dòng; `groupBy().agg()` tổng hợp; chọn **JOIN** đúng kiểu và dùng **khóa chuỗi** (`on="order_id"`) để tránh cột trùng.
- **Tính `revenue` TRƯỚC khi join `products`** để tránh đụng độ cột `unit_price` (dùng `order_items.unit_price`). Đối chiếu **bảng gold**: **95 dòng**, tổng **29.614.586.702.600 VND** (tổng = cộng các `round(sum)` theo nhóm).
- **Spark SQL** (`createOrReplaceTempView` + `spark.sql`) và DataFrame API biên dịch xuống **cùng kế hoạch** — chọn theo gu, trộn được cả hai.
- **Parquet > CSV** nhờ lưu theo **cột + nén + nhúng schema + predicate pushdown/column pruning**. `partitionBy` cột **low-cardinality** (`order_month`), **không bao giờ** cột high-cardinality (`order_id`).
- **`repartition`** (shuffle, đều, tăng/giảm) vs **`coalesce`** (không shuffle, chỉ giảm) — dùng để tránh **small-files problem**.
- **Broadcast join** phát bản sao bảng nhỏ tới mọi executor → **bỏ shuffle bảng lớn**; auto bật khi < **10MB**. Tắt `autoBroadcastJoinThreshold=-1` để **thấy** Sort-Merge vs Broadcast trong `.explain()`.
- **`cache`** chỉ khi dùng lại ≥ 2 lần và đủ RAM; **AQE** (bật mặc định 3.5) tự gộp partition, đổi join, xử skew.
- **Window functions**: `row_number` cho top-N mỗi nhóm; `sum().over()` cho lũy kế; `lag/lead` so sánh kỳ trước/sau.

## Tự kiểm tra

1. Vì sao một dây chuyền `df.select(...).filter(...).withColumn(...)` **chưa chạy gì** cho tới khi gọi `.count()` hay `.write`? Khái niệm này tên là gì (Tuần 5)?
2. Cả `order_items` và `products` đều có cột `unit_price`. Để tính doanh thu đúng, bạn join trước rồi tính, hay tính trước rồi join? Vì sao, và `unit_price` nào là đúng?
3. Khác nhau giữa `df.join(o, "order_id")` và `df.join(o, df.order_id == o.order_id)` là gì? Cái nào gây lỗi "ambiguous column" về sau và vì sao?
4. Khi nào dùng `left` join thay vì `inner`? Cho một câu hỏi nghiệp vụ trên dữ liệu e-commerce mà `left` join giúp **phát hiện** dữ liệu mồ côi (FK gãy).
5. Nêu **4 lý do** Parquet nhanh/gọn hơn CSV cho phân tích. "Predicate pushdown" và "column pruning" nghĩa là gì?
6. Vì sao **không** được `partitionBy("order_id")`? Điều gì xảy ra với data lake nếu lỡ làm vậy?
7. Bạn vừa ghi ra **2.000 file nhỏ** trên lake. Dùng `repartition` hay `coalesce` để gộp lại trước khi ghi, và cái nào **không** gây shuffle?
8. `products` có 5.000 dòng. Khi join với `order_items` (3M dòng), Spark **tự** broadcast hay không, vì sao? Muốn **nhìn thấy** khác biệt giữa Sort-Merge và Broadcast trong `.explain()`, bạn phải đặt config nào?
9. Vì sao broadcast join **tránh được shuffle bảng lớn**? Khi nào **không** nên broadcast?
10. Nêu một tình huống **nên** `cache()` và một tình huống **không** nên. AQE bật mặc định ở Spark 3.5 làm 3 việc gì?
11. Để lấy **top-3 sản phẩm theo doanh thu trong mỗi category**, bạn dùng window nào và hàm nào (`row_number` hay `rank`)? Vì sao thường chọn `row_number`?
12. Một window **chỉ có `orderBy`** (không `partitionBy`) in cảnh báo "moving all data to a single partition". Trên bảng 19 dòng thì có sao không? Còn trên 3 triệu dòng?
