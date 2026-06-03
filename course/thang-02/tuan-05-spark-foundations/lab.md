# Lab Tuần 5 — Job PySpark đầu tiên trên cụm Spark thật

> Bạn sẽ **dựng cụm Spark standalone (1 master + 2 worker)**, kiểm tra cụm khỏe trên Spark UI, rồi viết và chạy **bốn job PySpark tăng dần độ khó**: từ `spark.range()`, RDD word-count, đọc DataFrame từ MinIO (`s3a://raw/products.csv`), đến *tận mắt* quan sát **lazy evaluation** bằng `df.explain()`. Mọi lệnh và code dưới đây bám đúng hạ tầng **đã kiểm chứng chạy thật** (ảnh `de-spark:3.5.8`, MinIO S3A, Spark 3.5).

> 🧪 **Quy ước chạy của lab này (rất quan trọng):**
> - Bạn **soạn file `.py` trên máy thật** trong thư mục `thang-02/docker/jobs/`. Thư mục đó đã được **mount** vào cả master lẫn worker tại `/opt/spark/jobs/`, nên lưu file xong là container thấy ngay (không cần build lại).
> - Bạn **LUÔN chạy job bằng `spark-submit` TRONG container master** (client mode). Chạy driver từ host sẽ **treo** — đây là cái bẫy số 1 của cụm standalone (giải thích ở `giao-an.md` mục 3.1).
> - Mọi kết quả `print/show/explain` sẽ **in thẳng ra terminal** nơi bạn submit.

## Mục tiêu lab

Hết lab, bạn sẽ:

1. Dựng được cụm Spark + MinIO + Postgres và xác nhận **2 worker ALIVE** trên Spark UI (http://localhost:8090).
2. Viết & submit một job PySpark tối thiểu (`spark.range()`) trên cụm; đọc kết quả và thấy app trên Spark UI.
3. Viết **RDD word-count** (`parallelize` → `flatMap`/`map`/`reduceByKey` → action) và giải thích từng bước.
4. Đọc `s3a://raw/products.csv` thành DataFrame với `header`/`inferSchema`, dùng `printSchema/show/count/select/filter` và Spark SQL.
5. **Chứng minh lazy evaluation**: chuỗi transformation không chạy gì cho tới action; đọc `df.explain()` và nhận ra nút `AdaptiveSparkPlan`.
6. Định vị application/executor trên Spark UI 8090 và biết cổng 4040 (DAG trực quan) vì sao không mở được trong cụm này.

---

## Chuẩn bị

> Toàn bộ phần này theo **`thang-02/docker/README-setup.md`** — đây là nguồn chân lý cho hạ tầng. Dưới đây là phần tối thiểu cần cho Tuần 5.

**1) Dựng cụm + service nền** (lần đầu build ảnh ~vài phút). Từ shell máy thật:

```bash
cd thang-02/docker
cp .env.example .env                 # nếu chưa có file .env
docker build -t de-spark:3.5.8 .     # build ảnh Spark tùy biến (apache/spark 3.5.8 + jar S3A/JDBC)
docker compose up -d                 # postgres + minio + pgadmin + spark master/worker-1/worker-2
docker compose ps                    # tất cả phải "running"/"healthy"
```

**2) Kiểm tra cụm khỏe — Spark UI.** Mở **http://localhost:8090** → mục **Workers** phải hiện **2 worker ở trạng thái `ALIVE`** (mỗi worker 2 core / 2 GiB). Nếu chỉ thấy 0–1 worker, xem `docker compose logs spark-worker-1 spark-worker-2`.

> ✅ **Checkpoint Chuẩn bị-A:** `docker compose ps` thấy 6 container chạy; **http://localhost:8090** hiện **2 Workers ALIVE**. Chưa đạt thì **dừng lại sửa** trước khi đi tiếp — mọi bước sau đều cần cụm khỏe.

**3) Nạp dữ liệu thô vào MinIO** (Bước 4 cần `s3a://raw/products.csv`). Theo README §4 — sinh dữ liệu rồi upload lên bucket `raw/`:

```bash
# (a) sinh dữ liệu lớn (1 lần) — ~1.000.000 đơn / ~2.999.770 dòng hàng
cd ../datasets && python generate_big_data.py && cd ../docker

# (b) upload 4 CSV lên bucket raw/ bằng mc (dùng network de_shared)
docker run --rm --network de_shared -v "$(pwd)/../datasets/output:/data:ro" --entrypoint sh minio/mc -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin && mc cp /data/*.csv local/raw/ && mc ls local/raw/"
```

`mc ls local/raw/` phải liệt kê 4 file: `customers.csv`, `products.csv`, `orders.csv`, `order_items.csv`. (Có thể xem trực quan ở MinIO Console http://localhost:9001, đăng nhập `minioadmin/minioadmin`.)

> ✅ **Checkpoint Chuẩn bị-B:** `mc ls local/raw/` thấy **4 file CSV**. (Hoặc thấy chúng trong bucket `raw` ở MinIO Console.)

**4) (Khuyến khích) Smoke test** — xác nhận cụm + S3A + JDBC đều OK trước khi tự viết job:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/smoke_test.py
```

Dòng cuối phải in `🎉 SMOKE TEST PASSED`. (File `smoke_test.py` đã có sẵn trong `jobs/` — cũng là **khuôn mẫu SparkSession** ta sao lại trong các bước dưới.)

---

## Bước 1 — Job PySpark tối thiểu: `spark.range()`

Mục tiêu: chạy được *một* job trên cụm và thấy nó xuất hiện trên Spark UI. Tạo file **`thang-02/docker/jobs/hello_spark.py`**:

```python
"""Bước 1 — job Spark tối thiểu: tạo dữ liệu bằng spark.range() và tổng hợp."""
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("tuan05-hello")
    .getOrCreate()          # --master đã truyền qua spark-submit nên không cần .master() ở đây
)
spark.sparkContext.setLogLevel("WARN")

# spark.range(n) tạo 1 DataFrame phân tán có cột 'id' = 0..n-1 (không cần đọc file)
df = spark.range(0, 1_000_000)
print(">>> Kiểu của df:", type(df))
print(">>> Số phân vùng (partition) của df:", df.rdd.getNumPartitions())

# count() là ACTION → giờ job mới thật sự chạy trên cụm
print(">>> Tổng số dòng:", df.count())

# Một phép tổng hợp nhỏ (groupBy → có shuffle): đếm theo id chẵn/lẻ
res = (df.withColumn("parity", F.when(F.col("id") % 2 == 0, "chẵn").otherwise("lẻ"))
         .groupBy("parity").count().orderBy("parity"))
res.show()      # show() cũng là ACTION

spark.stop()
print("✅ Bước 1 xong.")
```

Chạy (trong container master):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/hello_spark.py
```

> ✅ **Checkpoint 1:** terminal in `Tổng số dòng: 1000000` và một bảng 2 dòng (`chẵn 500000`, `lẻ 500000`). **Trong lúc** job chạy, mở **http://localhost:8090** → mục **Running Applications** thấy app tên **`tuan05-hello`**; xong thì nó nằm ở **Completed Applications**. Bấm vào tên app để xem danh sách **executor** (sẽ thấy executor trên worker-1 và/hoặc worker-2).

> 💡 Nếu app chạy xong "chớp nhoáng" không kịp thấy ở Running, cứ xem ở **Completed Applications**. Muốn nhường máy cho việc khác, thêm `--conf spark.cores.max=1`.

---

## Bước 2 — RDD word-count (API cấp thấp)

Mục tiêu: làm quen RDD và *cảm nhận* lazy eval qua bài kinh điển. Tạo **`thang-02/docker/jobs/wordcount_rdd.py`**:

```python
"""Bước 2 — word-count bằng RDD: parallelize -> flatMap/map/reduceByKey -> action."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("tuan05-wordcount-rdd").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
sc = spark.sparkContext          # SparkContext = cửa vào API RDD

lines = [
    "the cat sat on the mat",
    "the dog sat on the log",
    "the cat and the dog",
]
rdd = sc.parallelize(lines, numSlices=3)     # phân tán list thành RDD 3 partition

# Chuỗi TRANSFORMATION (tất cả LAZY — chưa chạy gì):
counts = (rdd
    .flatMap(lambda line: line.split())      # tách câu thành từ:  "the cat" -> "the","cat"
    .map(lambda w: (w.lower(), 1))           # mỗi từ -> (từ, 1)
    .reduceByKey(lambda a, b: a + b))        # gom theo khóa (CẦN SHUFFLE)

print(">>> Trước khi gọi action, chưa có job nào chạy. Gọi collect() bây giờ:")
for word, n in sorted(counts.collect(), key=lambda x: (-x[1], x[0])):   # collect() = ACTION
    print(f"    {word:>5} : {n}")

spark.stop()
print("✅ Bước 2 xong.")
```

Chạy:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/wordcount_rdd.py
```

> ✅ **Checkpoint 2:** kết quả đúng là `the: 6`, `cat: 2`, `dog: 2`, `sat: 2`, `on: 2`, `and: 1`, `log: 1`, `mat: 1`. Tự trả lời: **dòng nào** trong code thật sự kích hoạt tính toán? (Đáp: `collect()`. Ba phép `flatMap/map/reduceByKey` chỉ dựng DAG.) Phép nào ở đây cần **shuffle**? (Đáp: `reduceByKey`.)

---

## Bước 3 — DataFrame đọc từ MinIO (`s3a://raw/products.csv`)

Mục tiêu: API chính của DE — DataFrame có cấu trúc, đọc từ data lake. Vì có đụng `s3a://`, SparkSession **phải có khối cấu hình S3A** (sao y `smoke_test.py`). Tạo **`thang-02/docker/jobs/products_df.py`**:

```python
"""Bước 3 — DataFrame cơ bản: đọc products.csv từ MinIO, printSchema/show/count/select/filter + Spark SQL."""
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("tuan05-products-df")
    # --- MinIO / S3A: BẮT BUỘC khi đọc s3a:// (sao y smoke_test.py) ---
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# header=True: dòng đầu là tên cột; inferSchema=True: Spark tự đoán kiểu (quét thêm 1 lượt)
products = (spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("s3a://raw/products.csv"))

print(">>> Schema (tên cột + kiểu Spark tự suy ra):")
products.printSchema()
# cột mong đợi: product_id, product_name, category, subcategory, unit_price, cost

print(">>> 5 dòng đầu:")
products.show(5, truncate=False)

print(">>> Tổng số sản phẩm:", products.count())     # ACTION

# select + filter (đều LAZY cho tới khi show/count)
expensive = (products
    .select("product_id", "category", "unit_price")
    .filter(F.col("unit_price") > 10_000_000))
print(">>> Sản phẩm > 10 triệu (5 dòng):")
expensive.show(5, truncate=False)
print(">>> Số sản phẩm > 10 triệu:", expensive.count())

# Spark SQL: cùng Catalyst, viết bằng SQL thuần
products.createOrReplaceTempView("products")
print(">>> Số sản phẩm & giá TB theo category (Spark SQL):")
spark.sql("""
    SELECT category, COUNT(*) AS n, ROUND(AVG(unit_price)) AS avg_price
    FROM products
    GROUP BY category
    ORDER BY n DESC
""").show()

spark.stop()
print("✅ Bước 3 xong.")
```

Chạy:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/products_df.py
```

> ✅ **Checkpoint 3:** `printSchema()` liệt kê đúng 6 cột (`product_id`, `product_name`, `category`, `subcategory`, `unit_price`, `cost`); `Tổng số sản phẩm: 5000`; bảng Spark SQL hiện **5 category** (`Electronics`, `Home`, `Fashion`, `Books`, `Sports`) với cột `n` và `avg_price`. Nếu gặp `403`/`S3AFileSystem`, kiểm tra lại khối cấu hình S3A và rằng đã upload file ở Chuẩn bị-B.

---

## Bước 4 — Quan sát LAZY EVALUATION & đọc `explain()`

Đây là bước "aha" của tuần. Mục tiêu: **chứng minh** transformation không chạy gì cho tới action, và **đọc kế hoạch** Catalyst dựng. Tạo **`thang-02/docker/jobs/lazy_explain.py`**:

```python
"""Bước 4 — lazy evaluation: chuỗi transformation im lặng tới khi gặp action; đọc explain()."""
import time
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("tuan05-lazy-explain")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Đọc file TRƯỚC (tách khỏi phép đo). LƯU Ý: inferSchema=True khiến Spark QUÉT FILE NGAY
# tại dòng này để suy ra kiểu (một job nhỏ ở bước đọc) — đây là NGOẠI LỆ của tính lười.
products = (spark.read.option("header", True).option("inferSchema", True)
            .csv("s3a://raw/products.csv"))   # ← schema đã biết sau dòng này

print(">>> [A] Dựng chuỗi transformation TRÊN df đã đọc — KỲ VỌNG: gần như tức thì, KHÔNG job mới.")
t0 = time.time()
df = (products
        .filter(F.col("unit_price") > 10_000_000)        # transformation (lazy)
        .select("product_id", "category", "unit_price")  # transformation (lazy)
        .withColumn("price_million", F.round(F.col("unit_price") / 1_000_000, 1)))  # lazy
print(f"    Dựng xong chuỗi sau {time.time()-t0:.3f}s (KHÔNG job nào chạy — chỉ ghi vào DAG).")

print("\n>>> [B] explain() — IN KẾ HOẠCH, KHÔNG chạy job. Đọc từ DƯỚI lên:")
df.explain()        # physical plan; dùng df.explain(True) nếu muốn xem cả parsed/analyzed/optimized

print("\n>>> [C] GIỜ gọi ACTION (count) — job thật sự chạy:")
t1 = time.time()
n = df.count()
print(f"    count() = {n}  (mất {time.time()-t1:.3f}s — đây mới là lúc đọc & tính thật)")

print("\n>>> [D] Gọi action LẦN NỮA (show) — Spark TÍNH LẠI TỪ ĐẦU (không tự cache):")
df.show(5, truncate=False)

spark.stop()
print("✅ Bước 4 xong.")
```

Chạy:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/lazy_explain.py
```

**Cách đọc output `explain()` (mục B).** Bạn sẽ thấy đại loại:

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false                              ◀── (1) nút AQE: AQE ĐANG BẬT
+- Project [product_id, category, unit_price, ... price_million] ◀── (2) chỉ giữ cột cần (column pruning)
   +- Filter (isnotnull(unit_price) AND (unit_price > 1.0E7))    ◀── (3) lọc — đẩy xuống sát nguồn đọc
      +- FileScan csv [product_id, category, unit_price, ...]    ◀── (4) đọc file (đáy = nguồn)
```

> ✅ **Checkpoint 4 (tự trả lời 3 ý):**
> 1. Khâu **[A]** (chỉ dựng chuỗi trên `products` đã đọc) **nhanh hơn hẳn** khâu **[C]** (gọi `count()`) — chứng tỏ `filter/select/withColumn` **không** chạy job. (`count()` ra **`<số sản phẩm > 10 triệu>`**, khớp con số ở Bước 3.) Còn việc đọc file `inferSchema` thì *đã quét ngay* ở dòng trước [A] — đó là **ngoại lệ** của tính lười (xem `giao-an.md` §4.4).
> 2. Trong plan ở **[B]**, thấy nút **`AdaptiveSparkPlan`** (AQE bật) và `Filter`/`Project` được đẩy xuống sát `FileScan` (tối ưu của Catalyst).
> 3. Khâu **[D]** (`show` lần 2) khiến Spark **đọc & tính lại từ đầu** — vì DataFrame **không tự cache** (gợi mở `cache()` của Tuần 6).

> 💡 **Về Spark UI và DAG trực quan:** sơ đồ **job → stage → task** dạng đồ thị nằm ở **Application UI cổng 4040**, nhưng cụm Docker này **không map 4040 ra host** (chỉ map Master UI 8090). Vì vậy trong khóa, **`explain()` là cách chính** để xem kế hoạch. Trên **8090** bạn vẫn xem được app `tuan05-lazy-explain` ở Completed và danh sách executor + log. *(Tùy chọn, không bắt buộc:* nếu muốn xem DAG trực quan, thêm `- "4040:4040"` vào service `spark-master` trong `docker-compose.yml` rồi `docker compose up -d spark-master`, sau đó mở http://localhost:4040 **trong khi** một job đang chạy — nhưng việc này đụng tới hạ tầng đã verify nên hãy cẩn thận.)*

---

## Bài tập tự làm

Làm trên cùng cụm. Lưu mỗi bài thành file `.py` riêng trong `jobs/` (đặt tên gợi nhớ), submit theo đúng mẫu.

1. **(RDD) Đếm số khác nhau:** sửa `wordcount_rdd.py` để đếm **số TỪ phân biệt** (distinct words) và **tổng số từ** trong đoạn văn. Gợi ý: `flatMap` rồi dùng `.distinct().count()` và `.count()`. Chỉ ra dòng nào là action.
2. **(DataFrame) Phân tích orders:** đọc `s3a://raw/orders.csv` (header, inferSchema). In `printSchema()`, đếm tổng số đơn, và đếm **số đơn theo `order_status`** (gợi ý: `groupBy("order_status").count()`). Bao nhiêu % đơn ở trạng thái `completed`?
3. **(Spark SQL) Top sản phẩm đắt:** từ `products.csv`, dùng **Spark SQL** liệt kê **10 sản phẩm `unit_price` cao nhất** (cột `product_id`, `category`, `unit_price`), sắp xếp giảm dần.
4. **(Lazy/`explain`) So sánh kế hoạch:** với `orders.csv`, tạo `df1 = orders.filter(status='completed').select(...)` và `df2 = orders.select(...).filter(status='completed')` (đảo thứ tự filter/select). Gọi `explain()` cho cả hai. Plan vật lý có **khác nhau không**? Giải thích (gợi ý: Catalyst).
5. **(Nâng cao — partition & shuffle)** Trên `df = spark.range(0, 10_000_000)`, in `df.rdd.getNumPartitions()`. Sau đó `df.groupBy((F.col("id") % 5).alias("g")).count()` rồi `.explain()`. Tìm trong plan từ khóa **`Exchange`** (đó chính là **shuffle**) và nói nó nằm ở ranh giới giữa mấy stage.

<details>
<summary><b>Lời giải gợi ý (bấm để mở)</b></summary>

**Bài 1 — distinct words (RDD).** Thêm vào sau khi có `words = rdd.flatMap(lambda l: l.split()).map(str.lower)`:
```python
words = rdd.flatMap(lambda line: line.split()).map(lambda w: w.lower())   # transformation (lazy)
print("Tổng số từ      :", words.count())            # ACTION
print("Số từ phân biệt :", words.distinct().count()) # distinct() lazy; .count() là ACTION
```
Với đoạn văn mẫu: tổng **17** từ (6+6+5), **8** từ phân biệt. *Hai dòng `.count()` là action; `flatMap/map/distinct` chỉ dựng DAG.*

**Bài 2 — orders theo status.**
```python
orders = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/orders.csv")
orders.printSchema()                 # order_id, customer_id, order_date, order_status, payment_method, ship_city
total = orders.count()               # 1000000
by_status = orders.groupBy("order_status").count().orderBy(F.desc("count"))
by_status.show()
done = orders.filter(F.col("order_status") == "completed").count()
print(f"completed = {done} ({done/total:.1%})")
```
Tổng **1.000.000** đơn; tỉ lệ `completed` ~**67%** (bộ sinh dữ liệu đặt completed ×4 trong 6 trạng thái). *Lưu ý cần khối cấu hình S3A trong SparkSession.*

**Bài 3 — top 10 đắt nhất (Spark SQL).**
```python
products.createOrReplaceTempView("products")
spark.sql("""
    SELECT product_id, category, unit_price
    FROM products
    ORDER BY unit_price DESC
    LIMIT 10
""").show(truncate=False)
```
(Tương đương DataFrame API: `products.orderBy(F.desc("unit_price")).select("product_id","category","unit_price").show(10)`.)

**Bài 4 — đảo filter/select.** Hai physical plan **giống nhau**. Vì DataFrame lazy, **Catalyst** tối ưu *cả chuỗi* trước khi chạy: nó luôn đẩy `Filter` xuống sát `FileScan` (predicate pushdown) và chỉ giữ cột cần (column pruning), bất kể bạn viết filter trước hay sau select. Đây chính là lợi thế DataFrame so với RDD: *bạn mô tả ý định, Spark tự sắp xếp cách chạy tối ưu.*

**Bài 5 — Exchange = shuffle.**
```python
df = spark.range(0, 10_000_000)
print("partitions ban đầu:", df.rdd.getNumPartitions())   # thường = số core của cụm
df.groupBy((F.col("id") % 5).alias("g")).count().explain()
```
Trong physical plan sẽ có một (hoặc hai) nút **`Exchange hashpartitioning(...)`** — đó là **shuffle** do `groupBy` tạo ra để gom các dòng cùng khóa `g` về cùng nơi. Nút `Exchange` chính là **ranh giới giữa hai stage**: stage trước Exchange đọc + tính cục bộ (partial aggregate), stage sau Exchange gộp kết quả theo khóa (final aggregate). (Có thể thấy `AdaptiveSparkPlan` bọc ngoài và cả `partial_count`/`count` quanh Exchange.)

</details>

---

## Nộp gì

1. **Bốn file job** trong `thang-02/docker/jobs/`: `hello_spark.py`, `wordcount_rdd.py`, `products_df.py`, `lazy_explain.py` (chạy được bằng đúng lệnh `spark-submit` ở mỗi bước).
2. **Các file bài tập** (`.py`) bạn làm được (ít nhất Bài 1–4).
3. **Một file `ket-qua-tuan05.md`** (hoặc ảnh chụp terminal) gồm:
   - Output các checkpoint 1–4 (đặc biệt: con số `count()` ở Bước 3/4, bảng category ở Bước 3).
   - **1 ảnh chụp Spark UI http://localhost:8090** thấy **2 Workers ALIVE** và một application của bạn (ở Running hoặc Completed).
   - Trả lời ngắn 3 câu: *(a)* Trong `lazy_explain.py`, vì sao khâu [A] nhanh hơn [C]? *(b)* Nút `AdaptiveSparkPlan` trong `explain()` nghĩa là gì? *(c)* Vì sao phải submit trong container master, không phải từ host?

> ✅ **Tiêu chí đạt:** (1) Spark UI 8090 hiện **2 worker ALIVE**; (2) `products_df.py` in `Tổng số sản phẩm: 5000` và bảng **5 category**; (3) `lazy_explain.py` cho thấy [A] ≪ [C] về thời gian và plan có nút **`AdaptiveSparkPlan`**; (4) `wordcount_rdd.py` ra `the: 6`.

---

## Ước lượng thời gian

| Phần | Nội dung | Thời gian |
|---|---|---|
| Chuẩn bị | Build ảnh, `up`, kiểm 2 worker ALIVE, nạp dữ liệu vào MinIO, smoke test | ~1.5h |
| Bước 1 | Job `spark.range()` + xem app trên Spark UI | ~1h |
| Bước 2 | RDD word-count + hiểu lazy/shuffle | ~1.5h |
| Bước 3 | DataFrame đọc MinIO + Spark SQL | ~2h |
| Bước 4 | Lazy evaluation + đọc `explain()` (bước "aha") | ~1.5h |
| Bài tập | 5 bài (RDD, DataFrame, SQL, explain, shuffle) | ~1.5h |
| **Tổng** | | **~9h** |
