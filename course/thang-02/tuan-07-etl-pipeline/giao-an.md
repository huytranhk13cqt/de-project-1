# Tuần 7 — ETL/ELT Pipeline & Data Quality (Xây pipeline xử lý dữ liệu sạch, chạy lại an toàn)

> **Tháng 2 — Xử lý & Pipeline · Khóa Beginner → Junior Data Engineer**
> Tuần 5–6 bạn đã học **Spark**: kiến trúc driver/executor, DataFrame API, đọc/ghi Parquet, **broadcast join**, partition, đọc dữ liệu từ MinIO. Tuần này ta dùng tất cả những thứ đó để **lắp ráp một ETL pipeline hoàn chỉnh**: đọc dữ liệu thô từ data lake → làm sạch & biến đổi → ghi ra các tầng → nạp bảng tổng hợp xuống warehouse. Đồng thời học hai kỹ năng "nghề" mà sách giáo khoa hay bỏ qua: **idempotency** (chạy lại không nhân đôi) và **data quality** (tự kiểm dữ liệu bằng assertion). Pipeline xây ở đây chính là job mà **Tuần 8 (Airflow)** sẽ điều phối.

## Thời lượng (~20–25h)

| Khối | Nội dung | Thời gian gợi ý |
|---|---|---|
| Lý thuyết 1 | ETL vs ELT: định nghĩa, khi nào dùng cái nào, vì sao lakehouse thiên ELT | ~2.5h |
| Lý thuyết 2 | Medallion (bronze/silver/gold) ánh xạ sang `raw`→`processed`→`curated`+Postgres | ~2.5h |
| Lý thuyết 3 | Giải phẫu ETL PySpark: Extract → Transform → Load (từng bước) | ~4h |
| Lý thuyết 4 | Idempotency: ghi đè partition, JDBC write modes (append/overwrite/truncate) | ~2h |
| Lý thuyết 5 | **Data Quality bằng assertion** (trọng tâm) + nhắc GX/Soda | ~3h |
| Lý thuyết 6 | Pitfalls Spark cho ETL: `collect`/`toPandas`, small-files, UDF vs built-in | ~2h |
| Thực hành | `lab.md`: xây `etl_ecommerce.py` từng bước + `assert_dq` + idempotent | ~6h |
| Tự kiểm tra & bài tập | Câu hỏi ôn + bài tập mở rộng | ~2h |

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Phân biệt ETL và ELT** — đâu là thứ tự "Transform rồi Load" vs "Load rồi Transform", và **giải thích vì sao** kiến trúc lakehouse hiện đại (như cụm MinIO + Spark + Postgres của ta) thiên về ELT.
2. **Ánh xạ mô hình medallion** (bronze/silver/gold) vào hạ tầng cụ thể: `raw` (bronze) → `processed` (silver) → `curated` + bảng Postgres (gold), và nói rõ **mỗi tầng làm gì**.
3. **Viết một ETL PySpark hoàn chỉnh**: Extract (đọc raw từ MinIO), Transform (ép kiểu, khử trùng lặp, lọc, tính `revenue`, **broadcast join** products, thêm `order_month`), Load (ghi Parquet phân vùng lên lake + nạp bảng gold xuống Postgres qua JDBC).
4. **Làm pipeline idempotent** — chạy lại nhiều lần cho **cùng một kết quả**, không nhân đôi dữ liệu — bằng `overwrite`/`partitionBy` cho lake và hiểu rõ các **JDBC write mode** (append/overwrite/truncate).
5. **Viết hàm data-quality bằng assertion PySpark** — kiểm row-count, null ở khóa, uniqueness, range, domain — chạy **sau mỗi tầng**, và biết **đặt kiểm gì ở tầng nào** cho đúng ngữ nghĩa.
6. **Nhận diện và tránh các pitfall Spark phổ biến trong ETL**: `collect()`/`toPandas()` gây OOM driver, vấn đề small-files, và vì sao ưu tiên hàm built-in hơn UDF Python.
7. **Đóng gói job** sao cho **Tuần 8 (Airflow)** gọi lại được mà không phải sửa — tách `build_spark()`, `main()`, và để các bước log rõ ràng.

## Kiến thức cần có trước

- **Tuần 5–6 (Spark):** `SparkSession`, DataFrame API (`select`, `filter`, `withColumn`, `groupBy`, `agg`, `join`), đọc/ghi **Parquet**, **`broadcast()`**, `partitionBy`, `repartition`, hiểu **lazy evaluation** (transformation vs action). Đã đọc/ghi được MinIO qua S3A.
- **Tuần 4 (Data Modeling):** mô hình **medallion** (raw→staging→core) và star schema — Tuần 7 sẽ **ánh xạ lại medallion lên data lake**, không dạy từ đầu.
- **Hạ tầng Tháng 2 đang chạy** (xem `thang-02/docker/README-setup.md`): cụm Spark `master + worker×2`, MinIO (buckets `raw/processed/curated`), Postgres `dwh`. Submit job **trong container master**.
- **Dữ liệu trên `s3a://raw/`** (sinh bằng `datasets/generate_big_data.py`, seed 42): `customers` 50k, `products` 5k, `orders` 1.000.000, `order_items` 2.999.770.

---

## 1. ETL vs ELT — hai thứ tự, một mục tiêu

### 1.1 Định nghĩa

Cả ETL và ELT đều gồm ba việc: **E**xtract (trích xuất từ nguồn), **T**ransform (làm sạch/biến đổi/tổng hợp), **L**oad (nạp vào đích). Khác nhau ở **thứ tự của T và L**:

- **ETL (Extract → Transform → Load):** biến đổi dữ liệu **trước**, rồi mới nạp **kết quả đã sạch** vào kho đích. Việc biến đổi chạy ở một engine xử lý riêng (Spark, một server ETL…), và kho đích chỉ nhận dữ liệu cuối. Đây là mô hình **cổ điển** — sinh ra từ thời kho dữ liệu đắt đỏ, dung lượng quý, nên người ta chỉ nạp đúng cái cần.
- **ELT (Extract → Load → Transform):** nạp dữ liệu thô (gần như nguyên trạng) vào đích **trước**, rồi biến đổi **ngay bên trong** đích bằng chính sức mạnh tính toán của nó. Đây là mô hình **hiện đại** — sinh ra khi lưu trữ trở nên rẻ (object storage như S3/MinIO) và engine truy vấn đủ mạnh (Spark, warehouse cloud) để biến đổi tại chỗ.

```
ETL:   Nguồn ──Extract──▶ [Engine biến đổi] ──Transform──▶ Load ──▶ Kho (chỉ có dữ liệu sạch)

ELT:   Nguồn ──Extract──▶ Load ──▶ Kho/Lake (giữ cả thô) ──Transform tại chỗ──▶ bảng sạch
```

### 1.2 Khi nào dùng cái nào?

| Tiêu chí | Thiên về **ETL** | Thiên về **ELT** |
|---|---|---|
| Dung lượng đích | Đắt/hạn chế (warehouse cũ) | Rẻ (object storage / lake) |
| Sức tính toán của đích | Yếu (chỉ lưu trữ) | Mạnh (Spark, warehouse cloud) |
| Có cần giữ dữ liệu thô? | Không nhất thiết | **Có** — để truy vết & biến đổi lại |
| Nhu cầu thay đổi | Logic biến đổi ổn định | Cần linh hoạt, thử nghiệm nhiều lần |
| Dữ liệu nhạy cảm (PII) | Lọc/che **trước** khi nạp | Phải cẩn thận (thô đã nằm trong đích) |

> **Câu chốt:** *ETL* phù hợp khi đích đắt và logic ổn định; *ELT* phù hợp khi lưu trữ rẻ và bạn muốn giữ thô để biến đổi đi biến đổi lại.

### 1.3 Vì sao lakehouse hiện đại thiên về ELT?

Ba lý do, đều đúng với hạ tầng của ta:

1. **Lưu trữ rẻ → giữ luôn dữ liệu thô.** MinIO (mô phỏng S3) lưu file Parquet/CSV với giá rẻ. Ta **không cần** vứt bỏ dữ liệu thô để tiết kiệm chỗ → nạp thẳng vào `raw/` rồi biến đổi sau. Có bản gốc thì khi phát hiện lỗi logic, ta **dựng lại** các tầng sau mà không phải lấy lại từ nguồn.
2. **Engine xử lý ngay trên lake.** Spark đọc thẳng Parquet trên MinIO và biến đổi tại chỗ — chính là "Transform" của ELT chạy *trên* dữ liệu đã *Load*. Không cần một server ETL trung gian.
3. **Linh hoạt cho phân tích thay đổi.** Câu hỏi nghiệp vụ luôn đổi. Giữ thô + biến đổi bằng code (Spark/SQL) cho phép tạo bảng gold mới bất cứ lúc nào mà không phải sửa khâu ingestion.

> **Soi vào hạ tầng của ta — vừa ELT vừa ETL:** dữ liệu thô đã *được Load sẵn* lên `s3a://raw/` ở khâu ingestion → đoạn "E-L" đã xong. Bước **raw → silver → gold ngay trên lake** mang tính **ELT** (biến đổi tại chỗ, giữ thô). Còn bước cuối **nạp bảng gold xuống Postgres** lại mang tính **ETL** (đã tổng hợp xong mới Load vào warehouse). Thực tế hai cách **đan xen** nhau — đừng tranh cãi nhãn dán, hãy hiểu *vì sao* mỗi bước chọn thứ tự đó.

---

## 2. Kiến trúc Medallion ánh xạ lên data lake

Ở **Tuần 4**, ta đã gặp medallion (đồng → bạc → vàng) cho **warehouse** (raw → staging → core). Tuần này ta **ánh xạ chính mô hình đó lên data lake + warehouse** của Tháng 2. Ý tưởng không đổi: **dữ liệu "chín dần" qua từng tầng**, mỗi tầng một trách nhiệm.

### 2.1 Ba tầng — mỗi tầng làm gì

```
      s3a://raw/  (BRONZE)            s3a://processed/  (SILVER)        s3a://curated/ + Postgres (GOLD)
   ┌────────────────────┐         ┌────────────────────────┐        ┌──────────────────────────────┐
   │ CSV thô, NGUYÊN     │  Spark  │ Parquet đã LÀM SẠCH:    │ Spark  │ Bảng TỔNG HỢP sẵn cho phân     │
   │ TRẠNG từ nguồn:     │────────▶│ - ép kiểu              │───────▶│ tích/báo cáo:                  │
   │ customers, products,│ extract │ - khử trùng lặp        │ aggreg │ - curated/revenue_by_month_*   │
   │ orders, order_items │         │ - lọc đơn completed     │        │   (Parquet)                    │
   │ (đọc, KHÔNG sửa)    │         │ - tính revenue, join   │        │ - bảng Postgres (JDBC) cho BI  │
   └────────────────────┘         │ - thêm order_month     │        └──────────────────────────────┘
                                   │ - phân vùng theo tháng │
                                   └────────────────────────┘
```

| Tầng | Bucket / đích | Vai trò | Đặc trưng kỹ thuật |
|---|---|---|---|
| **Bronze** | `s3a://raw/` | Bản gốc nguyên trạng từ nguồn. Đọc để truy vết & dựng lại. **Không bao giờ sửa.** | CSV (có `header`), kiểu dữ liệu chưa chuẩn |
| **Silver** | `s3a://processed/` | Dữ liệu đã **sạch & chuẩn hóa nhẹ**: đúng kiểu, hết trùng lặp, đã lọc, đã tính số đo, đã join ngữ cảnh. Dùng lại cho nhiều bảng gold khác nhau. | Parquet, **phân vùng** theo `order_month` |
| **Gold** | `s3a://curated/` + bảng Postgres | Dữ liệu **tổng hợp sẵn** (pre-aggregated) sẵn sàng cho dashboard/BI. | Parquet (lake) + bảng warehouse (JDBC) cho công cụ BI |

> **Vì sao tách Postgres ra khỏi lake ở tầng gold?** Lake (Parquet) hợp để Spark/notebook đọc; nhưng công cụ BI và analyst quen với **SQL trên warehouse**. Nên ta ghi bảng gold **cả hai nơi**: Parquet trên `curated/` (cho pipeline phía sau) **và** bảng Postgres (cho người dùng cuối). Ánh xạ với Tuần 4: bảng gold này tương đương lớp **DWS** (fact tổng hợp sẵn) của case study.

### 2.2 Vì sao lại phân tầng? (nhắc lại, áp vào lake)

1. **Truy vết & dựng lại:** bronze giữ bản gốc → nếu logic silver/gold sai, sửa code rồi **chạy lại từ bronze**, không cần lấy lại từ nguồn.
2. **Tách trách nhiệm:** mỗi tầng một việc rõ ràng → dễ kiểm thử **từng tầng** (ta sẽ chạy DQ sau mỗi tầng).
3. **Tái dùng silver:** nhiều bảng gold khác nhau (doanh thu theo tháng, top sản phẩm, theo vùng…) cùng dựa trên **một** silver đã làm sạch — không làm sạch lại nhiều lần.

---

## 3. Giải phẫu một ETL PySpark — Extract → Transform → Load

Đây là phần "ruột" của tuần. Ta mổ xẻ pipeline e-commerce theo đúng ba khâu E-T-L. (Phần lắp ráp thành file hoàn chỉnh nằm ở `lab.md`; ở đây ta hiểu **vì sao mỗi bước làm vậy**.)

### 3.1 Khung job — vì sao tách `build_spark()` và `main()`

```python
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import broadcast

def build_spark() -> SparkSession:
    return (SparkSession.builder.appName("etl-ecommerce")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate())

def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    # ... extract → transform → load ...
    spark.stop()

if __name__ == "__main__":
    main()
```

- **Tách `build_spark()` riêng** để cấu hình S3A (endpoint MinIO, key, `path.style.access`, tắt SSL, provider) gom một chỗ → dễ đọc, dễ tái dùng.
- **`if __name__ == "__main__": main()`** là điểm mấu chốt cho **Tuần 8**: Airflow gọi job này qua `SparkSubmitOperator` với `application=".../etl_ecommerce.py"`. File chạy độc lập bằng `spark-submit` **và** được Airflow gọi lại — **cùng một file, không sửa gì**.

> **Lưu ý S3A:** đây là kiến thức Tuần 6, ta chỉ **áp dụng**: `path.style.access=true` (MinIO không dùng virtual-host kiểu AWS), `connection.ssl.enabled=false` (MinIO nội bộ chạy HTTP), `SimpleAWSCredentialsProvider` (dùng access/secret key tĩnh).

### 3.2 Extract — đọc raw từ MinIO

```python
orders   = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/orders.csv")
items    = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/order_items.csv")
products = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/products.csv")
```

- **`header=True`** vì CSV có dòng tiêu đề.
- **`inferSchema=True`** cho Spark tự đoán kiểu (quét dữ liệu một lượt). Tiện cho học; trong production người ta thường **khai schema tường minh** (`StructType`) để đọc nhanh hơn (khỏi quét đoán) và **chống trôi schema**. Ta sẽ **ép kiểu tường minh** ở bước Transform để chắc chắn.
- **Không đọc `customers.csv`** ở pipeline này: bảng gold mục tiêu là *doanh thu theo tháng × category*, chỉ cần `orders × order_items × products`. **Đọc đúng cái cần** — đừng nạp bảng thừa.

> **Lazy evaluation (ôn Tuần 5):** ba dòng `spark.read` ở trên **chưa** đọc dữ liệu thật — Spark mới chỉ ghi nhận kế hoạch. Việc đọc chỉ xảy ra khi gặp **action** (như `.count()`, `.write`). Vì thế đặt một `.count()` để log số dòng là một **action** thật sự kích hoạt đọc.

### 3.3 Transform — trái tim của pipeline (silver)

Ta đi từng phép biến đổi và **lý do**:

**(a) Khử trùng lặp + tính số đo**

```python
items_clean = (items
    .dropDuplicates(["order_item_id"])                                  # mỗi dòng hàng chỉ 1 lần
    .withColumn("revenue", F.col("quantity") * F.col("unit_price") * (1 - F.col("discount"))))
```

- **`dropDuplicates(["order_item_id"])`**: nếu khâu ingestion lỡ nạp trùng (chạy lại, gửi lại file…), ta khử theo **khóa nghiệp vụ** `order_item_id`. Đây vừa là làm sạch, vừa góp phần **idempotency** (mục 4).
- **`revenue = quantity * unit_price * (1 - discount)`**: đúng công thức doanh thu/dòng đã chốt từ Tuần 4. Dùng **hàm cột built-in** (`F.col`, phép nhân) — **không** dùng UDF Python (xem mục 6.3).

**(b) Join để gắn ngữ cảnh + lọc + thêm cột thời gian**

```python
fact = (items_clean
    .join(orders.select("order_id", "order_date", "order_status"), "order_id", "inner")
    .join(broadcast(products.select("product_id", "category")), "product_id", "inner")  # products nhỏ → broadcast
    .filter(F.col("order_status") == "completed")
    .withColumn("order_month", F.date_format("order_date", "yyyy-MM")))
```

- **Join với `orders`** (inner): lấy `order_date`, `order_status`. Chỉ `select` đúng cột cần → giảm dữ liệu khuấy qua mạng (shuffle).
- **`broadcast(products...)`** (kiến thức Tuần 6): `products` chỉ 5k dòng — rất nhỏ. **Broadcast** nó tới mọi executor để join **không cần shuffle** bảng lớn `order_items` (~3M dòng). Đây là **tối ưu join kinh điển** cho big × small.
- **`filter(order_status == "completed")`**: chỉ tính doanh thu đơn **đã hoàn tất** (loại `cancelled`/`returned`). ⚠️ **Thứ tự quan trọng cho DQ:** phép kiểm *domain* của `order_status` phải chạy **trước** bộ lọc này (xem mục 5.4) — sau khi lọc thì tất cả đều là `completed`, kiểm domain thành **vô nghĩa**.
- **`date_format("order_date", "yyyy-MM")`** → cột `order_month` dạng `"2024-07"` để (1) phân vùng silver theo tháng, (2) `groupBy` ở gold.

**(c) Ghi silver — Parquet phân vùng theo tháng**

```python
(fact.select("order_id", "product_id", "category", "quantity", "revenue", "order_date", "order_month")
    .repartition("order_month")
    .write.mode("overwrite").partitionBy("order_month")
    .parquet("s3a://processed/fact_sales/"))
```

- **`partitionBy("order_month")`**: tách thành các thư mục `order_month=2024-07/...`. Lợi: truy vấn lọc theo tháng chỉ đọc đúng partition (**partition pruning**, Tuần 6).
- **`repartition("order_month")` trước khi ghi**: gom dữ liệu cùng tháng về cùng một số ít task → **mỗi partition ra ít file lớn** thay vì hàng trăm file nhỏ. Đây là cách **né small-files problem** (mục 6.2).
- **`mode("overwrite")`**: ghi đè → chạy lại không chồng thêm dữ liệu cũ (mục 4).

### 3.4 Gold — tổng hợp doanh thu theo tháng × category

```python
gold = (fact.groupBy("order_month", "category")
    .agg(F.round(F.sum("revenue"), 0).alias("revenue"),
         F.countDistinct("order_id").alias("orders"))
    .orderBy("order_month", "category"))

gold.write.mode("overwrite").parquet("s3a://curated/revenue_by_month_category/")
```

- **`groupBy("order_month", "category").agg(sum(revenue), countDistinct(order_id))`**: đây là bước "tổng hợp sẵn" đặc trưng của tầng gold.
- **`F.round(F.sum("revenue"), 0)`**: làm tròn về số nguyên VND. ⚠️ **Giữ nguyên công thức và kiểu này** — số tự-kiểm của tuần (tổng doanh thu) phụ thuộc đúng vào `sum(quantity*unit_price*(1-discount))` rồi `round(...,0)`. **Đừng** chèn ép kiểu `decimal/numeric` làm đổi cách làm tròn → sẽ lệch tổng.

### 3.5 Load — nạp bảng gold xuống Postgres (JDBC)

```python
(gold.write.format("jdbc")
    .option("url", "jdbc:postgresql://postgres:5432/dwh")
    .option("dbtable", "public.revenue_by_month_category")
    .option("user", "deuser").option("password", "depass")
    .option("driver", "org.postgresql.Driver")
    .mode("overwrite").option("truncate", "false")
    .save())
```

- **`format("jdbc")`** + URL/credentials/driver: cấu hình kết nối Postgres `dwh`.
- **`mode("overwrite")` + `truncate=false`**: ghi đè bảng đích. Ý nghĩa chi tiết của các write mode (và đánh đổi `truncate=true` vs `false`) ở **mục 4.3** — đây là phần idempotency.

---

## 4. Idempotency — chạy lại không nhân đôi

### 4.1 Vì sao pipeline PHẢI idempotent?

**Idempotent** = chạy **một lần hay nhiều lần** cũng cho **cùng một kết quả** ở đích. Đây là yêu cầu **sống còn** vì pipeline thật **sẽ chạy lại**:

- **Retry sau lỗi:** mạng chập, executor chết → Airflow (Tuần 8) **tự retry** task. Nếu mỗi lần retry lại *thêm* dữ liệu, bảng gold sẽ phình lên sai bét.
- **Backfill / chạy lại:** sửa logic rồi chạy lại cả khoảng thời gian.
- **Chạy theo lịch:** `@daily` chạy lại mỗi ngày — không được cộng dồn trùng.

> **Phản ví dụ kinh điển (KHÔNG idempotent):** dùng `mode("append")` cho bảng gold. Chạy 3 lần → dữ liệu **nhân ba**. Tổng doanh thu hóa ra gấp 3 lần thật — một lỗi rất khó phát hiện bằng mắt.

### 4.2 Idempotency trên data lake (Parquet)

- **`mode("overwrite")`**: Spark **xóa rồi ghi lại** đường dẫn đích. Chạy lại bao nhiêu lần, nội dung `processed/fact_sales/` và `curated/...` vẫn **đúng một bản**.
- **`partitionBy("order_month")` + overwrite**: ghi đè theo **thư mục partition**. (Với job batch toàn phần như của ta, ghi đè cả thư mục là đủ. Khi chỉ muốn ghi lại **một số tháng** mà giữ các tháng khác, người ta bật `spark.sql.sources.partitionOverwriteMode=dynamic` để overwrite **chỉ những partition có trong dữ liệu mới** — kiến thức mở rộng, lab có nhắc.)
- **`dropDuplicates(["order_item_id"])`** ở Transform: chốt chặn nếu nguồn lỡ có dòng trùng.

### 4.3 JDBC write modes — append / overwrite / truncate

Khi ghi xuống Postgres, `.mode(...)` quyết định hành vi với **bảng đang tồn tại**:

| `.mode(...)` | Hành vi với bảng đang có | Idempotent? | Khi nào dùng |
|---|---|---|---|
| `append` | Chèn thêm dòng vào cuối | **KHÔNG** (chạy lại → nhân đôi) | Khi mỗi lần chạy là dữ liệu **mới hoàn toàn** (vd log theo ngày, đã chống trùng ở chỗ khác) |
| `overwrite` (mặc định) | **DROP bảng** rồi tạo lại + ghi | **CÓ** | Bảng tổng hợp dựng lại toàn phần mỗi lần (như gold của ta) |
| `overwrite` + `truncate=true` | **TRUNCATE** (xóa sạch dòng) rồi ghi, **giữ bảng/schema/index** | **CÓ** | Như trên nhưng muốn **giữ schema/index/ràng buộc** đã định nghĩa sẵn |
| `error` / `ignore` | Báo lỗi / bỏ qua nếu bảng đã có | — | Hiếm dùng cho ETL |

> ⚠️ **Chi tiết dễ sai (đã ghi trong job mẫu):** `overwrite` **mặc định DROP** cả bảng — index và kiểu cột bạn tự định nghĩa sẽ **mất** (Spark tạo lại bảng theo kiểu nó tự suy ra). Nếu bạn đã tạo sẵn bảng với index/kiểu chuẩn và muốn **giữ** chúng, dùng `.option("truncate", "true")`. Job mẫu của ta để `truncate=false` (chấp nhận drop+recreate) vì bảng gold đơn giản, không có index quan trọng — nhưng bạn phải **hiểu mình đang chọn gì**, đừng copy mù.

> **Cách nhớ:** `append` = cộng thêm (nguy hiểm khi retry); `overwrite` = thay mới hoàn toàn (an toàn, idempotent); `truncate=true` = thay mới nhưng giữ "vỏ" bảng.

---

## 5. Data Quality bằng assertion (TRỌNG TÂM)

Pipeline chạy xong **không có lỗi** chưa chắc dữ liệu **đúng**. Doanh thu âm, khóa null, dòng trùng, status lạ — những thứ này không làm Spark báo lỗi nhưng làm **báo cáo sai**. **Data Quality (DQ)** là việc *chủ động kiểm tra dữ liệu* và **dừng pipeline nếu không đạt**.

### 5.1 Vì sao DQ — và vì sao dạy bằng assertion đơn giản

Triết lý: **fail fast** — thà pipeline **dừng và báo lỗi** còn hơn âm thầm nạp dữ liệu rác xuống warehouse rồi để analyst phát hiện sau ba tuần. Với người mới, **cách khuyến nghị** là viết vài hàm assertion PySpark/SQL nhỏ:

- **Minh bạch:** bạn thấy *chính xác* mình kiểm gì, bằng đúng DataFrame API đã học.
- **Nhẹ:** vài chục dòng, không thêm dependency, không khái niệm mới.
- **Đủ tốt** cho phần lớn pipeline batch ở quy mô khóa học / startup nhỏ.

### 5.2 Năm phép kiểm DQ cốt lõi

| Phép kiểm | Hỏi gì | Cài bằng PySpark |
|---|---|---|
| **Row count > 0** | Pipeline có ra dữ liệu không? (bắt "pipeline rỗng") | `df.count() > 0` |
| **Null ở khóa** | Khóa nối/định danh có bị thiếu? | `df.filter(F.col(k).isNull()).count() == 0` |
| **Uniqueness** | Khóa có bị trùng? | `df.count() == df.dropDuplicates(keys).count()` |
| **Range (miền số)** | Giá trị có trong khoảng hợp lệ? (vd `quantity` 1–4) | `df.filter(~F.col(c).between(lo, hi)).count() == 0` |
| **Domain (tập giá trị)** | Giá trị có thuộc tập cho phép? (vd `order_status`) | `df.filter(~F.col(c).isin(allowed)).count() == 0` |

### 5.3 Thiết kế `assert_dq` — các hàm nhỏ, GHÉP theo tầng

**Điểm mấu chốt (và là lỗi tinh vi hay gặp):** *không* viết **một** hàm `assert_dq(df)` cứng nhắc kiểm cả 5 thứ trên cùng một DataFrame — vì **các cột không cùng tồn tại** ở mọi tầng, và một số phép kiểm chỉ **có ý nghĩa** ở đúng một tầng. Thay vào đó viết **vài helper nhỏ, tham số hóa**, rồi **ghép** đúng cái cần cho từng tầng:

```python
def check_row_count(df, name):
    n = df.count()
    assert n > 0, f"[DQ] {name}: rỗng (row_count=0)"
    print(f"[DQ] {name}: row_count={n:,} OK")

def check_not_null(df, cols, name):
    for c in cols:
        bad = df.filter(F.col(c).isNull()).count()
        assert bad == 0, f"[DQ] {name}: cột '{c}' có {bad} null"
    print(f"[DQ] {name}: không null ở {cols} OK")

def check_unique(df, keys, name):
    total, distinct = df.count(), df.dropDuplicates(keys).count()
    assert total == distinct, f"[DQ] {name}: trùng {total - distinct} theo {keys}"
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

Cả khối trên ~30 dòng. **Chính sự nhỏ gọn này là lập luận** vì sao người mới nên bắt đầu ở đây thay vì một framework nặng.

Rồi **gói** chúng thành một hàm DQ **cho mỗi tầng** — chính là "hàm `assert_dq` chạy sau mỗi tầng" mà ta gọi trong `main()`:

```python
def assert_dq_raw(orders, items, products):
    check_unique(items, ["order_item_id"], "raw.order_items")
    check_range(items, "quantity", 1, 4, "raw.order_items")
    check_not_null(items, ["order_item_id", "order_id", "product_id"], "raw.order_items")
    check_not_null(orders, ["order_id", "customer_id"], "raw.orders")
    check_domain(orders, "order_status", ["completed","cancelled","returned"], "raw.orders")
    check_not_null(products, ["product_id"], "raw.products")

def assert_dq_silver(fact):
    check_row_count(fact, "silver.fact")
    check_not_null(fact, ["order_id","product_id","category","revenue"], "silver.fact")

def assert_dq_gold(gold):
    check_row_count(gold, "gold.revenue_by_month_category")
```

Hai lớp: **`check_*`** = viên gạch (tham số hóa); **`assert_dq_<tầng>`** = bức tường (ghép đúng gạch cho đúng tầng). Lớp wrapper giúp `main()` đọc gọn (`assert_dq_silver(fact)`) — sạch sẽ cho cả Tuần 8.

> **`assert` raise → fail-fast:** khi một phép kiểm sai, `assert` ném `AssertionError`, job **dừng ngay** với code thoát khác 0. Đó chính là tín hiệu để **Tuần 8** cho Airflow đánh dấu task **failed → retry/alert**.

### 5.4 ĐẶT phép kiểm ở ĐÚNG tầng (quan trọng nhất)

Mỗi phép kiểm phải chạy ở tầng mà **cột tồn tại** và **còn ý nghĩa**:

| Phép kiểm | Chạy ở đâu | **Vì sao đúng tầng đó** |
|---|---|---|
| `check_unique(items, ["order_item_id"])` | **raw order_items** (trước dedup) | Phát hiện trùng *ngay từ nguồn*, trước khi `dropDuplicates` xóa dấu vết |
| `check_range(items, "quantity", 1, 4)` | **raw order_items** | `quantity` ∈ 1–4 theo luật sinh dữ liệu; kiểm sớm |
| `check_not_null(items, ["order_id","product_id","order_item_id"])` | **raw order_items** | Khóa nối phải có trước khi join (null khóa → mất dòng khi inner join) |
| `check_not_null(orders, ["order_id","customer_id"])` | **raw orders** | Khóa nối của orders |
| `check_domain(orders, "order_status", ["completed","cancelled","returned"])` | **raw orders — TRƯỚC bộ lọc `completed`** | ⚠️ Chạy **sau** `.filter(order_status=="completed")` thì *mọi* dòng đều là `completed` → phép kiểm **luôn đúng nhưng vô nghĩa** |
| `check_row_count(gold, ...)` | **gold** | Bắt "pipeline rỗng": nếu lọc/join làm mất sạch dòng, gold rỗng → phải dừng |

> **Bài học cốt lõi:** một phép kiểm "đặt sai chỗ" vẫn **xanh** (pass) nhưng **không bảo vệ** gì cả — như lắp chuông báo cháy trong tủ lạnh. DQ tốt = **đúng phép kiểm, đúng tầng, đúng thời điểm**.

### 5.5 DQ phải dùng phép tính phân tán — KHÔNG `collect()`/`toPandas()`

Mọi helper trên đều dùng `.filter(...).count()` — **phép tính phân tán** chạy trên cụm. **Tuyệt đối không** viết DQ kiểu kéo dữ liệu về driver:

```python
# ❌ SAI — kéo 3 triệu dòng về driver → OOM
rows = items.collect()
bad = [r for r in rows if r.quantity < 1 or r.quantity > 4]

# ✅ ĐÚNG — đếm phân tán, chỉ trả về 1 con số
bad = items.filter(~F.col("quantity").between(1, 4)).count()
```

Đây chính là cầu nối sang **pitfall mục 6.1**: người mới hay viết DQ bằng `collect()` rồi vòng `for` Python — đúng logic nhưng **giết driver** ở quy mô triệu dòng.

### 5.6 Khi nào cần khung lớn? (chỉ NHẮC)

Assertion thủ công đủ cho phần lớn nhu cầu. Khi tổ chức lớn cần **DQ như một hệ thống** (hàng trăm rule, báo cáo DQ, versioning, tích hợp catalog), có hai lựa chọn phổ biến:

- **Great Expectations (GX):** mạnh, có "data docs" trực quan. Nhưng bản **GX 1.0 (2024)** **khá nặng cho người mới** — phải nắm ~6 khái niệm (Data Context, Data Source, Data Asset, Batch, Expectation Suite, Checkpoint) **trước khi viết được phép kiểm đầu tiên**. So với 5 dòng `filter().count()` của ta, đó là một bước nhảy lớn.
- **Soda (Soda Core / SodaCL):** khai báo DQ bằng YAML (`SodaCL`), nhẹ hơn GX, hợp khi muốn tách rule khỏi code.

> **Khuyến nghị của khóa:** **bắt đầu bằng assertion** (hiểu rõ mình kiểm gì). Cân nhắc GX/Soda **khi** số lượng rule và nhu cầu báo cáo DQ vượt khả năng quản lý bằng tay. (Còn **dbt tests** — kiểm DQ ngay trong tầng transform SQL — để dành **Tháng 3**.)

---

## 6. Pitfalls Spark cho ETL

Ba cái bẫy khiến job "chạy được trên dữ liệu nhỏ" nhưng **sập khi lên triệu dòng**.

### 6.1 `collect()` / `toPandas()` → OOM driver

- **`collect()`** kéo **toàn bộ** dữ liệu từ các executor **về driver** (một process, RAM hữu hạn). Với 3 triệu dòng → driver **hết bộ nhớ (OOM)** và chết.
- **`toPandas()`** còn tệ hơn: gom hết về driver **rồi** dựng một pandas DataFrame trong RAM driver.
- **Đúng:** giữ mọi thứ ở dạng Spark DataFrame, để Spark phân tán. Chỉ kéo về driver những thứ **nhỏ và cố định**: một con số (`.count()`), một giá trị tổng (`.first()[0]`), hoặc `.show(20)` / `.limit(n)` để xem mẫu.

> **Quy tắc:** *driver chỉ nên nhận kết quả nhỏ (vài dòng/vài số).* Nếu bạn định `collect()` rồi lặp `for` trong Python → gần như chắc chắn có cách làm bằng DataFrame API phân tán.

### 6.2 Small-files problem

- **Hiện tượng:** ghi Parquet phân vùng mà mỗi partition lại bị xé thành **hàng trăm/ngàn file tí hon** (vì DataFrame có quá nhiều partition trong bộ nhớ). Đọc lại **rất chậm** (mỗi file là một lần mở/đóng, tốn metadata) — đặc biệt đau trên object storage như S3/MinIO.
- **Cách tránh (đã dùng ở 3.3):** **`repartition("order_month")`** (hoặc `coalesce`) **trước khi `write.partitionBy`** để gom dữ liệu cùng tháng về ít task → mỗi partition ra **ít file lớn**.
- **Nhắc:** `repartition(n)` gây **shuffle** (chia lại đều, có thể tăng số partition); `coalesce(n)` **gộp** không shuffle (chỉ giảm). Chọn theo nhu cầu — chi tiết ở Tuần 6.

### 6.3 UDF Python vs hàm built-in

- **UDF (User-Defined Function) Python**: hàm Python bạn tự viết áp lên cột. Vấn đề: Spark phải **chuyển dữ liệu giữa JVM ↔ Python** từng dòng (serialize/deserialize), và **không tối ưu hóa** được qua Catalyst → **chậm hơn nhiều**.
- **Hàm built-in (`pyspark.sql.functions`)**: chạy thẳng trong JVM, được Catalyst tối ưu. Ví dụ ta tính `revenue` bằng **phép nhân cột built-in** thay vì viết UDF Python nhân tay.
- **Quy tắc:** **luôn ưu tiên hàm built-in.** Chỉ viết UDF khi *thực sự* không có hàm built-in tương đương (và khi đó cân nhắc **pandas UDF** — vectorized, nhanh hơn UDF thường).

> **Soi vào job của ta:** mọi biến đổi (`revenue`, `order_month`, các phép kiểm DQ) đều bằng built-in. Đó là lý do job xử lý ~3M dòng gọn gàng trên cụm 4 core.

---

## 7. Đóng gói cho Airflow (cầu nối Tuần 8)

Tuần 8 sẽ **không sửa** `etl_ecommerce.py` — Airflow gọi lại đúng file này. Vì thế khi viết job, ta đã chuẩn bị sẵn:

1. **Entry point chuẩn:** `main()` + `if __name__ == "__main__"`. `SparkSubmitOperator` chỉ cần trỏ `application` tới file `.py`.
2. **Cấu hình tách bạch:** S3A config trong `build_spark()`; Airflow có thể truyền thêm conf (cores, memory) qua operator mà không đụng code.
3. **Fail-fast bằng exit code:** DQ `assert` sai → job thoát khác 0 → Airflow đánh dấu **failed** → kích hoạt **retry** (đã cấu hình `retries=2`) hoặc cảnh báo.
4. **Log rõ từng bước** (`[extract]`, `[silver]`, `[gold]`, `[load]`, `[DQ]`): để đọc log trong UI Airflow biết hỏng ở khâu nào.

```
Tuần 7 (job độc lập)                          Tuần 8 (Airflow điều phối)
spark-submit etl_ecommerce.py        ─────▶   start ▶ SparkSubmitOperator(etl_ecommerce.py) ▶ dq_check
(chạy tay, kiểm thử)                          (chạy theo lịch @daily, retry, DQ check sau)
```

> **Thông điệp:** một job ETL viết "đúng nghề" (tách hàm, idempotent, fail-fast, log rõ) thì **tự nhiên** dễ điều phối. Tuần 7 xây cái lõi; Tuần 8 chỉ quấn lớp điều phối quanh nó.

---

## 📚 Ánh xạ nguồn (Source mapping)

> **Cuốn 2 — Chương 4 "Thu thập & Xử lý Dữ liệu" (tr.287–299):** phần **ETL Extract/Transform/Load** và **ví dụ ETL bằng PySpark** lấy từ đây; **BT1 "ETL Pipeline với PySpark" (tr.343)** có thêm **logging & error-handling** — ta đưa vào dưới dạng log từng bước `[extract]/[silver]/[gold]/[load]` và fail-fast bằng `assert`.
>
> **Cuốn 2 — Chương 7 (tr.549):** **hàm data-quality bằng PySpark** — nền cho các helper `check_*` ở mục 5. Ta **mở rộng** thành bộ helper tham số hóa và nhấn mạnh **đặt đúng tầng**.
>
> **Bổ sung / hiện đại hóa (sách không có):**
> - **Mô hình medallion** (bronze/silver/gold) và việc **ánh xạ lên data lake** (`raw/processed/curated`).
> - **ELT** và lý do **lakehouse thiên ELT** (mục 1).
> - **Idempotency** (overwrite/partition, JDBC write modes) — kỹ năng "nghề" cho pipeline chạy lại.
> - **Đóng gói job để Airflow gọi** (Tuần 8).
> - Chỉ **nhắc** Great Expectations 1.0 (2024) và Soda như lựa chọn "khi cần khung lớn"; DQ chính dạy bằng assertion. (dbt tests để dành Tháng 3.)

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| ETL (Extract–Transform–Load) | Trích xuất → Biến đổi → Nạp (biến đổi *trước* khi nạp) |
| ELT (Extract–Load–Transform) | Trích xuất → Nạp → Biến đổi (nạp thô *trước*, biến đổi tại chỗ) |
| Medallion (Bronze/Silver/Gold) | Kiến trúc phân tầng đồng/bạc/vàng (thô / sạch / tổng hợp) |
| Data lake / Lakehouse | Hồ dữ liệu (lưu file thô) / Lakehouse (lake + tính năng warehouse) |
| Extract / Transform / Load | Trích xuất / Biến đổi / Nạp |
| Broadcast join | Join phát-tán bảng nhỏ tới mọi executor (không shuffle bảng lớn) |
| Partition / `partitionBy` | Phân vùng dữ liệu (theo cột) khi ghi để đọc lọc nhanh |
| Partition pruning | Cắt tỉa partition — chỉ đọc partition khớp điều kiện lọc |
| Idempotency | Tính lũy đẳng — chạy 1 hay nhiều lần cho cùng kết quả |
| Write mode (append/overwrite/truncate) | Chế độ ghi: chèn thêm / ghi đè (drop) / xóa-sạch-giữ-vỏ |
| Data Quality (DQ) | Chất lượng dữ liệu (kiểm tra chủ động) |
| Assertion | Phát biểu khẳng định — sai thì dừng (fail-fast) |
| Fail-fast | Dừng ngay khi phát hiện lỗi (thay vì nạp dữ liệu rác) |
| Row-count / Null / Uniqueness / Range / Domain | Đếm dòng / Thiếu giá trị / Trùng khóa / Khoảng hợp lệ / Tập giá trị hợp lệ |
| `collect()` / `toPandas()` | Kéo dữ liệu về driver (nguy cơ OOM) |
| OOM (Out Of Memory) | Hết bộ nhớ (thường ở driver khi gom dữ liệu lớn) |
| Small-files problem | Vấn đề quá nhiều file nhỏ (đọc chậm) |
| UDF (User-Defined Function) | Hàm tự định nghĩa (Python — chậm hơn built-in) |
| Catalyst | Bộ tối ưu truy vấn của Spark SQL |
| Great Expectations / Soda | Khung DQ lớn (chỉ nhắc — nặng hơn assertion cho người mới) |

---

## Tóm tắt

- **ETL = Transform rồi Load; ELT = Load rồi Transform.** Lakehouse hiện đại thiên **ELT** vì lưu trữ rẻ (giữ thô), engine biến đổi tại chỗ, linh hoạt. Hạ tầng của ta đan xen cả hai (raw→silver→gold là ELT; nạp gold xuống Postgres là ETL).
- **Medallion ánh xạ lên lake:** `raw`(bronze, thô) → `processed`(silver, sạch + phân vùng) → `curated`+Postgres (gold, tổng hợp sẵn). Mỗi tầng một trách nhiệm; bronze cho phép dựng lại.
- **ETL PySpark:** Extract (đọc raw, `header`+`inferSchema`) → Transform (`dropDuplicates`, `revenue`, **broadcast** products, lọc `completed`, `order_month`, ghi Parquet phân vùng) → Load (Parquet `curated` + JDBC Postgres).
- **Idempotency:** lake dùng `overwrite`+`partitionBy`; JDBC `overwrite` (drop) hoặc `overwrite`+`truncate=true` (giữ vỏ) là **an toàn**, còn `append` **nhân đôi** khi retry.
- **Data Quality (trọng tâm):** vài helper `check_*` nhỏ, **ghép theo tầng**, dùng `filter().count()` (phân tán). **Đặt đúng tầng** mới có ý nghĩa — đặc biệt kiểm `domain(order_status)` phải **trước** bộ lọc `completed`. `assert` → fail-fast → Airflow retry.
- **Pitfalls:** `collect()`/`toPandas()` → OOM driver; small-files → `repartition` trước `partitionBy`; UDF Python chậm → ưu tiên built-in.
- **Đóng gói:** `build_spark()` + `main()` + entry point + log từng bước → **Tuần 8** Airflow gọi lại không cần sửa.

## Tự kiểm tra

1. Nêu khác biệt **một câu** giữa ETL và ELT. Trong pipeline của ta, bước nào "ELT" và bước nào "ETL"? Vì sao?
2. Liệt kê 3 lý do lakehouse hiện đại thiên về ELT, gắn mỗi lý do với một thành phần hạ tầng cụ thể (MinIO / Spark / Postgres).
3. Ánh xạ `raw`/`processed`/`curated` sang bronze/silver/gold. Mỗi tầng làm **một việc chính** gì? Vì sao bảng gold ghi **cả** Parquet **lẫn** Postgres?
4. Vì sao dùng **`broadcast(products)`** thay vì join thường? Điều gì xảy ra nếu bảng broadcast quá lớn?
5. Một bạn dùng `.mode("append")` cho bảng gold rồi chạy pipeline 3 lần. Tổng doanh thu sẽ ra sao? Sửa thế nào cho **idempotent**? Khi nào nên dùng `truncate=true` thay vì `overwrite` mặc định?
6. Phép kiểm **domain** `order_status ∈ {completed,cancelled,returned}` phải chạy **trước hay sau** `filter(order_status=="completed")`? Nếu đặt sai, chuyện gì xảy ra (vẫn pass nhưng…)? 
7. Vì sao **không** viết DQ bằng `collect()` rồi vòng `for` Python? Viết lại phép kiểm "`quantity` ngoài [1,4]" bằng phép tính phân tán.
8. `check_unique(items, ["order_item_id"])` nên chạy **trước hay sau** `dropDuplicates(["order_item_id"])`? Vì sao?
9. Giải thích small-files problem và vì sao `repartition("order_month")` **trước** `partitionBy` giúp khắc phục.
10. Vì sao UDF Python thường chậm hơn hàm built-in? Nêu một biến đổi trong job của ta lẽ ra có thể viết bằng UDF nhưng ta đã dùng built-in.
11. Job cần những gì để **Tuần 8** Airflow gọi lại được mà không sửa code? (Nêu ít nhất 3 yếu tố.)
