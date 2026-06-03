# Lab Tuần 10 — Kafka + Spark Structured Streaming + PyFlink

> Đi kèm `giao-an.md`. Bạn sẽ: **(1)** tạo topic Kafka, viết **producer `confluent-kafka`** sinh sự kiện đơn hàng JSON liên tục + **consumer** in ra; **(2)** viết **Spark Structured Streaming** đọc topic → parse JSON → **watermark + tumbling window theo phút** → ghi **console** (`update`) **và Parquet** `s3a://processed/` (`append`), quan sát **checkpoint**; **(3)** viết **PyFlink Table API** giải **cùng bài toán window** → `print`; **(4)** **so sánh Spark vs Flink**. Tất cả dùng **đúng config đã verify** của stack `thang-03/docker`.
>
> ### ⚠️ Trạng thái kiểm chứng — đọc TRƯỚC khi làm
> - **Hạ tầng ĐÃ kiểm chứng** (xem `thang-03/docker/README-setup.md`): cụm Spark `de-spark:3.5.8` (đã bake connector Kafka), **Kafka 4.0 KRaft**, **Flink `de-flink:1.20.4` (PyFlink)**, MinIO, Postgres trên network `de_shared`. **Kafka + Spark Structured Streaming**: đọc 5 message, windowed agg **đúng** trên sink **console** mode `update` (`u1:2/40.0`, `u2:2/70.0`, `u3:1/40.0`) — PASS. **PyFlink + Kafka**: Table API `TUMBLE` event-time window in `+I[...]` ra TaskManager log — PASS.
> - **Phần BẠN tự chạy & quan sát:** (a) **producer `confluent-kafka` sinh dòng liên tục** và (b) **sink Parquet `append` ra `s3a://processed/`**. Hai phần này viết **đúng theo tài liệu chính chủ (đã research)** nhưng đi **nhánh code khác** với phần đã verify ở trên (console `update` vs Parquet `append`). Vì vậy lab viết theo hướng **bạn chạy thật trên máy mình và đối chiếu** — đừng coi "thấy file Parquet ngay" là điều hiển nhiên.
> - Nói cách khác: **khái niệm + sink console là chắc chắn; việc Parquet `append` ra file đúng lúc là phần bạn tự kiểm chứng** (và nó **phụ thuộc watermark** — xem Bước 2.5 & 2.7). Hãy *quan sát thật* và ghi lại (kể cả lỗi & cách gỡ).

## Mục tiêu lab

1. Tạo topic `orders`; viết & chạy **producer** (`confluent-kafka`, sinh đơn hàng JSON liên tục) + **consumer** (in ra theo group).
2. Viết & submit **Spark Structured Streaming**: Kafka → parse → watermark + tumbling 1 phút → **console (`update`) + Parquet (`append`)**; quan sát thư mục **checkpoint**.
3. Viết & chạy **PyFlink Table API**: cùng bài toán window trên `orders` → `print`; quan sát **TaskManager log**; hủy job đúng cách.
4. **So sánh Spark vs Flink**: lập bảng đối chiếu dựa trên những gì bạn quan sát thật.

**Ước lượng thời gian**: ~7h (xem bảng cuối lab).

---

## Bước 0 — Chuẩn bị: hạ tầng & client (LÀM TRƯỚC)

### 0.1 Bật stack Tháng 3 (network `de_shared`)

```bash
cd thang-03/docker
cp .env.example .env                       # nếu chưa có
docker build -t de-spark:3.5.8 .           # ảnh Spark (đã bake Iceberg + connector Kafka)
docker build -t de-flink:1.20.4 ./flink    # ảnh Flink + PyFlink + connector Kafka
docker compose up -d
docker compose ps                          # tất cả running/healthy
```

Kiểm tra nhanh các UI:
- **Spark Master UI** http://localhost:8090 → 2 worker **ALIVE**.
- **Flink UI** http://localhost:8089 → Task Slots = **2** (1 TaskManager × 2 slot).
- **MinIO Console** http://localhost:9001 (minioadmin/minioadmin) → đã có buckets `raw, processed, curated, warehouse` (do `minio-init` tạo). Ta ghi vào **`processed`**.

> Chi tiết & xử lý sự cố build: `thang-03/docker/README-setup.md`.

### 0.2 Tạo topic `orders`

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --topic orders --partitions 1 --replication-factor 1

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic orders
```

> ✅ **Self-check:** `--describe` in `Topic: orders  PartitionCount: 1  ReplicationFactor: 1` và một dòng `Partition: 0  Leader: 1`. (Nếu báo "already exists" do bạn tạo lại — không sao.)

### 0.3 Cài client Python trên host

Producer/consumer Python chạy **trên máy host** → bootstrap = **`localhost:9094`** (xem giáo án 2.4).

```bash
python3 -m venv .venv-kafka && source .venv-kafka/bin/activate   # (khuyến nghị) môi trường ảo
pip install confluent-kafka==2.14.2                              # client Kafka hiện đại (KHÔNG kafka-python)
python -c "import confluent_kafka; print(confluent_kafka.version())"   # in ('2.14.2', ...)
```

> ✅ **Tiêu chí Bước 0:** stack up; 3 UI OK; topic `orders` tồn tại; `confluent-kafka 2.14.2` import được.

---

## Bước 1 — Producer & Consumer bằng `confluent-kafka`

> **Lab gợi ý (1).** Producer sinh sự kiện đơn hàng JSON **liên tục, event-time tăng dần** (quan trọng: để watermark ở Bước 2 tiến lên và đẩy cửa sổ Parquet ra file). Consumer in ra theo consumer group.

### 1.1 Producer — `thang-03/datasets/order_producer.py`

Tạo file (chạy trên host):

```python
"""Producer đơn hàng -> Kafka topic 'orders' (JSON). Chạy TRÊN HOST -> bootstrap localhost:9094.
   Sinh liên tục, event-time (ts) TĂNG DẦN theo thời gian thực -> watermark hạ nguồn tiến lên."""
import json, time, random, signal, sys
from confluent_kafka import Producer

BOOTSTRAP = "localhost:9094"                 # client trên HOST -> 9094 (advertised listener HOST)
TOPIC = "orders"
USERS = ["u1", "u2", "u3", "u4"]

producer = Producer({"bootstrap.servers": BOOTSTRAP})
running = True
def stop(*_):                                # Ctrl-C -> dừng gọn (flush trước khi thoát)
    global running; running = False
signal.signal(signal.SIGINT, stop)

def delivered(err, msg):
    if err: print(f"[LỖI giao] {err}")
    else:   print(f"[OK] p{msg.partition()}@{msg.offset()}")

order_id = 1000
print(f"Bắt đầu sinh đơn vào topic '{TOPIC}' (Ctrl-C để dừng)...")
while running:
    order_id += 1
    order = {
        "order_id": order_id,
        "user_id":  random.choice(USERS),
        "amount":   round(random.uniform(10, 100), 1),
        "ts":       int(time.time() * 1000),       # epoch MILLIS = hợp đồng JSON CHUNG (Spark + Flink)
    }
    producer.produce(
        TOPIC,
        key=str(order["user_id"]),                 # cùng user -> cùng partition (giữ thứ tự theo key)
        value=json.dumps(order).encode("utf-8"),   # value PHẢI là bytes
        callback=delivered,
    )
    producer.poll(0)                               # phục vụ callback (không block)
    time.sleep(0.5)                                # ~2 đơn/giây -> event-time tiến đều

producer.flush()                                   # BẮT BUỘC: đẩy hết message còn trong hàng đợi trước khi thoát
print("\nĐã flush & dừng producer.")
```

Chạy (để **chạy liên tục** ở một terminal riêng):

```bash
cd thang-03/datasets
source ../docker/.venv-kafka/bin/activate     # nếu dùng venv ở Bước 0.3
python order_producer.py                       # sinh ~2 đơn/giây; Ctrl-C để dừng
```

> ✅ **Self-check:** in liên tục các dòng `[OK] p0@<offset>` với offset **tăng dần**. (Nếu treo/không in `[OK]`: kiểm tra `localhost:9094`, stack Kafka đang chạy; xem bảng lỗi 1.4.)

### 1.2 Consumer — `thang-03/datasets/order_consumer.py`

```python
"""Consumer đọc topic 'orders' theo consumer group, in ra. Chạy TRÊN HOST -> bootstrap localhost:9094."""
import json
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9094",   # HOST -> 9094
    "group.id": "orders-printer",            # consumer group (đổi tên -> đọc lại từ đầu)
    "auto.offset.reset": "earliest",         # group MỚI: đọc từ đầu topic
    "enable.auto.commit": True,
})
consumer.subscribe(["orders"])
print("Đang đọc 'orders' (Ctrl-C để dừng)...")
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:   continue
        if msg.error():   print(f"[LỖI] {msg.error()}"); continue
        order = json.loads(msg.value().decode("utf-8"))
        print(f"[NHẬN] off={msg.offset()} {order}")
finally:
    consumer.close()                         # rời group, commit offset cuối
```

Chạy ở **terminal thứ hai** (song song producer):

```bash
cd thang-03/datasets && source ../docker/.venv-kafka/bin/activate
python order_consumer.py
```

### 1.3 Quan sát để hiểu consumer group

1. Với producer đang chạy, consumer in `[NHẬN] ...` các đơn mới. **Ctrl-C** consumer rồi **chạy lại** (cùng `group.id="orders-printer"`) → **không** đọc lại đơn cũ, chỉ đọc đơn **mới** (offset đã commit theo group).
2. Đổi `group.id` thành `"orders-printer-2"` rồi chạy → đọc **lại từ đầu** topic (group mới + `earliest`).
3. (Tùy chọn) Mở **hai** consumer **cùng** group `"orders-printer"` cùng lúc: vì topic chỉ **1 partition**, chỉ **một** consumer nhận message (partition chỉ giao cho 1 consumer trong group). Tạo lại topic với `--partitions 2` để thấy hai consumer chia nhau.

> ✅ **Tiêu chí Bước 1:** producer sinh liên tục (offset tăng); consumer in ra; **giải thích được** vì sao cùng group không đọc lại, khác group đọc lại từ đầu.

### 1.4 Nếu gặp lỗi (Kafka client)

| Triệu chứng | Khắc phục |
|---|---|
| Producer/consumer treo, không có `[OK]`/`[NHẬN]` | Sai bootstrap: trên host phải `localhost:9094` (KHÔNG `kafka:9092`). Kiểm tra `docker compose ps` thấy `de_kafka` Up; cổng 9094 publish |
| `%3\|...\|FAIL ... localhost:9094 ... Connection refused` | Stack Kafka chưa chạy / cổng 9094 chưa sẵn → `docker compose up -d`, đợi vài giây |
| `ModuleNotFoundError: confluent_kafka` | Chưa cài / sai venv → `pip install confluent-kafka==2.14.2` trong môi trường đang dùng |
| Consumer không thấy message cũ | Đúng hành vi nếu **cùng** `group.id` đã commit offset → đổi `group.id` để đọc lại từ đầu |
| `UNKNOWN_TOPIC_OR_PART` | Chưa tạo topic `orders` → chạy lại Bước 0.2 |

---

## Bước 2 — Spark Structured Streaming (console + Parquet)

> **Lab gợi ý (2).** Job **chạy trong cụm Spark** → bootstrap `kafka:9092`. Đọc `orders` → parse JSON → **watermark 30s + tumbling 1 phút** theo event-time → **2 query song song**: console (`update`) + Parquet (`append`) trên `s3a://processed/`. Quan sát checkpoint local.

### 2.1 Viết job — `thang-03/docker/jobs/orders_stream.py`

Thư mục `thang-03/docker/jobs/` đã được **mount** vào container Spark tại `/opt/spark/jobs/`. Tạo file:

```python
"""Spark Structured Streaming: Kafka 'orders' -> parse JSON -> watermark + tumbling 1' -> console + Parquet.
   Job CHẠY TRONG cụm Spark -> kafka:9092. Checkpoint LOCAL /opt/spark/checkpoints (KHÔNG s3a).
   Submit: xem Bước 2.2 (truyền --conf S3A để ghi s3a://processed/)."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, sum as _sum
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

spark = (SparkSession.builder.appName("orders-stream")
         .master("spark://spark-master:7077")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# 1) Đọc thô từ Kafka (job trong network -> kafka:9092)
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "orders")
       .option("startingOffsets", "earliest")
       .load())

# 2) Parse JSON từ cột value; ts(millis) -> event_time
schema = StructType([
    StructField("order_id", LongType()),
    StructField("user_id",  StringType()),
    StructField("amount",   DoubleType()),
    StructField("ts",       LongType()),                 # epoch MILLIS (khớp producer & Flink)
])
orders = (raw.select(from_json(col("value").cast("string"), schema).alias("o"))
          .select("o.*")
          .withColumn("event_time", (col("ts") / 1000).cast("timestamp")))

# 3) Watermark TRƯỚC groupBy; tumbling 1 phút theo EVENT-TIME
agg = (orders
       .withWatermark("event_time", "30 seconds")        # ⚠️ phải TRƯỚC groupBy(window)
       .groupBy(window(col("event_time"), "1 minute"), col("user_id"))
       .agg(count("*").alias("n_orders"), _sum("amount").alias("revenue")))

# 4a) Sink CONSOLE (update) — quan sát LIVE (nhánh đã verify)
q_console = (agg.writeStream.format("console")
             .outputMode("update").option("truncate", "false")
             .option("checkpointLocation", "/opt/spark/checkpoints/orders_console")   # checkpoint RIÊNG
             .start())

# 4b) Sink PARQUET (append) -> MinIO — chỉ ghi cửa sổ ĐÃ ĐÓNG (watermark vượt window-end)
q_parquet = (agg.writeStream.format("parquet")
             .outputMode("append")                                                    # Parquet CHỈ 'append'
             .option("path", "s3a://processed/orders_by_window/")
             .option("checkpointLocation", "/opt/spark/checkpoints/orders_parquet")   # checkpoint LOCAL, RIÊNG
             .start())

spark.streams.awaitAnyTermination()
```

> **Vì sao 2 query, không phải 1?** (giáo án 3.6) Một `writeStream` chỉ tới **một** sink, và **Parquet không nhận `update`**. Nên: console `update` (xem ngay) + Parquet `append` (cửa sổ đã đóng), **mỗi query một `checkpointLocation` riêng** (dùng chung sẽ hỏng).

### 2.2 Submit job (truyền config S3A để ghi MinIO)

```bash
cd thang-03/docker
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  /opt/spark/jobs/orders_stream.py
```

> Connector Kafka **đã bake** trong `de-spark:3.5.8` → KHÔNG cần `--packages`. Giữ **producer ở Bước 1 đang chạy** trong lúc submit (để có dữ liệu liên tục → watermark tiến → Parquet flush).

### 2.3 Quan sát sink CONSOLE (nhánh đã verify)

Trong terminal `spark-submit`, mỗi trigger in một **micro-batch** dạng bảng:

```
-------------------------------------------
Batch: N
-------------------------------------------
+------------------------------------------+-------+--------+-------+
|window                                    |user_id|n_orders|revenue|
+------------------------------------------+-------+--------+-------+
|{2026-06-04 03:20:00, 2026-06-04 03:21:00}|u1     |3       |147.5  |
|...                                       |...    |...     |...    |
+------------------------------------------+-------+--------+-------+
```

> ✅ **Đối chiếu khái niệm đã verify:** với một mẻ 5 đơn cố định (u1×2=40.0, u2×2=70.0, u3×1=40.0), console `update` cho đúng `u1:2/40.0, u2:2/70.0, u3:1/40.0`. Với producer **liên tục**, số sẽ thay đổi theo từng phút — điều bạn cần thấy là **mỗi (user, cửa sổ-phút) có n_orders & revenue cập nhật mỗi trigger**.

### 2.4 Quan sát CHECKPOINT (local)

Mở terminal khác:

```bash
cd thang-03/docker
docker compose exec spark-master ls -R /opt/spark/checkpoints/orders_parquet | head -40
# thấy các thư mục: offsets/  commits/  sources/  state/   (Spark ghi tiến độ + state ở đây)
```

> Đây là bằng chứng checkpoint nằm **local** (theo README — KHÔNG để s3a vì rename không nguyên tử). `offsets/` ghi đã đọc Kafka tới đâu; `state/` giữ state các cửa sổ đang mở.

### 2.5 Quan sát sink PARQUET (phần BẠN kiểm chứng — phụ thuộc watermark)

**Để Parquet ra file:** cửa sổ 1-phút chỉ được ghi **sau khi watermark (max event-time − 30s) vượt qua window-end**. Vì producer chạy liên tục với event-time tăng, **sau ~1.5–2 phút** các cửa sổ đầu sẽ "đóng" và xuất hiện file. Kiểm tra trên MinIO:

```bash
# Liệt kê file Parquet đã ghi (chạy trong network qua mc)
docker run --rm --network de_shared --entrypoint sh minio/mc -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null && \
   mc ls -r local/processed/orders_by_window/"
```

> ✅ **Self-check (đối chiếu — phần bạn tự chạy):** sau ~2 phút producer chạy, lệnh trên liệt kê **các file `part-*.snappy.parquet`** trong `orders_by_window/`. **Nếu RỖNG** sau >2 phút: xem 2.7 (watermark/append). **Đọc lại bằng Spark** để xác nhận nội dung — tạo file nhỏ `thang-03/docker/jobs/read_parquet.py`:

```python
"""Đọc lại Parquet kết quả từ MinIO để kiểm tra nội dung cửa sổ đã đóng."""
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("read-parquet").master("spark://spark-master:7077").getOrCreate()
(spark.read.parquet("s3a://processed/orders_by_window/")
 .orderBy("window", "user_id").show(50, False))
spark.stop()
```

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  /opt/spark/jobs/read_parquet.py
```
*(Kết quả là các cửa sổ đã đóng với `n_orders`, `revenue` — đối chiếu với những gì console đã in.)*

### 2.6 Dừng job

Trong terminal `spark-submit`: **Ctrl-C** (dừng cả hai query). Producer Bước 1 có thể để chạy tiếp hoặc Ctrl-C.

### 2.7 Nếu gặp lỗi (Spark streaming)

| Triệu chứng | Khắc phục |
|---|---|
| `Data source parquet does not support Update output mode` | Bạn để Parquet ở `update`. Parquet **chỉ** `append` (giáo án 3.4/3.6). Sửa `q_parquet` về `.outputMode("append")` |
| Thư mục Parquet **rỗng** dù console có số | **Bình thường nếu producer vừa chạy <2 phút** hoặc đã **dừng** → watermark đứng yên → cửa sổ chưa "đóng". Giữ producer chạy liên tục thêm; đợi watermark vượt window-end. (giáo án 3.6 "hệ quả append+watermark") |
| `... could not find a 'KafkaClient' / Failed to find data source: kafka` | Hiếm (connector đã bake). Thêm `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8` |
| `Offsets committed ... incompatible / cannot ... checkpoint` khi đổi code | Đổi logic query không tương thích checkpoint cũ → **xóa** thư mục checkpoint rồi chạy lại: `docker compose exec spark-master rm -rf /opt/spark/checkpoints/orders_console /opt/spark/checkpoints/orders_parquet` |
| `AccessDenied / NoSuchBucket` khi ghi s3a | Thiếu/sai `--conf spark.hadoop.fs.s3a.*` (xem 2.2); bucket `processed` do `minio-init` tạo — kiểm tra MinIO Console |
| `Connection refused kafka:9092` | Job phải chạy **trong** container (submit qua `spark-master`); KHÔNG dùng `localhost:9094` trong job |

> ✅ **Tiêu chí Bước 2:** console in các cửa sổ-phút theo user (đối chiếu khái niệm verify); thấy thư mục checkpoint **local**; **chứng minh** được sink Parquet ra file sau khi watermark đóng cửa sổ (hoặc giải thích đúng vì sao chưa ra nếu producer mới chạy/đã dừng).

---

## Bước 3 — PyFlink Table API (cùng bài toán window)

> **Lab gợi ý (3).** Cùng bài toán "doanh thu 1 phút theo user" nhưng bằng **Flink true-streaming**. Job chạy **trong cụm Flink** → `kafka:9092`. Sink `print` → in `+I[...]` ra **TaskManager log**.

### 3.1 Viết job — `thang-03/docker/flink/jobs/orders_window.py`

Thư mục `thang-03/docker/flink/jobs/` đã **mount** vào container Flink tại `/opt/flink/jobs/`. Tạo file:

```python
"""PyFlink Table API: Kafka 'orders' -> event-time + watermark -> TUMBLE 1' -> print.
   Job CHẠY TRONG cụm Flink -> kafka:9092. Chạy: flink run -py /opt/flink/jobs/orders_window.py
   Kết quả +I[...] in ra TaskManager log (docker compose logs -f flink-taskmanager)."""
from pyflink.table import EnvironmentSettings, TableEnvironment

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())

# Nguồn Kafka: event-time + watermark khai báo trong DDL
t_env.execute_sql("""
CREATE TABLE orders (
    order_id   BIGINT,
    user_id    STRING,
    amount     DOUBLE,
    ts         BIGINT,                                  -- epoch MILLIS (cùng hợp đồng với Spark)
    event_time AS TO_TIMESTAMP_LTZ(ts, 3),             -- millis -> TIMESTAMP_LTZ
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'orders',
    'properties.bootstrap.servers' = 'kafka:9092',     -- job TRONG network -> kafka:9092
    'properties.group.id'          = 'flink-orders',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json'
)
""")

# Sink print (in ra TaskManager log). window_start/_end khai STRING vì rowtime là TIMESTAMP_LTZ
# -> TVF sinh window bound kiểu TIMESTAMP_LTZ; Flink KHÔNG tự ép sang TIMESTAMP -> CAST sang STRING cho khớp.
t_env.execute_sql("""
CREATE TABLE out_console (
    window_start STRING,
    window_end   STRING,
    user_id      STRING,
    n_orders     BIGINT,
    revenue      DOUBLE
) WITH ('connector' = 'print')
""")

# TUMBLE 1 phút theo event_time (Windowing TVF của Flink 1.20)
t_env.execute_sql("""
INSERT INTO out_console
SELECT CAST(window_start AS STRING), CAST(window_end AS STRING), user_id,
       COUNT(*)    AS n_orders,
       SUM(amount) AS revenue
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, user_id
""")
```

### 3.2 Chạy job

Giữ **producer Bước 1 đang chạy** (để có luồng + event-time tiến). Submit:

```bash
cd thang-03/docker
docker compose exec flink-jobmanager flink run -py /opt/flink/jobs/orders_window.py
```

> Lệnh này in `Job has been submitted with JobID <...>` rồi **trả về** (job chạy nền trên cụm). **Đừng** đợi kết quả ở terminal này.

### 3.3 Quan sát kết quả (TaskManager log — chỗ vướng số 1)

```bash
docker compose logs -f flink-taskmanager        # theo dõi; chờ cửa sổ đóng -> thấy +I[...]
```

Sau khi watermark vượt qua window-end, mỗi cửa sổ đóng in một dòng:

```
+I[2026-06-04T03:20, 2026-06-04T03:21, u1, 3, 147.5]
+I[2026-06-04T03:20, 2026-06-04T03:21, u2, 2, 88.0]
```

> ✅ **Đối chiếu khái niệm đã verify:** PyFlink in `+I[...]` ra TaskManager log — PASS. `+I` = bản ghi *insert* mới (một cửa sổ đã đóng). **Nếu chưa thấy gì:** đảm bảo đang xem **TaskManager** (không phải JobManager), producer đang chạy liên tục, và đã đợi >1 phút để cửa sổ đầu đóng.

### 3.4 Theo dõi & hủy job (job chạy MÃI)

- **Flink UI** http://localhost:8089 → tab **Running Jobs** → thấy job `insert-into_...` đang RUNNING; xem đồ thị operator, số record.
- **Hủy job** (job streaming không tự dừng):
  ```bash
  docker compose exec flink-jobmanager flink list                 # lấy JobID đang RUNNING
  docker compose exec flink-jobmanager flink cancel <JobID>
  ```
  Hoặc trong Flink UI: chọn job → **Cancel Job**.

### 3.5 Nếu gặp lỗi (PyFlink)

| Triệu chứng | Khắc phục |
|---|---|
| `flink run` xong nhưng terminal "im" | **Đúng**: kết quả in ra **TaskManager log**, không phải terminal này → `docker compose logs -f flink-taskmanager` |
| Không thấy `+I[...]` | Producer chưa chạy / chưa đủ 1 phút (cửa sổ chưa đóng); hoặc xem nhầm log JobManager. Đảm bảo producer Bước 1 chạy liên tục |
| `Cannot find connector 'kafka'` | Hiếm (connector `flink-sql-connector-kafka-3.4.0-1.20` đã bake trong `de-flink`). Rebuild ảnh: `docker build -t de-flink:1.20.4 ./flink` |
| `Could not find any factory for 'json'` | Format json đi kèm connector kafka đã bake — rebuild ảnh nếu thiếu |
| Job fail ngay khi submit (xem Flink UI → Exceptions) | Đọc stack trace ở UI; thường do DDL sai cột/kiểu. Đối chiếu DDL ở 3.1 |
| `column types of query result and sink ... do not match` | Lệch kiểu thời gian: rowtime `TO_TIMESTAMP_LTZ` → window bound là `TIMESTAMP_LTZ`, không tự ép sang `TIMESTAMP`. Khai sink `window_start/_end` là **STRING** + `CAST(... AS STRING)` như 3.1 |
| `Slot request ... timed out` | Hết slot (TM có 2). Hủy job cũ còn RUNNING: `flink list` → `flink cancel <id>` |

> ✅ **Tiêu chí Bước 3:** job submit OK; thấy `+I[...]` trên **TaskManager log** (đối chiếu verify); biết hủy job bằng UI / `flink cancel`.

---

## Bước 4 — So sánh Spark vs Flink

> **Lab gợi ý (4).** Dựa trên những gì bạn **vừa chạy thật**, điền bảng so sánh và viết nhận xét. (Đáp án tham chiếu ở giáo án mục 5 — nhưng hãy điền từ quan sát của *bạn* trước.)

### 4.1 Điền bảng (từ quan sát của bạn)

| Khía cạnh | Spark Structured Streaming | Flink (PyFlink) |
|---|---|---|
| Mô hình thực thi | micro-batch | true-streaming |
| Bootstrap Kafka (job trong network) | `kafka:9092` | `kafka:9092` |
| Parse JSON | ? (gợi ý: hàm nào?) | ? (gợi ý: ở đâu khai báo?) |
| Khai báo event-time + watermark | ? | ? |
| Cú pháp window 1 phút | ? | ? |
| Quan sát kết quả Ở ĐÂU | ? | ? |
| Cách hủy job | ? | ? |
| Sink dùng | console + Parquet (s3a) | print (TM log) |

### 4.2 Câu hỏi tổng hợp (viết 4–6 câu)

1. Khi nào bạn **thấy số** ở Spark console (`update`) so với Flink `+I[...]`? Cái nào cho cảm giác "tức thời" hơn, vì sao (micro-batch vs từng-bản-ghi)?
2. **Cùng** khái niệm nào xuất hiện ở **cả hai** (event-time, watermark, tumbling window, state)? Cú pháp khác nhau ra sao?
3. Với pipeline của bạn cần ghi kết quả **xuống data lake (Parquet/Iceberg)** và tái dùng kỹ năng Spark — chọn engine nào? Còn nếu cần **độ trễ mili-giây + state phức tạp**?

### 4.3 (Tùy chọn) Chạy **đồng thời** để cảm nhận

Giữ producer chạy; mở **hai** terminal: một `spark-submit` (Bước 2.2), một theo dõi Flink TM log (Bước 3.3) sau khi đã `flink run`. Quan sát: cùng dữ liệu `orders`, hai engine cho **cùng kết quả tổng hợp** theo cửa sổ-phút (sai khác nhỏ về *thời điểm phát* do watermark 30s vs 5s và mô hình trigger). Đây là minh chứng "cùng khái niệm, khác cách diễn đạt".

> ✅ **Tiêu chí Bước 4:** điền xong bảng từ quan sát thật; trả lời 3 câu tổng hợp; (tùy chọn) thấy hai engine cho cùng kết quả tổng hợp.

---

## Bước 5 — Dọn dẹp

```bash
# Hủy job Flink còn chạy
cd thang-03/docker
docker compose exec flink-jobmanager flink list
docker compose exec flink-jobmanager flink cancel <JobID>   # nếu còn RUNNING

# Ctrl-C các tiến trình host (producer/consumer; spark-submit)
deactivate                                                   # thoát venv (nếu dùng)

# Dừng stack (giữ dữ liệu & volume)
docker compose stop
```

> Muốn xóa sạch: `docker compose down` (giữ volume) / `down -v` (⚠️ xóa cả dữ liệu Kafka/MinIO/Postgres). Xóa checkpoint nếu muốn chạy lại từ đầu: `docker compose exec spark-master rm -rf /opt/spark/checkpoints/orders_console /opt/spark/checkpoints/orders_parquet` (lúc stack còn chạy).

---

## Bài tập tự làm

Cố gắng tự làm trước khi xem gợi ý.

1. **Sliding window (cửa sổ trượt) ở Spark:** đổi `window(event_time, "1 minute")` thành cửa sổ **trượt** 1 phút, bước 30 giây: `window(event_time, "1 minute", "30 seconds")`. Quan sát: mỗi đơn giờ thuộc **2** cửa sổ chồng lấn. So với tumbling khác gì?
2. **Đếm theo toàn topic (không theo user):** thêm một aggregation `groupBy(window(...))` **không** có `user_id` → doanh thu toàn hệ thống mỗi phút. (Mục tiêu: hiểu key của group ảnh hưởng state thế nào.)
3. **Producer "đẩy" cửa sổ đóng nhanh:** sửa producer thỉnh thoảng gửi một đơn có `ts` **nhảy vọt** về tương lai (vd +90 giây) → watermark tiến nhanh → cửa sổ Parquet đóng & flush sớm. Quan sát file Parquet xuất hiện. (Mục tiêu: *thấy* watermark điều khiển việc đóng cửa sổ.)
4. **Dữ liệu đến trễ (late data):** sửa producer thỉnh thoảng gửi đơn có `ts` **lùi về quá khứ** quá 30s (Spark) / 5s (Flink) → quan sát đơn đó bị **bỏ qua** (ngoài watermark). Liên hệ: vì sao watermark vừa cho phép trễ *trong giới hạn* vừa chặn state phình.
5. **(Nâng cao) Flink ghi ra Kafka topic khác:** thêm một sink Kafka trong PyFlink (`'connector'='kafka', 'topic'='orders_agg', 'format'='json'`) thay vì `print`, rồi dùng consumer Bước 1.2 (đổi topic `orders_agg`) đọc kết quả tổng hợp. (Mục tiêu: pipeline streaming nối tiếp — output của job này là input job khác.)

<details>
<summary><b>Lời giải gợi ý (bấm để mở)</b></summary>

**Bài 1 — sliding window:**
```python
.groupBy(window(col("event_time"), "1 minute", "30 seconds"), col("user_id"))
# tumbling = sliding với bước = độ dài cửa sổ (không chồng lấn).
```

**Bài 2 — doanh thu toàn hệ thống mỗi phút:**
```python
agg_total = (orders.withWatermark("event_time", "30 seconds")
             .groupBy(window(col("event_time"), "1 minute"))     # KHÔNG có user_id
             .agg(count("*").alias("n_orders"), _sum("amount").alias("revenue")))
# state ít key hơn (mỗi cửa sổ 1 dòng) so với group theo user.
```

**Bài 3 — đẩy watermark tiến nhanh (trong producer):**
```python
import random
jump = 90_000 if random.random() < 0.1 else 0          # 10% đơn nhảy +90s
order["ts"] = int(time.time() * 1000) + jump
# event-time vọt lên -> watermark (max_ts - 30s) vượt window-end -> cửa sổ trước đóng & flush.
```

**Bài 4 — late data:**
```python
late = -40_000 if random.random() < 0.1 else 0         # 10% đơn lùi 40s (quá watermark 30s)
order["ts"] = int(time.time() * 1000) + late
# đơn lùi quá 30s rơi NGOÀI watermark -> bị bỏ qua khỏi cửa sổ đã đóng (đúng thiết kế).
```

**Bài 5 — Flink sink ra Kafka:**
```python
t_env.execute_sql("""
CREATE TABLE out_kafka (
  window_start TIMESTAMP(3), window_end TIMESTAMP(3),
  user_id STRING, n_orders BIGINT, revenue DOUBLE
) WITH ('connector'='kafka','topic'='orders_agg',
        'properties.bootstrap.servers'='kafka:9092','format'='json')
""")
# đổi INSERT INTO out_console -> INSERT INTO out_kafka
# tạo topic orders_agg trước; consumer 1.2 đổi subscribe(["orders_agg"]) để đọc kết quả.
```
*(Lưu ý: sink Kafka với kết quả có cập nhật cần connector hỗ trợ — với tumbling đã đóng thì chỉ là insert, dùng kafka connector thường là đủ.)*

</details>

---

## Nộp gì

1. **`datasets/order_producer.py`** + **`datasets/order_consumer.py`** — chạy được; mô tả quan sát consumer group (cùng group vs khác group).
2. **`docker/jobs/orders_stream.py`** — Spark dual-sink; ảnh/đoạn log **console** (cửa sổ-phút theo user) + kết quả **`mc ls` Parquet** (hoặc giải thích vì sao chưa flush nếu producer mới chạy).
3. **`docker/flink/jobs/orders_window.py`** — PyFlink; đoạn **TaskManager log** có `+I[...]`.
4. **Bảng so sánh Bước 4** đã điền + 3 câu trả lời tổng hợp.
5. **Ghi chú trung thực:** *(a)* client Python trên host dùng bootstrap nào và vì sao (`localhost:9094`)? *(b)* checkpoint để ở đâu, vì sao không s3a? *(c)* bạn có thấy file Parquet ra không — nếu chưa, giải thích bằng watermark? *(d)* Flink in kết quả ra đâu (không phải đâu)?

> ✅ **Tiêu chí đạt:** topic + producer/consumer chạy (hiểu consumer group); Spark stream cho console đúng khái niệm verify + thấy checkpoint local + chứng minh/giải thích Parquet `append`; PyFlink `+I[...]` trên TM log + biết hủy job; bảng so sánh điền từ quan sát thật. **Trình bày trung thực:** phân biệt rõ cái *đã verify* (console `update`, Flink `print`) với cái *bạn tự chạy* (producer liên tục, Parquet `append`) — ghi cả lỗi đã gặp & cách gỡ theo các bảng "Nếu gặp lỗi".

## Ước lượng thời gian

| Bước | Nội dung | Thời gian |
|---|---|---|
| Bước 0 | Bật stack, tạo topic, cài `confluent-kafka` | ~45 phút |
| Bước 1 | Producer + consumer; quan sát consumer group | ~1h15 |
| Bước 2 | Spark stream: console + Parquet, checkpoint, watermark | ~2h |
| Bước 3 | PyFlink Table API: window, TM log, hủy job | ~1h30 |
| Bước 4 | So sánh Spark vs Flink (bảng + câu hỏi) | ~45 phút |
| Bài tập | 5 bài (sliding/late data/sink Kafka…) | ~1h |
| **Tổng** | | **~7h** |

---

> **Tiếp theo — Tuần 11 (Azure Databricks):** bạn chuyển từ stack tự dựng sang **cloud thật** — chạy Spark (kể cả Structured Streaming) trên Databricks. Kỹ năng streaming + lakehouse (Iceberg/Delta) tuần này là nền để hiểu các pipeline streaming-to-lakehouse trên cloud.
