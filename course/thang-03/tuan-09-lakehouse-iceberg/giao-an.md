# Tuần 9 — Lakehouse với Apache Iceberg (table format, ACID trên data lake)

> **Tháng 3 — Big Data, Streaming & Cloud · Tuần 9/12 · Khóa Beginner → Junior Data Engineer**
> Hai tháng qua bạn đã đi từ SQL/modeling (Tháng 1) tới Spark + ETL + Airflow (Tháng 2). Bạn biết ghi **Parquet phân vùng** lên data lake (MinIO) — nhưng cũng đã chạm phải giới hạn của nó: ghi Parquet thường **không có transaction**, sửa một dòng phải ghi đè cả thư mục, không có lịch sử, đổi schema dễ hỏng. Tuần 9 giải quyết đúng những đau đầu đó bằng **Lakehouse** và **table format Apache Iceberg**.
>
> Tuần này có hai nửa rõ rệt. Nửa **kiến trúc**: vì sao Data Lake và Data Warehouse "kết hôn" thành **Lakehouse**, và **Lambda vs Kappa** cho dữ liệu streaming. Nửa **thực hành (trọng tâm)**: dựng bảng **Iceberg** thật trên cụm `de-spark:3.5.8` — CREATE với **hidden partitioning**, INSERT, **MERGE INTO (upsert)**, **time travel**, và **schema/partition evolution**. File `lab.md` đi kèm bám sát `iceberg_test.py` (đã chạy thật trên cụm) — học tới đâu, mở lab gõ tới đó.

## Thời lượng (~20–25h)

| Buổi | Nội dung | Thời lượng gợi ý |
|---|---|---|
| 1 | Data Lake vs Data Warehouse vs **Lakehouse** — vì sao lakehouse ra đời; medallion trên lakehouse | 3–4h |
| 2 | **Lambda vs Kappa architecture** — sơ đồ, khi nào dùng cái nào; ma trận quyết định | 3–4h |
| 3 | **Table format** — vì sao cần ACID trên data lake; so sánh **Delta / Iceberg / Hudi**; vì sao khóa chọn **Iceberg** | 3–4h |
| 4 | Iceberg **catalog** (JDBC trên Postgres — atomic commit; Hadoop/REST nói qua); **S3FileIO vs S3A**; CREATE TABLE + **hidden partitioning** | 4–5h |
| 5 | **INSERT** + **MERGE INTO (upsert)**; **time travel** (`VERSION/TIMESTAMP AS OF`, bảng `.snapshots`/`.history`) | 4–5h |
| 6 | **Schema evolution** (ADD/RENAME COLUMN — cột-ID); **partition evolution**; so sánh với Parquet thường | 3–4h |

> **Tư duy chủ đạo của tuần:** *"Một bảng = dữ liệu (Parquet) + một lớp metadata có transaction."* Iceberg **không phát minh định dạng file mới** — dữ liệu vẫn là Parquet trên MinIO. Cái mới là **lớp metadata** (manifest, snapshot) ghi lại "tại thời điểm này, bảng gồm đúng những file nào". Mọi phép màu — ACID, MERGE, time travel, đổi schema/partition không cần ghi lại dữ liệu — đều bắt nguồn từ ý tưởng đó.

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Phân biệt Data Lake, Data Warehouse và Lakehouse**: mỗi cái mạnh/yếu gì, vì sao **Lakehouse** ra đời để gộp ưu điểm hai bên (lưu rẻ + schema mở của lake **cộng** ACID + hiệu năng query của warehouse).
2. **Vẽ và giải thích Lambda vs Kappa architecture**: hai nhánh batch/speed (Lambda) so với một luồng stream duy nhất (Kappa); biết **khi nào** chọn cái nào.
3. **Giải thích vì sao data lake "thường" thiếu ACID** và một **table format** (Delta/Iceberg/Hudi) khắc phục thế nào; so sánh ngắn ba định dạng và nói được **vì sao khóa chọn Iceberg** (chuẩn mở, multi-engine, partition/schema evolution).
4. **Cấu hình một Iceberg catalog** trên Spark: hiểu **JDBC catalog** (metadata pointer trong Postgres) cho **atomic commit**, và vì sao **Hadoop catalog** không an toàn trên object store; phân biệt **S3FileIO** (cho Iceberg) với **S3A** (filesystem chung).
5. **Tạo bảng Iceberg** với `CREATE TABLE ... USING iceberg` + **hidden partitioning** (`days(ts)`), và giải thích "hidden" nghĩa là gì (lọc theo cột gốc, Iceberg tự prune).
6. **Ghi & cập nhật dữ liệu**: `INSERT INTO` và **`MERGE INTO` (upsert)** — cập nhật đơn đã có, chèn đơn mới, trong **một transaction**.
7. **Time travel**: đọc dữ liệu ở một **snapshot** cũ qua `VERSION AS OF`/`TIMESTAMP AS OF`, và đọc bảng metadata `.snapshots`/`.history`.
8. **Schema & partition evolution**: `ADD COLUMNS`, `RENAME COLUMN` (an toàn nhờ **cột-ID**), `ADD PARTITION FIELD` (đổi cách phân vùng **không** ghi lại dữ liệu cũ) — và đối chiếu với việc làm điều đó trên Parquet thường (đau đớn).

## Kiến thức cần có trước

- **Tháng 2 — Spark (Tuần 5–6):** `SparkSession`, đọc/ghi **Parquet** trên `s3a://` (MinIO), `partitionBy`, small-files problem, biết **submit job trong container master**. Tuần 9 dùng lại nguyên hạ tầng MinIO + Spark.
- **Tháng 1 — SQL & Data Modeling (Tuần 3–4):** `MERGE`/upsert là gì (SCD), `JOIN`/`GROUP BY`, và **medallion** (raw → silver → gold). MERGE INTO của Iceberg chính là `MERGE` SQL bạn đã học, nay chạy trên data lake.
- **Tháng 2 — ETL idempotent (Tuần 7):** vì sao "chạy lại không nhân đôi dữ liệu" quan trọng — đây là động lực để cần **transaction** trên lake.
- **Hạ tầng Tháng 3 đang chạy** (xem `thang-03/docker/README-setup.md`): cụm Spark `de-spark:3.5.8` (đã bake **Iceberg 1.10.2** + `iceberg-aws-bundle`), **MinIO** (S3) ở `minio:9000`, **Postgres** `dwh` (làm Iceberg JDBC catalog). Spark Master UI: **http://localhost:8090**. Bucket `warehouse` đã được `minio-init` tạo sẵn.

> **Cách chạy code tuần này.** Hạ tầng + pattern đã được kiểm chứng chạy thật (xem `iceberg_test.py`), nên **chạy Spark là tùy chọn** — bạn có thể đọc-hiểu trước rồi chạy lab sau. Khi chạy, **luôn submit TRONG container master** (driver phải cùng network `de_shared` với executor):
> ```bash
> docker compose exec spark-master /opt/spark/bin/spark-submit \
>     --master spark://spark-master:7077 /opt/spark/jobs/<file>.py
> ```

---

## 1. Data Lake vs Data Warehouse vs Lakehouse

### 1.1 Hai thế giới cũ — và vì sao mỗi cái "nửa vời"

Trước khi có lakehouse, một công ty dữ liệu điển hình chạy **hai hệ** song song:

**Data Warehouse** (kho dữ liệu — ví dụ: BigQuery, Redshift, Snowflake, hoặc Postgres `dwh` của khóa). Dữ liệu được **làm sạch, mô hình hóa** (fact/dimension, Tuần 4) rồi nạp vào. Mạnh: **schema chặt**, **ACID transaction**, query SQL **nhanh**, BI tin cậy. Yếu: lưu trữ **đắt** (gắn chặt compute–storage), chỉ chứa **dữ liệu có cấu trúc** đã ETL sẵn, khó chứa ảnh/log/JSON thô, khó cho ML.

**Data Lake** (hồ dữ liệu — ví dụ: S3/MinIO chứa CSV/Parquet/JSON, như `s3a://raw/` Tháng 2). Mạnh: lưu **cực rẻ**, chứa **mọi định dạng** (thô đến tinh), tách compute khỏi storage, hợp cho ML/data science. Yếu: chỉ là **đống file** — **không có transaction**, không có schema enforcement, dễ thành "**data swamp**" (đầm lầy dữ liệu: file lộn xộn, không ai biết bảng nào đúng).

```
       DATA WAREHOUSE                          DATA LAKE
   ┌────────────────────┐               ┌────────────────────┐
   │  SQL chặt, ACID,    │               │  Lưu RẺ, mọi định   │
   │  query nhanh, BI    │               │  dạng, ML-friendly  │
   │  ─────────────────  │               │  ─────────────────  │
   │  ✗ đắt              │               │  ✗ KHÔNG ACID       │
   │  ✗ chỉ structured   │               │  ✗ dễ thành swamp   │
   │  ✗ khó cho ML       │               │  ✗ không schema     │
   └────────────────────┘               └────────────────────┘
              │                                     │
              └──────────────┬──────────────────────┘
                             ▼
                  Đau đầu: phải chạy CẢ HAI,
                  copy dữ liệu qua lại (ETL trùng lặp),
                  hai bản sự thật → lệch nhau.
```

Hệ quả: nhiều tổ chức **nuôi cả hai** và liên tục copy dữ liệu từ lake → warehouse (và ngược lại). Tốn kém, trùng lặp pipeline, và **hai nguồn sự thật** dễ lệch nhau.

### 1.2 Lakehouse — gộp ưu điểm hai bên

**Lakehouse** là kiến trúc đặt **lớp table format có ACID** ngay **trên** data lake (object store rẻ). Ý tưởng: giữ dữ liệu ở **một nơi** (lake, lưu rẻ, mọi định dạng) nhưng thêm một **lớp metadata giao dịch** để có **ACID, schema, time travel, query nhanh** như warehouse — mà **không** cần copy dữ liệu sang một hệ riêng.

```
                        LAKEHOUSE
   ┌─────────────────────────────────────────────────────┐
   │  Engine query/compute:  Spark · Trino · Flink · Dremio │   ← multi-engine
   ├─────────────────────────────────────────────────────┤
   │  TABLE FORMAT (lớp metadata có ACID):                 │
   │     Apache Iceberg / Delta Lake / Apache Hudi         │   ← phép màu ở đây
   │     (snapshot, manifest, transaction, schema)         │
   ├─────────────────────────────────────────────────────┤
   │  FILE FORMAT:   Parquet / ORC / Avro                  │   ← dữ liệu vẫn là file thường
   ├─────────────────────────────────────────────────────┤
   │  OBJECT STORE (lưu RẺ):  S3 / MinIO / ADLS / GCS      │   ← chính là data lake
   └─────────────────────────────────────────────────────┘
```

> **Điểm cốt lõi để nhớ:** lakehouse **không vứt bỏ** data lake — nó **nâng cấp** lake bằng một **lớp table format**. Dữ liệu của bạn ở Tuần 9 vẫn là **Parquet trên MinIO** y như Tuần 6; cái thêm vào là lớp **Iceberg metadata** biến đống Parquet đó thành **một bảng có transaction**. Ba lớp "file format / table format / object store" ở trên là mô hình tư duy quan trọng nhất của tuần.

### 1.3 Medallion trên lakehouse

Mô hình **medallion** (raw → silver → gold, bạn đã gặp ở Tuần 4) ánh xạ tự nhiên lên lakehouse: mỗi tầng là **bảng Iceberg** thay vì thư mục Parquet rời. Lúc này các tầng được hưởng ACID + lịch sử:

```
  RAW (bronze)            SILVER                  GOLD
  s3a://raw/*.csv   →   bảng Iceberg sạch   →   bảng Iceberg tổng hợp
  (file thô)            (đã chuẩn hóa,          (fact/dim cho BI,
                         dùng MERGE upsert)      time-travel để audit)
```

Vì silver/gold là bảng Iceberg, bạn có thể **MERGE** (cập nhật đơn thay đổi mà không ghi đè cả tầng), **time travel** (so dữ liệu tuần này với tuần trước để audit), và **schema evolution** (thêm cột mới khi nghiệp vụ đổi) — những thứ Parquet thường không cho.

---

## 2. Lambda vs Kappa architecture

Khi dữ liệu không chỉ về theo **lô (batch)** mà còn **liên tục (streaming)** — bạn sẽ học streaming kỹ ở Tuần 10 — câu hỏi đặt ra: làm sao phục vụ **cả** số liệu real-time **lẫn** số liệu lịch sử chính xác? Có hai trường phái kiến trúc kinh điển.

### 2.1 Lambda architecture — hai nhánh batch + speed

**Lambda** chạy **song song hai đường ống**:
- **Batch layer**: xử lý **toàn bộ** dữ liệu lịch sử theo lô (ví dụ mỗi giờ/ngày), cho kết quả **chính xác** nhưng **trễ**.
- **Speed layer** (stream): xử lý dữ liệu **mới đến** trong thời gian thực, cho kết quả **gần đúng** nhưng **tức thì**.
- **Serving layer**: hợp nhất hai kết quả khi truy vấn (số real-time bù cho độ trễ của batch, batch "sửa lại" cho chính xác về sau).

```
                         ┌─────────────────────────────┐
                         │   BATCH layer (chính xác,    │
                  ┌─────▶│   chậm): xử lý TOÀN BỘ lịch sử├──┐
                  │      └─────────────────────────────┘  │
   Nguồn dữ liệu ─┤                                        ├─▶ SERVING
   (events/logs)  │      ┌─────────────────────────────┐  │   layer
                  └─────▶│   SPEED layer (gần đúng,      ├──┘   (hợp nhất
                         │   nhanh): xử lý dữ liệu MỚI   │       2 kết quả)
                         └─────────────────────────────┘
```

> **Vấn đề của Lambda:** phải viết và bảo trì **hai bộ code** (batch + stream) cho **cùng một logic** — dễ lệch nhau, tốn công gấp đôi, khó debug. Đây chính là động lực sinh ra Kappa.

### 2.2 Kappa architecture — một luồng stream duy nhất

**Kappa** bỏ batch layer: **mọi thứ là stream**. Dữ liệu chảy qua **một** đường ống stream (thường qua một log bền vững như **Kafka**, Tuần 10). Muốn xử lý lại lịch sử (reprocess) → **phát lại (replay)** log từ đầu qua cùng đoạn code stream.

```
   Nguồn ──▶  LOG bền vững (Kafka)  ──▶  STREAM xử lý  ──▶  SERVING
                     │                   (một bộ code)
                     │ replay từ đầu khi cần xử lý lại lịch sử
                     └───────────────────────────────────────┘
```

> **Lợi ích Kappa:** **một** bộ code, **một** logic — đơn giản hơn, ít lệch. **Đánh đổi:** phải giữ log đủ lâu để replay, và một số bài toán batch nặng (backfill toàn bộ lịch sử nhiều năm) có thể không kinh tế bằng batch thuần.

### 2.3 Khi nào dùng cái nào — ma trận quyết định

| Tình huống | Nên chọn |
|---|---|
| Cần **cả** số real-time **lẫn** lịch sử chính xác, logic batch & stream **khác nhau** | **Lambda** |
| Logic batch và stream **giống nhau**, muốn **một** codebase, đội nhỏ | **Kappa** |
| Chủ yếu **batch** (báo cáo ngày/giờ), không cần real-time | **Không cần cả hai** — batch thuần (Spark + Airflow như Tháng 2) |
| Chủ yếu **streaming** thuần (alert, dashboard live), ít backfill | **Kappa** |
| Đã có hệ batch trưởng thành, **thêm** real-time mà không đụng batch cũ | **Lambda** (speed layer bù vào) |

> **Liên hệ Lakehouse:** một **table format có ACID như Iceberg** làm **mờ ranh giới** batch/stream — cùng một **bảng Iceberg** có thể vừa được **batch** ghi (Spark), vừa được **stream** ghi (Flink, Tuần 10), vì mọi ghi đều là **commit có transaction** không đạp lên nhau. Đây là lý do lakehouse + Iceberg thường khiến kiến trúc nghiêng về **Kappa-hóa** (một bảng phục vụ cả hai).

---

## 3. Table format — vì sao cần ACID trên data lake

### 3.1 Vấn đề: Parquet thường KHÔNG có transaction

Ở Tuần 6 bạn ghi `fact_sales/` dưới dạng thư mục Parquet phân vùng. Cách đó **chạy được cho đọc**, nhưng lộ ra hàng loạt vấn đề khi cần **ghi/sửa**:

- **Không atomic:** một job ghi 19 thư mục; nếu chết giữa chừng, lake còn **một nửa** dữ liệu — người đọc thấy bảng "rách". Không có khái niệm "commit cả-hoặc-không".
- **Không update/delete dòng lẻ:** muốn sửa **một** đơn → phải đọc cả partition, sửa, **ghi đè** cả thư mục. Không có `UPDATE`/`DELETE`/`MERGE`.
- **Không có lịch sử / rollback:** ghi đè là **mất** bản cũ vĩnh viễn. Không "xem dữ liệu hôm qua", không undo khi lỡ ghi sai.
- **Đổi schema dễ hỏng:** thêm/đổi tên cột dựa trên **vị trí/tên** trong file — đọc lẫn file cũ–mới dễ sai cột.
- **Đổi partition = ghi lại tất cả:** muốn đổi từ phân vùng theo tháng sang theo ngày → phải **rewrite toàn bộ** dữ liệu.
- **Liệt kê thư mục chậm:** trên object store, "có những file nào" phải **list directory** — chậm và đôi khi không nhất quán (eventual consistency).

### 3.2 Giải pháp: lớp metadata có transaction

**Table format** (Iceberg/Delta/Hudi) thêm một **lớp metadata** mô tả chính xác: *"snapshot hiện tại của bảng gồm đúng những file dữ liệu nào, schema gì, phân vùng ra sao"*. Mỗi lần ghi tạo một **snapshot mới** trỏ tới tập file mới; **commit** chỉ là **đổi con trỏ** "snapshot hiện hành" một cách **atomic**.

```
   GHI PARQUET THƯỜNG                IIIIIII  ICEBERG (table format)
   ──────────────────                ──────────────────────────────
   thư mục = "có file nào ?"          metadata = DANH SÁCH file chính xác
   list directory (chậm)             (manifest), kèm min/max thống kê

   ghi đè = mất bản cũ               mỗi ghi = SNAPSHOT mới (giữ bản cũ)
                                     commit = đổi con trỏ snapshot (ATOMIC)

   sửa 1 dòng = rewrite cả partition  MERGE/UPDATE/DELETE chỉ ghi file thay đổi
   đổi schema theo tên/vị trí        cột theo ID (rename/reorder an toàn)
```

Vì "bảng gồm file nào" được đọc từ **metadata** (không phải list thư mục), và mỗi commit là atomic, ta có ngay: **ACID**, **MERGE/UPDATE/DELETE**, **time travel** (đọc snapshot cũ), **schema/partition evolution** — toàn bộ những thứ §3.1 thiếu.

### 3.3 So sánh ngắn Delta / Iceberg / Hudi — và vì sao khóa chọn Iceberg

Ba table format phổ biến, đều cho ACID + time travel trên data lake, nhưng khác về xuất thân và điểm mạnh:

| | **Delta Lake** | **Apache Iceberg** | **Apache Hudi** |
|---|---|---|---|
| Xuất thân | Databricks | Netflix → Apache | Uber → Apache |
| Gắn với engine | Mạnh nhất trên **Spark/Databricks** | **Trung lập engine** (Spark, Trino, Flink, Dremio…) | Spark/Flink; mạnh về **upsert/CDC streaming** |
| Schema evolution | Có | **Có, theo cột-ID** (rename/reorder an toàn) | Có |
| Partition evolution | Hạn chế | **Có** (đổi partition không rewrite) | Hạn chế |
| Hidden partitioning | Không | **Có** | Không |
| Chuẩn mở / multi-engine | Đang mở dần | **Chuẩn mở, spec rõ, nhiều engine** | Mở |

> **Vì sao khóa này chọn Iceberg:**
> 1. **Chuẩn mở & multi-engine thật sự** — Iceberg là một **đặc tả (spec)** rõ ràng, không khóa vào một nhà cung cấp; cùng một bảng đọc/ghi được từ Spark, **Trino**, **Flink** (Tuần 10), Dremio. Đây là xu hướng "open lakehouse" mà các nền tảng cloud (kể cả Databricks, Snowflake, AWS) đều đang hỗ trợ.
> 2. **Partition evolution** — đổi cách phân vùng (tháng → ngày) **không phải ghi lại** dữ liệu cũ; Delta/Hudi không làm gọn được điều này.
> 3. **Hidden partitioning** — người dùng query không cần biết bảng phân vùng thế nào (xem §4.4), tránh lỗi "quên lọc cột partition".
> 4. **Schema evolution theo cột-ID** — rename/reorder/drop cột an toàn tuyệt đối (xem §6).
>
> Đây **không** phải "Iceberg luôn tốt nhất" — Delta hợp nếu bạn sống hẳn trong Databricks (Tuần 11), Hudi mạnh cho CDC upsert tần suất cao. Nhưng cho một **chuẩn mở, đa engine, dạy được khái niệm tổng quát**, Iceberg là lựa chọn tốt nhất cho khóa học.

---

## 4. Iceberg catalog & S3FileIO — nền tảng kỹ thuật

### 4.1 Catalog là gì, và vì sao quan trọng

Một **catalog** trả lời câu hỏi: *"tên bảng `lakehouse.db.orders` ứng với file metadata mới nhất nào trên storage?"*. Nó giữ **con trỏ** tới **metadata file hiện hành** của mỗi bảng. Điều **sống còn**: thao tác **commit** (đổi con trỏ sang snapshot mới) phải **atomic** — nếu không, hai job ghi đồng thời có thể đạp lên nhau và làm hỏng bảng.

Khóa này dùng **JDBC catalog trên Postgres**. Con trỏ metadata được lưu thành **một dòng trong bảng Postgres**; cập nhật con trỏ = một **transaction Postgres** (compare-and-swap có khóa). Postgres đã lo atomic cho ta → commit Iceberg **an toàn tuyệt đối**, kể cả khi nhiều writer.

```
   ┌──────────────────────────────────────────────────────────┐
   │  JDBC CATALOG  (Postgres `dwh`)                            │
   │  bảng iceberg_tables:  lakehouse.db.orders → metadata_v7.json │  ← con trỏ
   │  đổi con trỏ = TRANSACTION Postgres (atomic compare-and-swap)│
   └───────────────────────────┬──────────────────────────────┘
                               │ trỏ tới
                               ▼
   ┌──────────────────────────────────────────────────────────┐
   │  MinIO  s3://warehouse/iceberg/db/orders/                  │
   │    metadata/  v1.json v2.json ... v7.json (snapshots)      │
   │    metadata/  *.avro  (manifest list + manifests)          │
   │    data/      *.parquet  (dữ liệu thật — vẫn là Parquet!)  │
   └──────────────────────────────────────────────────────────┘
```

> **Các loại catalog khác (nói qua):**
> - **Hadoop catalog**: lưu con trỏ "metadata mới nhất" thành **một file** trên chính object store. Vấn đề: trên S3, **không có rename atomic** → hai commit đồng thời có thể ghi đè lẫn nhau → **mất dữ liệu**. Dùng được để học/thử một writer, **không nên dùng production trên S3**.
> - **REST catalog**: một **dịch vụ HTTP** đứng trước (Nessie, Polaris, AWS Glue qua REST…) lo commit atomic và phân quyền tập trung. Là hướng "chuẩn" cho production đa engine. Khóa dùng JDBC vì đã có Postgres sẵn và đủ an toàn cho mục tiêu học.
>
> **Điểm phải nhớ:** chọn catalog chính là **chọn ai bảo đảm atomic commit**. JDBC = Postgres transaction lo việc đó.

### 4.2 S3FileIO vs S3A — hai cách "chạm" vào MinIO

Đây là điểm rất hay nhầm. Có **hai** đường để Spark đọc/ghi MinIO, dùng cho **hai** mục đích khác nhau:

| | **S3FileIO** (`org.apache.iceberg.aws.s3.S3FileIO`) | **S3A** (`org.apache.hadoop.fs.s3a.*`) |
|---|---|---|
| Dùng cho | **Iceberg** đọc/ghi file của bảng | I/O **chung** (Parquet/CSV thường, như Tuần 6) |
| Cơ chế | **AWS SDK v2** trực tiếp, file theo **manifest** (không cần list thư mục) | Hadoop FileSystem tổng quát (list thư mục) |
| Cấu hình | `spark.sql.catalog.lakehouse.s3.*` | `spark.hadoop.fs.s3a.*` |
| Khi nào cần | Mọi thao tác trên **bảng Iceberg** | Khi bạn `df.write.parquet("s3a://…")` **không** qua Iceberg |

> ⚠️ **Hệ quả cực kỳ quan trọng cho code của bạn:** bảng Iceberg ghi qua **S3FileIO** (config `...catalog.lakehouse.s3.*`). Nhưng nếu trong **cùng** một job bạn còn muốn ghi **Parquet thường** ra `s3a://` (để so sánh "không ACID" — xem §6.4 và lab), thì `df.write.parquet("s3a://…")` dùng **S3A**, **cần khối config `spark.hadoop.fs.s3a.*` riêng** (giống hệt Tuần 6). **Hai khối config này phải cùng có mặt** trong SparkSession của lab — thiếu khối S3A thì lệnh ghi Parquet thường sẽ **lỗi 403 / không tìm thấy bucket**. `iceberg_test.py` chỉ có khối S3FileIO vì nó **không** ghi Parquet thường.

### 4.3 Cấu hình SparkSession (ĐÃ VERIFY — dùng đúng)

Khối dưới là cấu hình **đã chạy thật** trên cụm (giống `iceberg_test.py`). Catalog tên `lakehouse`: metadata trong Postgres, dữ liệu trên MinIO.

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("tuan09-iceberg")
    # --- Bật cú pháp Iceberg (MERGE, AS OF, ALTER ... PARTITION FIELD) ---
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    # --- Catalog `lakehouse` = SparkCatalog kiểu JDBC trên Postgres ---
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lakehouse.type", "jdbc")
    .config("spark.sql.catalog.lakehouse.uri", "jdbc:postgresql://postgres:5432/dwh")
    .config("spark.sql.catalog.lakehouse.jdbc.user", "deuser")
    .config("spark.sql.catalog.lakehouse.jdbc.password", "depass")
    # --- Dữ liệu nằm trên MinIO, đọc/ghi qua S3FileIO ---
    .config("spark.sql.catalog.lakehouse.warehouse", "s3://warehouse/iceberg")
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000")
    .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
    .config("spark.sql.catalog.lakehouse.s3.access-key-id", "minioadmin")
    .config("spark.sql.catalog.lakehouse.s3.secret-access-key", "minioadmin")
    .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
    .config("spark.sql.defaultCatalog", "lakehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
```

> **Vì sao từng phần quan trọng?** `spark.sql.extensions` **bắt buộc** — thiếu nó, Spark **không parse được** `MERGE INTO`, `VERSION AS OF`, hay `ALTER TABLE ... ADD PARTITION FIELD` (đây là lỗi đã ghi trong `README-setup.md §7`). `type=jdbc` + `uri/jdbc.user/jdbc.password` chỉ Postgres làm catalog (atomic commit). `io-impl=S3FileIO` + `s3.*` cho Iceberg ghi MinIO; `path-style-access=true` + `endpoint=http://minio:9000` là **bắt buộc cho MinIO** (như S3A Tuần 6). `defaultCatalog=lakehouse` để gõ `lakehouse.db.orders` gọn (không cần `USE`).

### 4.4 CREATE TABLE + hidden partitioning

```python
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.db")
spark.sql("DROP TABLE IF EXISTS lakehouse.db.orders")
spark.sql("""
CREATE TABLE lakehouse.db.orders (
  order_id bigint, customer string, amount double, status string, ts timestamp
) USING iceberg
PARTITIONED BY (days(ts))
""")
```

`USING iceberg` báo Spark tạo **bảng Iceberg** (qua catalog `lakehouse`). `PARTITIONED BY (days(ts))` là **hidden partitioning** — phân vùng theo **ngày** suy ra từ cột `ts`, nhưng **không** tạo thêm cột `dt` nào trong bảng.

> **"Hidden" nghĩa là gì — và vì sao hơn hẳn Hive/Parquet thường?**
> - Ở Tuần 6 (Parquet + Hive style), để phân vùng theo ngày bạn phải **tự tạo cột dẫn xuất** `order_month`/`order_date`, và **người query phải nhớ lọc đúng cột đó** (`WHERE order_month = '2024-12'`) thì mới được partition pruning. Quên → quét cả bảng.
> - Với Iceberg, bạn chỉ cần lọc trên **cột gốc**: `WHERE ts >= TIMESTAMP '2026-06-02'`. Iceberg **tự** ánh xạ sang phân vùng `days(ts)` và **tự prune** thư mục — bạn **không cần biết** bảng phân vùng kiểu gì. Phân vùng được "giấu" khỏi người dùng → ít lỗi, query đơn giản hơn.
>
> Các transform hidden partitioning hay dùng: `years(ts)`, `months(ts)`, `days(ts)`, `hours(ts)`, `bucket(N, col)`, `truncate(L, col)`.

---

## 5. INSERT, MERGE INTO (upsert) & Time Travel

### 5.1 INSERT — ghi dữ liệu (tạo snapshot đầu)

```python
spark.sql("""INSERT INTO lakehouse.db.orders VALUES
  (1,'alice',100.0,'NEW',TIMESTAMP '2026-06-01 10:00:00'),
  (2,'bob',  50.0,'NEW',TIMESTAMP '2026-06-01 11:30:00'),
  (3,'carol',220.0,'NEW',TIMESTAMP '2026-06-02 09:15:00')""")

print(spark.table("lakehouse.db.orders").count())   # 3
```

Lệnh `INSERT` này tạo **snapshot #1** của bảng (3 dòng). Mỗi lần ghi sau sẽ thêm snapshot mới — đó là nền tảng cho time travel ở §5.3.

### 5.2 MERGE INTO — upsert trong một transaction

Đây là tính năng "đắt giá" nhất so với Parquet thường. **MERGE** so khớp bảng đích với một nguồn (staging) theo khóa, rồi **cập nhật** dòng khớp và **chèn** dòng mới — tất cả **atomic**. Đây chính là `MERGE` SQL bạn học ở Tháng 1 (SCD/upsert), nay chạy thẳng trên data lake.

```python
# Staging: cập nhật bob (amount 50→75, status NEW→PAID) + chèn dave (đơn mới)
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

print(spark.table("lakehouse.db.orders").count())   # 4 (3 cũ, bob cập nhật, +dave)
```

> **Đọc câu MERGE:** với mỗi dòng staging `s`, tìm dòng đích `t` cùng `order_id`. **MATCHED** (đã tồn tại — bob) → `UPDATE SET *` (ghi đè mọi cột bằng giá trị mới). **NOT MATCHED** (chưa có — dave) → `INSERT *` (chèn mới). Kết quả: bob.status từ `NEW` → **`PAID`**, dave được thêm → **4 dòng**. Cú pháp `MERGE` chỉ parse được nhờ `spark.sql.extensions` (§4.3). Có thể thêm điều kiện chi tiết hơn: `WHEN MATCHED AND s.status='CANCELLED' THEN DELETE`, v.v.

> **Vì sao đây là cách mạng so với Tuần 6?** Trên Parquet thường, để "cập nhật bob + thêm dave" bạn phải đọc partition chứa bob, sửa, ghi đè cả thư mục, rồi append dave — nhiều bước, **không atomic**, dễ nhân đôi/mất dòng nếu job chết giữa chừng. MERGE làm tất cả trong **một commit** an toàn (đúng tinh thần ETL idempotent của Tuần 7).

### 5.3 Time travel — đọc lại quá khứ

Sau INSERT (snapshot #1, 3 dòng) và MERGE (snapshot #2, 4 dòng), bảng có **ít nhất 2 snapshot**. Iceberg cho **đọc lại bất kỳ snapshot nào**.

**Xem lịch sử qua bảng metadata `.snapshots` và `.history`:**

```python
spark.sql("""
SELECT snapshot_id, committed_at, operation
FROM lakehouse.db.orders.snapshots
ORDER BY committed_at
""").show(truncate=False)
#  operation: 'append' (INSERT) rồi 'overwrite' (MERGE) — ít nhất 2 dòng

spark.sql("SELECT * FROM lakehouse.db.orders.history").show(truncate=False)
#  .history: dòng thời gian made_current_at + snapshot_id (+ parent) — ai là snapshot hiện hành khi nào
```

> **`.snapshots` vs `.history`:** `.snapshots` liệt kê **từng lần ghi** (id, thời điểm commit, loại thao tác, tóm tắt). `.history` cho **dòng thời gian** "snapshot nào là hiện hành tại thời điểm nào" (hữu ích khi có rollback). Cả hai là **bảng metadata ảo** Iceberg sinh ra — truy vấn như bảng thường.

**Đọc dữ liệu ở snapshot cũ — hai cách:**

```python
# Lấy id snapshot ĐẦU TIÊN (trước MERGE) từ .snapshots
snaps = spark.sql("""
  SELECT snapshot_id, committed_at FROM lakehouse.db.orders.snapshots ORDER BY committed_at
""").collect()
first_id  = snaps[0]["snapshot_id"]
first_ts  = snaps[0]["committed_at"]

# Cách 1 — VERSION AS OF <snapshot_id>  (chắc chắn, khuyên dùng)
spark.sql(f"SELECT count(*) FROM lakehouse.db.orders VERSION AS OF {first_id}").show()   # 3 (trước MERGE)

# Cách 1b — API tương đương (như iceberg_test.py)
old = spark.read.format("iceberg").option("snapshot-id", first_id).load("lakehouse.db.orders")
print(old.count())   # 3

# Cách 2 — TIMESTAMP AS OF '<thời điểm>' : trả snapshot ĐANG hiện hành tại thời điểm đó
spark.sql(f"SELECT count(*) FROM lakehouse.db.orders TIMESTAMP AS OF '{first_ts}'").show()   # 3
```

> ⚠️ **`VERSION AS OF` vs `TIMESTAMP AS OF` — chọn đúng để khỏi nhầm:**
> - `VERSION AS OF <snapshot_id>` trỏ **đích danh** một snapshot → **luôn xác định**. Đây là cách nên dùng để demo "trước MERGE = 3 dòng". (Cũng nhận tên **branch/tag**.)
> - `TIMESTAMP AS OF '<ts>'` trả về **snapshot đang hiện hành tại đúng thời điểm đó**. Trong demo này hai snapshot commit cách nhau **vài mili-giây**, nên **đừng** hardcode một mốc thời gian tùy ý (dễ rơi vào giữa hai commit) — hãy **lấy `committed_at` của snapshot #1** rồi truyền vào (như trên), nó sẽ trả đúng snapshot #1.
> - **Ứng dụng thật:** time travel để **audit** ("hôm qua bảng thế nào?"), **debug** ("pipeline lỗi đã ghi gì?"), hoặc **rollback** (`CALL lakehouse.system.rollback_to_snapshot(...)`). So sánh dữ liệu trước/sau MERGE chính là một ca audit thu nhỏ.

---

## 6. Schema evolution, Partition evolution & so với Parquet thường

### 6.1 Schema evolution — đổi cấu trúc bảng an toàn nhờ cột-ID

Nghiệp vụ luôn đổi: hôm nay thêm cột `channel`, mai đổi tên `customer` → `customer_name`. Iceberg cho làm điều này **an toàn** vì mỗi cột có một **ID nội bộ cố định** (không phụ thuộc tên hay vị trí).

```python
spark.sql("ALTER TABLE lakehouse.db.orders ADD COLUMNS (channel string)")        # thêm cột
spark.sql("ALTER TABLE lakehouse.db.orders RENAME COLUMN customer TO customer_name")  # đổi tên cột
```

> **Vì sao "cột-ID" là then chốt?** Trong Parquet thường, cột được nhận diện theo **tên** (hoặc thứ tự). Nếu bạn đổi tên cột rồi đọc lẫn file cũ–mới, engine dễ **map sai** hoặc đọc null. Iceberg gán mỗi cột một **ID** khi tạo; `RENAME` chỉ đổi **nhãn hiển thị**, ID giữ nguyên → mọi file cũ (lưu theo ID) vẫn map đúng. Vì thế **rename / reorder / drop / add cột đều an toàn**, không phải ghi lại dữ liệu. Cột mới (`channel`) trên các dòng cũ trả về **null** (đúng kỳ vọng), không làm hỏng dữ liệu cũ.

### 6.2 Partition evolution — đổi cách phân vùng KHÔNG ghi lại dữ liệu

Giả sử ban đầu phân vùng theo **ngày** (`days(ts)`), sau dữ liệu tăng mạnh, muốn phân vùng mịn theo **giờ** (`hours(ts)`). Iceberg cho đổi **partition spec** mà **không** rewrite dữ liệu cũ:

```python
spark.sql("ALTER TABLE lakehouse.db.orders ADD PARTITION FIELD hours(ts)")
# (có thể bỏ spec cũ: ALTER TABLE ... DROP PARTITION FIELD days(ts))
```

> **Cách hoạt động:** Iceberg ghi lại **partition spec mới** vào metadata. **File cũ giữ nguyên spec cũ** (`days`), **file mới** ghi theo spec mới (`hours`) — Iceberg theo dõi từng file thuộc spec nào và lập kế hoạch quét hợp lý khi query. **Không một byte dữ liệu cũ nào bị ghi lại.**
> **Đối lập với Hive/Parquet thường:** ở đó, đổi cột phân vùng = **rewrite toàn bộ** bảng (đọc hết, ghi lại theo bố cục thư mục mới) — cực tốn và rủi ro. Đây là một trong những lý do mạnh nhất chọn Iceberg (§3.3).

### 6.3 Sơ đồ: một bảng Iceberg sau vài thao tác

```
   lakehouse.db.orders
   ├─ snapshot #1  (INSERT)            3 dòng   spec=days(ts)
   ├─ snapshot #2  (MERGE)             4 dòng   spec=days(ts)   ← bob=PAID, +dave
   ├─ schema:  +channel,  customer→customer_name   (cột-ID giữ nguyên)
   └─ partition spec:  days(ts)  →  + hours(ts)     (file cũ KHÔNG rewrite)

   Time travel:  VERSION AS OF <id snapshot #1>  → đọc lại 3 dòng "trước MERGE"
```

### 6.4 So sánh trực diện với Parquet thường (không ACID)

Để **thấy** giá trị của Iceberg, hãy đối chiếu cùng một nhu cầu trên Parquet thường (Tuần 6):

```python
# Ghi cùng dữ liệu ra Parquet THƯỜNG (KHÔNG qua Iceberg) — dùng S3A (cần khối config s3a riêng!)
df = spark.table("lakehouse.db.orders")
df.write.mode("overwrite").parquet("s3a://processed/orders_plain_parquet/")
```

| Nhu cầu | Parquet thường (Tuần 6) | Iceberg (Tuần 9) |
|---|---|---|
| Cập nhật 1 đơn (bob) | Đọc → sửa → **ghi đè cả thư mục**; không atomic | `MERGE INTO` — **một commit atomic** |
| Xem dữ liệu trước khi sửa | **Không thể** (đã ghi đè, mất bản cũ) | `VERSION AS OF` — đọc snapshot cũ |
| Thêm cột `channel` | Tự lo tương thích file cũ–mới, dễ sai cột | `ADD COLUMNS` — an toàn (cột-ID), file cũ → null |
| Đổi phân vùng tháng → ngày | **Rewrite toàn bộ** dữ liệu | `ADD PARTITION FIELD` — không rewrite |
| Job ghi chết giữa chừng | Lake còn nửa dữ liệu (bảng "rách") | Snapshot chưa commit ⇒ bảng **vẫn nguyên** bản cũ |

> ⚠️ **Lưu ý cấu hình (nhắc lại §4.2):** lệnh `df.write.parquet("s3a://…")` ở trên dùng **S3A**, nên SparkSession của bạn **phải có thêm khối `spark.hadoop.fs.s3a.*`** (giống Tuần 6) bên cạnh khối S3FileIO của Iceberg. Lab sẽ cho bạn khung SparkSession **đầy đủ cả hai khối** để chạy được phần so sánh này.

---

## 📚 Ánh xạ nguồn (Source mapping)

> **Cuốn 2 — Chương 2 (tr.143–185):** phần **kiến trúc** của tuần lấy từ đây — **Data Lake vs Data Warehouse vs Lakehouse** (vì sao lakehouse ra đời, ba lớp object store / table format / file format), **Lambda vs Kappa architecture** (sơ đồ hai nhánh batch+speed vs một luồng stream), và **ma trận quyết định** khi nào dùng kiến trúc nào (§1, §2). Bài tập **Lambda/Data Lake (Ch2 BT1/BT2)** đã là **tiền đề ở Tháng 2**.
>
> **🔴 Bổ sung ngoài sách (Iceberg hands-on):** sách **chỉ NÊU TÊN** Delta/Iceberg/Hudi (tr.623), **không trình bày** cách dùng. Toàn bộ **§3.2–§6** (table format chi tiết, catalog JDBC/Hadoop/REST, S3FileIO vs S3A, CREATE + hidden partitioning, INSERT, **MERGE upsert**, **time travel**, **schema/partition evolution**) là phần **bổ sung thực hành** của khóa, dựng trên **Apache Iceberg 1.10.2 / Spark 3.5.8**.
>
> **Pattern tham chiếu đã verify:** `thang-03/docker/jobs/iceberg_test.py` (CREATE hidden partitioning + INSERT + MERGE upsert + ADD COLUMN + time-travel 2 snapshot — đã PASS trên cụm). Cấu hình SparkSession §4.3 **khớp file này** và `README-setup.md §3`.

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| Data Lake | Hồ dữ liệu — kho file rẻ, mọi định dạng (S3/MinIO), không ACID |
| Data Warehouse | Kho dữ liệu — SQL chặt, ACID, query nhanh (BigQuery/Snowflake/Postgres) |
| Lakehouse | Kiến trúc đặt lớp table format có ACID **trên** data lake (gộp ưu điểm hai bên) |
| Data swamp | "Đầm lầy dữ liệu" — data lake lộn xộn, không ai biết bảng nào đúng |
| Table format | Lớp metadata có transaction trên file (Iceberg/Delta/Hudi) |
| File format | Định dạng file dữ liệu (Parquet/ORC/Avro) |
| Object store | Kho lưu đối tượng giá rẻ (S3/MinIO/ADLS/GCS) |
| Lambda architecture | Kiến trúc 2 nhánh: batch (chính xác, chậm) + speed/stream (gần đúng, nhanh) |
| Kappa architecture | Kiến trúc một luồng stream duy nhất; reprocess bằng replay log |
| Batch / Speed / Serving layer | Tầng lô / tầng tốc độ (stream) / tầng phục vụ truy vấn (Lambda) |
| Replay | Phát lại log (Kafka) từ đầu để xử lý lại lịch sử |
| ACID | 4 tính chất transaction (atomic, consistent, isolated, durable) |
| Atomic commit | Cam kết "cả-hoặc-không" — đổi con trỏ snapshot không thể nửa vời |
| Catalog | Nơi giữ con trỏ "tên bảng → metadata mới nhất"; bảo đảm atomic commit |
| JDBC catalog | Catalog lưu con trỏ trong DB (Postgres) — commit = transaction DB |
| Hadoop catalog | Catalog lưu con trỏ thành file trên object store (không atomic trên S3) |
| REST catalog | Dịch vụ HTTP lo commit + phân quyền tập trung (Nessie/Polaris/Glue) |
| S3FileIO | Lớp I/O của Iceberg dùng AWS SDK v2 (file theo manifest) |
| S3A | Hadoop FileSystem chung cho S3 (`fs.s3a.*`) — dùng cho I/O không-Iceberg |
| Snapshot | Ảnh chụp bảng tại một lần ghi (gồm đúng những file nào) |
| Manifest / Manifest list | Danh sách file dữ liệu (kèm thống kê) của một snapshot |
| Metadata pointer | Con trỏ tới file metadata hiện hành của bảng (catalog giữ) |
| Hidden partitioning | Phân vùng giấu khỏi người dùng (lọc cột gốc, Iceberg tự prune) |
| `days(ts)` / `hours(ts)` / `bucket(N,col)` | Các transform phân vùng của Iceberg |
| `MERGE INTO` (upsert) | Khớp khóa rồi UPDATE dòng có + INSERT dòng mới, trong 1 transaction |
| Time travel | Đọc lại dữ liệu ở snapshot/thời điểm quá khứ |
| `VERSION AS OF` / `TIMESTAMP AS OF` | Time travel theo snapshot-id (xác định) / theo thời điểm |
| `.snapshots` / `.history` | Bảng metadata: danh sách lần ghi / dòng thời gian snapshot hiện hành |
| Schema evolution | Đổi schema (add/rename/drop/reorder cột) an toàn |
| Column-ID (cột-ID) | Mỗi cột có ID nội bộ cố định ⇒ rename/reorder không hỏng dữ liệu |
| Partition evolution | Đổi cách phân vùng (spec) **không** ghi lại dữ liệu cũ |
| Partition spec | Đặc tả phân vùng hiện hành của bảng (mỗi file gắn với spec của nó) |

---

## Tóm tắt

- **Lakehouse = Data Lake + lớp table format có ACID.** Giữ ưu điểm lake (rẻ, mọi định dạng, ML) **cộng** ưu điểm warehouse (ACID, schema, query nhanh) trên **một** kho, hết cảnh nuôi hai hệ + copy qua lại. Tư duy 3 lớp: **object store / table format / file format**.
- **Lambda** = hai nhánh batch + speed (chính xác + tức thì, nhưng **hai bộ code**); **Kappa** = một luồng stream duy nhất, reprocess bằng **replay** (đơn giản hơn, một codebase). Table format có ACID làm mờ ranh giới batch/stream (một bảng phục vụ cả hai).
- **Parquet thường thiếu ACID**: không atomic, không UPDATE/MERGE, không lịch sử, đổi schema/partition đau đớn. **Table format** thêm **lớp metadata giao dịch**: mỗi ghi tạo **snapshot**, commit = **đổi con trỏ atomic**.
- **Chọn Iceberg** vì: **chuẩn mở & multi-engine**, **partition evolution**, **hidden partitioning**, **schema evolution theo cột-ID**.
- **Catalog = ai bảo đảm atomic commit.** Khóa dùng **JDBC trên Postgres** (commit = transaction Postgres); Hadoop catalog không an toàn trên S3; REST catalog cho production đa engine. **S3FileIO** (cho Iceberg) khác **S3A** (I/O chung) — nếu job vừa ghi Iceberg vừa ghi Parquet thường thì **cần cả hai khối config**.
- **Hands-on:** `CREATE TABLE ... USING iceberg PARTITIONED BY (days(ts))` (hidden); `INSERT`; **`MERGE INTO`** (upsert atomic — bob `PAID`, +dave ⇒ 4 dòng); **time travel** `VERSION AS OF <id>` đọc lại 3 dòng trước MERGE; `.snapshots`/`.history`; **schema evolution** `ADD/RENAME COLUMN` (cột-ID); **partition evolution** `ADD PARTITION FIELD` (không rewrite).

## Tự kiểm tra

1. Data Lake và Data Warehouse mỗi cái **mạnh/yếu** gì? Vì sao chạy **cả hai** lại tốn kém và dễ lệch? **Lakehouse** giải quyết điều đó thế nào?
2. Vẽ ba lớp của lakehouse (object store / table format / file format). Ở Tuần 9, **lớp nào** là cái mới so với Tuần 6, và dữ liệu thật **vẫn** nằm ở định dạng gì?
3. Vẽ **Lambda** và **Kappa**. Nêu **một** tình huống nên Lambda và **một** tình huống nên Kappa. Nhược điểm cố hữu của Lambda là gì?
4. Liệt kê **4 thứ** mà ghi **Parquet thường** (Tuần 6) **không** làm được mà bạn cần khi phải **ghi/sửa** dữ liệu. Table format thêm **lớp gì** để khắc phục?
5. Nêu **2 lý do** khóa chọn **Iceberg** thay vì Delta/Hudi. "Partition evolution" và "hidden partitioning" nghĩa là gì?
6. **Catalog** dùng để làm gì? Vì sao **JDBC catalog (Postgres)** an toàn cho commit còn **Hadoop catalog trên S3** thì không?
7. Phân biệt **S3FileIO** và **S3A**. Nếu một job vừa ghi **bảng Iceberg** vừa ghi **Parquet thường** ra `s3a://`, SparkSession cần **mấy khối config** và là những khối nào? Thiếu khối nào thì lỗi gì?
8. `PARTITIONED BY (days(ts))` là **hidden partitioning** — "hidden" nghĩa là gì? Khi query, bạn lọc trên **cột nào** để được prune, và điều này hơn Hive/Parquet thường ở chỗ nào?
9. Viết câu **`MERGE INTO`** cập nhật đơn đã có và chèn đơn mới. Sau MERGE trong ví dụ (3 dòng + staging bob/dave), bảng có **mấy dòng** và `bob.status` là gì? Vì sao MERGE **an toàn hơn** ghi đè Parquet?
10. Bạn muốn xem dữ liệu **trước khi MERGE**. Dùng `VERSION AS OF` hay `TIMESTAMP AS OF`, và lấy giá trị từ bảng metadata nào? Vì sao hardcode một mốc thời gian tùy ý cho `TIMESTAMP AS OF` lại **rủi ro** trong demo này?
11. Vì sao Iceberg cho **đổi tên cột** (`RENAME COLUMN`) an toàn mà không hỏng dữ liệu cũ? Khái niệm then chốt tên là gì?
12. Bạn đang phân vùng theo `days(ts)`, muốn đổi sang `hours(ts)`. Trên Iceberg cần làm gì, và **dữ liệu cũ** có bị ghi lại không? Trên Hive/Parquet thường thì sao?
