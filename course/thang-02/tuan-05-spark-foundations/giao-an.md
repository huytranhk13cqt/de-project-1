# Tuần 5 — Spark Foundations (Nền tảng xử lý dữ liệu phân tán với Apache Spark)

> **Tháng 2 — Spark → ETL → Airflow · Khóa Beginner → Junior Data Engineer**
> Đây là tuần **mở màn** của Tháng 2. Ở Tháng 1 bạn xử lý dữ liệu trên **một máy** (pandas, SQL trên Postgres) và đã thấm bài học *"đừng nạp cả thế giới vào RAM"*. Tuần này ta vượt qua giới hạn đó: học **vì sao** cần xử lý phân tán, **Apache Spark** hoạt động ra sao, và chạy job PySpark đầu tiên trên một **cụm Spark thật** (1 master + 2 worker trong Docker). Toàn bộ hạ tầng và mẫu code dưới đây **đã được kiểm chứng chạy thật**.

## Thời lượng (~20–25h)

| Khối | Nội dung | Thời gian gợi ý |
|---|---|---|
| Lý thuyết 1 | Vì sao xử lý phân tán; giới hạn của pandas/1-máy; scale-up vs scale-out | ~3h |
| Lý thuyết 2 | Lịch sử ngắn: MapReduce/Hadoop → vì sao Spark thay thế (in-memory, DAG) | ~2h |
| Lý thuyết 3 | Kiến trúc Spark: Driver, Executor, Cluster Manager; SparkSession; job → stage → task; shuffle | ~4h |
| Lý thuyết 4 | RDD vs DataFrame; Catalyst & Tungsten; Spark SQL; lazy evaluation & `explain()`; AQE | ~4h |
| Thực hành | `lab.md`: dựng cụm, job đầu tiên, RDD word-count, DataFrame đọc MinIO, quan sát lazy eval + Spark UI | ~9h |
| Tự kiểm tra & bài tập | Câu hỏi ôn + bài tập mở rộng | ~2h |

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Giải thích** vì sao một số bài toán dữ liệu vượt khả năng của một máy (pandas), và phân biệt **scale-up** (máy to hơn) với **scale-out** (nhiều máy) — nêu đúng 2 lý do cần xử lý phân tán.
2. **Tóm tắt** trong vài câu lịch sử MapReduce → Spark: nêu được **2 cải tiến cốt lõi** của Spark (xử lý in-memory, mô hình DAG) khiến nó thay thế MapReduce cho phần lớn khối lượng công việc.
3. **Vẽ và mô tả** kiến trúc Spark standalone: vai trò của **Driver, Executor, Cluster Manager (master/worker)**, và giải thích một job được phân rã thành **job → stage → task** quanh ranh giới **shuffle**.
4. **So sánh** RDD và DataFrame, và giải thích **vì sao ưu tiên DataFrame** (Catalyst optimizer + Tungsten); nêu đúng Spark SQL là gì.
5. **Phân biệt** transformation (lazy) với action (trigger), dự đoán đúng *dòng code nào* kích hoạt tính toán, và **đọc được** kết quả `df.explain()` (kể cả nút `AdaptiveSparkPlan`).
6. **Nêu khái niệm AQE** (Adaptive Query Execution): bật mặc định từ Spark 3.2, tự gộp shuffle partition và xử lý skew lúc chạy.
7. **Chạy** một job PySpark trên cụm bằng `spark-submit` *trong container master*, và **đọc Spark UI (8090)** để xác nhận 2 worker ALIVE, thấy application đang/đã chạy cùng danh sách executor.

## Kiến thức cần có trước

- **Tháng 1:** Python cơ bản (hàm, list, lambda), tư duy ETL, SQL `SELECT`/`JOIN`/`GROUP BY`, và mô hình hóa chiều (Tuần 4: fact/dimension, grain). Đặc biệt là bài học *"đừng nạp cả thế giới vào RAM"* khi xử lý dữ liệu lớn bằng pandas.
- **Docker cơ bản** (Tuần 1): `docker compose up/ps/exec`, khái niệm container & network.
- **Hạ tầng Tháng 2 đã dựng** theo `thang-02/docker/README-setup.md`: cụm Spark standalone (master + 2 worker, ảnh `de-spark:3.5.8`), MinIO (data lake S3A), Postgres. Spark Master UI ở **http://localhost:8090**. Dữ liệu thô đã nằm trong `s3a://raw/` (customers/products/orders/order_items).
- (Khuyến khích) Đã chạy `smoke_test.py` thành công — nghĩa là cụm + S3A + JDBC đều OK.

---

## 1. Vì sao cần xử lý phân tán?

### 1.1 Giới hạn của "một máy" — ôn lại bài học Tháng 1

Ở Tháng 1, khi xử lý dữ liệu bằng **pandas**, ta đã gặp trần cứng: `pd.read_csv()` nạp **toàn bộ** file vào **RAM của một máy**. Một file 50 MB thì vô tư, nhưng:

- **Hết RAM (Out Of Memory):** file 50 GB không thể nhét vào máy 16 GB RAM. pandas (mặc định) cũng giữ thêm các bản trung gian khi biến đổi, nên thực tế còn "phình" hơn dung lượng file. Ta đã học mẹo `chunksize` để đọc theo mẻ — nhưng đó chỉ là **vá víu**: vẫn chỉ một CPU xử lý tuần tự.
- **Hết thời gian (một CPU):** dù có đủ RAM, một tiến trình pandas chủ yếu chạy trên **một lõi CPU**. Quét và tổng hợp 1 tỉ dòng tuần tự có thể mất hàng giờ. Trong khi đó, **bài toán này song song hóa được**: chia dữ liệu thành nhiều mảnh, mỗi lõi/mỗi máy xử lý một mảnh cùng lúc, rồi gộp kết quả.

> Bộ dữ liệu Tháng 2 của ta đã ở quy mô "không vui với một máy nữa": `orders.csv` có **1.000.000** dòng, `order_items.csv` có **2.999.770** dòng. Vẫn nạp được vào một máy mạnh, nhưng nó là **cái cớ hoàn hảo** để học công cụ đúng cho khi dữ liệu thật sự không vừa.

### 1.2 Scale-up vs Scale-out

Có hai cách "làm cho to hơn":

```
   SCALE-UP (theo chiều dọc)              SCALE-OUT (theo chiều ngang)
   ┌───────────────────────┐             ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐
   │  1 máy ngày càng KHỦNG │             │ máy │ │ máy │ │ máy │ │ máy │
   │   128 lõi / 2 TB RAM   │     vs.     │  1  │ │  2  │ │  3  │ │  4  │
   │     (đắt theo mũ)      │             └─────┘ └─────┘ └─────┘ └─────┘
   └───────────────────────┘               nhiều máy thường, nối mạng
   • Có trần vật lý                        • Mở rộng gần như tuyến tính
   • Đắt phi tuyến                         • Chịu lỗi: 1 máy chết, job vẫn xong
   • Đơn giản (không đổi code)             • Cần phần mềm điều phối (Spark!)
```

**Scale-up** (mua máy mạnh hơn) đơn giản nhưng có trần: phần cứng mạnh nhất rất đắt, và vẫn có giới hạn vật lý. **Scale-out** (gom nhiều máy thường thành một *cụm — cluster*) mở rộng gần như tuyến tính và **chịu lỗi**: nếu một máy chết, công việc của nó được giao lại cho máy khác. Cái giá phải trả: ta cần một **phần mềm điều phối** để chia việc, gom kết quả, và xử lý sự cố mạng/máy chết. **Apache Spark chính là phần mềm đó.**

### 1.3 Hai trụ cột của xử lý phân tán

1. **Chia để trị (partition):** dữ liệu được cắt thành nhiều **partition** (mảnh). Mỗi mảnh xử lý độc lập, song song, trên nhiều lõi/nhiều máy.
2. **Đem tính toán đến chỗ dữ liệu (data locality):** thay vì kéo dữ liệu khổng lồ về một chỗ rồi tính, ta **gửi đoạn code nhỏ** tới nơi đang giữ dữ liệu. Di chuyển vài KB code rẻ hơn nhiều so với di chuyển vài TB dữ liệu qua mạng.

> 💡 **Tư duy nền tảng:** trong thế giới phân tán, *"di chuyển dữ liệu là đắt"*. Hầu hết kỹ thuật tối ưu Spark (mà bạn sẽ học sâu ở **Tuần 6**) đều xoay quanh việc **giảm di chuyển dữ liệu qua mạng** — đặc biệt là **shuffle** (mục 3.4).

---

## 2. Lịch sử ngắn: MapReduce/Hadoop → Spark (Spark-first)

Ta chỉ điểm qua phần này để có **bối cảnh**, không đi sâu MapReduce (đó là công nghệ *legacy* — di sản, vẫn nên biết tên nhưng không còn là công cụ chính).

### 2.1 Hadoop là gì (rất ngắn)

Khoảng 2006, Google công bố ý tưởng xử lý dữ liệu khổng lồ trên cụm máy thường; cộng đồng mã nguồn mở hiện thực hóa thành **Apache Hadoop**, gồm 3 thành phần:

- **HDFS (Hadoop Distributed File System):** hệ thống file phân tán — chia file lớn thành block, nhân bản (replicate) trên nhiều máy để chịu lỗi. *Là "ổ đĩa" của cụm.*
- **MapReduce:** mô hình lập trình xử lý dữ liệu theo 2 pha — **Map** (biến đổi từng mảnh thành cặp key–value) rồi **Reduce** (gom các value cùng key lại). *Là "động cơ tính toán".*
- **YARN (Yet Another Resource Negotiator):** bộ quản lý tài nguyên — phân phối CPU/RAM của cụm cho các job. *Là "người điều phối".*

```
        Bài toán (vd: đếm số lần xuất hiện mỗi từ)
                         │
        ┌────────────────┴─────────────────┐
   pha MAP                              pha REDUCE
   (chạy song song trên các mảnh)       (gom theo key)
   "the cat" → (the,1)(cat,1)           (the, [1,1,1]) → (the, 3)
   "the dog" → (the,1)(dog,1)           (cat, [1])     → (cat, 1)
                         │  ⚠ ghi kết quả trung gian XUỐNG ĐĨA (HDFS)
                         ▼  giữa mỗi pha → chậm khi nhiều pha nối nhau
```

### 2.2 Vì sao Spark thay thế MapReduce?

MapReduce hoạt động, nhưng có **điểm yếu chí mạng**: giữa mỗi pha Map và Reduce, kết quả trung gian được **ghi xuống đĩa** (HDFS). Một thuật toán nhiều bước (vd lặp trong machine learning, hay chuỗi nhiều phép biến đổi) phải đọc–ghi đĩa *liên tục* → rất chậm. Lập trình MapReduce cũng dài dòng (sách gốc có ví dụ viết bằng **Java** vài chục dòng chỉ để đếm từ).

**Apache Spark** (ra đời tại UC Berkeley, ~2010) giải quyết bằng 2 cải tiến cốt lõi:

1. **Xử lý in-memory:** giữ dữ liệu trung gian **trong RAM** xuyên suốt các bước (thay vì ghi đĩa giữa từng pha). Với khối lượng việc lặp nhiều bước, Spark nhanh hơn MapReduce **rất nhiều lần** (tài liệu thường nêu *cỡ chục lần đến cả trăm lần* tùy bài toán — con số cụ thể không quan trọng bằng *lý do*: bớt I/O đĩa).
2. **Mô hình DAG (Directed Acyclic Graph):** thay vì ép mọi thứ vào đúng 2 pha Map–Reduce, Spark dựng một **đồ thị các phép biến đổi** (DAG) rồi **tối ưu cả đồ thị** trước khi chạy (gộp bước, đẩy bộ lọc xuống sớm…). Linh hoạt và nhanh hơn nhiều.

Spark còn cung cấp **API cấp cao** (Python/Scala/SQL): cùng bài word-count, PySpark viết **vài dòng** thay vì vài chục dòng Java.

| | MapReduce (legacy) | Apache Spark (hiện đại) |
|---|---|---|
| Dữ liệu trung gian | Ghi **xuống đĩa** giữa mỗi pha | Giữ **trong RAM** (in-memory) |
| Mô hình tính toán | Cứng nhắc 2 pha Map→Reduce | **DAG** linh hoạt, tối ưu cả đồ thị |
| API | Dài dòng (Java) | Cấp cao, ngắn gọn (Python/Scala/SQL) |
| Tốc độ (việc nhiều bước) | Chậm (nghẽn I/O đĩa) | Nhanh hơn nhiều lần |
| Vai trò ngày nay | Di sản, hiếm viết mới | **Tiêu chuẩn** xử lý batch phân tán |

> 📌 **Quan điểm khóa học (Spark-first):** ta coi MapReduce là **legacy** — biết tên, hiểu ý tưởng Map/Reduce (vì nó giúp hiểu *shuffle* sau này), nhưng **không viết** job MapReduce. Mọi thực hành đều bằng **Spark/PySpark**. HDFS thì trong khóa này được thay bằng **MinIO (S3-compatible)** làm data lake — phổ biến hơn trong môi trường cloud/Docker hiện nay.

---

## 3. Kiến trúc Spark

### 3.1 Ba vai trò: Driver, Executor, Cluster Manager

Một ứng dụng Spark luôn có 3 vai trò. Hiểu được sơ đồ này là bạn hiểu được 80% Spark:

```
                     ┌─────────────────────────────────────────┐
                     │        DRIVER  (bộ não của job)          │
                     │  • chạy chương trình của bạn (main)      │
                     │  • giữ SparkSession                      │
                     │  • dựng DAG, chia job→stage→task         │
                     │  • LẬP LỊCH & gửi task cho executor      │
                     │  • gom kết quả (vd .collect(), .count()) │
                     └───────────────┬─────────────────────────┘
                                     │ (1) xin tài nguyên
                                     ▼
                     ┌─────────────────────────────────────────┐
                     │   CLUSTER MANAGER  (standalone master)   │
                     │   • biết các worker còn sống & rảnh      │
                     │   • cấp executor (CPU/RAM) cho ứng dụng   │
                     └───────┬───────────────────────┬─────────┘
                  (2) khởi   │                       │
                   tạo       ▼                       ▼
            ┌──────────────────────┐   ┌──────────────────────┐
            │  WORKER 1            │   │  WORKER 2            │
            │ ┌──────────────────┐ │   │ ┌──────────────────┐ │
            │ │ EXECUTOR         │ │   │ │ EXECUTOR         │ │
            │ │ • chạy TASK      │◄┼───┼─┤ • chạy TASK      │ │  (3) driver gửi task,
            │ │ • giữ partition  │ │   │ │ • giữ partition  │ │      executor báo kết quả
            │ │   trong RAM      │ │   │ │   trong RAM      │ │      NGƯỢC về driver
            │ │ • 2 core/2 GiB   │ │   │ │ • 2 core/2 GiB   │ │
            │ └──────────────────┘ │   │ └──────────────────┘ │
            └──────────────────────┘   └──────────────────────┘
```

- **Driver:** tiến trình chạy *chương trình của bạn* (file `.py`). Nó tạo `SparkSession`, dựng **DAG** từ code, chia thành stage/task, **lập lịch** và gửi task cho executor, rồi **gom kết quả** trả về (khi bạn gọi một *action*). Driver là **bộ não** — nếu driver chết, cả job chết.
- **Executor:** tiến trình chạy trên các **worker**, thực sự **thực thi task** trên các partition dữ liệu, và giữ dữ liệu cache trong RAM. Trong cụm của ta: mỗi worker có **2 core / 2 GiB**, nên tối đa 2 worker × 2 core = **4 task song song**.
- **Cluster Manager:** thành phần cấp phát tài nguyên (executor) cho ứng dụng. Spark hỗ trợ nhiều loại (YARN, Kubernetes, Mesos…); ta dùng loại đơn giản nhất — **Standalone** (một **master** điều phối + nhiều **worker**). Master KHÔNG chạy code của bạn; nó chỉ biết worker nào còn sống/rảnh và cấp executor.

> 🔑 **Vì sao phải submit TRONG container master (không phải từ host)?** Spark standalone + PySpark chỉ chạy **client mode**: driver chạy *ngay nơi bạn gõ `spark-submit`*, và executor phải kết nối **ngược về** driver để nhận task/trả kết quả (mũi tên (3) ở sơ đồ). Nếu bạn submit từ máy host (`spark://localhost:7077`), executor trong cụm Docker **không gọi ngược về** driver trên host được (khác network) → job **treo**. Submit *trong* container master ⇒ driver và executor cùng network `de_shared`, phân giải nhau bằng tên service. (Đây là cái bẫy phổ biến nhất khi mới dùng cụm — sẽ thực hành ở lab.)

### 3.2 SparkSession — cánh cửa vào Spark

Từ Spark 2.0, **`SparkSession`** là điểm vào duy nhất (gộp các context cũ như `SQLContext`, `HiveContext`). Mọi job PySpark đều bắt đầu bằng việc tạo một `SparkSession`. Đây là **mẫu chuẩn của khóa** (lấy từ `docker/jobs/smoke_test.py` đã verify) — chú ý khối cấu hình **S3A** để Spark đọc/ghi được MinIO:

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("tuan05-demo")
    .master("spark://spark-master:7077")          # cụm standalone (tùy chọn nếu đã truyền --master cho spark-submit)
    # --- MinIO / S3A: bắt buộc để đọc/ghi s3a:// ---
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")        # MinIO cần path-style
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")  # MinIO chạy http
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")   # bớt log ồn để nhìn rõ kết quả
```

> ⚠️ **`spark` (SparkSession) chạy ở driver, không phải executor.** Bạn viết logic bằng đối tượng `spark`/DataFrame ở driver; Spark *tự* phân phối phần thực thi xuống executor. Đừng cố gửi `spark` vào trong một hàm chạy trên executor.

### 3.3 Một job chạy thế nào: Job → Stage → Task

Khi bạn gọi một **action** (vd `count()`, `collect()`, `write`), Spark phân rã công việc theo 3 cấp:

```
   ACTION (vd df.count())
        │  Spark dựng & tối ưu DAG, rồi tạo ra…
        ▼
   ┌─────────── JOB ───────────┐         1 action  ⇒  1 job
   │                           │
   │  STAGE 0  ──(SHUFFLE)──▶  STAGE 1   stage = chuỗi việc làm được
   │  ┌────┐                   ┌────┐    "tại chỗ" không cần xáo dữ liệu;
   │  │task│ task task task    │task│    ranh giới stage = nơi cần SHUFFLE
   │  └────┘                   └────┘
   └───────────────────────────────────┘
      task = 1 đơn vị việc nhỏ nhất
             = (công việc của 1 stage) × (1 partition)
             → chạy trên 1 lõi của 1 executor
```

- **Job:** mỗi **action** sinh ra một job. Không gọi action → không có job (xem *lazy evaluation*, mục 4.3).
- **Stage:** một job được cắt thành các **stage** tại **ranh giới shuffle**. Trong một stage, các phép biến đổi được làm "tại chỗ" trên từng partition, **không cần** trao đổi dữ liệu giữa các máy.
- **Task:** đơn vị thực thi nhỏ nhất = *công việc của một stage* áp lên *một partition*. Nếu một stage xử lý 200 partition thì có 200 task; chúng chạy song song trên các lõi executor (cụm ta có 4 lõi → tối đa 4 task cùng lúc, các task còn lại xếp hàng).

### 3.4 Shuffle là gì (và vì sao nó "đắt")

**Shuffle** = quá trình **xáo trộn và phân phối lại dữ liệu giữa các executor/máy** qua mạng. Nó xảy ra khi một phép toán cần gom các dòng *có cùng khóa* về cùng một chỗ — ví dụ `groupBy`, `join`, `distinct`, `repartition`.

```
   Trước shuffle (dữ liệu rải rác theo partition gốc)
   Exec1: (A,1)(B,1)(A,1)      Exec2: (B,1)(C,1)(A,1)
                 │  groupBy("key") → mọi (A,*) phải về CÙNG một nơi
                 ▼  (DỮ LIỆU BAY QUA MẠNG — đắt!)
   Sau shuffle (gom theo khóa)
   Exec1: (A,[1,1,1])          Exec2: (B,[1,1]) (C,[1])
```

Shuffle **đắt** vì phải: ghi dữ liệu ra đĩa cục bộ, **truyền qua mạng**, rồi đọc lại ở phía nhận. Đây thường là phần chậm nhất của một job Spark. Vì thế:
- **Ranh giới stage chính là nơi có shuffle.** Nhìn số stage là đoán được job phải xáo dữ liệu mấy lần.
- Kỹ thuật **giảm shuffle** (broadcast join cho bảng nhỏ, lọc sớm, chọn số partition hợp lý) là trọng tâm tối ưu hiệu năng ở **Tuần 6**.

---

## 4. RDD vs DataFrame — và vì sao ưu tiên DataFrame

### 4.1 RDD (Resilient Distributed Dataset) — API cấp thấp

**RDD** là trừu tượng *nền móng* của Spark: một **tập hợp phân tán, bất biến (immutable)** các object Python/Java, chia thành nhiều partition, **chịu lỗi** (resilient — nếu mất một partition, Spark dựng lại từ "công thức" đã ghi gọi là *lineage*). Bạn thao tác RDD bằng các hàm bậc cao như `map`, `filter`, `reduceByKey`:

```python
sc = spark.sparkContext                       # SparkContext: cửa vào API RDD
text = ["the cat", "the dog", "the cat sat"]
rdd  = sc.parallelize(text)                   # phân tán list thành RDD nhiều partition
counts = (rdd
    .flatMap(lambda line: line.split())       # "the cat" -> "the","cat"   (transformation, LAZY)
    .map(lambda w: (w, 1))                    # "the" -> ("the", 1)        (transformation, LAZY)
    .reduceByKey(lambda a, b: a + b))         # gom theo khóa (cần SHUFFLE) (transformation, LAZY)
print(counts.collect())                       # ACTION → giờ MỚI chạy. -> [('the',3),('cat',2),('dog',1),('sat',1)]
```

Đây là bài **word-count kinh điển** — phiên bản Spark của ví dụ Map/Reduce ở mục 2.1, nhưng chỉ vài dòng. RDD cho bạn **toàn quyền** điều khiển, nhưng có 2 nhược điểm lớn: (1) **Spark không hiểu** bạn đang làm gì bên trong các lambda → **không tối ưu** được; (2) code dài dòng, dễ sai.

### 4.2 DataFrame + Catalyst + Tungsten — API cấp cao (ưu tiên dùng)

**DataFrame** là dữ liệu phân tán có **cấu trúc dạng bảng** (có cột & kiểu — *schema*), giống bảng SQL hay `pandas.DataFrame` nhưng **phân tán**. Bạn mô tả *muốn gì* (select, filter, groupBy) bằng API khai báo; Spark lo *làm thế nào*. Bên dưới có hai động cơ làm DataFrame nhanh:

- **Catalyst optimizer:** bộ **tối ưu truy vấn**. Vì DataFrame có cấu trúc, Catalyst *hiểu* được ý định của bạn và viết lại kế hoạch cho nhanh hơn: đẩy bộ lọc xuống sát nguồn đọc (*predicate pushdown*), chỉ đọc cột cần dùng (*column pruning*), sắp xếp lại join… — tất cả **tự động**. Với RDD thì không có chuyện này.
- **Tungsten:** lớp **thực thi tối ưu bộ nhớ/CPU**: quản lý bộ nhớ nhị phân ngoài heap (giảm áp lực GC), sinh mã (code generation) để chạy nhanh hơn.

```python
df = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/products.csv")
expensive = df.filter(df.unit_price > 10_000_000).select("product_id", "category", "unit_price")
expensive.show(5)
# Bạn chỉ mô tả "lọc rồi chọn cột"; Catalyst tự đẩy filter xuống sớm, chỉ đọc 3 cột cần thiết.
```

> 📌 **Quy tắc khóa học:** **mặc định dùng DataFrame** (và Spark SQL). Chỉ chạm tới RDD khi cần xử lý dữ liệu **không có cấu trúc** hoặc cần điều khiển cấp thấp đặc biệt. Với DE làm ETL hằng ngày, **99% là DataFrame**. (Cũng có **Dataset** API — kiểu dữ liệu chặt, chỉ có ở Scala/Java; PySpark không dùng nên ta bỏ qua.)

### 4.3 Spark SQL — viết SQL trên dữ liệu phân tán

**Spark SQL** cho phép bạn chạy **SQL thuần** trên DataFrame: đăng ký DataFrame thành "view" rồi `spark.sql(...)`. Quan trọng: **SQL và DataFrame API dùng CHUNG bộ tối ưu Catalyst** → hiệu năng tương đương, chọn theo sở thích. Đây là cây cầu nối thẳng từ kỹ năng SQL (Tuần 3) sang Spark:

```python
df.createOrReplaceTempView("products")
top = spark.sql("""
    SELECT category, COUNT(*) AS n, ROUND(AVG(unit_price)) AS avg_price
    FROM products
    GROUP BY category
    ORDER BY n DESC
""")
top.show()
```

### 4.4 Lazy evaluation: transformation (lazy) vs action (trigger)

Đây là **ý tưởng quan trọng nhất** để hiểu Spark. Có hai loại thao tác:

- **Transformation (lười — lazy):** mô tả *một phép biến đổi* và trả về một DataFrame/RDD **mới**, nhưng **KHÔNG chạy gì cả** — chỉ ghi thêm một bước vào DAG. Ví dụ: `select`, `filter`, `withColumn`, `join`, `groupBy`, `map`, `flatMap`.
- **Action (kích hoạt — trigger):** *yêu cầu một kết quả thật* → lúc này Spark mới dựng DAG, tối ưu (Catalyst), tạo job và **chạy**. Ví dụ: `count`, `collect`, `show`, `take`, `write`, `foreach`.

```python
df    = spark.read.csv("s3a://raw/orders.csv", header=True, inferSchema=True)  # (xem ⚠ dưới)
a     = df.filter(df.order_status == "completed")     # lazy — KHÔNG chạy
b     = a.select("order_id", "order_date")            # lazy — KHÔNG chạy
c     = b.withColumn("year", F.year(b.order_date))    # lazy — KHÔNG chạy
# ...từ a tới c, Spark CHƯA chạy job nào — chỉ ghi thêm bước vào DAG.
print(c.count())     # ◀── ACTION: GIỜ Spark mới lọc, chọn, đếm — tất cả trong MỘT lượt tối ưu
```

> ⚠️ **Một ngoại lệ cần nhớ:** dòng `spark.read.csv(..., inferSchema=True)` **không** hoàn toàn lười — để *suy ra kiểu dữ liệu*, Spark phải **quét file ngay** (một job nhỏ ở bước đọc). Còn lại `filter/select/withColumn` thì đúng là lazy. Nếu bạn **khai báo schema sẵn** (`.schema(...)`) hoặc đọc **Parquet** (đã có sẵn schema trong metadata), thì *cả bước đọc cũng lazy*. Đây là khác biệt quan trọng giữa "đọc CSV có inferSchema" và "đọc dữ liệu có schema sẵn".

**Vì sao thiết kế lười?** Vì gom *cả chuỗi* trước khi chạy, Catalyst có thể **tối ưu toàn cục**: gộp `filter`+`select`, đẩy bộ lọc xuống tận lúc đọc file, chỉ nạp các cột cần. Nếu chạy ngay từng bước (như pandas) thì mất cơ hội tối ưu đó.

> 🐞 **Hệ quả thực tế (dễ sai):** chuỗi transformation đặt trong vòng lặp/hàm sẽ "im lặng" cho tới khi gặp action. Đừng tưởng `df.filter(...)` ở dòng 10 đã lọc xong — nó chỉ *ghi nhận ý định*. Cũng vì thế, gọi `count()` hay `show()` **nhiều lần** trên cùng một DataFrame sẽ **tính lại từ đầu mỗi lần** (trừ khi bạn `cache()` — học ở Tuần 6).

### 4.5 Đọc kế hoạch bằng `df.explain()`

`df.explain()` in ra **kế hoạch thực thi vật lý** (physical plan) — *Spark dự định chạy thế nào* — mà **không** thực sự chạy job. Đây là công cụ chính để "nhìn thấy" lazy eval và quyết định của Catalyst, và nó **luôn in thẳng ra terminal** nơi bạn `spark-submit` (driver chạy trong container master):

```python
expensive = (spark.read.option("header", True).option("inferSchema", True)
             .csv("s3a://raw/products.csv")
             .filter("unit_price > 10000000")
             .select("product_id", "category", "unit_price"))
expensive.explain()         # in physical plan (gọn). Dùng explain(True) để xem cả các plan trung gian.
```

Kết quả (rút gọn, Spark 3.5) trông như:

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false                 ◀── nút AQE bọc ngoài (mục 5)
+- Project [product_id, category, unit_price]       ◀── chỉ giữ 3 cột (column pruning)
   +- Filter (isnotnull(unit_price) AND (unit_price > 10000000))   ◀── đẩy filter xuống sớm
      +- FileScan csv [product_id, category, unit_price, ...]      ◀── đọc file (đọc đúng cột cần)
```

**Cách đọc:** plan đọc **từ dưới lên** (đáy là nguồn đọc, đỉnh là kết quả cuối). Để ý: dù code viết "đọc → filter → select", Catalyst đã sắp xếp để **lọc và chỉ lấy cột cần ngay khi quét file** — đúng tinh thần lazy + tối ưu. Nút **`AdaptiveSparkPlan`** ở trên cùng cho thấy **AQE đang bật** (mục tiếp theo).

> 💡 **Spark UI vs `explain()` trong cụm của ta:** sơ đồ **job → stage → task trực quan** nằm ở **Application UI cổng 4040** — nhưng cụm Docker này **không map cổng 4040 ra host** (chỉ map Master UI 8090). Vì vậy trong khóa, **`explain()` là cách chính** để xem kế hoạch/DAG (luôn chạy được, in ngay ra terminal). Master UI 8090 dùng để xem **2 worker ALIVE, application đang/đã chạy, và danh sách executor**. (Nếu thật sự muốn xem DAG trực quan, có thể thêm `- "4040:4040"` vào service `spark-master` rồi `up` lại — nhưng đó là *tùy chọn* và đụng tới hạ tầng đã verify, nên ta không bắt buộc.)

---

## 5. AQE — Adaptive Query Execution (tối ưu lúc chạy)

Catalyst tối ưu **trước khi** chạy, dựa trên *thống kê ước lượng*. Nhưng ước lượng có thể sai (vd không biết trước một khóa có bao nhiêu dòng). **AQE (Adaptive Query Execution)** bổ sung việc **tối ưu lại NGAY TRONG LÚC chạy**, dựa trên **số liệu thật** sau mỗi shuffle. AQE được **bật mặc định từ Spark 3.2** (cụm của ta là Spark 3.5 → đang bật sẵn; đó là lý do bạn thấy nút `AdaptiveSparkPlan` trong `explain()`).

Ba việc chính AQE tự làm (chỉ cần nắm **khái niệm**):

1. **Tự gộp shuffle partition (coalesce):** sau một shuffle, nếu có quá nhiều partition nhỏ tí xíu, AQE **gộp** chúng lại để bớt task thừa (đỡ tốn phí lập lịch). Mặc định Spark tạo 200 shuffle partition; AQE tự co lại cho hợp khối lượng thật.
2. **Xử lý lệch dữ liệu (skew):** nếu một partition phình to bất thường (một khóa "nóng" chiếm phần lớn dữ liệu — *data skew*) làm một task chạy mãi không xong, AQE tự **chẻ nhỏ** partition lệch đó ra để cân tải.
3. **Đổi chiến lược join lúc chạy:** nếu sau khi đọc thật, một phía join hóa ra đủ nhỏ, AQE có thể đổi sang **broadcast join** (nhanh hơn) dù kế hoạch ban đầu không định vậy.

> 📌 **Với người mới:** bạn **không cần chỉnh gì** — AQE đã bật và giúp tự động. Chỉ cần (a) biết nó tồn tại, (b) nhận ra nút `AdaptiveSparkPlan` trong `explain()`, (c) hiểu vì sao đôi khi số partition kết quả khác con số bạn nghĩ. Cấu hình AQE và tối ưu thủ công là chuyện của **Tuần 6**.

---

## 6. Chạy job trên cụm bằng `spark-submit`

Gói tất cả lại: bạn viết file `.py` (tạo SparkSession + logic), đặt vào thư mục `jobs/` (đã mount vào container tại `/opt/spark/jobs`), rồi **submit trong container master**:

```bash
# LUÔN submit trong container master (client mode → executor kết nối ngược về driver được)
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark/jobs/hello_spark.py

# (Tùy chọn) giới hạn 1 lõi để nhường máy khi vừa học vừa chạy việc khác:
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --conf spark.cores.max=1 \
    /opt/spark/jobs/hello_spark.py
```

Vòng đời một lần submit:

```
   bạn gõ spark-submit (trong master)
        │
        ▼  (1) driver khởi động NGAY TRONG container master, đọc file .py của bạn
   DRIVER ──(2) xin executor──▶ MASTER ──(3) cấp──▶ EXECUTOR trên worker-1, worker-2
        │                                                  │
        │◀────────────── (4) executor chạy task, trả kết quả ngược về ──────────────┘
        ▼
   in kết quả ra terminal (print/show/explain) → driver dừng (spark.stop())
```

**Theo dõi trên Spark Master UI — http://localhost:8090:**
- **Workers:** phải thấy **2 worker ở trạng thái ALIVE** (mỗi worker 2 core / 2 GiB). Đây là kiểm tra "cụm khỏe" đầu tiên.
- **Running / Completed Applications:** trong lúc job chạy, ứng dụng của bạn (vd `hello_spark`) hiện ở **Running**; xong thì rớt xuống **Completed**. Bấm vào tên app để xem **danh sách executor** và **link log** (stdout/stderr) của từng executor.
- Lưu ý: 8090 cho bạn nửa *"application/executor"*; còn nửa *"job/stage/task DAG trực quan"* nằm ở UI 4040 (không map — xem ghi chú mục 4.5). Trong khóa, dùng **`explain()` + đọc log ở 8090** là đủ.

---

## 📚 Ánh xạ nguồn (Source mapping)

> **Cuốn 2 — Chương 3 "Công nghệ Nền tảng".**
> **Dùng làm *bối cảnh lịch sử* — tổng quan Hadoop (tr.219–229):** HDFS (file phân tán), MapReduce (mô hình 2 pha Map/Reduce), YARN (quản lý tài nguyên). Phần này ta chỉ **điểm qua** ở mục 2 để hiểu Spark *kế thừa và vượt qua* cái gì.
> **Trọng tâm — Kiến trúc Spark + RDD + DataFrame (tr.231–244):** Driver/Executor/Cluster Manager, RDD (lineage, transformation/action), DataFrame + Catalyst/Tungsten, Spark SQL. Đây là phần lõi của mục 3–4.
>
> **Hiện đại hóa (khác sách):**
> 1. **Spark-first / MapReduce là legacy:** sách có **ví dụ MapReduce viết bằng Java** — ta **không dùng**, chỉ giữ ý tưởng Map/Reduce để hiểu *shuffle*. Mọi code thực hành đều bằng **PySpark**.
> 2. **Bổ sung AQE (mục 5):** sách (ấn bản Spark đời trước) chưa có **Adaptive Query Execution** — một tính năng quan trọng **bật mặc định từ Spark 3.2**; ta dạy ở mức khái niệm.
> 3. **Chạy trên cụm Docker thật:** sách không có phần dựng/chạy cụm. Ta dùng **cụm Spark standalone (master + 2 worker) trong Docker**, dữ liệu trên **MinIO (S3A)** thay cho HDFS, và mẫu `spark-submit` đã kiểm chứng.
> 4. **Phiên bản:** toàn bộ ví dụ theo **Spark 3.5** (ảnh `de-spark:3.5.8`).

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| Distributed processing | Xử lý phân tán (nhiều máy cùng làm) |
| Scale-up / Scale-out | Mở rộng theo chiều dọc (máy to hơn) / chiều ngang (thêm máy) |
| Cluster | Cụm (nhiều máy nối mạng làm việc như một) |
| Partition | Phân mảnh dữ liệu (đơn vị chia để xử lý song song) |
| Data locality | Đem tính toán đến chỗ dữ liệu |
| MapReduce | Mô hình xử lý 2 pha Map→Reduce (legacy) |
| HDFS / YARN | Hệ file phân tán Hadoop / Bộ quản lý tài nguyên Hadoop |
| In-memory processing | Xử lý giữ dữ liệu trong RAM (không ghi đĩa giữa các bước) |
| DAG (Directed Acyclic Graph) | Đồ thị có hướng không chu trình (các bước biến đổi) |
| Driver | Tiến trình "bộ não": chạy chương trình, lập lịch, gom kết quả |
| Executor | Tiến trình chạy task trên worker, giữ partition trong RAM |
| Cluster Manager | Bộ cấp phát tài nguyên (ở đây: standalone master) |
| Worker | Máy/tiến trình cung cấp CPU/RAM cho executor |
| SparkSession / SparkContext | Cửa vào API DataFrame/SQL / Cửa vào API RDD |
| Job / Stage / Task | 1 action → 1 job; cắt theo shuffle → stage; stage × partition → task |
| Shuffle | Xáo & phân phối lại dữ liệu giữa máy qua mạng (đắt) |
| Data skew | Lệch dữ liệu (một khóa "nóng" làm 1 partition phình to) |
| RDD (Resilient Distributed Dataset) | Tập dữ liệu phân tán, bất biến, chịu lỗi (API cấp thấp) |
| Lineage | "Công thức" dựng lại dữ liệu khi mất partition (chịu lỗi) |
| Immutable | Bất biến (không sửa tại chỗ; biến đổi tạo bản mới) |
| DataFrame | Dữ liệu phân tán có cấu trúc bảng (cột + schema) |
| Schema | Lược đồ: tên cột + kiểu dữ liệu |
| Catalyst optimizer | Bộ tối ưu truy vấn của Spark (cho DataFrame/SQL) |
| Tungsten | Lớp thực thi tối ưu bộ nhớ/CPU |
| Predicate pushdown / Column pruning | Đẩy bộ lọc xuống sớm / Chỉ đọc cột cần |
| Spark SQL | Chạy SQL thuần trên DataFrame (cùng Catalyst) |
| Transformation / Action | Phép biến đổi lười (lazy) / Phép kích hoạt chạy thật |
| Lazy evaluation | Tính lười: gom DAG, chỉ chạy khi gặp action |
| `explain()` | In kế hoạch thực thi (không chạy job) |
| Physical plan | Kế hoạch thực thi vật lý (Spark dự định chạy ra sao) |
| AQE (Adaptive Query Execution) | Tối ưu truy vấn thích ứng lúc chạy (mặc định ≥ Spark 3.2) |
| `spark-submit` | Lệnh nộp job Spark lên cụm |
| Client mode | Chế độ driver chạy ngay nơi submit (cụm ta dùng) |
| S3A / MinIO | Trình kết nối kiểu S3 của Hadoop / Data lake S3-compatible |

---

## Tóm tắt

- **Một máy có trần (RAM + 1 CPU).** Khi dữ liệu lớn hoặc cần nhanh, ta **scale-out**: chia dữ liệu thành **partition** xử lý song song trên **cụm** nhiều máy. *Di chuyển dữ liệu qua mạng là đắt* → đó là kim chỉ nam tối ưu.
- **Spark thay thế MapReduce** nhờ **xử lý in-memory** (bớt I/O đĩa) và **mô hình DAG** (tối ưu cả đồ thị). MapReduce/HDFS là **legacy** — biết tên, không viết mới.
- **Kiến trúc:** **Driver** (bộ não: dựng DAG, lập lịch, gom kết quả) — **Cluster Manager** (standalone master cấp executor) — **Executor** (chạy task trên worker). Cụm ta: 2 worker × 2 core = 4 task song song. **Luôn submit trong container master** (client mode).
- **Một action ⇒ một job**; job cắt thành **stage** tại **ranh giới shuffle**; stage × partition = **task**.
- **Ưu tiên DataFrame** (Catalyst tối ưu + Tungsten thực thi nhanh) hơn **RDD** (cấp thấp, Spark không tối ưu được). **Spark SQL** dùng chung Catalyst → chọn SQL hay API tùy thích.
- **Lazy evaluation:** transformation **không chạy** cho tới khi gặp **action**. `df.explain()` in kế hoạch (không chạy) — cách chính để "thấy" DAG trong khóa này (cổng 4040 không map; 8090 chỉ xem worker/app/executor).
- **AQE** (mặc định ≥ Spark 3.2) tự gộp shuffle partition, xử lý skew, đổi chiến lược join **lúc chạy** — thấy qua nút `AdaptiveSparkPlan`.

## Tự kiểm tra (kèm đáp án ngắn)

1. **Khi nào pandas trên một máy "bó tay", và cách xử lý phân tán giải quyết ra sao?**
   <br>→ Khi dữ liệu lớn hơn RAM (OOM) **hoặc** quét tuần tự trên 1 CPU quá lâu. Spark chia dữ liệu thành **partition** xử lý **song song** trên nhiều lõi/máy (scale-out).
2. **Phân biệt scale-up và scale-out. Spark thuộc loại nào, và đánh đổi là gì?**
   <br>→ Scale-up = máy mạnh hơn (có trần, đắt phi tuyến); scale-out = thêm máy thường (mở rộng tuyến tính, chịu lỗi). Spark là **scale-out**; đánh đổi: cần phần mềm điều phối và chịu chi phí **shuffle** qua mạng.
3. **Nêu 2 cải tiến cốt lõi khiến Spark thay thế MapReduce.**
   <br>→ (1) **In-memory**: giữ dữ liệu trung gian trong RAM thay vì ghi đĩa giữa mỗi pha. (2) **DAG**: tối ưu cả đồ thị biến đổi thay vì ép vào đúng 2 pha Map–Reduce.
4. **Ba vai trò trong một ứng dụng Spark là gì? Cái nào chạy code của bạn?**
   <br>→ **Driver** (chạy chương trình của bạn, lập lịch, gom kết quả), **Cluster Manager** (cấp executor), **Executor** (chạy task). **Driver** chạy code; executor chỉ chạy các task Spark phân phối.
5. **Vì sao phải `spark-submit` TRONG container master, không phải từ host?**
   <br>→ Client mode: driver chạy nơi submit, **executor phải kết nối ngược về driver**. Submit từ host thì executor trong cụm Docker không gọi ngược về host được (khác network) → **job treo**. Trong master ⇒ cùng network `de_shared`.
6. **Một job được cắt thành nhiều stage ở đâu? Một task là gì?**
   <br>→ Cắt tại **ranh giới shuffle**. Task = *công việc của một stage* áp lên *một partition* — đơn vị thực thi nhỏ nhất, chạy trên 1 lõi executor.
7. **Vì sao DataFrame thường nhanh và an toàn hơn RDD?**
   <br>→ DataFrame có cấu trúc nên **Catalyst** hiểu được ý định và tối ưu tự động (predicate pushdown, column pruning…), **Tungsten** thực thi tối ưu bộ nhớ/CPU. RDD chạy lambda tùy ý nên Spark không tối ưu được.
8. **Trong đoạn `df.filter(...).select(...).withColumn(...)` rồi `.count()`, dòng nào thực sự kích hoạt tính toán?**
   <br>→ Chỉ **`.count()`** (action). Ba phép kia là transformation **lazy**, chỉ ghi vào DAG; Spark gom lại và chạy một lượt khi gặp action.
9. **`df.explain()` làm gì, và vì sao trong khóa này nó là cách chính để "nhìn" kế hoạch thay vì mở UI 4040?**
   <br>→ In **physical plan** mà không chạy job; in thẳng ra terminal (driver ở trong master). UI job/stage DAG ở **cổng 4040 không được map ra host** trong cụm Docker này, nên `explain()` tiện và luôn dùng được. (8090 chỉ xem worker/app/executor.)
10. **AQE là gì, bật từ phiên bản nào, và dấu hiệu nào trong `explain()` cho thấy nó đang bật?**
    <br>→ **Adaptive Query Execution** — tối ưu lại lúc chạy (gộp shuffle partition, xử skew, đổi join). Bật **mặc định từ Spark 3.2**. Dấu hiệu: nút **`AdaptiveSparkPlan`** ở đỉnh physical plan.

> ✅ Nắm chắc lý thuyết? Sang **lab.md** để dựng cụm, chạy job PySpark đầu tiên, và *tận mắt* thấy lazy evaluation + 2 worker trên Spark UI — đó là nơi Spark thật sự "vào đầu".
