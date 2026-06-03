# Tuần 10 — Streaming: Kafka + Spark Structured Streaming + Flink (PyFlink)

> **Tháng 3 — Lakehouse & Cloud & Streaming · Khóa Beginner → Junior Data Engineer**
> Suốt Tháng 2 và Tuần 9 bạn đã làm **batch**: dữ liệu nằm sẵn (CSV trên MinIO, bảng Postgres, bảng Iceberg), job chạy theo lịch (Airflow) xử lý **một mẻ** rồi nghỉ. Nhưng có những câu hỏi mà "mỗi sáng chạy một lần" trả lời **quá muộn**: *"Đơn hàng nào đang đổ về ngay lúc này? Người dùng đang click gì? Có gian lận đang xảy ra không?"* Tuần này ta học **streaming** — xử lý dữ liệu **liên tục, ngay khi nó tới**. Ba mảnh ghép: **Apache Kafka** (đường ống sự kiện), **Spark Structured Streaming** (micro-batch — quen tay vì vẫn là Spark), và **Apache Flink/PyFlink** (true-streaming — bản lề của ngành cho độ trễ thấp). Cuối tuần bạn sẽ chạy **cùng một bài toán "doanh thu theo cửa sổ thời gian"** trên cả Spark lẫn Flink và **tự so sánh** hai mô hình.

## Thời lượng (~20–25h)

| Khối | Nội dung | Thời gian gợi ý |
|---|---|---|
| Lý thuyết 1 | Vì sao streaming: batch vs **micro-batch** (Spark) vs **true-streaming** (Flink); bảng so sánh; khi nào dùng cái nào | ~2h |
| Lý thuyết 2 | **Kafka**: topic, partition, offset, producer/consumer, consumer group, KRaft (bỏ ZooKeeper); quy tắc advertised listener | ~3h |
| Lý thuyết 3 | Kafka thực hành khái niệm: tạo topic, producer/consumer bằng **`confluent-kafka`** (JSON sự kiện đơn hàng) | ~2h |
| Lý thuyết 4 | **Spark Structured Streaming**: `readStream` Kafka, parse JSON, **event-time + watermark**, **tumbling window**, output modes, **checkpoint** | ~4h |
| Lý thuyết 5 | Spark sinks: console + Parquet `s3a://processed/`; **pitfalls** (watermark trước groupBy; Parquet chỉ `append`; checkpoint KHÔNG để s3a; đổi query phải xóa checkpoint) | ~2h |
| Lý thuyết 6 | **Flink/PyFlink**: kiến trúc (jobmanager/taskmanager/slot); Table API; event-time + watermark + `TUMBLE`; **stateful** (khái niệm); chạy job trên cụm | ~3h |
| Thực hành | `lab.md`: topic → producer/consumer → Spark window (console+Parquet) → PyFlink window → so sánh | ~7h |
| Tự kiểm tra & bài tập | Câu hỏi ôn + bài tập mở rộng | ~2h |

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Phân biệt** ba mô hình xử lý — **batch**, **micro-batch** (Spark Structured Streaming), **true-streaming** (Flink) — theo 4 trục: **độ trễ, mô hình xử lý, quản lý state, khi nào dùng**; và chọn đúng mô hình cho một bài toán cho trước.
2. **Giải thích** các khái niệm cốt lõi của Kafka: **topic, partition, offset, producer, consumer, consumer group**, và **KRaft** (vì sao Kafka 4.0 bỏ ZooKeeper); hiểu **quy tắc advertised listener** (vì sao client trong network dùng `kafka:9092` còn từ host dùng `localhost:9094`).
3. **Tạo topic** và viết **producer + consumer** bằng `confluent-kafka` (≥2.14): producer sinh sự kiện đơn hàng JSON với callback giao hàng (delivery), consumer đọc theo **consumer group** và **commit offset**.
4. **Viết một job Spark Structured Streaming**: `readStream` từ Kafka, **parse JSON** từ cột `value`, khai báo **event-time + watermark**, gom **tumbling window theo phút**, hiểu **output modes** (`append`/`update`/`complete`) và **checkpointing**.
5. **Ghi kết quả streaming ra hai sink**: **console** (`update`, quan sát trực tiếp) và **Parquet** trên `s3a://processed/` (`append`) — và tránh được các **pitfall** kinh điển (Parquet không nhận `update`; checkpoint không để trên s3a; mỗi query một `checkpointLocation`; đổi logic query phải xóa checkpoint).
6. **Giải thích kiến trúc Flink** (jobmanager, taskmanager, task slot) và viết một job **PyFlink Table API** giải **cùng bài toán window** trên Kafka: DDL `CREATE TABLE ... 'connector'='kafka'`, cột `event_time AS TO_TIMESTAMP_LTZ(ts,3)`, `WATERMARK`, `TUMBLE(...)`, sink `print`; biết job chạy mãi và **cách hủy**.
7. **So sánh Spark vs Flink** trên cùng một bài toán đã chạy thật: giống/khác về độ trễ cảm nhận, cách khai báo window/watermark, nơi quan sát kết quả, và **khái niệm stateful streaming** (state là gì, vì sao watermark cần thiết để "đóng" cửa sổ và dọn state).

## Kiến thức cần có trước

- **Tuần 5–7 (Spark):** kiến trúc Spark (driver/executor), `DataFrame`, đọc/ghi MinIO qua **S3A** (`s3a://...`). Structured Streaming dùng **đúng API DataFrame** bạn đã quen — chỉ thêm `readStream`/`writeStream`.
- **JSON & schema:** biết một bản ghi JSON gồm các trường gì; ở Spark ta khai báo `StructType` để parse cột `value` (chuỗi JSON) thành cột.
- **Môi trường Tháng 3 đang chạy** (xem `thang-03/docker/README-setup.md`): cụm Spark `de-spark:3.5.8` (đã bake connector Kafka), **Kafka `apache/kafka:4.0.0` (KRaft)**, **Flink `de-flink:1.20.4` (PyFlink)**, MinIO, Postgres — tất cả trên network `de_shared`. Spark UI **http://localhost:8090**, Flink UI **http://localhost:8089**.
- **Docker Compose** cơ bản (`up -d`, `ps`, `logs`, `exec`). Python cơ bản.

> **⚠️ Lưu ý trung thực ngay từ đầu (đọc kỹ):** Hạ tầng streaming của Tháng 3 **đã được dựng và kiểm chứng** trên máy biên soạn (xem `README-setup.md` mục "Đã kiểm chứng"): Kafka + Spark Structured Streaming đọc message và **windowed aggregation đúng** (`u1:2/40.0`, `u2:2/70.0`, `u3:1/40.0` — đây là sink **console** ở output mode `update`, đọc một mẻ message hữu hạn); PyFlink Table API **`TUMBLE` event-time window in `+I[...]` ra TaskManager log** — PASS. **Tuy nhiên** phần **ghi Parquet ra `s3a://processed/`** (sink `append`) và **producer `confluent-kafka` sinh dòng liên tục** trong lab này được viết **đúng theo tài liệu chính chủ Spark 3.5 / confluent-kafka (đã research) nhưng là phần BẠN tự chạy & quan sát trên máy mình** — chúng tôi không khẳng định "đã thấy file Parquet ra đúng N dòng". Lý do tách bạch: sink console+`update` (đã verify) và sink Parquet+`append` **đi qua hai nhánh code khác nhau**; ta trung thực về ranh giới này. Mọi đoạn code dưới đây dùng **đúng config đã verify** (`kafka:9092` trong network, checkpoint local `/opt/spark/checkpoints`, `de-flink:1.20.4` PyFlink). Bạn sẽ là người chạy và đối chiếu.

---

## 1. Vì sao cần streaming? — Batch vs Micro-batch vs True-streaming

### 1.1 Câu chuyện mở đầu

Pipeline e-commerce của bạn (Dự án 2) chạy mỗi sáng 6h: đọc đơn hàng hôm qua, tính doanh thu, nạp warehouse. Tuyệt vời cho báo cáo ngày. Nhưng sếp hỏi tiếp:

- *"Dashboard doanh thu theo phút trong giờ flash-sale — cập nhật mỗi phút được không?"*
- *"Có đơn lạ (1 user đặt 50 đơn trong 1 phút) — báo động NGAY, đừng đợi tới sáng mai."*
- *"Số người đang xem sản phẩm A real-time để bộ phận vận hành điều phối kho."*

Ba câu này có một điểm chung: **giá trị của dữ liệu giảm rất nhanh theo thời gian**. Biết "có gian lận lúc 2h sáng" vào *2h05* thì chặn được; biết vào *9h sáng hôm sau* thì đã mất tiền. Batch ("chạy một mẻ theo lịch") **không sai**, nhưng **độ trễ của nó (latency) bị chặn dưới bởi chu kỳ lịch** — chạy mỗi giờ thì dữ liệu trễ tới một giờ.

> **Tư duy DE:** câu hỏi quyết định không phải "batch hay streaming tốt hơn" mà **"dữ liệu này mất giá trị nhanh thế nào?"**. Báo cáo tài chính cuối tháng → batch là đủ và rẻ. Phát hiện gian lận / dashboard live / cá nhân hóa tức thời → cần streaming. Phần lớn hệ thống thật **dùng cả hai** (kiến trúc Lambda/Kappa) — bạn cần biết cả hai.

### 1.2 Ba mô hình xử lý

```
  BATCH (Tháng 2 + Tuần 9)
  ┌─ đọc CẢ MẺ ─┐   ┌─ xử lý ─┐   ┌─ ghi ─┐        chạy theo LỊCH (vd @daily), rồi NGHỈ
  │ orders hôm qua│→ │ tính agg │→ │ gold  │        độ trễ: hàng giờ → hàng ngày

  MICRO-BATCH (Spark Structured Streaming)
  ...sự kiện liên tục...→ [gom 1 mẩu nhỏ mỗi vài giây] → xử lý như 1 batch tí hon → ghi → lặp
                          └ "mỗi trigger là một mini-batch" ┘   độ trễ: vài giây → vài chục giây

  TRUE-STREAMING (Flink)
  ...sự kiện liên tục...→ xử lý TỪNG BẢN GHI ngay khi tới (operator luôn chạy) → phát kết quả
                          └ không gom mẻ ┘                       độ trễ: mili-giây → giây
```

- **Batch:** xử lý một **tập dữ liệu hữu hạn, có sẵn**. Đơn giản, rẻ, dễ chạy lại. Độ trễ bằng chu kỳ lịch.
- **Micro-batch (Spark):** Spark **giả lập** streaming bằng cách chia luồng vô hạn thành **chuỗi các batch rất nhỏ** (mỗi *trigger*). Bạn dùng **đúng API DataFrame** đã biết → đường cong học **rất thoải**. Đổi lại độ trễ là "vài giây" chứ không "mili-giây".
- **True-streaming (Flink):** các **operator chạy thường trực**, xử lý **từng bản ghi** ngay khi tới, không gom mẻ. Độ trễ thấp nhất; mô hình state & event-time mạnh nhất. Đổi lại API/khái niệm hơi khác Spark.

### 1.3 Bảng so sánh (in ra dán cạnh màn hình)

| Trục | **Batch** (Spark/Airflow) | **Micro-batch** (Spark Structured Streaming) | **True-streaming** (Flink) |
|---|---|---|---|
| **Độ trễ điển hình** | phút → giờ → ngày | **vài giây → vài chục giây** | **mili-giây → giây** |
| **Mô hình xử lý** | xử lý cả tập hữu hạn rồi dừng | luồng vô hạn cắt thành mini-batch theo *trigger* | từng bản ghi, operator chạy mãi |
| **Đơn vị dữ liệu** | toàn bộ mẻ | một micro-batch (DataFrame nhỏ) | một sự kiện (record) |
| **State (trạng thái)** | không cần (mỗi lần đọc lại từ đầu) | có state giữa các batch (qua **checkpoint**) | state hạng nhất, cực tinh vi (keyed state, timer) |
| **API** | DataFrame/SQL quen thuộc | **gần như y hệt** batch (chỉ `readStream`/`writeStream`) | Table API/SQL hoặc DataStream (khác Spark) |
| **Fault-tolerance** | chạy lại cả mẻ | **checkpoint** + Kafka offset → exactly-once* | **checkpoint** (state snapshot) → exactly-once |
| **Khi nào dùng** | báo cáo định kỳ, ETL nặng, backfill | **streaming "đủ nhanh"** mà muốn tái dùng kỹ năng Spark | độ trễ siêu thấp, CEP, state phức tạp, event-time chặt |
| **Trong khóa này** | Tháng 2 + Tuần 9 (Iceberg) | **Tuần 10 — trọng tâm thực hành** | **Tuần 10 — giới thiệu + chạy thật** |

\* *exactly-once với sink hỗ trợ (idempotent/transactional); với Parquet là "đúng một lần ghi mỗi micro-batch nhờ checkpoint + commit").*

> **Chốt lựa chọn nhanh:** *"Mỗi sáng một báo cáo"* → **batch**. *"Dashboard cập nhật mỗi phút, đã biết Spark"* → **micro-batch (Spark)**. *"Phát hiện gian lận mili-giây / event-time chặt / state phức tạp"* → **Flink**. Tuần này ta làm **cùng một bài toán window** trên Spark **và** Flink để bạn *cảm nhận* khác biệt bằng tay.

> **📚 Ánh xạ nguồn:** **Cuốn 2 — Ch4 (Apache Flink, tr.323–333)** dạy khái niệm streaming & **stateful** lấy Flink làm trung tâm. Ta **giữ nguyên các khái niệm** đó, **bổ sung Spark Structured Streaming** (sách thiên về Flink + Spark Streaming *bản cũ*; Structured Streaming là API hiện hành) và **hiện đại hóa phiên bản** (Flink 1.20 LTS + PyFlink). Xem hộp Ánh xạ nguồn cuối bài.

---

## 2. Apache Kafka — đường ống sự kiện

Trước khi xử lý luồng, ta cần một chỗ để **luồng chảy qua**. Đó là **Apache Kafka**: một **distributed event streaming platform** — hiểu nôm na là một **"sổ ghi sự kiện" (log) phân tán, bền, đọc-ghi tốc độ cao**, nơi nhiều hệ thống ghi sự kiện vào và nhiều hệ thống khác đọc ra, **tách rời** (decoupled) nhau.

### 2.1 Vì sao cần Kafka (chứ không gọi thẳng API)?

Giả sử "service đặt hàng" muốn báo cho 3 nơi: (a) ETL doanh thu, (b) hệ thống chống gian lận, (c) gửi email xác nhận. Nếu gọi thẳng API từng nơi → service đặt hàng phải biết địa chỉ cả 3, một nơi chết là tắc, thêm nơi thứ 4 phải sửa code.

Với Kafka: service đặt hàng chỉ **ghi một sự kiện** vào topic `orders`. Ai quan tâm thì **tự đọc**. Thêm/bớt người tiêu thụ **không đụng** người sản xuất. Đây là **giải耦 (decoupling)** — giá trị cốt lõi của Kafka.

### 2.2 Từ vựng cốt lõi (phải nắm vững)

```
  Producer(s)                         Topic "orders" (chia làm các PARTITION)
  ┌──────────┐   ghi (append)   ┌──────────────────────────────────────────┐
  │ order-svc├────────────────► │ Partition 0:  [o0][o1][o2][o3][o4] ...     │  ← mỗi ô có 1 OFFSET (0,1,2,…)
  └──────────┘                  │ Partition 1:  [o0][o1][o2] ...             │     tăng dần, BẤT BIẾN
                                └──────────────────────────────────────────┘
                                          │ đọc (không xóa khi đọc)
                          ┌───────────────┼───────────────┐
                          ▼               ▼               ▼
                  Consumer group "etl"   group "fraud"   group "email"
                  (mỗi group đọc ĐỘC LẬP toàn bộ topic, giữ offset riêng)
```

- **Event / Message (sự kiện):** một bản ghi bất biến — vd `{"order_id":..., "user_id":..., "amount":..., "ts":...}`. Có **key** (tùy chọn) + **value** (nội dung) + timestamp.
- **Topic (chủ đề):** một "kênh" / loại sự kiện có tên (vd `orders`, `clicks`). Producer ghi vào topic; consumer đọc từ topic.
- **Partition (phân mảnh):** mỗi topic chia thành ≥1 partition. **Partition là một log chỉ-ghi-thêm (append-only), có thứ tự.** Đây là đơn vị **song song** (parallelism): nhiều partition → nhiều consumer đọc song song. **Thứ tự chỉ được đảm bảo TRONG một partition**, không xuyên partition. Bản ghi cùng **key** luôn vào cùng một partition (nhờ hashing) → giữ thứ tự theo key.
- **Offset:** số thứ tự **tăng dần, bất biến** của một bản ghi *trong một partition* (0, 1, 2, …). Consumer **tự nhớ mình đọc tới offset nào** → đọc tiếp từ đó. *Đọc KHÔNG xóa dữ liệu* — Kafka giữ bản ghi theo chính sách *retention* (vd 7 ngày).
- **Producer:** ứng dụng **ghi** sự kiện vào topic.
- **Consumer:** ứng dụng **đọc** sự kiện từ topic.
- **Consumer group:** một nhóm consumer **chia nhau** các partition của topic để xử lý song song. **Quy tắc vàng:** trong *cùng một group*, mỗi partition chỉ giao cho **một** consumer (để không xử lý trùng). **Group khác nhau đọc độc lập** toàn bộ topic (group `etl` và `fraud` mỗi bên đọc đủ mọi đơn). → Muốn "nhiều hệ thống cùng đọc hết" thì cho **mỗi hệ thống một group riêng**; muốn "chia tải trong một hệ thống" thì cho nhiều consumer **chung một group**.

> **Phép ẩn dụ:** topic là một **dãy hộp thư báo** (mỗi partition một hàng), offset là **số nhà** trên hàng đó. Producer dán thư mới vào cuối hàng. Mỗi consumer group có **một con trỏ riêng** ghi "đọc tới số nhà mấy" — thư không bị gỡ đi khi đọc, group khác vẫn đọc lại từ đầu được.

### 2.3 KRaft — Kafka 4.0 bỏ ZooKeeper

Kafka **đời cũ** cần một cụm **ZooKeeper** riêng để quản lý metadata (ai là controller, topic nào có partition nào…). Đó là **hai hệ thống phải vận hành**. Từ Kafka 3.3 ổn định và **Kafka 4.0 (ta đang dùng — `apache/kafka:4.0.0`) loại bỏ hẳn ZooKeeper**, dùng **KRaft** (*Kafka Raft*): Kafka **tự quản metadata** bằng giao thức đồng thuận Raft, qua các tiến trình đóng vai **controller** (và **broker**) ngay trong Kafka.

Lợi ích thực tế cho bạn: **một hệ thống thay vì hai**, khởi động nhanh hơn, ít thứ phải cấu hình. Trong `docker-compose.yml` của khóa, bạn thấy một container Kafka đóng cả hai vai (`KAFKA_PROCESS_ROLES: "broker,controller"`) — **không hề có service ZooKeeper**. Đó là KRaft.

> **Khác biệt phiên bản (hay nhầm khi đọc tài liệu cũ):** tutorial Kafka cũ thường bắt bạn `docker run zookeeper` trước. **Với Kafka 4.0 KRaft thì KHÔNG** — đừng đi tìm ZooKeeper. Sách nguồn (Cuốn 2 Ch3) viết ở thời ZooKeeper; ta hiện đại hóa sang KRaft.

### 2.4 Quy tắc địa chỉ (advertised listener) — chỗ vướng số 1 của người mới

Đây là lỗi phổ biến nhất khi mới dùng Kafka trong Docker. Khi một client kết nối, broker **không** trả về địa chỉ mà client gõ; nó trả về địa chỉ **đã quảng bá (advertised listener)** để client dùng cho các kết nối tiếp theo. Nếu advertised listener sai *so với nơi client đứng*, client sẽ kết nối được lần đầu rồi **treo** ở bước sau.

Stack của ta cấu hình **hai listener** (xem `docker-compose.yml`):

| Listener | Advertised | Dùng khi client chạy ở… | Ví dụ |
|---|---|---|---|
| `INTERNAL` | `kafka:9092` | **bên trong network `de_shared`** | job Spark trong container, job Flink, console producer trong container Kafka |
| `HOST` | `localhost:9094` | **trên máy host** (ngoài Docker) | script Python `confluent-kafka` bạn chạy ở terminal máy mình |

> **🔑 Quy tắc nhớ đời:** *client ở đâu thì bootstrap trỏ địa chỉ tương ứng ở đó.*
> - Spark/Flink (trong network) → `kafka:9092`.
> - Python trên host → `localhost:9094`.
>
> Dùng nhầm (`localhost:9094` từ trong container, hoặc `kafka:9092` từ host) → lỗi *không phân giải được host* hoặc *timeout sau khi "connect" được lần đầu*. Đây không phải bug — là bản chất advertised listener.

### 2.5 Tạo topic & console producer/consumer (kiểm chứng nhanh)

Lệnh chạy **trong container Kafka** (nên dùng `kafka:9092`):

```bash
cd thang-03/docker

# Tạo topic 'orders' (1 partition, 1 bản sao — đủ cho học tập)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --topic orders --partitions 1 --replication-factor 1

# Liệt kê / xem chi tiết
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders

# Console producer (gõ tay vài dòng JSON, Enter để gửi từng dòng; Ctrl-C để thoát)
docker compose exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic orders

# Console consumer (đọc lại từ đầu)
docker compose exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic orders --from-beginning
```

> `--partitions 1` cho đơn giản; thực tế chọn số partition theo mức song song mong muốn. `--replication-factor 1` vì cụm học chỉ 1 broker; production ≥3 để chịu lỗi.

### 2.6 Producer/Consumer bằng `confluent-kafka` (Python, chạy trên host)

Trong khóa này, client Python chạy **trên máy host** → bootstrap = **`localhost:9094`**. Ta dùng thư viện **`confluent-kafka`** (binding của thư viện C `librdkafka`, là client Python **được khuyến nghị & bảo trì tốt** hiện nay). *Lưu ý:* thư viện cũ `kafka-python` **đã lỗi thời** (không theo kịp Kafka mới) — khóa này dùng **`confluent-kafka>=2.14`**.

```bash
pip install confluent-kafka==2.14.2     # client Python hiện đại (KHÔNG dùng kafka-python)
```

**Producer** — sinh sự kiện đơn hàng JSON, có **delivery callback** (xác nhận đã ghi):

```python
import json, time, random
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9094"})   # client trên HOST → 9094

def delivered(err, msg):
    if err: print(f"[LỖI giao] {err}")
    else:   print(f"[OK] topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}")

order = {"order_id": 1001, "user_id": "u1", "amount": 40.0,
         "ts": int(time.time() * 1000)}                        # ts = epoch MILLIS (hợp đồng JSON chung)
producer.produce(
    "orders",
    key=str(order["user_id"]),                                 # cùng user → cùng partition (giữ thứ tự)
    value=json.dumps(order).encode("utf-8"),
    callback=delivered,
)
producer.poll(0)        # phục vụ các callback đã sẵn sàng (KHÔNG block)
producer.flush()        # chặn tới khi MỌI message đã được giao xong (gọi trước khi thoát)
```

Ba điểm phải hiểu:
1. **`produce()` là bất đồng bộ** — nó chỉ *xếp message vào hàng đợi nội bộ*, chưa chắc đã gửi. Phải gọi **`poll()`** để thư viện phục vụ callback, và **`flush()`** trước khi chương trình thoát (nếu không, message trong hàng đợi sẽ **mất**).
2. **`key`** quyết định partition (cùng key → cùng partition → giữ thứ tự theo key). Ở đây dùng `user_id`.
3. **`value` phải là bytes** — ta `json.dumps(...).encode("utf-8")`.

**Consumer** — đọc theo **consumer group**, in ra, **commit offset**:

```python
import json
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9094",   # client trên HOST → 9094
    "group.id": "orders-printer",            # consumer group (đổi tên group → đọc lại từ đầu)
    "auto.offset.reset": "earliest",         # group MỚI: đọc từ đầu topic
    "enable.auto.commit": True,              # tự commit offset định kỳ (đủ cho học tập)
})
consumer.subscribe(["orders"])

try:
    while True:
        msg = consumer.poll(1.0)             # chờ tối đa 1s; None nếu không có message
        if msg is None:        continue
        if msg.error():        print(f"[LỖI] {msg.error()}"); continue
        order = json.loads(msg.value().decode("utf-8"))
        print(f"[NHẬN] offset={msg.offset()} {order}")
finally:
    consumer.close()                         # rời group gọn gàng (commit offset cuối)
```

> **Quan sát học được:** chạy consumer này **hai lần** với **cùng `group.id`** → lần hai **không** đọc lại các message cũ (offset đã commit). Đổi `group.id` thành tên khác → đọc lại **từ đầu** (group mới, `auto.offset.reset=earliest`). Đó chính là cơ chế **offset theo group** ở mục 2.2.

---

## 3. Spark Structured Streaming — micro-batch trên nền DataFrame

Tin vui: **Structured Streaming dùng đúng API DataFrame** bạn đã học ở Tuần 5–7. Khác biệt gần như chỉ là: nguồn mở bằng **`spark.readStream`** (thay `read`), kết quả ghi bằng **`writeStream`** (thay `write`), và DataFrame là **vô hạn** (unbounded) — Spark coi luồng như **một bảng cứ dài thêm mãi**, mỗi *trigger* xử lý phần **mới tới** như một mini-batch.

### 3.1 `readStream` từ Kafka

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

spark = (SparkSession.builder.appName("orders-stream")
         .master("spark://spark-master:7077")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")    # job CHẠY TRONG network → kafka:9092
       .option("subscribe", "orders")
       .option("startingOffsets", "earliest")              # đọc từ đầu topic (lần đầu)
       .load())
```

`raw` có schema **cố định của Kafka**: `key`, `value` (đều là **binary**), `topic`, `partition`, `offset`, `timestamp`, … Dữ liệu thật của ta nằm trong cột **`value`** (chuỗi JSON đã encode).

> **Địa chỉ Kafka ở đây là `kafka:9092`** — vì job Spark **chạy bên trong** cụm (network `de_shared`), không phải trên host. (Đối chiếu mục 2.4.)

### 3.2 Parse JSON từ cột `value`

Ta khai báo schema khớp sự kiện đơn hàng rồi `from_json`:

```python
schema = StructType([
    StructField("order_id", LongType()),
    StructField("user_id",  StringType()),
    StructField("amount",   DoubleType()),
    StructField("ts",       LongType()),         # epoch MILLIS (khớp producer)
])

orders = (raw.select(from_json(col("value").cast("string"), schema).alias("o"))
          .select("o.*")                          # bung struct thành các cột phẳng
          .withColumn("event_time", (col("ts") / 1000).cast("timestamp")))  # millis → timestamp
```

Giờ `orders` có các cột `order_id, user_id, amount, ts, event_time`. **`event_time`** là *thời điểm sự kiện xảy ra* (lấy từ `ts` của bản ghi) — khác với *thời điểm Spark xử lý nó* (processing time). Với phân tích đúng đắn, ta luôn dùng **event-time**.

### 3.3 Event-time, watermark & tumbling window — phần "đắt giá" nhất

**Vấn đề:** dữ liệu streaming **tới trễ và lộn xộn** (out-of-order) — một sự kiện xảy ra lúc 10:00:05 có thể tới Spark lúc 10:00:12 (mạng trễ, thiết bị offline rồi đồng bộ…). Nếu gom "doanh thu mỗi phút" theo *event-time*, Spark phải **giữ cửa sổ mở chờ dữ liệu đến trễ** — nhưng chờ **bao lâu**? Chờ mãi thì state phình vô hạn.

**Lời giải = Watermark.** Watermark là một **ngưỡng "trễ tối đa chấp nhận"**: `withWatermark("event_time", "30 seconds")` nghĩa là *"tôi chờ dữ liệu đến trễ tối đa 30 giây; trễ hơn nữa thì bỏ qua, và cửa sổ nào có window-end đã vượt qua (max event-time đã thấy − 30s) thì coi như ĐÓNG, phát kết quả và dọn state"*. Watermark vừa **cho phép xử lý dữ liệu trễ trong giới hạn**, vừa **chặn state phình vô hạn**.

**Tumbling window** = cửa sổ **không chồng lấn, cố định**: gom theo từng **1 phút** liền kề (10:00–10:01, 10:01–10:02, …). Ta dùng hàm `window(event_time, "1 minute")`.

```python
from pyspark.sql.functions import count, sum as _sum

agg = (orders
       .withWatermark("event_time", "30 seconds")          # ⚠️ PHẢI gọi TRƯỚC groupBy
       .groupBy(window(col("event_time"), "1 minute"),     # tumbling 1 phút theo EVENT-TIME
                col("user_id"))
       .agg(count("*").alias("n_orders"),
            _sum("amount").alias("revenue")))
```

> **🔴 Pitfall #1 (đã ghi rõ trong README-setup):** **`withWatermark(...)` PHẢI đứng TRƯỚC `groupBy(window(...))`.** Nếu khai báo watermark *sau* (hoặc quên), Spark **không** biết khi nào "đóng" cửa sổ → với output mode `append` sẽ **không bao giờ phát** kết quả, và state phình mãi. Thứ tự đúng: `withWatermark` → `groupBy(window, …)` → `agg`.

### 3.4 Output modes — `append` / `update` / `complete`

Khi ghi kết quả streaming, bạn phải chọn **output mode** = *"mỗi trigger, ghi ra những gì?"*:

| Mode | Ghi cái gì | Hợp với | Lưu ý với window+watermark |
|---|---|---|---|
| **`append`** | chỉ các **dòng mới & ĐÃ CHỐT** (không đổi nữa) | sink chỉ-thêm như **file/Parquet** | với agg+window: một cửa sổ chỉ phát **sau khi watermark vượt qua window-end** (đã "đóng") |
| **`update`** | chỉ các dòng **có thay đổi** từ trigger trước | **console**, sink hỗ trợ upsert | phát kết quả **sớm** (mỗi trigger cập nhật cửa sổ đang mở) — tốt để *quan sát live* |
| **`complete`** | **toàn bộ** bảng kết quả mỗi trigger | bảng agg nhỏ | **KHÔNG dùng với watermark+window** (giữ hết mọi cửa sổ → state không bao giờ dọn) |

> **🔴 Pitfall #2:** với **watermark + window**, **đừng dùng `complete`** (nó giữ toàn bộ lịch sử cửa sổ → đánh bại mục đích của watermark). Dùng **`update`** (quan sát live, mỗi cửa sổ cập nhật dần) hoặc **`append`** (chỉ phát cửa sổ đã đóng — cần cho **file/Parquet**).

### 3.5 Checkpointing — bộ nhớ chống mất dữ liệu của stream

Một stream chạy **mãi mãi** và có **state** (các cửa sổ đang mở, offset Kafka đã đọc tới). Nếu job chết rồi khởi động lại, nó phải biết *"đọc tiếp từ đâu, state đang thế nào"*. Đó là việc của **checkpoint**: Spark ghi định kỳ **offset đã xử lý + state** xuống một thư mục `checkpointLocation`. Khởi động lại → đọc checkpoint → **tiếp tục đúng chỗ** (không bỏ sót, không xử lý lại). Đây là nền tảng của đảm bảo **đúng-một-lần (exactly-once)** với Kafka.

> **🔴 Pitfall #3 (đã verify trong README-setup):** **đặt `checkpointLocation` ở volume local `/opt/spark/checkpoints`, KHÔNG để trên `s3a://`.** Vì checkpoint cần thao tác **đổi tên (rename) nguyên tử** để cam kết tiến độ, mà S3/MinIO **không** đảm bảo rename nguyên tử → checkpoint có thể hỏng. Container Spark master/worker đã mount sẵn `./checkpoints → /opt/spark/checkpoints`. *(Dữ liệu kết quả thì cứ ghi `s3a://processed/` thoải mái — chỉ riêng checkpoint mới phải để local.)*

> **🔴 Pitfall #4:** **mỗi query một `checkpointLocation` riêng** (mục 3.6 ghi 2 sink → 2 thư mục checkpoint khác nhau). Và **đổi logic query** (đổi schema/agg/window) thường **không tương thích** checkpoint cũ → khi phát triển, nếu gặp lỗi `... incompatible ...`, **xóa thư mục checkpoint** rồi chạy lại (chấp nhận đọc lại từ `startingOffsets`). Đừng dùng chung một checkpoint cho hai query khác nhau — sẽ hỏng cả hai.

### 3.6 Ghi ra hai sink: console (`update`) + Parquet (`append`)

Đây là yêu cầu của lab — và là **pitfall tinh vi nhất**, đọc kỹ:

> **🔴 Pitfall #5 — sink Parquet/file CHỈ nhận `append`.** Bạn **không thể** trỏ *một* `writeStream` tới cả console và Parquet, và **không thể** ghi Parquet ở mode `update` (Spark báo lỗi `Data source parquet does not support Update output mode`). → Giải pháp: **HAI query song song**, mỗi cái một sink + một **checkpointLocation riêng**:

```python
# Sink 1: CONSOLE ở mode 'update' — quan sát LIVE (đây là nhánh đã verify: u1:2/40.0, u2:2/70.0, u3:1/40.0)
q_console = (agg.writeStream
             .format("console")
             .outputMode("update")
             .option("truncate", "false")
             .option("checkpointLocation", "/opt/spark/checkpoints/orders_console")  # checkpoint RIÊNG
             .start())

# Sink 2: PARQUET trên MinIO ở mode 'append' — chỉ phát cửa sổ ĐÃ ĐÓNG (watermark vượt qua window-end)
q_parquet = (agg.writeStream
             .format("parquet")
             .outputMode("append")                                                   # Parquet CHỈ 'append'
             .option("path", "s3a://processed/orders_by_window/")                    # dữ liệu kết quả lên MinIO (OK)
             .option("checkpointLocation", "/opt/spark/checkpoints/orders_parquet")  # checkpoint LOCAL, RIÊNG
             .start())

spark.streams.awaitAnyTermination()      # giữ job sống cho tới khi một query dừng
```

> **⚠️ Hệ quả của `append` + watermark (rất hay làm người mới tưởng "hỏng"):** ở sink Parquet, một cửa sổ 1-phút **chỉ được ghi ra file SAU KHI watermark vượt qua thời điểm kết thúc cửa sổ** (tức sau khi Spark đã thấy event-time đủ trễ + 30s watermark). Nếu producer gửi một **mẻ hữu hạn rồi DỪNG**, watermark **đứng yên** → (các) cửa sổ cuối **không bao giờ đóng** → thư mục Parquet **rỗng hoặc thiếu cửa sổ cuối**, và bạn tưởng job sai. **Cách tránh:** cho producer **chạy liên tục, event-time tăng dần** (lab làm vậy) để watermark tiến lên và đẩy cửa sổ cũ ra file. Console (`update`) thì cập nhật ngay mỗi trigger nên *thấy số sớm hơn* — đừng ngạc nhiên khi console có số mà Parquet chưa có file: đó là **khác biệt `update` vs `append`**, không phải lỗi.

> **Vì sao S3A cấu hình ở đâu?** Để ghi `s3a://...` job cần các config S3A (endpoint MinIO, key…). Bạn truyền chúng khi `spark-submit` bằng `--conf spark.hadoop.fs.s3a.*` (xem lab Bước 2), giống hệt cách Tuần 7 ghi MinIO. Connector Kafka thì **đã bake sẵn** trong ảnh `de-spark:3.5.8` — không cần `--packages`.

### 3.7 Submit job

Chạy **trong container master** (driver ở đó, đọc `kafka:9092` cùng network):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  /opt/spark/jobs/orders_stream.py
```

> Connector `spark-sql-kafka-0-10_2.12:3.5.8` **đã có trong ảnh** → KHÔNG cần `--packages`. Nếu bạn chạy ở máy không bake sẵn, mới phải thêm `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8`.

---

## 4. Apache Flink / PyFlink — true-streaming

**Apache Flink** là engine **true-streaming**: các operator chạy thường trực, xử lý **từng bản ghi** ngay khi tới (không gom micro-batch). Đây là công cụ mà **Cuốn 2 Ch4** lấy làm trung tâm để dạy **stateful streaming**. Ta chạy Flink qua **PyFlink** (API Python) + **Table API** (khai báo bằng SQL-like, hợp người đã quen SQL).

### 4.1 Kiến trúc Flink: JobManager, TaskManager, Task Slot

```
            ┌──────────────── JobManager (de_flink_jm) ────────────────┐
  flink run │  • nhận job, lập kế hoạch (dataflow graph)                │
  ─────────►│  • điều phối checkpoint, phục hồi khi lỗi                  │
            │  • "bộ não" điều phối                                      │
            └───────────────┬──────────────────────────────────────────┘
                            │ giao các task
            ┌───────────────▼──────────────── TaskManager (de_flink_tm) ┐
            │  • "công nhân" — thực thi task                            │
            │  • có các TASK SLOT (ta cấu hình 2 slot)                  │
            │  • mỗi slot = 1 phần tài nguyên chạy được 1 chuỗi task    │
            └──────────────────────────────────────────────────────────┘
```

- **JobManager (JM):** bộ não — nhận job, dựng đồ thị dataflow, lập lịch task, điều phối checkpoint, phục hồi khi lỗi. (Trong stack: `de_flink_jm`, UI ở **http://localhost:8089**.)
- **TaskManager (TM):** công nhân — thực thi các task thật sự. (Trong stack: `de_flink_tm`.)
- **Task slot:** đơn vị tài nguyên trên TM. TM của ta cấu hình **2 slot** (`taskmanager.numberOfTaskSlots: 2`) → chạy được tối đa 2 luồng task song song. Số slot ≈ "mức song song tối đa" mà một TM nhận.

> **Đối chiếu Spark:** JobManager ↔ driver (điều phối), TaskManager ↔ executor (thực thi), task slot ↔ "khe" core của executor. Khái niệm "1 bộ não + nhiều công nhân" là **chung** cho cả hai.

### 4.2 Table API — cùng bài toán window bằng SQL

PyFlink Table API cho phép **khai báo bảng bằng DDL** (như SQL) rồi truy vấn. Nguồn Kafka, event-time, watermark, window — tất cả khai báo gọn trong SQL.

**Bước 1 — TableEnvironment ở chế độ streaming:**

```python
from pyflink.table import EnvironmentSettings, TableEnvironment

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
```

**Bước 2 — DDL nguồn Kafka (với event-time + watermark):**

```python
t_env.execute_sql("""
CREATE TABLE orders (
    order_id   BIGINT,
    user_id    STRING,
    amount     DOUBLE,
    ts         BIGINT,                                    -- epoch MILLIS (cùng hợp đồng JSON với Spark)
    event_time AS TO_TIMESTAMP_LTZ(ts, 3),               -- millis → TIMESTAMP_LTZ (cột tính toán)
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND   -- trễ tối đa 5s
) WITH (
    'connector'                       = 'kafka',
    'topic'                           = 'orders',
    'properties.bootstrap.servers'    = 'kafka:9092',    -- job chạy TRONG network → kafka:9092
    'properties.group.id'             = 'flink-orders',
    'scan.startup.mode'               = 'earliest-offset',
    'format'                          = 'json'
)
""")
```

- **`event_time AS TO_TIMESTAMP_LTZ(ts, 3)`**: cột **tính toán** đổi `ts` (epoch millis) sang kiểu thời gian (đối số `3` = độ chính xác millisecond). Đây là cột event-time của ta.
- **`WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND`**: khai báo watermark ngay trong DDL — chấp nhận trễ tối đa 5 giây. (Tương đương `withWatermark` của Spark, nhưng viết trong SQL.)
- **`format='json'`**: Flink tự parse JSON từ message Kafka khớp các cột khai báo. *(So với Spark phải `from_json` thủ công — Flink khai báo schema một lần trong DDL.)*

**Bước 3 — sink `print` (đơn giản để quan sát):**

```python
t_env.execute_sql("""
CREATE TABLE out_console (
    window_start  STRING,           -- khai STRING để tránh lệch kiểu TIMESTAMP vs TIMESTAMP_LTZ (xem lưu ý)
    window_end    STRING,
    user_id       STRING,
    n_orders      BIGINT,
    revenue       DOUBLE
) WITH ('connector' = 'print')
""")
```

**Bước 4 — TUMBLE window (cùng bài toán Spark: doanh thu 1 phút theo user):**

```python
t_env.execute_sql("""
INSERT INTO out_console
SELECT
    CAST(window_start AS STRING),    -- ép STRING cho khớp sink (lý do ở lưu ý dưới)
    CAST(window_end   AS STRING),
    user_id,
    COUNT(*)      AS n_orders,
    SUM(amount)   AS revenue
FROM TABLE(
    TUMBLE(TABLE orders, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)   -- tumbling 1 phút
)
GROUP BY window_start, window_end, user_id
""")
```

> **Cú pháp window mới (Flink 1.20):** dùng **Windowing TVF** `TUMBLE(TABLE t, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)` — hàm bảng trả về dữ liệu kèm cột `window_start`/`window_end` để `GROUP BY`. (Tài liệu Flink cũ dùng cú pháp `GROUP BY TUMBLE(event_time, ...)` — bản 1.20 khuyến nghị TVF như trên.)

> **⚠️ Lưu ý kiểu thời gian (hay gây fail lúc submit):** vì cột event-time của ta là `TO_TIMESTAMP_LTZ(ts,3)` → kiểu **`TIMESTAMP_LTZ(3)`**, nên `window_start`/`window_end` mà TVF sinh ra cũng là **`TIMESTAMP_LTZ(3)`**. Flink **không tự ép** giữa `TIMESTAMP` và `TIMESTAMP_LTZ` khi `INSERT INTO` → nếu khai sink là `TIMESTAMP(3)` sẽ báo lỗi *"column types ... do not match"* ngay khi submit. Ta khai sink **`STRING`** + `CAST(... AS STRING)` cho an toàn (in ra vẫn đọc được dạng `2026-06-04T03:20...`). *(Cách khác: khai sink đúng `TIMESTAMP_LTZ(3)` — nhưng CAST sang STRING là phương án chắc ăn, không phụ thuộc múi giờ.)*

### 4.3 Stateful streaming (khái niệm — trọng tâm Cuốn 2 Ch4)

Khi Flink (hay Spark) gom "doanh thu 1 phút theo user", nó phải **nhớ tổng đang cộng dở cho từng (user, cửa sổ)** giữa các bản ghi tới. Phần "nhớ" đó là **state (trạng thái)**.

- **Stateless** (vd `filter`, `map` đơn lẻ): mỗi bản ghi xử lý độc lập, không nhớ gì.
- **Stateful** (vd window aggregation, join theo thời gian, đếm phiên): phải **giữ state** qua nhiều bản ghi. Flink quản lý state **theo key** (keyed state) cực hiệu quả, có **timer** để kích hoạt theo thời gian.
- **Vì sao watermark sống còn với stateful:** state cho mỗi cửa sổ phải được **dọn** khi cửa sổ "đóng", nếu không state phình **vô hạn**. **Watermark chính là tín hiệu "thời gian sự kiện đã trôi tới đây"** → cho engine biết cửa sổ nào đã đủ trễ để đóng, phát kết quả và **giải phóng state**. Đây là lý do *cả Spark lẫn Flink* đều bắt khai báo watermark cho window theo event-time.
- **Checkpoint** (cả hai engine) định kỳ **chụp ảnh state** xuống bộ nhớ bền → job chết thì khôi phục lại đúng state, đảm bảo **exactly-once**.

> **Tư duy DE:** "stateful streaming" = *engine nhớ ngữ cảnh xuyên các sự kiện (tổng đang cộng, cửa sổ đang mở)*. Hai thứ làm nó **không phình & không mất**: **watermark** (biết khi nào dọn) + **checkpoint** (biết cách khôi phục). Đây là khái niệm cốt lõi sách Cuốn 2 Ch4 nhấn mạnh.

### 4.4 Chạy job & quan sát (rất dễ vướng — đọc kỹ)

```bash
# Đặt file job vào thư mục đã mount: thang-03/docker/flink/jobs/orders_window.py
docker compose exec flink-jobmanager flink run -py /opt/flink/jobs/orders_window.py
```

> **🔑 Quan sát ở ĐÂU? — chỗ vướng số 1:** sink `print` in ra **log của TaskManager**, **KHÔNG** in ra terminal bạn gõ `flink run`. Người mới hay tưởng "chẳng có gì xảy ra". Xem kết quả bằng:
> ```bash
> docker compose logs -f flink-taskmanager      # theo dõi log TM → thấy các dòng +I[...]
> ```
> Mỗi cửa sổ đóng sẽ in một dòng `+I[window_start, window_end, user_id, n_orders, revenue]` (`+I` = *insert* — bản ghi kết quả mới). Đây chính là output đã verify.

> **🔑 Job chạy MÃI — cách hủy:** job streaming không tự dừng. Hủy bằng **Flink UI http://localhost:8089** (chọn job → **Cancel**), hoặc:
> ```bash
> docker compose exec flink-jobmanager flink list                 # lấy JobID đang RUNNING
> docker compose exec flink-jobmanager flink cancel <JobID>
> ```

> **🔑 Watermark cũng chi phối Flink:** y như Spark, một cửa sổ TUMBLE chỉ in `+I[...]` **sau khi watermark vượt qua window-end**. Producer phải chạy liên tục (event-time tiến lên) thì cửa sổ mới đóng và in. Mẻ hữu hạn rồi dừng → cửa sổ cuối có thể **không bao giờ in**.

---

## 5. Spark vs Flink — đặt cạnh nhau

Sau khi chạy **cùng bài toán** (doanh thu 1 phút theo `user_id`, cùng topic `orders`, cùng hợp đồng JSON `ts` millis) trên cả hai, bạn sẽ thấy:

| Khía cạnh | **Spark Structured Streaming** | **Flink (PyFlink Table API)** |
|---|---|---|
| **Mô hình** | micro-batch (mini-batch mỗi trigger) | true-streaming (từng bản ghi) |
| **Độ trễ cảm nhận** | console cập nhật mỗi vài giây (trigger) | `+I[...]` xuất hiện ngay khi cửa sổ đóng |
| **Parse JSON** | `from_json` + `StructType` **thủ công** | khai báo cột trong **DDL** (`format='json'`) — một lần |
| **Event-time + watermark** | `.withColumn(event_time...)` + `.withWatermark(...)` (trước `groupBy`) | `event_time AS TO_TIMESTAMP_LTZ(ts,3)` + `WATERMARK` **trong DDL** |
| **Window** | `groupBy(window(event_time,"1 minute"), …)` | `TUMBLE(TABLE …, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)` |
| **Output / sink** | console (`update`) + Parquet (`append`), checkpoint local | `print` → **TaskManager log** |
| **API quen thuộc?** | **rất** — y hệt DataFrame batch | SQL-like; khái niệm gần, cú pháp khác |
| **Quan sát kết quả** | terminal `spark-submit` (console) + file MinIO | `docker compose logs -f flink-taskmanager` |
| **Hủy job** | Ctrl-C terminal submit | Flink UI Cancel / `flink cancel <id>` |

> **Bài học rút ra:** *cùng một khái niệm streaming* (event-time, watermark, tumbling window, state) hiện diện ở **cả hai** — chỉ khác cách diễn đạt và mô hình thực thi. Học chắc một bên, bên kia chỉ là đổi cú pháp. Spark thắng về **tái dùng kỹ năng + sink phong phú** (Parquet/Iceberg/JDBC); Flink thắng về **độ trễ + state phức tạp**. Chọn theo bài toán (mục 1.3), không theo "mốt".

---

## 📚 Ánh xạ nguồn (Source mapping) — Tuần 10

> 🟡 **GIỮ KHÁI NIỆM SÁCH + BỔ SUNG + HIỆN ĐẠI HÓA.**
>
> **Cuốn 2 — Chương 3 (Kafka, tr.249–258)** cung cấp khái niệm Kafka (topic, partition, offset, producer/consumer, consumer group, kiến trúc broker). Ta **giữ nguyên các khái niệm** này, **hiện đại hóa** sang:
> - **Kafka 4.0 + KRaft** (bỏ ZooKeeper) — sách viết ở thời còn ZooKeeper.
> - Client Python **`confluent-kafka`** (`kafka-python` mà nhiều tài liệu cũ dùng đã lỗi thời).
>
> **Cuốn 2 — Chương 4 (Apache Flink, tr.323–333)** cung cấp khái niệm **stateful streaming**, event-time, window — lấy Flink làm trung tâm. Ta **giữ nguyên các khái niệm**, **hiện đại hóa** lên **Flink 1.20 LTS + PyFlink** (Table API), cú pháp Windowing TVF mới.
>
> **Spark Structured Streaming là phần BỔ SUNG** (sách thiên về Flink + *Spark Streaming bản cũ* — DStream/RDD đã lỗi thời). Ta dạy **Structured Streaming** (API DataFrame hiện hành, Spark 3.5) vì:
> - **Tái dùng kỹ năng:** học viên vừa thành thạo DataFrame ở Tháng 2 → bước vào streaming gần như không phải học API mới.
> - **Phổ biến trong DE thực tế:** rất nhiều pipeline "streaming đủ nhanh" dùng Spark vì đã có hệ sinh thái Spark/Databricks.
> - **Đối chiếu với Flink:** chạy cùng bài toán trên hai engine giúp *cảm nhận* khác biệt micro-batch vs true-streaming bằng tay — đắt giá hơn đọc lý thuyết.
>
> **Định vị trong khóa:** Tuần 10 mở rộng năng lực từ **batch** (Tháng 2 + Tuần 9 Iceberg) sang **streaming**. Kafka là đường ống dùng chung; kết quả Spark ghi xuống `s3a://processed/` — đúng tầng "processed" của kiến trúc data lake mà các tuần trước đã xây.

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| Streaming | Xử lý luồng dữ liệu liên tục (ngay khi sự kiện tới) |
| Batch processing | Xử lý theo mẻ (tập dữ liệu hữu hạn, theo lịch) |
| Micro-batch | Vi-mẻ: chia luồng vô hạn thành chuỗi batch rất nhỏ (mô hình Spark) |
| True-streaming | Streaming thật: xử lý từng bản ghi ngay khi tới (mô hình Flink) |
| Latency (độ trễ) | Khoảng thời gian từ lúc sự kiện xảy ra tới lúc có kết quả |
| Kafka | Nền tảng event streaming phân tán (đường ống sự kiện) |
| Topic | Chủ đề/kênh sự kiện có tên trong Kafka |
| Partition | Phân mảnh của topic — log append-only, đơn vị song song & thứ tự |
| Offset | Số thứ tự bất biến của bản ghi trong một partition |
| Producer / Consumer | Bên ghi / bên đọc sự kiện |
| Consumer group | Nhóm consumer chia nhau partition; group khác đọc độc lập |
| KRaft (Kafka Raft) | Cơ chế Kafka tự quản metadata (bỏ ZooKeeper), từ Kafka 3.3/4.0 |
| Advertised listener | Địa chỉ broker quảng bá cho client (quy tắc `kafka:9092` vs `localhost:9094`) |
| `confluent-kafka` | Client Kafka Python hiện đại (binding librdkafka) — thay `kafka-python` cũ |
| delivery callback | Hàm gọi lại xác nhận message đã ghi thành công vào Kafka |
| Structured Streaming | API streaming của Spark trên nền DataFrame (micro-batch) |
| `readStream` / `writeStream` | Mở nguồn / ghi sink dạng streaming trong Spark |
| Event-time | Thời điểm sự kiện *xảy ra* (khác processing-time: lúc engine xử lý) |
| Watermark | Ngưỡng "trễ tối đa chấp nhận" → biết khi nào đóng cửa sổ & dọn state |
| Tumbling window | Cửa sổ cố định, không chồng lấn (vd mỗi 1 phút) |
| Output mode (`append`/`update`/`complete`) | Mỗi trigger ghi ra dòng mới-đã-chốt / dòng thay đổi / toàn bộ bảng |
| Checkpoint / `checkpointLocation` | Nơi lưu offset + state để khôi phục & đảm bảo exactly-once |
| Flink | Engine xử lý luồng true-streaming, stateful mạnh |
| PyFlink | API Python của Flink |
| JobManager / TaskManager | Bộ não điều phối / công nhân thực thi của Flink |
| Task slot | Đơn vị tài nguyên chạy task trên TaskManager |
| Table API / DDL | Cách khai báo bảng & truy vấn dạng SQL trong Flink |
| `TO_TIMESTAMP_LTZ(ts,3)` | Hàm Flink: đổi epoch millis → kiểu thời gian |
| Windowing TVF `TUMBLE(...)` | Hàm bảng sinh cửa sổ tumbling (Flink 1.20) |
| Stateful streaming | Xử lý luồng có nhớ ngữ cảnh xuyên các sự kiện (state) |
| State | Trạng thái engine giữ giữa các bản ghi (tổng đang cộng, cửa sổ mở) |
| `+I[...]` | Dấu hiệu Flink: một bản ghi kết quả *insert* mới |

---

## Tóm tắt

- **Câu hỏi quyết định không phải "batch hay streaming" mà "dữ liệu mất giá trị nhanh thế nào?"**. Ba mô hình: **batch** (độ trễ giờ/ngày), **micro-batch Spark** (vài giây — tái dùng API DataFrame), **true-streaming Flink** (mili-giây — state mạnh). Phần lớn hệ thống thật dùng cả hai.
- **Kafka** là đường ống sự kiện: **topic → partition (log có offset) → consumer group**. Cùng group chia tải, khác group đọc độc lập. **Kafka 4.0 dùng KRaft, KHÔNG ZooKeeper.** **Quy tắc địa chỉ:** client trong network → `kafka:9092`; trên host → `localhost:9094`. Client Python: **`confluent-kafka`** (`produce`→`poll`→`flush`).
- **Spark Structured Streaming = DataFrame trên luồng vô hạn**: `readStream` Kafka → `from_json` parse → `withWatermark` (**TRƯỚC** `groupBy`) → `window("1 minute")` → ghi. **Output mode:** `update` (live, console), `append` (cửa sổ đã đóng, **bắt buộc cho Parquet**), KHÔNG `complete` với watermark+window.
- **Pitfalls Spark (đã ghi trong README):** watermark trước groupBy; **Parquet chỉ `append`** (không trỏ 1 query vào 2 sink → dùng **2 query, 2 checkpoint riêng**); **checkpoint để LOCAL `/opt/spark/checkpoints`**, không s3a; đổi logic query → xóa checkpoint. Mẻ hữu hạn rồi dừng → cửa sổ cuối `append` **không flush** (watermark đứng yên).
- **Flink (PyFlink Table API):** **JobManager** (não) + **TaskManager** (công nhân, có **slot**). DDL Kafka với `event_time AS TO_TIMESTAMP_LTZ(ts,3)` + `WATERMARK` + `TUMBLE(...)` TVF; sink `print` → **TaskManager log** (`docker compose logs -f flink-taskmanager`); job chạy mãi → hủy bằng UI 8089 / `flink cancel`.
- **Stateful streaming:** engine **nhớ ngữ cảnh** (tổng đang cộng, cửa sổ mở). **Watermark** cho biết khi nào **dọn state**, **checkpoint** cho biết cách **khôi phục** → exactly-once. Đây là khái niệm cốt lõi Cuốn 2 Ch4.
- **Spark vs Flink:** cùng khái niệm (event-time/watermark/window/state), khác cú pháp & mô hình thực thi. Spark: tái dùng kỹ năng + sink phong phú. Flink: độ trễ thấp + state phức tạp.

## Tự kiểm tra

1. Một bài toán cho: *"cảnh báo trong 2 giây nếu một thẻ tín dụng bị quẹt ở 2 thành phố cách nhau 1000km trong vòng 5 phút"*. Batch, micro-batch hay true-streaming? Vì sao? Trục so sánh nào (mục 1.3) quyết định?
2. Giải thích **topic / partition / offset**. Vì sao "thứ tự chỉ đảm bảo trong một partition"? Đặt `key=user_id` khi produce có tác dụng gì với thứ tự?
3. Phân biệt **consumer group** dùng để (a) *chia tải* và (b) *cho nhiều hệ thống cùng đọc hết*. Cấu hình group thế nào cho mỗi mục đích? Chạy lại consumer cùng `group.id` vì sao không đọc lại message cũ?
4. **KRaft** là gì và thay thế cái gì? Trong `docker-compose.yml` của khóa, dấu hiệu nào cho thấy ta đang chạy KRaft (không ZooKeeper)?
5. Giải thích **quy tắc advertised listener**. Vì sao script `confluent-kafka` trên host phải dùng `localhost:9094` còn job Spark dùng `kafka:9092`? Điều gì xảy ra nếu dùng nhầm?
6. Trong producer `confluent-kafka`, vì sao **bắt buộc** gọi `flush()` trước khi thoát? `poll(0)` khác `flush()` thế nào? Vì sao `value` phải `.encode("utf-8")`?
7. **Event-time vs processing-time**: cho ví dụ một sự kiện có hai mốc đó lệch nhau. Vì sao phân tích đúng đắn phải dùng event-time? **Watermark** giải quyết vấn đề gì của event-time?
8. Vì sao `withWatermark(...)` **phải** đứng **trước** `groupBy(window(...))`? Nếu đặt sau (hoặc quên) thì điều gì xảy ra với output mode `append`?
9. Điền bảng: với **watermark + tumbling window**, mỗi output mode `append`/`update`/`complete` ghi ra gì, hợp sink nào, vì sao **không** dùng `complete`? Vì sao **Parquet bắt buộc `append`**?
10. Vì sao **không** trỏ một `writeStream` tới cả console lẫn Parquet? Giải pháp đúng là gì, và vì sao mỗi query cần **`checkpointLocation` riêng**?
11. Vì sao `checkpointLocation` phải để **local** (`/opt/spark/checkpoints`) chứ **không** trên `s3a://`? (gợi ý: rename nguyên tử). Còn *dữ liệu kết quả* ghi `s3a://processed/` có sao không?
12. Producer gửi 5 đơn rồi **dừng hẳn**. Ở sink **console (`update`)** bạn thấy số ngay, nhưng thư mục **Parquet (`append`)** lại **trống**. Giải thích bằng watermark — đây có phải lỗi không? Sửa thế nào để Parquet ra file?
13. Vẽ/giải thích kiến trúc Flink: **JobManager, TaskManager, task slot** — mỗi cái làm gì? Đối chiếu với driver/executor của Spark. TM của ta có mấy slot, nghĩa là gì?
14. Trong PyFlink DDL, `event_time AS TO_TIMESTAMP_LTZ(ts, 3)` và `WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND` làm gì? So với Spark, hai dòng này tương đương những lệnh nào?
15. Sink `print` của Flink in kết quả ra **đâu** (không phải đâu)? Lệnh nào để xem? `+I[...]` nghĩa là gì? Job streaming chạy mãi — hai cách hủy là gì?
16. **Stateful streaming**: "state" trong bài toán "doanh thu 1 phút theo user" là cái gì cụ thể? Vì sao **watermark** sống còn để state không phình vô hạn? **Checkpoint** đảm bảo điều gì?
17. Đúng/Sai và giải thích: *"Vì giáo án nói đã verify `u1:2/40.0, u2:2/70.0, u3:1/40.0`, nên khi tôi chạy job với sink Parquet `append` thì thư mục `s3a://processed/orders_by_window/` chắc chắn cũng có đúng các số đó ngay lập tức."* (gợi ý: console `update` vs Parquet `append`; nhánh code đã verify vs nhánh bạn tự chạy).
