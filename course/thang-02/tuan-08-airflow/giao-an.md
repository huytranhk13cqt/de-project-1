# Tuần 8 — Orchestration với Apache Airflow (Astro CLI)

> **Tháng 2 — Xử lý & Pipeline · Khóa Beginner → Junior Data Engineer**
> Tuần trước (Tuần 7) bạn đã viết **một job ETL PySpark đầy đủ** (medallion: raw → silver → gold) và chạy nó **bằng tay** trên cụm Spark. Tuần này ta trả lời câu hỏi tiếp theo, cũng là câu hỏi mà mọi DE phải giải: *"Ai bấm nút chạy job mỗi sáng? Nếu nó hỏng lúc 2h sáng thì sao? Nếu task B phụ thuộc task A thì làm thế nào?"* Câu trả lời là **orchestration** — và công cụ ta học là **Apache Airflow** (dựng bằng **Astro CLI**). Cuối tuần, pipeline e-commerce của bạn sẽ tự chạy theo lịch, tự retry, có cổng kiểm tra chất lượng — sẵn sàng cho **Dự án 2**.

## Thời lượng (~20–25h)

| Khối | Nội dung | Thời gian gợi ý |
|---|---|---|
| Lý thuyết 1 | Vì sao cần orchestration: giới hạn của cron; orchestrator giải quyết gì | ~2h |
| Lý thuyết 2 | Khái niệm Airflow: DAG, task, operator, scheduler, executor; "DAG là code Python"; Airflow UI | ~3h |
| Lý thuyết 3 | Airflow 3.x + **TaskFlow API** (`@dag`, `@task`); viết DAG đầu tiên | ~3h |
| Lý thuyết 4 | `SparkSubmitOperator`: gọi job Spark từ Airflow; connection `spark_default`; truyền `conf` | ~3h |
| Lý thuyết 5 | Best practices DAG: `catchup`, retry, scheduling, **idempotency**, connections/variables | ~2h |
| Lý thuyết 6 | Data quality trong Airflow: `SQLTableCheckOperator`/`SQLColumnCheckOperator` làm "cổng" | ~2h |
| Thực hành | `lab.md`: cài Astro → DAG TaskFlow → DAG gọi Spark → DQ → chỉnh schedule/retry | ~7h |
| Tự kiểm tra & bài tập | Câu hỏi ôn + bài tập mở rộng | ~2h |

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Giải thích vì sao** một pipeline thực tế cần orchestrator chứ không chỉ là `cron` — nêu được ít nhất 4 giới hạn cụ thể của cron (phụ thuộc task, retry, backfill, theo dõi, alert) và orchestrator giải quyết từng cái thế nào.
2. **Định nghĩa** các khái niệm cốt lõi của Airflow: **DAG, task, operator, scheduler, executor**, và giải thích vì sao "DAG là code Python" (Configuration as Code) là một điểm mạnh.
3. **Viết một DAG bằng TaskFlow API** (Airflow 3.x): dùng `@dag` và `@task`, để vài task phụ thuộc nhau (extract → transform → load) và hiểu cách dữ liệu truyền giữa các `@task` (XCom ngầm).
4. **Gọi một job Spark từ Airflow** bằng `SparkSubmitOperator`: hiểu vai trò của connection `spark_default`, tham số `application`, và cách truyền `conf` (cấu hình S3A) xuống `spark-submit`.
5. **Áp dụng best practices** cho DAG sản xuất: `catchup=False`, `retries` + `retry_delay`, đặt lịch (`@daily`/cron), **idempotency** (chạy lại không nhân đôi dữ liệu), và quản lý bí mật qua **connections/variables** (KHÔNG hard-code secret).
6. **Thêm cổng kiểm tra chất lượng** vào pipeline bằng `SQLTableCheckOperator`/`SQLColumnCheckOperator` (provider common-sql) — biến data quality thành một task chặn pipeline khi dữ liệu sai.
7. **Sử dụng Astro CLI**: `astro dev init/start/stop`, hiểu cấu trúc project Astro, cấu hình cổng (`astro config set ...`), và nạp connections bằng `astro dev object import`.

## Kiến thức cần có trước

- **Tuần 5–7 (Spark & ETL):** hiểu kiến trúc Spark (driver/executor), client mode, đọc/ghi MinIO (S3A) và Postgres (JDBC). Đặc biệt đã có job `etl_ecommerce.py` (medallion ETL) **chạy được trên cụm** — Tuần 8 sẽ *điều phối* chính job này.
- **Môi trường Tháng 2 đang chạy** (xem `thang-02/docker/README-setup.md`): cụm Spark standalone (1 master + 2 worker) + MinIO + Postgres `dwh`, tất cả trên network `de_shared`. Spark Master UI ở **http://localhost:8090**.
- **Docker + Docker Compose** thành thạo cơ bản (`up -d`, `ps`, `logs`, network). Python cơ bản (decorator `@` — sẽ nhắc lại nhanh).

> **⚠️ Lưu ý trung thực ngay từ đầu (đọc kỹ):** Job PySpark `etl_ecommerce.py` mà ta điều phối **đã được chạy thật và xác minh trên cụm Spark** (bảng gold `revenue_by_month_category` = **95 dòng**, tổng doanh thu completed = **29.614.586.702.600 VND** trên dữ liệu 1.000.000 đơn / 2.999.770 dòng hàng). Tuy nhiên, **phần Airflow/Astro được dựng đúng theo tài liệu chính chủ Astronomer/Airflow (đã research) nhưng CHƯA chạy trên máy biên soạn** vì máy đó chưa cài `astro` CLI. Vì vậy giáo án + lab viết theo hướng **"bạn cài astro CLI và tự chạy trên máy mình"**. Chúng tôi **không** khẳng định "đã bấm Trigger và thấy ra X" — bạn sẽ là người chạy thật và đối chiếu. Mọi lệnh + bảng xử lý lỗi bám sát `airflow-astro/README-astro.md`.

---

## 1. Vì sao cần orchestration? — Giới hạn của `cron`

### 1.1 Câu chuyện mở đầu

Bạn vừa có job ETL PySpark chạy ngon ở Tuần 7. Sếp nói: *"Tốt. Giờ cho nó chạy mỗi sáng 6h, dữ liệu hôm trước."* Phản xạ đầu tiên của nhiều người: dùng **`cron`** (bộ lập lịch có sẵn trên Linux):

```cron
# crontab: chạy ETL lúc 6h sáng mỗi ngày
0 6 * * *  /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/etl_ecommerce.py
```

Chạy được! Nhưng vài tuần sau, thực tế phơi bày một loạt vấn đề mà `cron` **không** giải quyết.

### 1.2 Năm giới hạn cốt lõi của `cron`

| Vấn đề thực tế | `cron` xử lý thế nào | Hậu quả |
|---|---|---|
| **Phụ thuộc giữa task** | Không biết. `cron` chỉ chạy lệnh đúng giờ. | Nếu pipeline là "tải dữ liệu → ETL → kiểm tra chất lượng → gửi report", bạn phải tự đoán mỗi bước mất bao lâu rồi *đặt giờ lệch nhau* — mong manh, dễ vỡ khi dữ liệu lớn lên. |
| **Retry khi lỗi** | Không có. Lệnh fail là fail. | Spark cluster nghẽn 30 giây → job chết → **không có dữ liệu hôm đó**, và bạn chỉ biết khi sếp hỏi. |
| **Backfill (chạy bù quá khứ)** | Không có khái niệm. | Phát hiện logic sai từ 10 ngày trước, muốn chạy lại đúng 10 ngày đó → phải tự viết vòng lặp shell, tự truyền tham số ngày, dễ sai. |
| **Theo dõi (monitoring)** | Không có giao diện. Log nằm rải rác, hoặc gửi mail thô. | Không biết job đang chạy hay đã treo; không biết *vì sao* fail nếu không lội log. |
| **Alert (cảnh báo)** | Tự cấu hình MTA gửi mail, rất thô. | Không phân biệt được "fail tạm thời đã tự retry xong" với "fail thật cần người vào xem". |

Thêm vài thứ `cron` cũng không có: **không thấy lịch sử các lần chạy**, **không quản lý bí mật tập trung**, **không biểu diễn được pipeline phức tạp** (rẽ nhánh, chạy song song, gộp nhánh).

> **Tư duy DE:** `cron` hợp với *"chạy một lệnh đơn lẻ đúng giờ"*. Nhưng một **pipeline dữ liệu** là một **đồ thị các bước phụ thuộc nhau**, cần retry, cần theo dõi, cần chạy bù. Khi bài toán chuyển từ "một lệnh" sang "một đồ thị có vòng đời", bạn cần một **orchestrator**.

### 1.3 Orchestrator giải quyết gì

Một **orchestrator** (điều phối viên) như Airflow cho bạn, gói gọn:

1. **Mô hình hóa phụ thuộc** dưới dạng **đồ thị có hướng không chu trình (DAG)**: task B chỉ chạy *sau khi* task A thành công.
2. **Lập lịch** linh hoạt (mỗi ngày, mỗi giờ, biểu thức cron) **và** chạy theo sự kiện.
3. **Retry tự động** với số lần + khoảng chờ cấu hình được, cho từng task.
4. **Backfill** — chạy lại pipeline cho một khoảng thời gian trong quá khứ một cách có hệ thống.
5. **Giao diện theo dõi (UI)**: thấy DAG, trạng thái từng lần chạy, log từng task, thời gian chạy.
6. **Cảnh báo** khi task/DAG fail (email, Slack…), phân biệt được retry với fail cuối cùng.
7. **Quản lý kết nối & bí mật tập trung** (connections, variables) — không rải mật khẩu khắp code.

Đây chính là 7 thứ ta sẽ chạm tay vào trong tuần này.

> **📚 Ánh xạ nguồn (xem hộp cuối):** sách (Cuốn 2, Chương 4) dạy *khái niệm orchestration* nhưng bằng công cụ **Apache DolphinScheduler**. Ta **giữ nguyên khái niệm**, **đổi công cụ sang Apache Airflow** — lý do nêu rõ ở hộp Ánh xạ nguồn cuối bài.

---

## 2. Khái niệm Airflow — từ vựng cốt lõi

**Apache Airflow** là một nền tảng mã nguồn mở để **lập trình, lập lịch và theo dõi** các workflow (luồng công việc) dưới dạng code. Ra đời ở Airbnb (2014), giờ là dự án top-level của Apache và là **chuẩn de-facto của ngành**. Vài thuật ngữ phải nắm vững:

### 2.1 DAG (Directed Acyclic Graph — đồ thị có hướng, không chu trình)

**DAG = toàn bộ pipeline của bạn**, mô tả các task và **thứ tự phụ thuộc** giữa chúng.

- **Directed (có hướng):** mũi tên chỉ chiều — A → B nghĩa là "B chạy sau A".
- **Acyclic (không chu trình):** không được có vòng lặp quay về (A → B → A). Vì nếu có vòng, sẽ không bao giờ biết bắt đầu/kết thúc ở đâu.

```
   start ──▶ extract ──▶ transform ──▶ load ──▶ dq_check
            (mỗi ô là một TASK; mũi tên là PHỤ THUỘC; toàn bộ hình này là một DAG)
```

> **Quan trọng:** một **DAG** mô tả *cấu trúc* (template) pipeline. Mỗi lần Airflow chạy DAG theo lịch, nó tạo ra một **DAG Run** (một lần chạy cụ thể, gắn với một mốc thời gian). Đừng nhầm "DAG" (bản thiết kế) với "DAG Run" (một lần thực thi).

### 2.2 Task & Operator

- **Task:** một **đơn vị công việc** — một ô trong DAG (vd "chạy job Spark", "kiểm tra bảng"). Một lần chạy task cụ thể gọi là **Task Instance**.
- **Operator:** **khuôn mẫu** định nghĩa task đó *làm gì*. Bạn không tự viết logic chạy/retry — bạn chọn operator phù hợp và truyền tham số. Airflow (qua các *provider*) có sẵn rất nhiều operator:
  - `PythonOperator` / `@task` — chạy một hàm Python.
  - `BashOperator` — chạy lệnh shell.
  - **`SparkSubmitOperator`** — submit job Spark (ta dùng cái này, mục 4).
  - **`SQLTableCheckOperator` / `SQLColumnCheckOperator`** — kiểm tra chất lượng dữ liệu bằng SQL (mục 6).
  - … và hàng trăm operator khác cho S3, GCS, Postgres, HTTP, Kubernetes…

> **Phép ẩn dụ:** *operator* là **lớp (class)**, *task* là **một thể hiện (instance)** của operator đó trong DAG của bạn. `SparkSubmitOperator(task_id="spark_etl", ...)` = "tạo một task tên `spark_etl` từ khuôn `SparkSubmitOperator`".

### 2.3 Scheduler & Executor

- **Scheduler (bộ lập lịch):** "bộ não" của Airflow. Nó đọc các DAG, quyết định *khi nào* task nào cần chạy (theo lịch + theo phụ thuộc đã thỏa), rồi đẩy task vào hàng đợi thực thi.
- **Executor (bộ thực thi):** quyết định task *chạy ở đâu*. Một số loại:
  - **LocalExecutor:** chạy task ngay trong tiến trình của scheduler (đơn giản, đủ cho học tập & quy mô nhỏ). **Đây là loại Astro dùng mặc định trong môi trường local của ta.**
  - **CeleryExecutor / KubernetesExecutor:** phân tán task ra nhiều worker/pod (cho production quy mô lớn).

> **Điểm cực kỳ quan trọng cho tuần này:** với **LocalExecutor**, task chạy **bên trong container `scheduler`**. Khi ta dùng `SparkSubmitOperator` ở *client mode*, **Spark driver cũng chạy trong `scheduler`**. Đó là lý do `scheduler` phải được gắn vào network `de_shared` để "nói chuyện" được với `spark-master` (xem mục 4.3).

### 2.4 "DAG là code Python" — Configuration as Code

Khác với các công cụ kéo-thả, **DAG trong Airflow là một file Python**. Pipeline của bạn là code → được hưởng mọi thứ tốt đẹp của code:

- **Version control (Git):** xem ai đổi gì, khi nào; revert được.
- **Code review:** pipeline được review như code thường.
- **Tái sử dụng & động:** dùng vòng lặp/hàm để sinh task; tham số hóa.
- **Kiểm thử:** test logic pipeline bằng công cụ test Python.

> *Đánh đổi:* phải biết Python (không kéo-thả). Nhưng với DE, đây là cái giá **rất đáng** — pipeline-as-code là một trong những lý do Airflow thắng thế.

### 2.5 Airflow UI

Giao diện web (ở cổng **8080** trong môi trường của ta) cho phép:
- Xem danh sách DAG, **bật/tắt** từng DAG.
- **Trigger** (chạy thủ công) một DAG.
- Xem **Grid view** (lưới các lần chạy × task, màu theo trạng thái: xanh = success, đỏ = failed, vàng = đang chạy…) và **Graph view** (sơ đồ phụ thuộc).
- Đọc **log từng task instance**, xem thời gian chạy, thử lại (clear/retry).

> Trong Airflow 3.x, giao diện web do service **`api-server`** phục vụ (Airflow 2.x gọi là `webserver` — tên đã đổi). Ta sẽ gặp lại các tên service này khi cấu hình mạng.

---

## 3. Airflow 3.x + TaskFlow API — viết DAG đầu tiên

### 3.1 Airflow 3.x và Astro Runtime (ta đang dùng gì)

Khóa này dạy **Airflow 3.x** (cụ thể **Airflow 3.2.x**, production-ready, GA từ 2025), chạy qua **Astro Runtime 3.2** + **Astro CLI** (~1.42). Vì sao 3.x? Vì đây là dòng hiện hành; và quan trọng cho cách viết code: Airflow 3 chuẩn hóa **Task SDK** với import mới.

> **⚠️ Khác biệt phiên bản (rất hay nhầm khi đọc tài liệu cũ):**
> - **Airflow 3.x:** `from airflow.sdk import dag, task`
> - **Airflow 2.x:** `from airflow.decorators import dag, task`
>
> Code trong khóa này dùng **Airflow 3** (`airflow.sdk`). Nếu bạn copy tutorial cũ trên mạng mà gặp `airflow.decorators`, đó là Airflow 2 — đổi import cho khớp.

### 3.2 TaskFlow API là gì?

**TaskFlow API** là cách viết DAG hiện đại, dùng **decorator** Python:
- `@dag` — biến một hàm thành định nghĩa DAG.
- `@task` — biến một hàm Python thành một task; **giá trị `return` của task này tự động truyền sang task khác** (Airflow lo việc đẩy/kéo qua **XCom** ở hậu trường — bạn không phải gọi `xcom_push`/`xcom_pull` thủ công).

So với cách cũ (tạo `PythonOperator` rồi tự nối `set_upstream`/`set_downstream`), TaskFlow gọn và đọc tự nhiên như viết hàm Python thường.

### 3.3 DAG TaskFlow đầu tiên (extract → transform → load)

Trước khi gọi Spark, ta viết một DAG **đồ chơi** chỉ in ra log, để *thấy cơ chế phụ thuộc + truyền dữ liệu* mà không vướng hạ tầng. (Bạn sẽ tự gõ & chạy đoạn này ở **Bước 2 của lab**.)

```python
from airflow.sdk import dag, task        # Airflow 3 (Task SDK)
from pendulum import datetime

@dag(
    schedule="@daily",                    # chạy mỗi ngày
    start_date=datetime(2026, 1, 1),
    catchup=False,                        # KHÔNG chạy bù quá khứ (xem mục 5)
    tags=["demo", "taskflow"],
)
def demo_etl():

    @task
    def extract() -> dict:
        # giả lập "trích xuất": trả về một ít dữ liệu
        data = {"orders": 1000, "revenue": 25_000_000}
        print(f"[extract] đã lấy {data}")
        return data                       # giá trị này tự truyền sang task sau (XCom ngầm)

    @task
    def transform(raw: dict) -> dict:
        # nhận đầu ra của extract làm tham số
        result = {**raw, "avg_order_value": raw["revenue"] / raw["orders"]}
        print(f"[transform] {result}")
        return result

    @task
    def load(clean: dict) -> None:
        print(f"[load] ghi kết quả: {clean}")

    # Nối phụ thuộc bằng cách GỌI HÀM — Airflow tự suy ra extract ▶ transform ▶ load
    load(transform(extract()))

demo_etl()        # phải GỌI hàm @dag ở cuối file để Airflow đăng ký DAG
```

Ba điểm cần khắc sâu:

1. **Phụ thuộc suy ra từ luồng dữ liệu.** Vì `transform` nhận output của `extract`, và `load` nhận output của `transform`, Airflow tự dựng đồ thị `extract → transform → load`. Không cần `>>` thủ công ở đây.
2. **`return` = truyền qua XCom.** Mỗi `@task` trả về một giá trị; Airflow lưu nó và đưa làm input cho task phụ thuộc. (XCom hợp cho dữ liệu **nhỏ** như tham số, đường dẫn, vài con số — **không** để chuyển cả triệu dòng dữ liệu; dữ liệu lớn để trên MinIO/Postgres, chỉ truyền *đường dẫn*.)
3. **Phải gọi `demo_etl()` ở cuối file.** Decorator `@dag` chỉ định nghĩa; gọi hàm mới thực sự đăng ký DAG với Airflow.

### 3.4 Toán tử phụ thuộc `>>` (khi cần nối tường minh)

Đôi khi bạn cần nối hai task **không** truyền dữ liệu cho nhau (vd "task A chạy xong thì mới chạy B", dù B không dùng output của A). Khi đó dùng toán tử `>>`:

```python
start() >> spark_etl >> dq_check      # A ▶ B ▶ C, theo thứ tự, dù không truyền dữ liệu
```

Ta sẽ thấy đúng kiểu nối này trong DAG gọi Spark ở mục tiếp theo (vì `SparkSubmitOperator` không "return" dữ liệu Python để truyền tiếp).

---

## 4. `SparkSubmitOperator` — gọi job Spark từ Airflow

Đây là trọng tâm tích hợp của tuần: thay vì gõ tay `spark-submit`, ta để **Airflow** gọi job `etl_ecommerce.py` (đã verify ở Tuần 7) theo lịch, có retry và theo dõi.

### 4.1 Provider & operator

`SparkSubmitOperator` đến từ **provider** `apache-airflow-providers-apache-spark` (project đã ghim **`==6.0.2`** trong `requirements.txt`). Import:

```python
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
```

> **Provider là gì?** Airflow lõi rất nhỏ; khả năng tích hợp với từng hệ thống (Spark, Postgres, AWS…) được đóng gói thành **provider packages** cài thêm. Đó là lý do `requirements.txt` của project liệt kê provider apache-spark và common-sql.

### 4.2 Connection `spark_default` — không hard-code địa chỉ cụm

Operator không nhúng cứng địa chỉ `spark://...` vào code; nó tham chiếu một **connection** tên `spark_default`. Connection này (định nghĩa trong `airflow_settings.yaml`, nạp bằng `astro dev object import`) chứa:

| Trường | Giá trị | Ý nghĩa |
|---|---|---|
| `conn_id` | `spark_default` | tên để code tham chiếu |
| `conn_type` | `spark` | loại kết nối Spark |
| `host` | `spark://spark-master` | địa chỉ master (tên service trong network `de_shared`) |
| `port` | `7077` | cổng RPC của Spark master |
| `extra` | `{"deploy-mode": "client", "spark-binary": "spark-submit"}` | chạy **client mode**, dùng lệnh `spark-submit` |

> **Vì sao tách connection ra khỏi code?** (1) Đổi cụm Spark không phải sửa code DAG. (2) Bí mật (nếu có) nằm trong store của Airflow, không lộ trong Git. (3) Nhiều DAG dùng chung một connection.

### 4.3 Kiến trúc tích hợp: driver chạy trong `scheduler` (client mode)

Đây là điểm dễ vướng nhất khi chạy thật — hiểu kỹ sẽ tự gỡ được lỗi:

```
   ┌─ Astro compose (network: airflow) ─┐        ┌─ Stack khóa học (network: de_shared) ─┐
   │ api-server · scheduler · triggerer │        │ spark-master · spark-worker ×2        │
   │ dag-processor · postgres(metadata) │        │ minio · postgres(dwh) · pgadmin       │
   └───────────────┬────────────────────┘        └───────────────┬───────────────────────┘
                   │   docker-compose.override.yml gắn scheduler/triggerer/...           │
                   └──────────────────  vào CHUNG network de_shared  ───────────────────┘

   SparkSubmitOperator → driver chạy TRONG `scheduler` (client mode) → submit tới spark://spark-master:7077,
   executor trên cụm Spark kết nối NGƯỢC về scheduler (cùng network de_shared).
```

Hệ quả thực tế (đã được lường trước trong project):
1. **`scheduler` phải có Java + `spark-submit`.** Vì driver chạy trong đó → `Dockerfile` của project đã cài **Java 17 + Spark 3.5.8 client + 3 jar** (S3A + JDBC) vào ảnh Astro.
2. **`scheduler` phải ở chung network `de_shared`.** → `docker-compose.override.yml` gắn `scheduler/triggerer/dag-processor/api-server` vào `de_shared` (network `external: true`), để phân giải được tên `spark-master`, `minio`, `postgres`.
3. **Stack Spark phải chạy TRƯỚC** (nó tạo network `de_shared`), rồi mới `astro dev start`.

### 4.4 Khai báo task `SparkSubmitOperator` (truyền `conf` S3A)

Đây chính là task `spark_etl` trong DAG đã dựng sẵn của project (`dags/ecommerce_etl_dag.py`):

```python
SPARK_CONF = {
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.access.key": "minioadmin",
    "spark.hadoop.fs.s3a.secret.key": "minioadmin",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.aws.credentials.provider":
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    # Nếu executor báo "Failed to connect to driver", mở 2 dòng dưới (xem README-astro.md):
    # "spark.driver.host": "scheduler",
    # "spark.driver.bindAddress": "0.0.0.0",
}

spark_etl = SparkSubmitOperator(
    task_id="spark_etl",
    conn_id="spark_default",                                       # tham chiếu connection (mục 4.2)
    application="/usr/local/airflow/include/jobs/etl_ecommerce.py", # job PySpark (đã verify Tuần 7)
    name="ecommerce-etl",
    conf=SPARK_CONF,                                               # cấu hình S3A → spark-submit --conf
    total_executor_cores=4,
    executor_cores=2,
    executor_memory="2g",
    verbose=True,
)
```

Đọc hiểu các tham số:
- **`application`**: đường dẫn file job *bên trong container `scheduler`*. Vì project mount thư mục `include/` vào `/usr/local/airflow/include/`, job nằm ở `/usr/local/airflow/include/jobs/etl_ecommerce.py`.
- **`conf`**: dict cấu hình Spark; mỗi cặp khóa-giá trị thành một `--conf key=value` khi `spark-submit` chạy. Ở đây ta truyền cấu hình **S3A** để job đọc/ghi MinIO. (Job cũng tự đặt các config này trong `SparkSession.builder`; truyền ở DAG là để rõ ràng và linh hoạt.)
- **`executor_*`, `total_executor_cores`**: tài nguyên executor xin từ cụm (khớp với 2 worker × 2 core = 4 core của cụm).

> **🔑 Mẹo gỡ lỗi (từ README-astro.md):** nếu task `spark_etl` báo `Connection refused spark-master` → kiểm tra stack `de_shared` đã chạy trước chưa, và override network đã đúng chưa: `docker exec <project>_scheduler nc -zv spark-master 7077`. Nếu executor báo `Failed to connect to driver` → mở 2 dòng `spark.driver.host=scheduler` + `spark.driver.bindAddress=0.0.0.0` trong `SPARK_CONF`.

---

## 5. Best practices cho DAG sản xuất

Một DAG chạy được chưa chắc là một DAG *tốt*. Vài nguyên tắc bắt buộc:

### 5.1 `catchup=False` — đừng vô tình chạy bù cả năm

Khi DAG có `start_date` trong quá khứ và `schedule` định kỳ, Airflow mặc định sẽ cố chạy **bù** tất cả các mốc lịch từ `start_date` tới nay (gọi là *catchup*). Nếu `start_date=2026-01-01` và lịch `@daily`, bật DAG vào tháng 6 sẽ kích hoạt **hàng trăm DAG Run** một lúc → quá tải.

```python
@dag(start_date=datetime(2026, 1, 1), schedule="@daily", catchup=False, ...)
```

> **Khuyến nghị:** với người mới, **luôn để `catchup=False`**. Chỉ bật catchup khi bạn *thực sự* muốn backfill và hiểu hệ quả. Backfill có chủ đích nên làm bằng lệnh riêng, không bằng cách vô tình bật catchup.

### 5.2 `retries` + `retry_delay` — chịu được lỗi tạm thời

Lỗi hạ tầng thường *thoáng qua* (cụm bận, mạng chập chờn). Cấu hình retry để task tự thử lại trước khi coi là fail thật:

```python
from datetime import timedelta

@dag(
    default_args={"retries": 2, "retry_delay": timedelta(minutes=3)},  # áp cho mọi task trong DAG
    ...
)
```

`retries=2` → mỗi task thử tối đa 3 lần (1 lần đầu + 2 lần lại), cách nhau 3 phút. Đặt trong `default_args` để áp cho **mọi** task; có thể ghi đè riêng từng task nếu cần.

### 5.3 Scheduling — `@daily` hay biểu thức cron

`schedule` nhận:
- **Preset:** `@daily`, `@hourly`, `@weekly`, `@once`, `None` (chỉ chạy thủ công)…
- **Biểu thức cron:** `"0 6 * * *"` (6h sáng mỗi ngày), `"*/15 * * * *"` (mỗi 15 phút).

```python
@dag(schedule="@daily", ...)         # hoặc schedule="0 6 * * *"
```

> Lưu ý ngữ nghĩa Airflow: DAG Run cho "ngày D" thường chạy vào *cuối* khoảng D (tức rạng sáng D+1) — vì nó xử lý **dữ liệu của khoảng vừa kết thúc**. Với người mới chỉ cần nhớ: `@daily` = "mỗi ngày một lần".

### 5.4 Idempotency — chạy lại **không** làm hỏng dữ liệu

**Idempotent** = chạy task **nhiều lần** cho cùng một mốc thời gian thì kết quả **giống hệt** chạy một lần, **không** nhân đôi/làm bẩn dữ liệu. Đây là tính chất **bắt buộc** vì orchestrator *sẽ* retry và *có thể* chạy lại.

Ví dụ **xấu** (không idempotent): `INSERT` thêm dữ liệu mới mỗi lần chạy → retry 3 lần thì dữ liệu nhân 3.

Ví dụ **tốt — chính là job của ta:** job `etl_ecommerce.py` ghi bằng **`.mode("overwrite")`** (Parquet) và nạp Postgres ở **`mode("overwrite")`**:

```python
# trong etl_ecommerce.py — GHI ĐÈ, không thêm dồn → chạy lại bao nhiêu lần kết quả vẫn thế
gold.write.mode("overwrite").parquet("s3a://curated/revenue_by_month_category/")
gold.write.format("jdbc")...mode("overwrite").save()
```

→ Dù Airflow retry hay bạn Trigger lại, bảng gold luôn được **làm mới hoàn toàn**, không sinh dòng trùng. **Đó là lý do pipeline này an toàn để orchestrate.**

> **Tư duy DE:** trước khi đưa một task vào Airflow, hãy hỏi *"nếu nó chạy lại thì sao?"*. Nếu câu trả lời là "nhân đôi dữ liệu" → sửa task cho idempotent (overwrite, hoặc `MERGE`/upsert, hoặc xóa-rồi-ghi theo partition) trước khi orchestrate.

### 5.5 Connections & Variables — KHÔNG hard-code secret

- **Connections:** địa chỉ + thông tin đăng nhập của hệ ngoài (Spark, Postgres…). Tham chiếu qua `conn_id`, **không** viết host/mật khẩu thẳng trong DAG.
- **Variables:** hằng số cấu hình dùng chung (đường dẫn bucket, ngưỡng…), đọc bằng `Variable.get("ten_bien")`.

Trong môi trường local, ta khai báo chúng trong **`airflow_settings.yaml`** và nạp bằng `astro dev object import`. Lên production, dùng UI hoặc một **secrets backend** (Vault, AWS Secrets Manager…).

> ⚠️ `airflow_settings.yaml` là **plain text — chỉ dùng cho local**, KHÔNG commit secret thật vào đó. (File mẫu của project chỉ chứa mật khẩu môi trường học `deuser/depass`, `minioadmin`.)

---

## 6. Data Quality trong Airflow — biến kiểm tra thành "cổng" pipeline

Ở Tuần 7 bạn đã kiểm tra chất lượng dữ liệu bằng **assertion trong PySpark**. Trong Airflow, ta nâng nó thành một **task riêng làm cổng (gate)**: nếu dữ liệu sai, **task DQ fail → pipeline dừng → có alert**, dữ liệu xấu không trôi xuống hạ nguồn.

### 6.1 Operator kiểm tra SQL (provider common-sql)

Provider `apache-airflow-providers-common-sql` cung cấp các operator kiểm tra dữ liệu bằng SQL, chạy trên một connection database (ở đây là `postgres_dwh` — warehouse):

- **`SQLTableCheckOperator`** — kiểm tra ở **mức bảng** (vd "bảng có ít nhất 1 dòng", "số dòng nằm trong khoảng").
- **`SQLColumnCheckOperator`** — kiểm tra ở **mức cột** (vd "cột `revenue` không null", "min(revenue) ≥ 0", "số giá trị phân biệt = N").

### 6.2 `SQLTableCheckOperator` — kiểm tra bảng gold (chính là `dq_check` trong project)

```python
from airflow.providers.common.sql.operators.sql import SQLTableCheckOperator

dq_check = SQLTableCheckOperator(
    task_id="dq_check",
    conn_id="postgres_dwh",                          # connection tới warehouse Postgres
    table="public.revenue_by_month_category",        # bảng gold mà job Spark vừa nạp
    checks={"row_count_positive": {"check_statement": "COUNT(*) > 0"}},
)
```

Ý nghĩa: sau khi `spark_etl` chạy xong, kiểm tra bảng gold `public.revenue_by_month_category` **có dữ liệu** (`COUNT(*) > 0`). Nếu rỗng (ETL lỗi thầm lặng) → task `dq_check` **fail** → DAG fail → bạn biết ngay.

### 6.3 `SQLColumnCheckOperator` — kiểm tra mức cột (bạn sẽ thêm ở lab)

Ví dụ kiểm tra cột `revenue` (doanh thu) **không âm** và **không null** — bạn sẽ thêm task này ở **Bước 4 của lab** *bên cạnh* `dq_check` đã có sẵn:

```python
from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator

dq_columns = SQLColumnCheckOperator(
    task_id="dq_columns",
    conn_id="postgres_dwh",
    table="public.revenue_by_month_category",
    column_mapping={                                   # tham số là column_mapping (KHÔNG phải column_checks)
        "revenue": {"min": {"geq_to": 0}, "null_check": {"equal_to": 0}},
    },
)
```

### 6.4 DQ là "cổng" — đặt nó **sau** bước tải dữ liệu

```
   start ──▶ spark_etl ──▶ dq_check (+ dq_columns) ──▶ [hạ nguồn: report/dashboard…]
                          └─ nếu DQ fail: DỪNG ở đây, không cho dữ liệu xấu đi tiếp ─┘
```

> **Tư duy DE:** một pipeline tốt **không** chỉ chạy xong là báo "thành công". Nó phải **tự chứng minh** dữ liệu đầu ra đáng tin. Task DQ biến điều đó thành một bước bắt buộc — pipeline chỉ "xanh" khi cả dữ liệu lẫn quá trình đều ổn.

---

## 7. Astro CLI — công cụ chạy Airflow trên máy bạn

**Astro CLI** (của Astronomer) là cách **nhanh và đáng tin** để chạy một môi trường Airflow đầy đủ bằng Docker trên máy local — gói sẵn scheduler, api-server, metadata DB… Khóa dùng **Astro Runtime 3.2** (ships Airflow 3.2.x).

### 7.1 Lệnh cốt lõi

| Lệnh | Tác dụng |
|---|---|
| `astro dev init` | Tạo **một project Astro mới** (sinh khung thư mục — xem 7.2). *Ta KHÔNG cần chạy lệnh này vì project `airflow-astro/` đã dựng sẵn.* |
| `astro dev start` | Build ảnh từ `Dockerfile` rồi **khởi động** toàn bộ container Airflow. |
| `astro dev stop` | Dừng các container (giữ nguyên project). |
| `astro dev restart` | Dừng + build lại + khởi động (dùng khi đổi `Dockerfile`/`requirements.txt`). |
| `astro dev object import` | Nạp connections/variables từ `airflow_settings.yaml` vào Airflow. |
| `astro config set <khóa> <giá_trị>` | Đổi cấu hình local (vd cổng). |

### 7.2 Cấu trúc một project Astro

```
airflow-astro/
├── Dockerfile                 # ảnh Astro Runtime (+ Java + Spark client + jar — của ta)
├── requirements.txt           # provider Python (apache-spark, common-sql)
├── packages.txt               # gói OS thêm (ta để Java trong Dockerfile)
├── airflow_settings.yaml       # connections/variables cho LOCAL (spark_default, postgres_dwh)
├── docker-compose.override.yml # gắn Airflow vào network de_shared (của ta)
├── dags/                       # ⭐ nơi đặt các file DAG (Python)
│   └── ecommerce_etl_dag.py    # DAG: start ▶ spark_etl ▶ dq_check
└── include/                    # file phụ trợ (job Spark, SQL…) — mount vào container
    └── jobs/etl_ecommerce.py   # job PySpark được SparkSubmitOperator gọi
```

> Airflow tự **quét thư mục `dags/`** để phát hiện DAG. Bạn thêm file `.py` vào đây là DAG xuất hiện trong UI (sau vài giây). Thư mục `include/` không bị quét tìm DAG nhưng được mount vào container để code tham chiếu.

### 7.3 Cấu hình cổng — tránh đụng độ (rất quan trọng cho stack của ta)

Stack Tháng 2 đã chiếm sẵn vài cổng → phải dời cổng của Astro cho khỏi đụng:

```bash
astro config set api-server.port 8080     # Airflow UI ở 8080 (Spark UI đã ở 8090 nên KHÔNG đụng)
astro config set postgres.port 5435       # ĐỔI Postgres metadata của Astro sang 5435 (warehouse dùng 5432)
```

| Cổng | Ai dùng | Ghi chú |
|---|---|---|
| **8080** | **Airflow UI** (api-server) | Spark Master UI ở 8090 nên 8080 trống |
| 8090 | Spark Master UI | đã đặt từ stack docker để chừa 8080 cho Airflow |
| 5432 | Postgres **warehouse** (`dwh`) | của stack docker |
| **5435** | Postgres **metadata của Astro** | phải dời sang đây để không đụng 5432 |

> **⚠️ Đây là cái bẫy phổ biến nhất khi khởi động:** nếu không dời `postgres.port`, Astro sẽ cố mở Postgres metadata ở 5432 → **đụng warehouse** → `astro dev start` báo cổng bận. Chạy 2 lệnh `astro config set` ở trên **trước** khi `astro dev start`.

### 7.4 Trình tự chạy đúng (tóm tắt — chi tiết ở lab)

```bash
# B1: stack Spark/MinIO/Postgres chạy TRƯỚC (tạo network de_shared + cụm Spark)
cd thang-02/docker && docker compose up -d

# B2: dời cổng cho Astro
astro config set api-server.port 8080
astro config set postgres.port 5435

# B3: khởi động Astro (trong thư mục airflow-astro/) — tự build Dockerfile
cd ../airflow-astro && astro dev start

# B4: nạp connections (spark_default, postgres_dwh)
astro dev object import
```

Sau đó mở **http://localhost:8080**, bật DAG `ecommerce_etl`, Trigger, theo dõi song song ở **Spark UI http://localhost:8090**.

---

## 📚 Ánh xạ nguồn (Source mapping) — Tuần 8

> 🔴 **BỔ SUNG — đổi công cụ so với sách.** Toàn bộ phần **Apache Airflow** trong tuần này là **bổ sung**: hai cuốn sách nguồn **không** dạy Airflow.
>
> **Cuốn 2 — Chương 4** dạy *orchestration* nhưng bằng **Apache DolphinScheduler** (mục tiêu học tập tr.283; phần trình bày tr.305–307). Ta **giữ nguyên các khái niệm orchestration của sách** — DAG, task, phụ thuộc, lập lịch, retry, theo dõi — nhưng **đổi công cụ sang Apache Airflow**.
>
> **Vì sao đổi sang Airflow?**
> - **Chuẩn de-facto toàn cầu:** Airflow có **~320 triệu lượt tải/năm**, gấp khoảng **10×** đối thủ gần nhất. Các dịch vụ orchestration được quản lý lớn (**Google Cloud Composer**, **Amazon MWAA**) đều **chính là Airflow**.
> - **Cơ hội việc làm:** kỹ năng Airflow xuất hiện dày đặc trong tin tuyển dụng DE toàn cầu; **DolphinScheduler hiếm gặp** ngoài thị trường châu Á.
> - **Khái niệm chuyển giao được:** học chắc Airflow thì các orchestrator khác (Prefect, Dagster, DolphinScheduler) chỉ là đổi cú pháp — *tư duy DAG/task/phụ thuộc/idempotency* là chung.
>
> **Định vị trong Tháng 2:** tuần này *điều phối* chính job ETL PySpark `etl_ecommerce.py` mà bạn xây ở **Tuần 7** (medallion raw→silver→gold). Khái niệm data quality (Tuần 7 dạy bằng assertion PySpark) ở đây được nâng thành **task DQ làm cổng** bằng operator SQL.

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| Orchestration | Điều phối (luồng công việc dữ liệu) |
| Orchestrator | Bộ điều phối (vd Airflow) |
| Cron | Bộ lập lịch lệnh của Linux (chỉ "chạy lệnh đúng giờ") |
| DAG (Directed Acyclic Graph) | Đồ thị có hướng, không chu trình — biểu diễn pipeline |
| DAG Run | Một lần chạy cụ thể của DAG (gắn với một mốc thời gian) |
| Task | Đơn vị công việc (một ô trong DAG) |
| Task Instance | Một lần chạy cụ thể của một task |
| Operator | Khuôn mẫu định nghĩa task làm gì (vd `SparkSubmitOperator`) |
| Scheduler | Bộ lập lịch — quyết định *khi nào* chạy task |
| Executor | Bộ thực thi — quyết định task chạy *ở đâu* (LocalExecutor: trong scheduler) |
| Provider (package) | Gói tích hợp thêm cho Airflow (apache-spark, common-sql…) |
| TaskFlow API | Cách viết DAG bằng decorator `@dag`/`@task` (Airflow 2.x+/3.x) |
| `@dag` / `@task` | Decorator định nghĩa DAG / task |
| XCom (Cross-Communication) | Cơ chế truyền dữ liệu nhỏ giữa các task |
| Connection / `conn_id` | Kết nối tới hệ ngoài (host + thông tin đăng nhập), tham chiếu qua id |
| Variable | Hằng số cấu hình dùng chung trong Airflow |
| `catchup` | Có chạy bù các mốc lịch quá khứ hay không (ta để `False`) |
| Backfill | Chạy lại pipeline cho một khoảng thời gian quá khứ (có chủ đích) |
| `retries` / `retry_delay` | Số lần thử lại / khoảng chờ giữa các lần thử |
| Idempotency | Tính bất biến khi chạy lại: chạy nhiều lần = chạy một lần (không nhân đôi dữ liệu) |
| Data Quality (DQ) check | Kiểm tra chất lượng dữ liệu (làm "cổng" cho pipeline) |
| `SparkSubmitOperator` | Operator submit job Spark lên cụm |
| `SQLTableCheckOperator` / `SQLColumnCheckOperator` | Operator kiểm tra DQ ở mức bảng / mức cột |
| client mode (Spark) | Chế độ Spark: driver chạy nơi gọi `spark-submit` (ở đây: trong scheduler) |
| Astro CLI / Astro Runtime | Công cụ + ảnh chạy Airflow bằng Docker của Astronomer |
| api-server | Service phục vụ Airflow UI ở Airflow 3.x (2.x gọi là `webserver`) |

---

## Tóm tắt

- **`cron` chỉ "chạy lệnh đúng giờ"** — thiếu phụ thuộc task, retry, backfill, theo dõi, alert. Pipeline thật là **một đồ thị có vòng đời** → cần **orchestrator**.
- **Airflow** mô hình hóa pipeline thành **DAG** (các **task** dựng từ **operator**); **scheduler** quyết định *khi nào*, **executor** quyết định *ở đâu*. Với **LocalExecutor**, task (và Spark driver client mode) chạy **trong `scheduler`**.
- **"DAG là code Python"** → version control, review, test, tái dùng. Khóa dùng **Airflow 3.x + TaskFlow API**: `from airflow.sdk import dag, task`; `@task` `return` → truyền qua **XCom** ngầm.
- **`SparkSubmitOperator`** gọi job `etl_ecommerce.py` qua connection **`spark_default`** (không hard-code địa chỉ cụm); truyền `conf` S3A. Vì client mode → driver ở `scheduler` → cần Java/spark-submit trong ảnh + `scheduler` ở chung network `de_shared`.
- **Best practices:** `catchup=False`, `retries`+`retry_delay`, lập lịch `@daily`/cron, **idempotency** (job ta dùng `.mode("overwrite")` → chạy lại an toàn), bí mật qua **connections/variables**.
- **Data quality** thành **task cổng** bằng `SQLTableCheckOperator`/`SQLColumnCheckOperator` (provider common-sql) — dữ liệu sai thì pipeline **dừng**.
- **Astro CLI**: `astro dev start/stop/object import`; cấu trúc project (`dags/`, `include/`); **dời cổng** (`api-server.port 8080`, `postgres.port 5435`); chạy stack Spark **trước**, rồi `astro dev start`.

## Tự kiểm tra

1. Nêu **4** việc mà một orchestrator (Airflow) làm được nhưng `cron` thì **không**. Với mỗi việc, cho một tình huống thực tế nó cứu bạn.
2. Phân biệt **DAG** và **DAG Run**; **operator** và **task**. Cho ví dụ cụ thể từ DAG `ecommerce_etl`.
3. "DAG là code Python" mang lại lợi ích gì so với công cụ kéo-thả? Nêu ít nhất 2.
4. Trong môi trường của ta dùng **LocalExecutor**: task (và Spark driver client mode) chạy trong container nào? Vì sao điều đó buộc ta phải gắn container đó vào network `de_shared`?
5. Import nào dùng cho TaskFlow trong **Airflow 3.x**? Khác gì Airflow 2.x? Vì sao phải gọi `ecommerce_etl()` ở cuối file DAG?
6. Trong DAG TaskFlow, làm sao Airflow biết `transform` chạy sau `extract` mà không cần `>>`? Cơ chế nào truyền dữ liệu giữa hai `@task`, và vì sao **không** nên dùng nó để truyền cả triệu dòng?
7. `SparkSubmitOperator` lấy địa chỉ cụm Spark từ đâu (không hard-code)? Connection `spark_default` chứa những trường gì? `extra` `deploy-mode: client` có ý nghĩa gì với nơi driver chạy?
8. **Idempotency** là gì? Cho một ví dụ task **không** idempotent và cách sửa. Job `etl_ecommerce.py` đảm bảo idempotent bằng cơ chế nào?
9. Vì sao nên để `catchup=False` với người mới? Nếu `start_date` cách hôm nay 5 tháng và lịch `@daily`, bật DAG (catchup mặc định) sẽ gây ra điều gì?
10. Vì sao đặt task DQ **sau** bước tải dữ liệu lại biến nó thành "cổng"? Phân biệt `SQLTableCheckOperator` và `SQLColumnCheckOperator`, mỗi cái cho một ví dụ kiểm tra trên bảng `revenue_by_month_category`.
11. Vì sao phải `astro config set postgres.port 5435` *trước* khi `astro dev start` trong stack của ta? Điều gì xảy ra nếu quên?
12. Đúng/Sai và giải thích: *"Vì giáo án nói job ra 95 dòng / 29.614.586.702.600 VND, nên sau khi tôi Trigger DAG chắc chắn UI sẽ hiện đúng số đó."* (Gợi ý: phân biệt cái **đã verify** với cái bạn **phải tự chạy**.)
