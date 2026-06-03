# Lab Tuần 8 — Điều phối Spark bằng Airflow (Astro CLI)

> Đi kèm `giao-an.md`. Bạn sẽ: cài **Astro CLI** → chạy project Airflow `airflow-astro/` đã dựng sẵn → viết & chạy **một DAG TaskFlow đồ chơi** (để hiểu cơ chế) → bật & Trigger **DAG `ecommerce_etl`** gọi job Spark đã verify → **thêm DQ check** mức cột → **chỉnh schedule/retry**. Cuối lab, pipeline e-commerce của bạn tự chạy theo lịch, có retry và cổng kiểm tra chất lượng — nền tảng cho **Dự án 2**.
>
> ### ⚠️ Trạng thái kiểm chứng — đọc TRƯỚC khi làm
> - **Job PySpark `etl_ecommerce.py` ĐÃ được chạy thật & xác minh trên cụm Spark** (Tuần 7): bảng gold `public.revenue_by_month_category` = **95 dòng** (19 tháng × 5 category), **tổng doanh thu completed = 29.614.586.702.600 VND** trên dữ liệu 1.000.000 đơn / 2.999.770 dòng hàng. Đây là số bạn dùng để **đối chiếu** sau khi DAG chạy xong.
> - **Phần Airflow/Astro CHƯA được chạy trên máy biên soạn** (máy đó chưa cài `astro` CLI). Cấu hình DAG/Astro được dựng **đúng theo tài liệu chính chủ Astronomer/Airflow (đã research)**. Vì vậy lab này viết theo hướng **bạn cài `astro` và tự chạy trên máy mình**. Khi gặp trục trặc, bám sát **bảng "Nếu gặp lỗi"** trong `airflow-astro/README-astro.md` — các điểm vướng đã được lường trước.
> - Nói cách khác: **kết quả của job Spark là chắc chắn; việc Airflow gọi được job trên máy bạn là phần bạn tự kiểm chứng.** Đừng coi "DAG xanh" là điều hiển nhiên — hãy *quan sát thật* và ghi lại.

## Mục tiêu lab

1. Cài **Astro CLI**, dời cổng, `astro dev start` dùng project `airflow-astro/` đã cho; nạp connections.
2. Viết & chạy **một DAG TaskFlow đơn giản** (extract → transform → load, chỉ in log) để hiểu phụ thuộc + XCom.
3. Bật & Trigger DAG **`ecommerce_etl`** (gọi job Spark) — theo dõi ở **Airflow UI 8080** + **Spark UI 8090**; đối chiếu bảng gold.
4. **Thêm DQ check** mức cột (`SQLColumnCheckOperator`) *bên cạnh* `dq_check` có sẵn.
5. **Chỉnh schedule/retry** và quan sát tác động.

**Ước lượng thời gian**: ~7h (xem bảng cuối lab).

---

## Bước 0 — Chuẩn bị: hạ tầng & dữ liệu (LÀM TRƯỚC)

> **Trình tự cực kỳ quan trọng:** stack Spark/MinIO/Postgres phải chạy **TRƯỚC** vì nó tạo network `de_shared` mà Airflow sẽ gắn vào. Bật Astro trước stack này → DAG sẽ không thấy `spark-master`.

### 0.1 Bật stack Spark/MinIO/Postgres (network `de_shared`)

```bash
cd thang-02/docker
cp .env.example .env                 # nếu chưa có .env
docker build -t de-spark:3.5.8 .     # build ảnh Spark (lần đầu ~vài phút)
docker compose up -d                 # postgres + minio + pgadmin + spark master/2 worker
docker compose ps                    # tất cả phải "running"/"healthy"
```

Mở **http://localhost:8090** → Spark Master UI phải hiện **2 worker ALIVE**. (Chi tiết: `thang-02/docker/README-setup.md`.)

### 0.2 Nạp dữ liệu raw lên MinIO (nếu chưa làm ở Tuần 7)

```bash
# Sinh dữ liệu (1 lần) rồi upload 4 CSV lên bucket raw/
cd ../datasets && python generate_big_data.py && cd ../docker
docker run --rm --network de_shared -v "$(pwd)/../datasets/output:/data:ro" --entrypoint sh minio/mc -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin && mc cp /data/*.csv local/raw/ && mc ls local/raw/"
```

### 0.3 (Khuyến nghị) Xác minh job Spark chạy tay được — để cô lập lỗi sau này

Trước khi để Airflow gọi job, hãy tự chạy job **một lần bằng tay**. Nếu bước này OK mà DAG vẫn lỗi → lỗi nằm ở *tích hợp Airflow*, không phải ở job:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark/jobs/etl_ecommerce.py
```

> ✅ **Self-check:** log cuối phải in `[gold] doanh thu completed (tổng) = 29,614,586,702,600 | 95 dòng` và `✅ ETL hoàn tất.` Đây chính là kết quả đã verify — ghi nhớ để đối chiếu với lần chạy *qua Airflow* ở Bước 3.

---

## Bước 1 — Cài Astro CLI & khởi động project `airflow-astro/`

> Đây là **lab gợi ý (1)**: cài astro CLI, `astro dev start` dùng project đã cho; cấu hình cổng (api-server 8080, postgres 5435). Project `airflow-astro/` **đã dựng sẵn** — bạn KHÔNG cần `astro dev init`.

### 1.1 Cài Astro CLI

```bash
# macOS/Linux:
curl -sSL https://install.astronomer.io | sudo bash
astro version          # kỳ vọng dòng 1.42.x trở lên (Astro Runtime 3.2 → Airflow 3.2.x)
```

> Windows: cài qua `winget install -e --id Astronomer.Astro` hoặc theo hướng dẫn trên trang Astronomer. Cần **Docker Desktop** đang chạy.

### 1.2 Dời cổng cho khỏi đụng stack Tháng 2 (LÀM TRƯỚC `astro dev start`)

```bash
astro config set api-server.port 8080     # Airflow UI ở 8080 (Spark UI đã ở 8090 nên KHÔNG đụng)
astro config set postgres.port 5435       # ĐỔI Postgres metadata Astro sang 5435 (warehouse dùng 5432)
```

> ⚠️ **Bẫy phổ biến nhất:** nếu quên dời `postgres.port`, Astro mở Postgres metadata ở 5432 → đụng warehouse → `astro dev start` báo cổng bận. Hai lệnh này phải chạy **trước** khi start.

### 1.3 Khởi động Astro

```bash
cd thang-02/airflow-astro
astro dev start          # build Dockerfile (Astro Runtime + Java 17 + Spark 3.5.8 client + jar) rồi khởi động
```

Lần đầu sẽ build ảnh (vài phút — tải Spark + jar). Khi xong, Astro in ra URL Airflow UI.

> 🔎 **Self-check container:** `docker ps` phải thấy các service Astro — chú ý tên **Airflow 3.x**: `*_scheduler`, `*_api-server`, `*_dag-processor`, `*_triggerer`, `*_postgres` (KHÔNG có `webserver`). Kiểm tra `scheduler` chạm được Spark:
> ```bash
> docker exec $(docker ps -qf name=scheduler) nc -zv spark-master 7077   # kỳ vọng: succeeded/open
> ```
> Nếu lệnh này fail → `scheduler` chưa ở chung `de_shared`: đảm bảo stack Bước 0 chạy trước, và `docker-compose.override.yml` có `external: true`. Xem bảng lỗi trong `README-astro.md`.

### 1.4 Nạp connections (`spark_default`, `postgres_dwh`)

```bash
astro dev object import     # nạp connections/variables từ airflow_settings.yaml
```

Mở **http://localhost:8080** (nếu cần đăng nhập, dùng thông tin Astro in ra ở terminal sau `astro dev start` — local thường là `admin`/`admin`). Vào **Admin → Connections**, xác nhận thấy `spark_default` (type spark, host `spark://spark-master`, port 7077) và `postgres_dwh` (type postgres, host `postgres`, db `dwh`).

> ✅ **Tiêu chí Bước 1:** Airflow UI mở được ở 8080; thấy 2 connections; `scheduler` chạm được `spark-master:7077`.

---

## Bước 2 — Viết & chạy DAG TaskFlow đơn giản (hiểu cơ chế)

> Đây là **lab gợi ý (2)**: viết 1 DAG TaskFlow (extract→transform→load, chỉ in log) để hiểu phụ thuộc + truyền dữ liệu, **trước khi** đụng Spark. Ta tách riêng để khi học cơ chế DAG không bị nhiễu bởi hạ tầng Spark.

### 2.1 Tạo file DAG mới

Tạo file **`dags/demo_taskflow.py`** trong project (Airflow tự quét thư mục `dags/` → DAG sẽ xuất hiện trong UI sau vài giây):

```python
"""DAG đồ chơi để học TaskFlow: extract -> transform -> load (chỉ in log)."""
from airflow.sdk import dag, task        # Airflow 3 (Task SDK). Airflow 2.x: from airflow.decorators import dag, task
from pendulum import datetime


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,                        # KHÔNG chạy bù quá khứ
    tags=["demo", "taskflow", "thang-02"],
)
def demo_taskflow():

    @task
    def extract() -> dict:
        data = {"orders": 1000, "revenue": 25_000_000}
        print(f"[extract] đã lấy {data}")
        return data                       # tự truyền sang task sau (XCom ngầm)

    @task
    def transform(raw: dict) -> dict:
        result = {**raw, "avg_order_value": raw["revenue"] / raw["orders"]}
        print(f"[transform] {result}")
        return result

    @task
    def load(clean: dict) -> None:
        print(f"[load] ghi kết quả: {clean}")

    # Nối phụ thuộc bằng cách GỌI HÀM → Airflow tự suy ra extract ▶ transform ▶ load
    load(transform(extract()))


demo_taskflow()         # phải gọi hàm @dag ở cuối file để Airflow đăng ký DAG
```

### 2.2 Chạy & quan sát

1. Trong UI (http://localhost:8080), tìm DAG **`demo_taskflow`** (gõ tên vào ô tìm nếu danh sách dài). Nếu chưa thấy, đợi ~30s hoặc kiểm tra lỗi cú pháp (xem 2.3).
2. **Bật** DAG (gạt nút ở đầu dòng), rồi bấm **Trigger** (▶).
3. Mở **Graph view** → thấy 3 ô `extract → transform → load` nối tiếp nhau, lần lượt chuyển **xanh**.
4. Bấm vào task `transform` → **Logs** → thấy dòng `[transform] {'orders': 1000, 'revenue': 25000000, 'avg_order_value': 25000.0}`.

> 🔎 **Quan sát để hiểu:**
> - Vì sao thứ tự là `extract → transform → load` dù bạn **không** viết `>>`? → Vì `transform(extract())` và `load(transform(...))` tạo *luồng dữ liệu*; Airflow suy ra phụ thuộc từ đó.
> - Giá trị từ `extract` đến `transform` đi qua **XCom**. Vào **Admin → XComs** (hoặc tab XCom của task) để thấy giá trị `return` được lưu.

### 2.3 Nếu DAG không hiện / lỗi import

| Triệu chứng | Khắc phục |
|---|---|
| DAG không xuất hiện sau ~1 phút | Lỗi cú pháp Python → xem **DAG Import Errors** ở đầu trang UI; hoặc `astro dev logs` / `docker logs $(docker ps -qf name=dag-processor)` |
| `ModuleNotFoundError: airflow.sdk` | Đang chạy ảnh Airflow 2.x → đảm bảo dùng project này (Astro Runtime 3.2). Tạm thời có thể đổi sang `from airflow.decorators import dag, task` để hiểu, nhưng khóa này theo Airflow 3 |
| Sửa file mà UI không cập nhật | Đợi vài giây (dag-processor quét lại); refresh trang |

> ✅ **Tiêu chí Bước 2:** `demo_taskflow` chạy thành công (3 task xanh); đọc được log `transform`; hiểu vì sao có thứ tự mà không cần `>>`.

---

## Bước 3 — Bật & Trigger DAG `ecommerce_etl` (gọi job Spark)

> Đây là **lab gợi ý (3)**: bật & trigger DAG gọi job Spark đã verify; theo dõi ở Airflow UI 8080 + Spark UI 8090. DAG **đã có sẵn** trong project: `dags/ecommerce_etl_dag.py` — bạn **không cần viết mới**, chỉ đọc hiểu & chạy.

### 3.1 Đọc hiểu DAG có sẵn

Mở `dags/ecommerce_etl_dag.py`. Cấu trúc:

```
   start ──▶ spark_etl (SparkSubmitOperator) ──▶ dq_check (SQLTableCheckOperator)
```

- `start` (`@task`): in một dòng mở đầu, trả về chuỗi.
- `spark_etl` (`SparkSubmitOperator`): submit `include/jobs/etl_ecommerce.py` lên cụm qua connection `spark_default`, truyền `conf` S3A. **Driver chạy trong container `scheduler`** (client mode).
- `dq_check` (`SQLTableCheckOperator`): kiểm tra bảng gold `public.revenue_by_month_category` có dữ liệu (`COUNT(*) > 0`) qua connection `postgres_dwh`.
- Nối phụ thuộc tường minh: `start() >> spark_etl >> dq_check`.

> 📌 Để ý DAG này **đã** có sẵn các best practice: `schedule="@daily"`, `catchup=False`, `default_args={"retries": 2, "retry_delay": timedelta(minutes=3)}`. Ta sẽ *điều chỉnh* các giá trị này ở Bước 5 (không phải thêm mới từ con số 0).

### 3.2 Trigger & theo dõi song song

1. UI 8080 → tìm DAG **`ecommerce_etl`** → **bật** → **Trigger**.
2. **Graph view:** `start` xanh → `spark_etl` chuyển **vàng** (đang chạy).
3. **Mở song song Spark UI http://localhost:8090** → trong lúc `spark_etl` vàng, bạn sẽ thấy một application tên **`ecommerce-etl`** đang chạy (RUNNING) với các executor được cấp. Đây là bằng chứng Airflow *thật sự* submit job lên cụm.
4. Bấm task `spark_etl` → **Logs**: theo dõi log driver Spark (các dòng `[extract] … [silver] … [gold] … [load] …`).
5. Khi `spark_etl` xanh → `dq_check` chạy → xanh nếu bảng gold có dữ liệu.

### 3.3 Đối chiếu kết quả (đây là phần BẠN kiểm chứng)

Sau khi DAG xanh hết, kiểm tra bảng gold trong warehouse:

```bash
cd thang-02/docker
docker compose exec postgres psql -U deuser -d dwh -c \
  "SELECT count(*) AS rows, round(sum(revenue)) AS total_revenue FROM public.revenue_by_month_category;"
```

> ✅ **Đối chiếu với số đã verify:** kỳ vọng `rows = 95` và `total_revenue = 29614586702600`. **Nếu trùng → bạn vừa tự kiểm chứng rằng Airflow điều phối đúng job Spark trên máy mình.** (Nhắc lại: số 95 dòng / 29.614.586.702.600 VND là kết quả *đã verify của job Spark*; còn việc Airflow gọi-được-job là phần bạn vừa chạy thật và quan sát, không phải điều giáo án "hứa" sẵn.)

### 3.4 Bảng xử lý lỗi tích hợp Spark (trích `README-astro.md` — đọc kỹ)

| Triệu chứng | Khắc phục |
|---|---|
| `spark_etl`: `Connection refused spark-master` | Quên gắn network: đảm bảo stack `de_shared` (Bước 0) chạy **trước**, và `docker-compose.override.yml` có `external: true`. Kiểm tra: `docker exec $(docker ps -qf name=scheduler) nc -zv spark-master 7077` |
| Executor: `Failed to connect to driver` | DAG **đã bật sẵn** `spark.driver.host=scheduler` + `spark.driver.bindAddress=0.0.0.0` để phòng lỗi này (driver trong `scheduler` đa-mạng). Nếu *vẫn* gặp: xác nhận `scheduler` ở chung `de_shared` (lệnh `nc` ở 1.3) và service trong `docker-compose.override.yml` đúng tên `scheduler` |
| `spark-submit: command not found` | Ảnh chưa có Spark client → `astro dev restart` để rebuild Dockerfile (đã cài Spark 3.5.8) |
| `ClassNotFoundException: S3AFileSystem` ở driver | Jar đã bake trong Dockerfile (`$SPARK_HOME/jars`); nếu vẫn lỗi, thêm `packages="org.apache.hadoop:hadoop-aws:3.3.4"` vào `SparkSubmitOperator` |
| `dq_check` fail dù `spark_etl` xanh | Bảng gold rỗng hoặc sai tên → kiểm tra `public.revenue_by_month_category` ở 3.3; xem log `spark_etl` có dòng `[load] đã nạp …` không |

> ✅ **Tiêu chí Bước 3:** thấy application `ecommerce-etl` chạy trên Spark UI; cả 3 task xanh; bảng gold đối chiếu đúng `95` dòng / `29614586702600`.

---

## Bước 4 — Thêm Data Quality check (mức cột)

> Đây là **lab gợi ý (4)**: thêm DQ check. Lưu ý: DAG **đã có** `dq_check` (`SQLTableCheckOperator` — kiểm tra bảng có dữ liệu). Ta **bổ sung thêm** một `SQLColumnCheckOperator` để kiểm tra **mức cột**, rồi gắn vào chuỗi phụ thuộc.

### 4.1 Thêm task `dq_columns`

Mở `dags/ecommerce_etl_dag.py`. Ở phần import, thêm `SQLColumnCheckOperator`:

```python
from airflow.providers.common.sql.operators.sql import (
    SQLTableCheckOperator,
    SQLColumnCheckOperator,        # THÊM dòng này
)
```

Trong thân hàm `ecommerce_etl()`, **sau** `dq_check`, thêm task kiểm tra cột `revenue` không âm và không null:

```python
    dq_columns = SQLColumnCheckOperator(
        task_id="dq_columns",
        conn_id="postgres_dwh",
        table="public.revenue_by_month_category",
        column_mapping={                         # tham số là column_mapping (KHÔNG phải column_checks)
            "revenue": {
                "min": {"geq_to": 0},            # doanh thu không âm
                "null_check": {"equal_to": 0},   # không có giá trị null
            },
            "orders": {
                "min": {"greater_than": 0},      # mỗi dòng (tháng×category) có > 0 đơn
            },
        },
    )
```

### 4.2 Cập nhật chuỗi phụ thuộc

Đổi dòng nối phụ thuộc để DQ mức cột chạy **sau** DQ mức bảng (cả hai làm cổng nối tiếp):

```python
    start() >> spark_etl >> dq_check >> dq_columns
```

> Hai task DQ có thể chạy nối tiếp như trên, hoặc **song song** sau `spark_etl` nếu bạn viết `spark_etl >> [dq_check, dq_columns]`. Nối tiếp dễ đọc log hơn cho người mới; song song nhanh hơn. Thử cả hai để thấy khác biệt trên Graph view.

### 4.3 Chạy lại & quan sát cổng

1. Lưu file → DAG tự nạp lại (đợi vài giây). Graph view giờ có 4 ô: `start → spark_etl → dq_check → dq_columns`.
2. **Trigger** lại → cả 4 phải xanh (vì dữ liệu gold hợp lệ).
3. **Thử cho DQ fail (để thấy "cổng" hoạt động):** tạm sửa một ngưỡng vô lý, vd `"min": {"greater_than": 10**15}` cho `revenue` → Trigger lại → `dq_columns` chuyển **đỏ**, DAG fail. Mở log `dq_columns` để đọc thông báo check nào không đạt. **Đây là khoảnh khắc "aha":** dữ liệu không đạt chuẩn → pipeline **dừng**, không cho dữ liệu xấu trôi xuống hạ nguồn. Nhớ **sửa lại ngưỡng đúng** sau khi thử.

> ✅ **Tiêu chí Bước 4:** thêm được `dq_columns`; chuỗi phụ thuộc có 4 task; chứng minh được DQ fail làm DAG dừng (rồi khôi phục).

---

## Bước 5 — Chỉnh schedule & retry

> Đây là **lab gợi ý (5)**: chỉnh schedule/retry. DAG **đã có** `schedule="@daily"` và `retries=2` — ta **điều chỉnh giá trị** và quan sát, không thêm mới.

### 5.1 Đổi lịch (schedule)

Trong `@dag(...)`, thử đổi:

```python
# từ:
schedule="@daily",
# sang biểu thức cron (vd 6h sáng mỗi ngày):
schedule="0 6 * * *",
```

Lưu → vào **DAG → tab Details/Next Run** xem **Next Run** đổi theo lịch mới. (Không cần đợi tới giờ — vẫn Trigger tay được để test.)

> 🔎 **Hiểu thêm:** `schedule=None` → DAG **chỉ** chạy khi bạn Trigger tay (hợp khi đang phát triển/test). `@hourly`, `@weekly`… là các preset. Cron cho phép lịch tùy ý.

### 5.2 Đổi retry & quan sát retry thật

```python
default_args={"retries": 2, "retry_delay": timedelta(minutes=3)},
# thử đổi để quan sát nhanh hơn:
default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
```

**Cách quan sát retry hoạt động:** tạm trỏ `application` của `spark_etl` tới một đường dẫn **sai** (vd `/usr/local/airflow/include/jobs/khong_ton_tai.py`) → Trigger → task fail lần 1, **chờ `retry_delay` rồi tự thử lại**. Trong **Grid view**, bấm vào ô task → thấy số lần thử (try 1, try 2…). Mỗi try có log riêng.

> 🔎 **Liên hệ best practice (giáo án mục 5):** đây chính là lý do orchestrator hơn `cron` — lỗi *thoáng qua* được tự retry, chỉ khi hết số lần mới coi là fail thật và (trong production) bắn alert. Nhớ **trỏ lại `application` đúng** sau khi thử.

### 5.3 (Quan sát) Idempotency — vì sao Trigger lại không nhân đôi dữ liệu

Trigger DAG `ecommerce_etl` **2 lần liên tiếp** (đợi lần 1 xong rồi lần 2). Sau đó kiểm tra lại bảng gold (lệnh ở 3.3):

```bash
docker compose exec postgres psql -U deuser -d dwh -c \
  "SELECT count(*) FROM public.revenue_by_month_category;"
```

> ✅ Vẫn đúng **95 dòng** (KHÔNG thành 190). Vì job ghi bằng `.mode("overwrite")` → mỗi lần chạy *làm mới hoàn toàn* bảng gold. **Đó là idempotency** — tính chất bắt buộc để an toàn khi orchestrator retry/chạy lại. (Thử tưởng tượng nếu job dùng `append`: 2 lần Trigger → 190 dòng → sai.)

> ✅ **Tiêu chí Bước 5:** đổi được schedule (thấy Next Run đổi); quan sát được retry thật (nhiều try); chứng minh idempotency (2 lần Trigger vẫn 95 dòng).

---

## Bước 6 — Dọn dẹp

```bash
# Dừng Airflow (giữ project & cấu hình)
cd thang-02/airflow-astro && astro dev stop

# Dừng stack Spark/MinIO/Postgres (giữ dữ liệu)
cd ../docker && docker compose stop
```

> Muốn xóa hẳn để build lại sạch: `astro dev kill` (xóa container Astro) và `docker compose down` (giữ volume) / `down -v` (⚠️ xóa cả dữ liệu).

---

## Bài tập tự làm

Làm trên chính project `airflow-astro/`. Cố gắng tự làm trước khi xem gợi ý.

1. **DAG TaskFlow 4 bước có nối `>>`:** mở rộng `demo_taskflow` thành `start → extract → transform → load → finish`, trong đó `start` và `finish` là `@task` chỉ in log và **không** truyền dữ liệu cho bước kế (dùng `>>` để nối). Mục tiêu: phân biệt khi nào phụ thuộc suy ra từ dữ liệu, khi nào phải nối tường minh.
2. **Dùng Airflow Variable:** thêm vào `airflow_settings.yaml` một variable `gold_table = public.revenue_by_month_category`, `astro dev object import`, rồi sửa `dq_check`/`dq_columns` đọc tên bảng từ `Variable.get("gold_table")` thay vì hard-code. (Mục tiêu: không hard-code cấu hình.)
3. **DQ chặt hơn:** thêm vào `dq_columns` kiểm tra `category` có đúng **5** giá trị phân biệt (gợi ý: `"distinct_check": {"equal_to": 5}`), và `dq_check` kiểm tra tổng số dòng đúng bằng **95** (gợi ý: `check_statement` dạng `COUNT(*) = 95`). Trigger và quan sát.
4. **Email/alert (mô phỏng):** đọc tài liệu về `on_failure_callback` hoặc tham số email trong `default_args`; viết một `on_failure_callback` đơn giản chỉ `print` ra "DAG X fail ở task Y" và gắn vào DAG. (Không cần SMTP thật — mục tiêu là hiểu *điểm móc* để bắn cảnh báo.)
5. **(Nâng cao) Thêm một task tiền-điều-kiện:** thêm task `check_raw` (dùng `@task` + một truy vấn `mc ls`/đếm file, hoặc một `SQLTableCheckOperator` kiểm tra bảng nguồn) chạy **trước** `spark_etl`, để pipeline chỉ chạy ETL khi dữ liệu raw thực sự có. Suy nghĩ: đây là một dạng "sensor/precondition" — vì sao nó hữu ích trong production?

<details>
<summary><b>Lời giải gợi ý (bấm để mở)</b></summary>

**Bài 1 — nối `>>` cho task không truyền dữ liệu:**
```python
@task
def start_log(): print("[start] bắt đầu"); 
@task
def finish_log(): print("[finish] kết thúc")

# trong @dag:
s = start_log()
e = extract()
t = transform(e)
l = load(t)
f = finish_log()
s >> e            # start trước extract (không truyền dữ liệu) → cần >>
l >> f            # load xong mới finish → cần >>
# (e ▶ t ▶ l vẫn tự suy ra từ luồng dữ liệu)
```

**Bài 2 — đọc tên bảng từ Variable:**
```yaml
# airflow_settings.yaml
  variables:
    - variable_name: gold_table
      variable_value: public.revenue_by_month_category
```
```python
from airflow.sdk import Variable        # Airflow 3
GOLD = Variable.get("gold_table")
# dùng table=GOLD trong SQLTableCheckOperator / SQLColumnCheckOperator
```
*(Airflow 2.x: `from airflow.models import Variable`.)*

**Bài 3 — DQ chặt hơn:**
```python
# dq_check: số dòng đúng 95
checks={"row_count_exact": {"check_statement": "COUNT(*) = 95"}}
# dq_columns: category đúng 5 giá trị phân biệt
column_mapping={"category": {"distinct_check": {"equal_to": 5}}, ...}
```

**Bài 4 — on_failure_callback mô phỏng:**
```python
def alert_fail(context):
    print(f"[ALERT] DAG {context['dag'].dag_id} fail ở task "
          f"{context['task_instance'].task_id}")

@dag(default_args={"retries": 1, "on_failure_callback": alert_fail}, ...)
```
*Production: thay `print` bằng gửi Slack/email/PagerDuty.*

**Bài 5 — precondition trước ETL:**
```python
@task
def check_raw() -> None:
    # đơn giản: khẳng định có dữ liệu raw trước khi chạy ETL nặng
    # (thực tế có thể dùng S3KeySensor / đếm object trên MinIO)
    print("[precondition] raw sẵn sàng")

check_raw() >> spark_etl >> dq_check >> dq_columns
```
*Vì sao hữu ích:* tránh chạy job Spark tốn kém khi dữ liệu nguồn chưa tới (vd file ngày hôm nay chưa đổ về) → "fail nhanh, fail rẻ".

</details>

---

## Nộp gì

1. **`dags/demo_taskflow.py`** — DAG TaskFlow đơn giản (Bước 2), chạy xanh 3 task.
2. **`dags/ecommerce_etl_dag.py` (đã chỉnh)** — có thêm `dq_columns` (Bước 4) và schedule/retry đã điều chỉnh (Bước 5).
3. **Ảnh chụp màn hình** (hoặc mô tả): Graph view DAG `ecommerce_etl` xanh hết + application `ecommerce-etl` trên Spark UI 8090.
4. **Ghi chú ngắn** trả lời: *(a)* Vì sao `scheduler` phải ở chung network `de_shared`? *(b)* Bạn đối chiếu bảng gold ra bao nhiêu dòng / tổng doanh thu, có khớp `95` / `29.614.586.702.600` không? *(c)* Bạn đã chứng minh idempotency thế nào (2 lần Trigger → ? dòng)?

> ✅ **Tiêu chí đạt:** Airflow UI chạy ở 8080; `demo_taskflow` xanh; `ecommerce_etl` chạy thật (thấy job trên Spark UI), bảng gold đối chiếu `95` dòng / `29614586702600`; thêm được `dq_columns` và chứng minh DQ làm "cổng"; chứng minh idempotency. **Trình bày trung thực:** ghi rõ những gì *bạn quan sát thật* trên máy mình (kể cả lỗi đã gặp & cách gỡ theo `README-astro.md`).

## Ước lượng thời gian

| Bước | Nội dung | Thời gian |
|---|---|---|
| Bước 0 | Bật stack Spark/MinIO/Postgres, nạp dữ liệu, chạy job tay | ~45 phút |
| Bước 1 | Cài Astro CLI, dời cổng, `astro dev start`, nạp connections | ~1h15 |
| Bước 2 | Viết & chạy DAG TaskFlow đồ chơi, hiểu XCom/phụ thuộc | ~1h |
| Bước 3 | Trigger `ecommerce_etl`, theo dõi 2 UI, đối chiếu gold | ~1h30 |
| Bước 4 | Thêm `SQLColumnCheckOperator`, chứng minh "cổng" DQ | ~1h |
| Bước 5 | Chỉnh schedule/retry, quan sát retry & idempotency | ~45 phút |
| Bài tập | 5 bài + đối chiếu lời giải | ~1h |
| **Tổng** | | **~7h** |

---

> **Tiếp theo — Dự án 2:** bạn sắp ráp tất cả lại: lấy mô hình kho & pipeline từ **Dự án 1**, viết lại bằng **PySpark** (Tuần 5–7) và **điều phối bằng Airflow** (tuần này) — một batch pipeline e-commerce end-to-end chạy trên cụm Spark, tự động theo lịch, có retry và cổng kiểm tra chất lượng. Project Astro `airflow-astro/` và job `etl_ecommerce.py` ở đây chính là bộ khung bạn sẽ mở rộng.
