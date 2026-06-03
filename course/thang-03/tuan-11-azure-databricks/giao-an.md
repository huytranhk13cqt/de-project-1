# Tuần 11 — Cloud Data Engineering với Azure Databricks

> **Tháng 3 — Kiến trúc & Capstone · Khóa Beginner → Junior Data Engineer**
> Hai tuần trước bạn đã dựng **lakehouse với Iceberg** (Tuần 9) và **streaming với Kafka/Spark/Flink** (Tuần 10) — tất cả chạy **local** bằng Docker (cụm Spark standalone, MinIO, Postgres). Tuần này ta trả lời câu hỏi tiếp theo của mọi DE: *"Khi rời máy local, dữ liệu của công ty thật chạy ở đâu? Ai dựng cụm Spark? Ai trông cái lake?"* Câu trả lời thực tế của 2025–2026 là **cloud + managed services** — và nền tảng lakehouse phổ biến nhất là **Databricks**. Cuối tuần, bạn sẽ chạy PySpark + Delta **trên một workspace Databricks thật của chính bạn** (đường an toàn $0), hiểu cách **ánh xạ stack local của khóa lên Azure**, và — quan trọng nhất — biết **làm cloud mà KHÔNG bị cháy túi**.

---

> # ⚠️ Trạng thái kiểm chứng & Cảnh báo chi phí (ĐỌC TRƯỚC TIÊN — BẮT BUỘC)
>
> **1. CHƯA chạy/kiểm chứng tại nơi biên soạn.** Khác với Tuần 5–10 (chạy thật trên Docker local), **toàn bộ Tuần 11 KHÔNG được chạy trên máy biên soạn** — kể cả phần Databricks Free Edition. Lý do: đây là **dịch vụ cloud, cần tài khoản riêng của bạn** (Free Edition cần đăng nhập; Azure cần thẻ tín dụng + **có TÍNH PHÍ thật**). Máy biên soạn **không** tạo tài khoản cloud trả phí. Vì vậy giáo án + lab được dựng **đúng theo tài liệu chính chủ Microsoft Learn / Databricks docs (đã research kỹ)** và viết theo hướng **"bạn tự đăng ký tài khoản của mình rồi tự chạy, tự quan sát."** Chúng tôi **KHÔNG** khẳng định "đã bấm Run và thấy ra X". Bạn là người chạy thật và đối chiếu.
>
> **2. Con số kết quả của các tuần trước KHÔNG mang sang đây.** Số đã verify ở Tuần 7 (bảng gold **95 dòng / 29.614.586.702.600 VND**) là kết quả của **Spark + Postgres local**, KHÔNG phải kết quả lab Databricks tuần này. Self-check tuần này dựa trên **dữ liệu bạn tự tạo trong notebook** (nên kết quả **xác định trước được bằng phép tính tay**), không phải "lời hứa" của giáo án.
>
> **3. ⚠️⚠️ CLOUD TÍNH PHÍ THẬT — TIỀN THẬT.** Azure Databricks **KHÔNG có gói miễn phí vĩnh viễn**. Một cụm đang chạy tính tiền theo giờ (VM + DBU). Một cụm để quên qua đêm có thể đốt vài chục đô. Vì vậy:
>    - **Đường CHÍNH của tuần (an toàn $0): Databricks Free Edition** — miễn phí thật, **không cần thẻ**. Hands-on chính ở đây (Lab Phần A).
>    - **Đường NÂNG CAO (tùy chọn, CÓ PHÍ): Azure Databricks thật** — chỉ làm **nếu bạn chấp nhận rủi ro phí** và **tuân thủ tuyệt đối COST-SAFETY CHECKLIST** ở **Mục 6**. Lab Phần B bắt buộc kết thúc bằng **XÓA SẠCH tài nguyên** + kiểm tra "không còn gì chạy".
>    - **Mọi con số chi phí trong tài liệu này là ƯỚC LƯỢNG** (gắn cờ 🔴), thay đổi theo vùng/thời điểm. **Luôn tự kiểm tra trên Azure Pricing Calculator trước khi bật bất cứ thứ gì.** Đừng coi bất kỳ con số $/giờ nào là cam kết.
>
> **👉 Nếu bạn chỉ muốn an toàn tuyệt đối: làm trọn Lab Phần A (Free Edition), bỏ qua Phần B. Bạn vẫn đạt 100% mục tiêu học về Databricks/Spark/Delta.**

---

## Thời lượng (~20–25h)

| Khối | Nội dung | Thời gian gợi ý |
|---|---|---|
| Lý thuyết 1 | Cloud DE & vì sao: managed services vs tự vận hành; ánh xạ local→Azure (bảng) | ~3h |
| Lý thuyết 2 | Databricks là gì: lakehouse, notebook, cluster, Delta, Unity Catalog (khái niệm) | ~3h |
| Lý thuyết 3 | **Ba "Databricks miễn phí" — phân biệt;** vì sao Free Edition là đường $0 chính | ~2h |
| Lý thuyết 4 | Delta Lake & time-travel — liên hệ Iceberg Tuần 9 (so sánh format) | ~2h |
| Lý thuyết 5 | **Azure Databricks thật:** workspace, cluster, ADLS Gen2 (`abfss://`) — và **cái bẫy chi phí** | ~3h |
| Lý thuyết 6 | 🔴🔴 **COST-SAFETY CHECKLIST** (phần quan trọng nhất) | ~2h |
| Thực hành | `lab.md`: (A) Free Edition — notebook + PySpark + Delta + time-travel; (B) tùy chọn Azure thật rồi XÓA SẠCH | ~7h |
| Tự kiểm tra & bài tập | Câu hỏi ôn + bài tập mở rộng | ~2h |

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Giải thích vì sao** DE thực tế dùng **cloud + managed services** thay vì tự dựng/tự vận hành mọi thứ — nêu được đánh đổi (chi phí vận hành, mở rộng, độ tin cậy) và **ánh xạ từng thành phần stack local của khóa lên dịch vụ Azure tương ứng** (MinIO→ADLS Gen2, Spark→Databricks, Postgres→Azure SQL/Synapse, Airflow→Data Factory).
2. **Định nghĩa Databricks** như một **lakehouse platform**: vai trò của **notebook**, **cluster (compute)**, định dạng bảng **Delta Lake**, và **Unity Catalog** (quản trị/catalog) — ở mức khái niệm.
3. **Phân biệt rạch ròi ba thứ "Databricks miễn phí"**: **Free Edition** (miễn phí thật, không thẻ, serverless) ≠ **Azure Databricks 14-day Trial** (chỉ miễn DBU, **VM vẫn tính tiền**) ≠ **Community Edition** (đã ngừng 2025) — và biết **chọn Free Edition** làm đường học $0.
4. **Tạo tài khoản Databricks Free Edition**, mở **notebook**, chạy **PySpark + tạo bảng Delta** (managed table trong Unity Catalog), **đọc/ghi**, và dùng **time-travel** (`VERSION AS OF` / `versionAsOf`) — **liên hệ với time-travel của Iceberg** đã học ở Tuần 9 (snapshot).
5. **(Khái niệm) Mô tả luồng Azure Databricks thật**: tạo **workspace**, cấu hình **cluster single-node auto-terminate VM nhỏ**, dùng **ADLS Gen2** qua URI `abfss://`, đọc/ghi từ notebook — và hiểu **vì sao việc này có rủi ro phí** (subscription Free-Trial không chạy được classic cluster ⇒ phải nâng cấp pay-as-you-go ⇒ **mất lưới an toàn $200**).
6. **Áp dụng COST-SAFETY CHECKLIST** để làm cloud an toàn: đặt **budget + cost alert**, **auto-terminate**, **single-node + VM nhỏ**, và **teardown** (xóa cluster → workspace → resource group) + **kiểm tra managed resource group** còn sót VM/disk/storage không, + theo dõi credit.

## Kiến thức cần có trước

- **Tuần 5–7 (Spark & ETL):** hiểu kiến trúc Spark (driver/executor), DataFrame API, đọc/ghi dữ liệu. Notebook Databricks chạy **chính PySpark** bạn đã quen.
- **Tuần 9 (Lakehouse Iceberg):** hiểu khái niệm **table format** trên data lake (ACID, snapshot, time-travel, schema evolution, MERGE/upsert). Tuần này gặp **Delta Lake** — cùng họ ý tưởng, khác cú pháp; ta sẽ **so sánh trực tiếp** Delta ↔ Iceberg.
- **Khái niệm object storage (MinIO/S3) từ Tháng 1–2:** vì **ADLS Gen2** chính là "MinIO của Azure" (object storage có namespace phân cấp).
- **Một tài khoản để đăng nhập:** Free Edition cần Google/Microsoft/email. Đường Azure (tùy chọn) cần **thẻ tín dụng/ghi nợ** + số điện thoại (xem cảnh báo phí ở trên).

> **⚠️ Lưu ý trung thực (nhắc lại):** không như các tuần trước, **không có "số vàng đã verify" để đối chiếu** ở tuần này, vì không có gì chạy trên máy biên soạn. Mọi self-check dựa trên **dữ liệu bạn tự sinh trong notebook** (kết quả tính được bằng tay) hoặc **quan sát trực tiếp trên UI Databricks/Azure của bạn**. Hãy *quan sát thật* và ghi lại.

---

## 1. Cloud Data Engineering — vì sao, và ánh xạ local → Azure

### 1.1 Câu chuyện mở đầu: rời khỏi `docker compose up`

Suốt Tháng 2 và đầu Tháng 3, mọi thứ chạy trên máy bạn: `docker compose up -d` dựng cụm Spark 1 master + 2 worker, MinIO làm lake, Postgres làm warehouse. Tuyệt vời để **học** — bạn thấy mọi mảnh ghép, kiểm soát hoàn toàn, **$0**.

Nhưng công ty thật không vận hành như thế. Hãy hình dung sếp giao: *"Pipeline của em cần xử lý 5 TB log mỗi ngày, không được chết, và phải co giãn khi Black Friday gấp 20× lưu lượng."* Lúc này, tự dựng và tự trông một cụm Spark trên máy chủ của mình nghĩa là bạn phải tự lo:

- **Phần cứng:** mua/thuê server, đủ RAM/CPU/đĩa cho lúc cao điểm (và lãng phí lúc thấp điểm).
- **Cài đặt & vá lỗi:** cài Spark, Java, Hadoop, tinh chỉnh; vá bảo mật; nâng cấp phiên bản.
- **Độ tin cậy:** node chết lúc 2h sáng thì ai thay? Sao lưu? Khôi phục?
- **Co giãn:** thêm/bớt máy theo tải — thủ công thì chậm và dễ sai.

Đây là công việc **vận hành hạ tầng (ops)** — tốn người, tốn tiền, và **không tạo ra giá trị dữ liệu trực tiếp**. Cloud ra đời để gánh phần này.

### 1.2 Managed services vs tự vận hành (self-managed)

Hai cách dùng một công nghệ (vd Spark) trên cloud:

| | **Tự vận hành (self-managed / IaaS)** | **Managed service (PaaS/SaaS)** |
|---|---|---|
| Ví dụ | Tự cài Spark lên VM Azure (hoặc EC2) | **Azure Databricks** (Spark được quản lý) |
| Ai lo cài đặt/vá/nâng cấp | **Bạn** | **Nhà cung cấp** |
| Ai lo co giãn, sao lưu, HA | **Bạn** | **Nhà cung cấp** (thường tự động) |
| Bạn tập trung vào | Cả ops **lẫn** dữ liệu | **Chỉ logic dữ liệu** (viết job, query) |
| Chi phí | Trả tiền VM; nhưng tốn **người** vận hành | Trả tiền dịch vụ (thường đắt hơn/đơn vị) nhưng **tiết kiệm người** |
| Kiểm soát/tùy biến | Tối đa | Bị giới hạn theo dịch vụ |

> **Tư duy DE:** managed service đổi **chi phí kỹ sư vận hành** lấy **phí dịch vụ**. Với hầu hết công ty, một DE viết pipeline tạo ra **nhiều giá trị hơn** một DE đi vá server Spark lúc nửa đêm — nên managed service thường thắng. Đó là lý do **kỹ năng cloud + managed services** xuất hiện dày trong tin tuyển dụng junior DE 2025–2026.
>
> ⚠️ Đánh đổi ngược: managed service **vẫn tính tiền theo mức dùng**, và (như tuần này dạy) **nếu để chạy mà quên tắt thì hóa đơn vẫn chạy**. "Managed" KHÔNG có nghĩa "miễn phí" hay "không cần để mắt chi phí".

### 1.3 Ánh xạ stack local của khóa → Azure

Tin tốt: **mọi thứ bạn học local đều có bản managed trên Azure**, và **khái niệm chuyển thẳng** (kỹ năng không phí). Đây là bảng ánh xạ trung tâm của tuần:

| Vai trò trong pipeline | Local (khóa học, Tháng 1–3) | Azure (managed tương đương) | Ghi chú chuyển giao |
|---|---|---|---|
| **Object storage / data lake** | **MinIO** (S3A, `s3a://`) | **Azure Data Lake Storage Gen2 (ADLS Gen2)** (`abfss://`) — hoặc Azure Blob | Cùng mô hình object store; chỉ đổi scheme URI & cách xác thực. ADLS Gen2 = Blob **bật hierarchical namespace**. |
| **Cụm Spark / compute** | **Spark standalone** (1 master + 2 worker, Docker) | **Azure Databricks** (Spark được quản lý) — hoặc **Databricks Free Edition** ($0) | Bạn vẫn viết **PySpark** y hệt; chỉ khác ai dựng/co giãn cụm. |
| **Table format (lakehouse)** | **Iceberg** (Tuần 9) | **Delta Lake** (mặc định của Databricks) | Cùng ý tưởng (ACID, time-travel, MERGE, schema evolution); khác cú pháp. Mục 4. |
| **Warehouse / SQL** | **Postgres** `dwh` | **Azure SQL Database** / **Azure Synapse** / **Fabric Warehouse** (hoặc giữ Postgres → **Azure Database for PostgreSQL**) | SQL chuẩn chuyển giao tốt; khác về quy mô & tính năng phân tích. |
| **Orchestration** | **Airflow** (Astro, Tuần 8) | **Azure Data Factory** (ADF) — hoặc **Databricks Lakeflow Jobs** | Khái niệm DAG/task/lịch/retry giống; ADF thiên kéo-thả, Airflow thiên code. |

> **📌 Đọc bảng này thế nào:** đừng học thuộc tên dịch vụ. Hãy nắm **vai trò** (lake / compute / format / warehouse / orchestrator) và biết **mỗi cloud có một dịch vụ cho mỗi vai trò**. AWS có bộ tương đương (S3, EMR/Databricks-on-AWS, Glue/Redshift, MWAA); GCP cũng vậy (GCS, Dataproc/Databricks, BigQuery, Cloud Composer). Khóa này dùng **Azure Databricks** làm ví dụ đại diện vì Databricks chạy đa-cloud và là chuẩn lakehouse phổ biến.

---

## 2. Databricks là gì — lakehouse platform

### 2.1 Lakehouse: nhắc lại từ Tuần 9

Bạn đã học ở Tuần 9: **lakehouse** = kết hợp **độ rẻ & linh hoạt của data lake** (file trên object storage) với **độ tin cậy & SQL của data warehouse** (ACID, schema, transaction). Chìa khóa là một **table format** (Iceberg ở Tuần 9; **Delta Lake** ở Databricks) đặt một lớp **metadata giao dịch** lên trên các file Parquet trong lake.

**Databricks** là công ty (và nền tảng) **khai sinh ra khái niệm lakehouse** và tạo ra **Delta Lake**. Nền tảng Databricks gói gọn lakehouse thành một sản phẩm managed: bạn không tự dựng Spark + lake + catalog, mà dùng một workspace tích hợp sẵn.

### 2.2 Các thành phần khái niệm bạn cần nắm

```
   ┌──────────────────────── Databricks Workspace ────────────────────────┐
   │                                                                       │
   │   Notebook  ──viết PySpark/SQL──▶  Cluster (compute)                  │
   │   (code + kết quả + ghi chú)        (Spark được quản lý: driver+worker)│
   │                                          │                            │
   │                                          ▼ đọc/ghi                     │
   │                                   Bảng Delta Lake                      │
   │                                   (file Parquet + log giao dịch)       │
   │                                          │                            │
   │                              quản trị bởi Unity Catalog               │
   │                              (catalog.schema.table, quyền, lineage)    │
   └───────────────────────────────────────────────────────────────────────┘
```

- **Workspace:** môi trường làm việc của bạn/đội — chứa notebook, cluster, dữ liệu, quyền. (Trên Azure, workspace là một **tài nguyên Azure**; trên Free Edition, Databricks tự host workspace cho bạn.)

- **Notebook:** giao diện chính để viết code. Một notebook gồm nhiều **cell**; mỗi cell chạy **Python (PySpark)**, **SQL**, hoặc các ngôn ngữ khác, và **hiển thị kết quả ngay bên dưới** (bảng, biểu đồ). Giống Jupyter, nhưng gắn vào cluster Databricks. Biến `spark` (SparkSession) **có sẵn**, bạn không cần tự tạo.

- **Cluster (compute):** **tập máy chạy Spark** để thực thi code trong notebook. Có hai họ:
  - **Classic compute:** bạn (hoặc admin) tạo cluster bằng các **VM** cụ thể (vd `Standard_DS3_v2`). Trên Azure, **VM này tính tiền theo giờ** — đây là nguồn rủi ro phí chính (Mục 5–6).
  - **Serverless compute:** Databricks tự cấp/co giãn compute "ẩn" sau hậu trường, bạn không chọn VM. **Free Edition chỉ có serverless.**

- **Delta Lake:** **định dạng bảng mặc định** của Databricks (Mục 4). Khi bạn `CREATE TABLE` hay `saveAsTable` mà không nói gì khác, Databricks tạo **bảng Delta**.

- **Unity Catalog (UC):** lớp **quản trị & catalog** thống nhất. Nó cho bạn không gian tên **ba cấp**: `catalog.schema.table` (vd `workspace.default.orders`) — tương tự `database.schema.table` trong Postgres nhưng ở quy mô lakehouse, kèm **quyền truy cập**, **lineage** (dữ liệu đi từ đâu tới đâu), **audit**. Cả Free Edition lẫn Azure Databricks hiện đại đều bật UC.

> **Liên hệ những gì bạn biết:**
> - **Notebook ≈ Jupyter** gắn cụm Spark; **cluster ≈ cụm Spark standalone** bạn dựng ở Tuần 5 (chỉ khác: Databricks dựng hộ).
> - **`catalog.schema.table` của UC ≈ `database.schema.table`** bạn dùng trong SQL (Tuần 3) và trong **JDBC catalog của Iceberg** (Tuần 9, `lakehouse.db.orders`).
> - **Delta ≈ Iceberg** — cùng vai trò table format (Mục 4).

### 2.3 Vì sao học Databricks (định vị nghề nghiệp)

- **Chuẩn lakehouse phổ biến:** Databricks (cùng Snowflake) là một trong các nền tảng dữ liệu được tuyển dụng nhiều nhất; **Delta Lake** là một trong ba table format lớn (cùng Iceberg, Hudi).
- **Đa-cloud:** Databricks chạy trên Azure, AWS, GCP — học một lần, dùng nhiều nơi. "Azure Databricks" chỉ là Databricks **đóng gói thành dịch vụ first-party của Azure**.
- **PySpark chuyển thẳng:** kỹ năng Spark bạn xây ở Tháng 2 **dùng nguyên** trong notebook Databricks — không phải học lại.

---

## 3. Ba thứ "Databricks miễn phí" — PHÂN BIỆT cho đúng (cực kỳ quan trọng về chi phí)

Đây là chỗ **rất dễ nhầm và nhầm thì tốn tiền**. Có ba thứ tên na ná nhau:

| # | Tên | Bản chất | Có cần thẻ? | Có tính phí? | Host ở đâu |
|---|---|---|---|---|---|
| **1** | **Databricks Free Edition** (ra mắt 6/2025) | Bản **miễn phí thật**, dành cho học/thử nghiệm | **KHÔNG** | **Không bao giờ** (giới hạn theo hạn ngạch fair-use) | **Databricks tự host** (KHÔNG phải Azure) |
| **2** | **Azure Databricks 14-day Trial (tier)** | Tier giá khi tạo workspace Azure, **miễn DBU 14 ngày** | **CÓ** (thẻ của tài khoản Azure) | **CÓ** — **VM vẫn tính tiền** (chỉ DBU được miễn) | **Azure** (trong subscription của bạn) |
| **3** | **Community Edition** | Bản miễn phí **cũ**, **đã ngừng/thay thế năm 2025** | (lịch sử) | — | (đã ngừng — chuyển sang Free Edition) |

**Ba điều phải khắc cốt ghi tâm:**

1. **Free Edition (1) là đường $0 thật.** Không thẻ, không hóa đơn, không hết hạn (tài khoản để lâu không dùng có thể bị vô hiệu hóa). **Đây là đường CHÍNH của khóa để học Databricks/Spark/Delta.** Đánh đổi: **chỉ có serverless** (không tự chọn VM), **giới hạn hạn ngạch** (vượt → compute tạm dừng tới hết ngày, dữ liệu giữ nguyên), **không R/Scala**, **chỉ dùng phi thương mại**, **không SLA**.

2. **"Azure Databricks Trial" (2) KHÔNG miễn phí.** Cụm từ "14-day free trial" của Azure Databricks **chỉ miễn phần DBU** trong 14 ngày — **các VM Azure phía dưới vẫn tính tiền vào subscription của bạn**. (Tài liệu Microsoft và phản hồi người dùng thực tế: có người đốt ~$50 trong 10 ngày của "free trial" chỉ vì VM/đĩa chạy.) 🔴

3. **Community Edition (3) đã chết** — nếu bạn thấy tutorial cũ nói "đăng ký Community Edition", **bỏ qua**, dùng Free Edition.

> **Quyết định của khóa:** **Free Edition cho phần lớn hands-on (Lab Phần A)**; chỉ làm **Azure Databricks thật một lần ngắn, có guardrails đầy đủ (Lab Phần B, tùy chọn)** để trải nghiệm cloud-portal/ADLS thật. Free Edition dạy ~95% kỹ năng (Spark, Delta, SQL, notebook, Unity Catalog) với **rủi ro phí = 0**.

---

## 4. Delta Lake & time-travel — liên hệ Iceberg (Tuần 9)

Databricks là **Delta-native**. Vì bạn đã hiểu Iceberg ở Tuần 9, cách nhanh nhất để nắm Delta là **so sánh trực tiếp** — vì chúng giải cùng một bài toán.

### 4.1 Delta Lake là gì

**Delta Lake** = một **table format** mã nguồn mở: đặt một **transaction log** (thư mục `_delta_log/`) lên trên các file **Parquet**. Nhờ log này, một "thư mục file" trên lake trở thành một **bảng có giao dịch**:

- **ACID transaction:** ghi hoặc thành công trọn vẹn, hoặc không gì cả — không có trạng thái nửa vời.
- **Time-travel:** mỗi lần ghi tạo một **version** mới; bạn đọc lại được **version cũ** bất kỳ.
- **Schema enforcement & evolution:** chặn ghi sai schema; thêm cột có kiểm soát.
- **MERGE / UPSERT, DELETE, UPDATE:** sửa dữ liệu tại chỗ (data lake thường chỉ append-only — Delta gỡ giới hạn đó).

Đây **đúng** là bộ tính năng bạn đã thấy ở Iceberg. Khác biệt chính: **cú pháp** và **cơ chế phiên bản** (Delta đánh số **version** tăng dần `0,1,2,…`; Iceberg dùng **snapshot-id**).

### 4.2 Bảng so sánh Delta ↔ Iceberg (cùng họ ý tưởng)

| Khái niệm lakehouse | **Iceberg** (Tuần 9, `iceberg_test.py`) | **Delta Lake** (Databricks, tuần này) |
|---|---|---|
| Tạo bảng | `CREATE TABLE … USING iceberg` | `CREATE TABLE … USING DELTA` (hoặc mặc định) / `df.write.saveAsTable(...)` |
| Đơn vị "phiên bản" | **snapshot** (mỗi commit một `snapshot_id`) | **version** (số nguyên tăng dần: 0, 1, 2…) |
| Xem lịch sử | `SELECT * FROM tbl.snapshots` | `DESCRIBE HISTORY tbl` / `DeltaTable.forName(spark, "tbl").history()` |
| Time-travel (SQL) | `… FOR SYSTEM_VERSION AS OF <snapshot_id>` | `SELECT * FROM tbl VERSION AS OF 0` / `TIMESTAMP AS OF '…'` |
| Time-travel (Python) | `spark.read.option("snapshot-id", id).load("tbl")` | `spark.read.option("versionAsOf", 0).table("tbl")` / `.option("timestampAsOf", "…")` |
| Upsert | `MERGE INTO … WHEN MATCHED … WHEN NOT MATCHED …` | `MERGE INTO …` (cú pháp gần như y hệt) |
| Schema evolution | `ALTER TABLE … ADD COLUMNS (…)` | `ALTER TABLE … ADD COLUMNS (…)` |

> **🔗 Liên hệ trực tiếp Tuần 9:** ở `iceberg_test.py` bạn đã (1) `INSERT` → đếm 3 dòng, (2) `MERGE` upsert → 4 dòng, (3) đọc **snapshot đầu tiên** thấy lại 3 dòng (trước MERGE). Tuần này bạn làm **đúng kịch bản đó bằng Delta**: ghi version 0 → cập nhật/ghi đè tạo version 1 → đọc `VERSION AS OF 0` thấy lại dữ liệu cũ. **Cùng tư duy "bảng có lịch sử", chỉ đổi tên cơ chế (snapshot → version) và cú pháp.**

### 4.3 Time-travel để làm gì (thực tế DE)

- **Khôi phục sự cố:** ai đó `overwrite` nhầm bảng → đọc lại version trước, ghi đè lại. (Như "undo" cho dữ liệu.)
- **Tái lập / audit:** "báo cáo tháng trước tính trên dữ liệu nào?" → đọc đúng version/timestamp đó.
- **So sánh trước–sau:** debug một job bằng cách so version `N-1` với `N`.

> **Lưu ý managed table & ghi đè:** trong Lab Phần A bạn sẽ tạo **managed table** trong Unity Catalog (`workspace.default.<tên>`) — Databricks tự quản lý cả file lẫn vị trí lưu. Mỗi `overwrite`/`update`/`merge` tạo **một version mới**; bạn dùng `DESCRIBE HISTORY` để thấy danh sách version rồi `VERSION AS OF` để quay lại. (Lưu ý: Delta dọn file cũ theo lịch `VACUUM`/retention; trong phạm vi lab ngắn, các version gần đây luôn truy cập được.)

---

## 5. Azure Databricks thật — workspace, cluster, ADLS Gen2, và CÁI BẪY CHI PHÍ

> ⚠️ **Đọc kèm cảnh báo đầu bài.** Mục này mô tả đường **Azure thật** ở mức **khái niệm + quy trình** để bạn hiểu bức tranh cloud. Việc *thực sự bật* nó là **tùy chọn, có phí**, và chỉ làm khi đã đọc kỹ **Mục 6 (COST-SAFETY)**. Các bước thao tác chi tiết nằm ở **Lab Phần B**.

### 5.1 Azure free account: bạn được gì, và mất gì khi hết

| Mục | Chi tiết (theo tài liệu Microsoft) |
|---|---|
| Tín dụng | **$200 USD trong 30 ngày đầu** (hết hạn → mất phần chưa dùng). |
| Dịch vụ free 12 tháng | ~25 dịch vụ phổ biến free 12 tháng (định mức theo tháng, không dồn). |
| Đăng ký cần | Số điện thoại + **thẻ tín dụng/ghi nợ (không trả trước)** + tài khoản Microsoft/GitHub. **Thẻ chỉ bị GIỮ CHỖ xác minh, KHÔNG bị trừ** lúc đăng ký. |
| Khi hết credit / hết 30 ngày | **Subscription + dịch vụ bị VÔ HIỆU HÓA, KHÔNG tự trừ tiền.** Muốn dùng tiếp **phải tự nâng cấp** lên pay-as-you-go. |
| Lưới an toàn mặc định | **Spending limit = $200, BẬT sẵn.** Khi mức dùng chạm hạn mức, dịch vụ bị **vô hiệu hóa hết kỳ thanh toán** (VM bị dừng & giải phóng; dữ liệu storage còn ở chế độ chỉ-đọc). Bạn **không thể nâng** hạn mức này; chỉ có thể **bỏ** nó (= nâng cấp pay-as-you-go). |

→ Trên **tài khoản free nguyên bản**, bạn được **bảo vệ hai lớp**: (a) hết credit thì **vô hiệu hóa, không auto-charge**; (b) **spending limit $200 bật sẵn**. Nghe rất an toàn — **nhưng** điều tiếp theo phá vỡ lớp bảo vệ đó.

### 5.2 🔴 CÁI BẪY LỚN: Free-Trial KHÔNG chạy được classic cluster

Đây là điểm mấu chốt khiến **Azure Databricks không hề "an toàn miễn phí"** như tưởng:

- Subscription **Free-Trial** (gói $200) có **quota vCPU = 0** cho việc tạo VM cụm, **và không xin tăng quota được**.
- Tài liệu Microsoft nói rõ: để chạy một **classic Databricks cluster**, bạn **phải**: (1) **nâng cấp subscription lên pay-as-you-go**, (2) **bỏ spending limit**, (3) **xin tăng quota vCPU** ở vùng của bạn.
- **Hệ quả tiền bạc:** ngay khi bạn **nâng cấp pay-as-you-go + bỏ spending limit**, **lưới an toàn $200 BIẾN MẤT** — từ đó Azure **sẽ tính phí thật** cho mọi thứ vượt credit còn lại. Budget alert (Mục 6) lúc này là **cảnh báo tự động duy nhất** của bạn, **và budget chỉ báo, KHÔNG tự tắt tài nguyên**.

> **Vì sao đây là cốt lõi của tuần:** "Làm Azure Databricks thật" ⇒ buộc nâng cấp ⇒ **mất lưới an toàn** ⇒ một cụm để quên có thể tạo hóa đơn thật. Đó là lý do khóa **mặc định Free Edition** và coi Azure thật là **tùy chọn nâng cao có guardrails**. Nếu bạn không thoải mái với rủi ro này → **đừng nâng cấp; làm Lab Phần A là đủ.**

### 5.3 Chi phí Azure Databricks: hai dòng tiền (VM + DBU)

Azure Databricks **không có free tier**. Mỗi cụm đang chạy tính **hai khoản riêng**:

```
   Tổng $/giờ  =  (VM Azure $/giờ)   +   (DBU/giờ của VM đó  ×  $/DBU theo tier+workload)
                  └ Azure tính ┘          └────────── Databricks tính ──────────┘
```

Cấu hình **rẻ nhất để học** (interactive notebook):
- **Single Node** (chỉ driver, **0 worker**).
- VM nhỏ nhất phổ thông: **`Standard_DS3_v2`** (4 vCPU, 14 GiB).
- **Auto-terminate sau 10–20 phút** (mặc định là 120 phút — **phải hạ xuống!**).
- **Photon TẮT** (Photon làm tăng DBU/giờ).

🔴 **Ước lượng chi phí (KHÔNG phải báo giá — tự kiểm tra Pricing Calculator):**

```
   DBU : 0.75 DBU/giờ × ~$0.55/DBU (All-Purpose, Premium)  ≈ $0.41/giờ   🔴
   VM  : Standard_DS3_v2 Linux on-demand                   ≈ $0.29/giờ   🔴
   ────────────────────────────────────────────────────────────────────
   Single-node all-purpose  ≈  ~$0.70/giờ                                🔴 (ước lượng)
```

- **~$0.70/giờ ⇒ $200 credit kéo ~280 giờ** nếu **auto-terminate + xóa đúng cách**. Nhưng **một cụm để quên qua đêm ≈ $17/đêm** 🔴.
- **Mọi con số trên thay đổi theo vùng & thời điểm.** Ghim một vùng (vd East US / West US 2), mở **Azure Pricing Calculator**, **tự xác nhận trước khi bật**. Coi $0.70/giờ là số để *lập kế hoạch*, **không phải cam kết**.

### 5.4 ADLS Gen2 & URI `abfss://`

Trên Azure, "MinIO của bạn" là **Azure Data Lake Storage Gen2 (ADLS Gen2)** = Azure Blob Storage **bật hierarchical namespace** (cho phép thư mục thật, hợp với phân tích). Notebook Databricks đọc/ghi nó qua scheme **`abfss://`**:

```
   abfss://<container>@<storage-account>.dfs.core.windows.net/<đường-dẫn>
```

So sánh với local: ở Tuần 9 bạn ghi `s3a://warehouse/iceberg`; trên Azure cùng vai trò là `abfss://lake@<storage>.dfs.core.windows.net/...`. **Cùng ý niệm object store, khác scheme + cách xác thực.**

Cách kết nối **khuyến nghị** (production-grade) là qua **Unity Catalog external location** dùng **Access Connector + managed identity** (không nhúng khóa vào code) — chi tiết ở Lab Phần B. (Có cách "nhanh & bẩn": nhét **account access key** vào Spark config rồi đọc `abfss://…` thẳng — **chỉ dùng cho lab vứt-đi**, vì đó là khóa toàn-quyền.)

> **Vì sao Lab Phần A (Free Edition) KHÔNG dùng `abfss://`/CSV của khóa:** Free Edition là **serverless + truy cập internet ra ngoài bị giới hạn** (chỉ vài domain tin cậy) → **không** đọc được MinIO/Postgres local của bạn, cũng không phải nơi để dựng ADLS. Vì vậy Phần A dùng **dữ liệu tạo trực tiếp trong notebook** (`spark.createDataFrame`) và ghi **managed table trong Unity Catalog**. `abfss://` + CSV chỉ thuộc **đường Azure (Phần B)**.

---

## 6. 🔴🔴 COST-SAFETY CHECKLIST — PHẦN QUAN TRỌNG NHẤT 🔴🔴

> Đây là **deliverable cốt lõi** của tuần. Đọc kỹ **trước khi** bật bất cứ thứ gì trên Azure. Rủi ro lớn nhất: **nâng cấp pay-as-you-go (bắt buộc để chạy classic cluster) rồi để quên một cụm/VM đang chạy.** Một khi đã nâng cấp, **lưới an toàn $200 đã mất.**

### 6.1 TRƯỚC KHI bắt đầu (mọi đường)

- [ ] **Đăng ký Azure free account** — vào *Cost Management + Billing → subscription của bạn*, xác nhận thấy **$200 credit** và **spending limit = $200**. Trên tài khoản free mới, bạn được **bảo vệ hai lớp** (không auto-charge + spending limit).
- [ ] **Đặt Budget + cost alerts** (chỉ cảnh báo, nhưng bắt buộc): *Cost Management → Budgets → Add*. Scope = subscription. Số tiền = vd **$50**. Thêm ngưỡng cảnh báo **50% / 80% / 100%** (dùng cả *Forecasted* + *Actual*), gửi email cho chính bạn. ⚠️ **Budget KHÔNG tự tắt tài nguyên — chỉ báo.**
- [ ] **Chọn đường đi.** Để học **rủi ro $0** → **dùng Databricks Free Edition (Lab Phần A) và KHÔNG nâng cấp.** Chỉ nâng cấp pay-as-you-go nếu bạn **cố ý** muốn trải nghiệm Azure Databricks thật (classic cluster / ADLS).

### 6.2 NẾU bạn nâng cấp pay-as-you-go để chạy Azure Databricks thật (Lab Phần B)

- [ ] **Hiểu đánh đổi:** nâng cấp **bỏ spending limit $200** và **mở khả năng tính phí** vượt credit còn lại. Budget alert giờ là cảnh báo tự động duy nhất. **Giữ mức dùng cực nhỏ.**
- [ ] **Auto-terminate BẬT, đặt 10–20 phút.** Tuyệt đối **không** để mặc định 120 phút.
- [ ] **Single Node + VM nhỏ nhất + Photon TẮT + 0 worker.**
- [ ] **Bấm Terminate cụm NGAY khi xong** (đừng chỉ đóng tab trình duyệt — cụm vẫn chạy!). Cụm ở trạng thái *Terminated* thì **$0 compute**; nguy hiểm là quên một cụm đang *Running*.
- [ ] **Kiểm tra MANAGED resource group** tìm VM còn sót: tạo workspace sẽ sinh một **managed resource group** (tên kiểu `databricks-rg-<workspace>-<hash>`) chứa **VM cụm, managed disk, NSG, và một storage account DBFS**. Sau khi Terminate, vào portal xác nhận **không VM nào còn *Running*** trong đó.

### 6.3 KHI XONG — TEARDOWN (làm ĐỦ tất cả, đây là phần dễ quên nhất)

- [ ] **Terminate mọi cluster / SQL warehouse.**
- [ ] **Xóa Databricks workspace.** Xóa workspace dọn ngay **VM/disk/networking** trong managed RG. ⚠️ **Storage account DBFS và Access Connector có thể bị GIỮ LẠI** nếu không force-delete → sau đó **mở managed RG, xác nhận nó rỗng; xóa tay storage account / access connector còn sót.** (CLI: `az databricks workspace delete --resource-group <rg> --name <ws> --force-deletion`.)
- [ ] **Xóa resource group của bạn** — RG chứa workspace, **và** mọi **ADLS Gen2 storage account** bạn tạo (storage để không vẫn tính vài cent/GB-tháng, dữ liệu tích lại thì cộng dồn).
- [ ] **Xác minh bằng Cost Management → Cost analysis** rằng chi phí ngày đã tụt về ~$0 trong 1–2 ngày tới (dữ liệu chi phí Azure trễ ~8–24h).
- [ ] **Nếu dừng hẳn:** cân nhắc **giữ spending limit BẬT** (đừng bỏ), hoặc **hủy subscription** nếu không dùng Azure nữa.

### 6.4 Thói quen tránh hóa đơn bất ngờ

- **Không bao giờ** để cụm/warehouse chạy qua đêm (~$17/đêm cho single node nhỏ 🔴).
- **Storage (ADLS Gen2, DBFS) vẫn tính tiền dù tắt hết cụm** → xóa khi xong.
- Giữ **một vùng**; đặt storage + workspace **cùng vùng** để tránh phí egress.
- **Mở lại Cost analysis ở đầu mỗi buổi học** để bắt sớm bất thường.

> **Tư duy DE về chi phí (FinOps sơ khởi):** trên cloud, **chi phí là một thuộc tính của thiết kế**, như đúng đắn và hiệu năng. Một DE giỏi không chỉ hỏi "job có chạy đúng không?" mà còn "nó tốn bao nhiêu, và tắt được khi không dùng không?". **Auto-terminate, single-node-cho-học, và teardown sau khi xong** là ba thói quen rẻ tiền cứu bạn khỏi hóa đơn 4 chữ số.

---

## 📚 Ánh xạ nguồn (Source mapping) — Tuần 11

> 🔴 **BỔ SUNG HOÀN TOÀN.** Hai cuốn sách nguồn **không** dạy Azure/Databricks. **Cuốn 2 — Chương 8** chỉ **liệt kê managed services theo danh sách** (tr.593) mà không dạy thao tác cloud cụ thể. Toàn bộ nội dung tuần này được dựng **theo tài liệu chính chủ Microsoft Learn + Databricks docs (đã research kỹ)**, bám sát file research `research/2026-06-04_azure-databricks-dbt_research.md` (Phần A).
>
> **Vì sao bổ sung Azure Databricks?**
> - **Yêu cầu thị trường:** tin tuyển dụng junior DE 2025–2026 đòi **cloud + một lakehouse platform**; Databricks là lựa chọn phổ biến, đa-cloud.
> - **Nối tiếp tự nhiên:** tuần này **đưa stack local của khóa lên cloud** — MinIO→ADLS Gen2, Spark→Databricks, Iceberg→Delta — nên kỹ năng Tháng 2–3 **chuyển thẳng**.
> - **Trung thực về chi phí:** sách không cảnh báo chi phí cloud; phần giá trị nhất ta bổ sung là **COST-SAFETY CHECKLIST** — kỹ năng "làm cloud mà không cháy túi" mà người mới hay thiếu.
>
> **Phạm vi tuần này CHỈ là Azure Databricks + Delta + cost-safety.** Phần **dbt** (cũng có trong file research, Phần B) thuộc **Tuần 12 (Data Quality/Governance + dbt)** — **không** dạy ở đây để tránh trùng lặp.

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| Cloud Data Engineering | Kỹ thuật dữ liệu trên nền tảng đám mây |
| Managed service | Dịch vụ được quản lý (nhà cung cấp lo cài/vá/co giãn) |
| Self-managed / IaaS | Tự vận hành (tự cài & trông hạ tầng) |
| PaaS / SaaS | Nền tảng / phần mềm dạng dịch vụ |
| Databricks | Nền tảng lakehouse (đa-cloud) — khai sinh Delta Lake |
| Lakehouse | Kiến trúc kết hợp data lake + warehouse |
| Workspace | Môi trường làm việc Databricks (notebook, cluster, dữ liệu, quyền) |
| Notebook | Giao diện code theo cell (PySpark/SQL), hiện kết quả ngay |
| Cluster / compute | Tập máy chạy Spark thực thi code notebook |
| Classic compute | Cụm dùng VM cụ thể bạn chọn (VM tính tiền trên Azure) |
| Serverless compute | Compute tự cấp/co giãn ẩn (Free Edition chỉ có loại này) |
| DBU (Databricks Unit) | Đơn vị đo mức dùng Databricks để tính tiền (tách khỏi tiền VM) |
| Delta Lake | Table format mặc định của Databricks (Parquet + transaction log) |
| Version (Delta) | Phiên bản bảng Delta (số nguyên tăng dần) — để time-travel |
| Time travel | Đọc lại phiên bản/thời điểm cũ của bảng |
| `VERSION AS OF` / `versionAsOf` | Cú pháp đọc bảng Delta ở một version cụ thể |
| `DESCRIBE HISTORY` | Lệnh xem lịch sử version của bảng Delta |
| Unity Catalog (UC) | Lớp quản trị/catalog 3 cấp `catalog.schema.table` + quyền + lineage |
| Managed table | Bảng do Databricks quản lý cả dữ liệu lẫn vị trí lưu |
| Databricks Free Edition | Bản miễn phí thật (2025), không thẻ, serverless — đường $0 của khóa |
| 14-day Trial (Azure DBX) | Tier miễn **DBU** 14 ngày — **VM vẫn tính tiền** (KHÔNG miễn phí) |
| Community Edition | Bản miễn phí cũ, **đã ngừng/thay bằng Free Edition (2025)** |
| ADLS Gen2 | Azure Data Lake Storage Gen2 = Blob + hierarchical namespace |
| `abfss://` | Scheme URI truy cập ADLS Gen2 từ Spark/Databricks |
| Access Connector + managed identity | Cách xác thực ADLS qua UC không nhúng khóa |
| Resource group (RG) | Nhóm tài nguyên Azure (đơn vị để tạo/xóa gọn) |
| Managed resource group | RG do Databricks tự tạo, chứa VM/disk/NSG/DBFS của workspace |
| Spending limit | Hạn mức chi tiêu ($200 trên free account; bỏ = nâng pay-as-you-go) |
| Pay-as-you-go (PAYG) | Trả theo mức dùng — **bỏ lưới an toàn $200, mở tính phí thật** |
| Budget / cost alert | Ngân sách & cảnh báo chi phí (chỉ **báo**, không tự tắt tài nguyên) |
| Auto-terminate | Tự dừng cụm sau X phút không dùng (đặt 10–20 phút!) |
| Teardown | Dọn/xóa sạch tài nguyên sau khi học |
| Azure Data Factory (ADF) | Dịch vụ orchestration managed của Azure (~vai trò Airflow) |

---

## Tóm tắt

- **Cloud + managed services** gánh phần **vận hành hạ tầng** để DE tập trung vào **logic dữ liệu**; đánh đổi là **phí dịch vụ** và **phải để mắt chi phí**. Stack local của khóa ánh xạ thẳng lên Azure: **MinIO→ADLS Gen2, Spark→Databricks, Iceberg→Delta, Postgres→Azure SQL/Synapse, Airflow→Data Factory.**
- **Databricks** = lakehouse platform: **workspace** chứa **notebook** (viết PySpark/SQL) chạy trên **cluster**; dữ liệu lưu thành **bảng Delta**; quản trị bởi **Unity Catalog** (`catalog.schema.table`). PySpark từ Tháng 2 **dùng nguyên**.
- **Ba "Databricks miễn phí" khác nhau:** **Free Edition** (miễn phí thật, không thẻ, serverless — **đường chính $0**) ≠ **Azure 14-day Trial** (chỉ miễn DBU, **VM vẫn tính tiền**) ≠ **Community Edition** (đã ngừng).
- **Delta ↔ Iceberg** cùng họ ý tưởng (ACID, time-travel, MERGE, schema evolution); Delta dùng **version** (0,1,2…) thay cho **snapshot-id** của Iceberg. Time-travel: `VERSION AS OF` / `versionAsOf`, lịch sử bằng `DESCRIBE HISTORY`.
- **Azure Databricks thật KHÔNG free:** tính **VM + DBU**; cấu hình rẻ = **single-node, VM nhỏ, auto-terminate 10–20 phút, Photon tắt** (~$0.70/giờ 🔴 ước lượng). **Cái bẫy:** subscription Free-Trial **không chạy được classic cluster** ⇒ phải **nâng pay-as-you-go + bỏ spending limit** ⇒ **mất lưới an toàn $200, mở tính phí thật**.
- **COST-SAFETY (quan trọng nhất):** budget + cost alert → auto-terminate → single-node VM nhỏ → **teardown: xóa cluster → workspace → resource group** → **kiểm managed RG còn sót storage/connector** → theo dõi Cost analysis. **Budget chỉ báo, không tự tắt.** Không thoải mái với rủi ro → **chỉ làm Free Edition là đủ.**

## Tự kiểm tra

1. Nêu **3** việc mà **managed service (Azure Databricks)** lo hộ bạn so với **tự cài Spark lên VM**. Đánh đổi của managed service là gì (về tiền và về kiểm soát)?
2. Điền bảng ánh xạ local→Azure cho 5 vai trò: object storage, compute Spark, table format, warehouse, orchestration. Với mỗi cái, một câu vì sao "kỹ năng không phí" khi chuyển.
3. Liệt kê các thành phần khái niệm của Databricks (workspace, notebook, cluster, Delta, Unity Catalog) và một câu mô tả mỗi cái. `catalog.schema.table` của UC tương ứng khái niệm nào bạn đã học ở SQL/Iceberg?
4. **Phân biệt ba thứ "Databricks miễn phí".** Cái nào **thật sự $0 và không cần thẻ**? Cái nào **vẫn tính tiền VM** dù mang chữ "free trial"? Cái nào **đã ngừng**?
5. So sánh **Delta** và **Iceberg**: đơn vị phiên bản của mỗi cái là gì? Viết cú pháp time-travel (cả SQL lẫn Python) cho cả hai. Liên hệ với kịch bản `iceberg_test.py` ở Tuần 9 (INSERT→MERGE→đọc snapshot cũ).
6. Vì sao **Lab Phần A (Free Edition) KHÔNG** dùng `abfss://` + CSV của khóa mà dùng `spark.createDataFrame` + managed table? (Gợi ý: serverless + giới hạn internet ra ngoài.)
7. Giải thích **"cái bẫy chi phí"** của Azure Databricks: vì sao subscription Free-Trial **không chạy được classic cluster**, và việc khắc phục (nâng pay-as-you-go + bỏ spending limit) **mở ra rủi ro gì**?
8. Cấu hình cluster **rẻ nhất để học** gồm những lựa chọn nào (4 điểm)? Vì sao **auto-terminate** quan trọng đến vậy? Một cụm để quên qua đêm tốn khoảng bao nhiêu (và vì sao con số này phải gắn cờ 🔴)?
9. Liệt kê các bước **teardown** sau khi học Azure Databricks. Vì sao **xóa workspace là chưa đủ** — còn phải kiểm tra gì trong **managed resource group**? **Budget alert** có tự tắt tài nguyên giúp bạn không?
10. Đúng/Sai và giải thích: *"Giáo án mô tả lab Databricks rõ ràng nên sau khi tôi chạy notebook, kết quả chắc chắn khớp số 95 dòng / 29.614.586.702.600 VND."* (Gợi ý: số đó là kết quả **local của Tuần 7**; tuần này chưa chạy ở đâu cả, và lab Phần A dùng **dữ liệu bạn tự tạo**.)
