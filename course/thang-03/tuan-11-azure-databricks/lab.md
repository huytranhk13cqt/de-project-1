# Lab Tuần 11 — Databricks (Free Edition an toàn $0) + tùy chọn Azure thật

> Đi kèm `giao-an.md`. Bạn sẽ làm **hai phần**:
> - **Phần A (BẮT BUỘC, an toàn $0 — Databricks Free Edition):** tạo tài khoản → mở notebook → chạy **PySpark** → tạo **bảng Delta** (managed table, Unity Catalog) → **đọc/ghi** → **time-travel** (`VERSION AS OF`) → **liên hệ Iceberg Tuần 9**.
> - **Phần B (TÙY CHỌN, CÓ PHÍ — Azure Databricks thật):** theo **COST-SAFETY CHECKLIST**, tạo **workspace** + **cluster single-node auto-terminate VM nhỏ** + **ADLS Gen2**, chạy **một** notebook, **rồi XÓA SẠCH tài nguyên** và kiểm tra "không còn gì chạy".
>
> ### ⚠️ Trạng thái kiểm chứng & Cảnh báo chi phí — ĐỌC TRƯỚC khi làm
> - **CHƯA chạy tại nơi biên soạn — kể cả Phần A.** Đây là dịch vụ cloud cần **tài khoản của chính bạn**; máy biên soạn không tạo tài khoản cloud. Mọi bước dựng **theo tài liệu chính chủ Microsoft Learn / Databricks docs (đã research)**, viết theo hướng **"bạn tự đăng ký rồi tự chạy, tự quan sát."** Đừng coi "có kết quả" là điều hiển nhiên — **quan sát thật và ghi lại**.
> - **KHÔNG có "số vàng" mang từ tuần trước sang.** Số **95 dòng / 29.614.586.702.600 VND** là kết quả **Spark+Postgres local của Tuần 7**, KHÔNG phải kết quả lab này. Self-check Phần A dựa trên **dữ liệu bạn tự tạo trong notebook** → **tính được trước bằng tay** (ta sẽ chỉ rõ con số kỳ vọng và *vì sao* nó đúng).
> - **⚠️⚠️ Phần B TÍNH PHÍ TIỀN THẬT.** Azure Databricks không có gói free. Một cụm để quên qua đêm có thể đốt vài chục đô (🔴 ước lượng). **Chỉ làm Phần B nếu bạn chấp nhận rủi ro và tuân thủ TUYỆT ĐỐI COST-SAFETY CHECKLIST.** Mọi con số $/giờ là **ước lượng** — tự kiểm Azure Pricing Calculator. **Phần B kết thúc bắt buộc bằng XÓA SẠCH tài nguyên (Bước B5).**
> - **👉 Chỉ cần Phần A là đạt 100% mục tiêu học Databricks/Spark/Delta.** Phần B hoàn toàn tùy chọn.

## Mục tiêu lab

1. **(A)** Tạo tài khoản **Databricks Free Edition**, mở notebook, chạy PySpark.
2. **(A)** Tạo **bảng Delta** managed (Unity Catalog `workspace.default.*`), **ghi & đọc lại**.
3. **(A)** Tạo lịch sử version (ghi đè/cập nhật) và **time-travel** bằng `VERSION AS OF` / `versionAsOf` + `DESCRIBE HISTORY`; **so với snapshot của Iceberg (Tuần 9)**.
4. **(B, tùy chọn)** Theo COST-SAFETY: tạo workspace + cluster nhỏ auto-terminate + ADLS Gen2, chạy 1 notebook `abfss://`.
5. **(B, tùy chọn)** **Teardown** đúng cách & **kiểm tra không còn tài nguyên nào chạy**.

**Ước lượng thời gian**: ~7h (Phần A ~3h30; Phần B ~3h nếu làm — xem bảng cuối).

---

# PHẦN A — Databricks Free Edition (BẮT BUỘC, an toàn $0)

> Không cần thẻ tín dụng. Không hóa đơn. Đây là nơi bạn học chính Databricks/Spark/Delta với **rủi ro phí = 0**.

## Bước A0 — Tạo tài khoản & mở notebook

### A0.1 Đăng ký Free Edition

1. Mở trang đăng ký **Databricks Free Edition** (tìm "Databricks Free Edition sign up" → trang `login.databricks.com` của Databricks; **lưu ý: KHÔNG phải** trang Azure portal — Free Edition do Databricks tự host).
2. Đăng ký bằng **Google / Microsoft / email (OTP)**. **Không** bị hỏi thẻ tín dụng.
3. Databricks tự tạo cho bạn một **workspace serverless** + một **Unity Catalog metastore**. Đợi tới khi vào được giao diện workspace.

> 🔎 **Self-check A0.1:** bạn vào được workspace Databricks (thanh bên trái có **Workspace / Catalog / Compute / SQL...**). **Không** thấy mục thanh toán/billing nào yêu cầu thẻ. Nếu trang đòi thẻ tín dụng → bạn đang ở nhầm luồng (Azure Databricks / trial trả phí), **thoát ra** và quay lại đúng trang Free Edition.

### A0.2 Tạo notebook & gắn compute

1. Thanh bên trái → **Workspace** → khu vực của bạn → **Create → Notebook** (hoặc nút **+ New → Notebook**).
2. Đặt tên, vd `tuan11_delta_freeedition`. **Ngôn ngữ mặc định: Python.**
3. **Compute:** Free Edition chỉ có **serverless** — notebook thường **tự gắn** serverless compute. Nếu có ô chọn compute ở góc trên, chọn serverless đang có sẵn. (Bạn **không** tạo cluster VM ở đây — đó là đặc điểm an toàn của Free Edition.)

> 🔎 **Self-check A0.2:** chạy thử **cell đầu tiên** để xác nhận Spark sống. Gõ vào cell rồi bấm **Run** (Shift+Enter):
> ```python
> print("Spark version:", spark.version)   # biến `spark` có sẵn, không cần tự tạo SparkSession
> ```
> Kỳ vọng: in ra một chuỗi version (vd `3.x.x` / runtime tương ứng). **Quan sát thật con số máy bạn in ra** — ghi lại. (Không cam kết con số cụ thể vì phụ thuộc runtime hiện hành.)

---

## Bước A1 — Tạo dữ liệu & ghi bảng Delta (managed table, Unity Catalog)

> **Vì sao tạo dữ liệu trong notebook (không dùng CSV/MinIO của khóa):** Free Edition **serverless + giới hạn internet ra ngoài** → không với tới MinIO/Postgres local. Ta tạo **vài dòng inline** **mô phỏng bảng `orders`** quen thuộc của khóa, để kết quả **tính được bằng tay** (self-check trung thực). Ghi vào **managed table** `workspace.default.*` (catalog `workspace`, schema `default` là mặc định của workspace UC).

### A1.1 Tạo DataFrame `orders` (5 dòng, có chủ đích)

Cell mới:

```python
from pyspark.sql import functions as F

# 5 đơn hàng mô phỏng (mô hình quen thuộc của khóa: order_id, customer, amount, status).
# CỐ Ý có 3 đơn 'completed' để self-check tính được bằng tay.
data = [
    (1, "alice", 100.0, "completed"),
    (2, "bob",    50.0, "completed"),
    (3, "carol", 220.0, "cancelled"),   # KHÔNG completed
    (4, "dave",  300.0, "completed"),
    (5, "erin",   80.0, "returned"),    # KHÔNG completed
]
cols = ["order_id", "customer", "amount", "status"]
orders = spark.createDataFrame(data, cols)
orders.show()
print("Tổng số dòng:", orders.count())
```

> 🔎 **Self-check A1.1 (tính được trước):** `orders.count()` = **5**. Trong đó **3 dòng** `completed` (alice, bob, dave), tổng `amount` của completed = `100 + 50 + 300` = **450.0**. Ghi nhớ hai số **5** và **450.0** — ta đối chiếu suốt Phần A. **Đây là số bạn tự suy ra từ dữ liệu mình tạo, không phải "lời hứa" của lab.**

### A1.2 Ghi thành bảng Delta managed

```python
# Ghi managed table trong Unity Catalog. Mặc định Databricks tạo bảng ĐỊNH DẠNG DELTA.
# Tên 3 cấp: catalog.schema.table  (workspace.default là mặc định của workspace UC).
orders.write.mode("overwrite").saveAsTable("workspace.default.orders_delta")

# Đọc lại từ bảng để xác nhận đã ghi:
spark.read.table("workspace.default.orders_delta").show()
print("Đọc lại, số dòng:", spark.read.table("workspace.default.orders_delta").count())
```

Kiểm tra **bảng là Delta thật** và đây là **version 0** (lần ghi đầu):

```sql
%sql
DESCRIBE HISTORY workspace.default.orders_delta;
```

> 🔎 **Self-check A1.2:**
> - `spark.read.table(...).count()` = **5** (khớp A1.1).
> - `%sql DESCRIBE HISTORY ...` hiện **1 dòng**, cột `version` = **0**, `operation` ~ `WRITE`/`CREATE TABLE AS SELECT` (tên operation tùy runtime — **quan sát thật** giá trị máy bạn hiện).
> - (Tùy chọn) Vào **Catalog** ở thanh bên trái → `workspace → default → orders_delta` → tab **Details** thấy **Format = Delta**.
>
> 💡 `%sql` ở đầu cell = chạy cell đó bằng **SQL** thay vì Python (gọi là *magic command*). Một notebook trộn được Python + SQL theo từng cell.

---

## Bước A2 — Truy vấn Delta bằng SQL & PySpark (hai mặt của một bảng)

Một sức mạnh của lakehouse: cùng một bảng, truy vấn được bằng **SQL** lẫn **DataFrame API**.

### A2.1 SQL

```sql
%sql
SELECT status, count(*) AS so_don, round(sum(amount), 2) AS tong_tien
FROM workspace.default.orders_delta
GROUP BY status
ORDER BY status;
```

### A2.2 PySpark (cùng kết quả)

```python
(spark.read.table("workspace.default.orders_delta")
      .groupBy("status")
      .agg(F.count("*").alias("so_don"),
           F.round(F.sum("amount"), 2).alias("tong_tien"))
      .orderBy("status")
      .show())
```

> 🔎 **Self-check A2 (tính được trước):** cả hai cách phải cho cùng bảng tổng hợp:
> | status | so_don | tong_tien |
> |---|---|---|
> | cancelled | 1 | 220.0 |
> | completed | 3 | **450.0** |
> | returned | 1 | 80.0 |
>
> Dòng `completed` = **3 đơn / 450.0** đúng như A1.1. **Quan sát thật** bảng máy bạn hiện và đối chiếu.

---

## Bước A3 — Time-travel Delta (LIÊN HỆ ICEBERG TUẦN 9)

> Đây là trọng tâm liên hệ Tuần 9. Ở `iceberg_test.py` bạn đã: INSERT (3 dòng) → MERGE upsert (4 dòng) → **đọc lại snapshot đầu** thấy 3 dòng. Giờ làm **đúng kịch bản đó bằng Delta**: tạo version mới rồi **quay về version cũ**.

### A3.1 Tạo version mới bằng cách GHI ĐÈ (overwrite)

Giả sử ta "sửa dữ liệu": cập nhật đơn của `bob` thành `cancelled` và thêm đơn mới `frank`. Cách đơn giản nhất để thấy version: **ghi đè toàn bảng** bằng tập dữ liệu mới.

```python
data_v1 = [
    (1, "alice", 100.0, "completed"),
    (2, "bob",    50.0, "cancelled"),   # ĐỔI: completed -> cancelled
    (3, "carol", 220.0, "cancelled"),
    (4, "dave",  300.0, "completed"),
    (5, "erin",   80.0, "returned"),
    (6, "frank", 130.0, "completed"),   # THÊM đơn mới
]
orders_v1 = spark.createDataFrame(data_v1, cols)

# Ghi đè bảng -> tạo VERSION MỚI (version 1) trong lịch sử Delta
orders_v1.write.mode("overwrite").saveAsTable("workspace.default.orders_delta")

print("Sau ghi đè, số dòng hiện tại:", spark.read.table("workspace.default.orders_delta").count())
```

> 🔎 **Self-check A3.1 (tính được trước):** số dòng hiện tại = **6**. Số đơn `completed` bây giờ = alice, dave, frank = **3** (bob đã rời nhóm completed, frank gia nhập) → tổng completed = `100 + 300 + 130` = **530.0**.

### A3.2 Xem lịch sử version

```sql
%sql
DESCRIBE HISTORY workspace.default.orders_delta;
```

> 🔎 **Self-check A3.2:** giờ có **≥ 2 dòng** lịch sử: `version` = **0** (ghi lần đầu, 5 dòng) và `version` = **1** (ghi đè, 6 dòng). **Ghi lại các số version máy bạn hiện** — ta dùng chúng ở A3.3. (So Iceberg: bảng `.snapshots` của Iceberg cũng liệt kê các commit; chỉ khác Iceberg dùng `snapshot_id` dài, Delta dùng `version` 0,1,2…)

### A3.3 Time-travel: đọc lại VERSION 0 (trước khi ghi đè)

**Cách 1 — SQL `VERSION AS OF`:**

```sql
%sql
SELECT * FROM workspace.default.orders_delta VERSION AS OF 0 ORDER BY order_id;
```

**Cách 2 — PySpark `versionAsOf`:**

```python
v0 = spark.read.option("versionAsOf", 0).table("workspace.default.orders_delta")
print("Đọc VERSION AS OF 0 -> số dòng:", v0.count())
v0.orderBy("order_id").show()

# Đếm completed ở version 0 để so với hiện tại:
print("completed ở v0:", v0.filter(F.col("status") == "completed").count())
```

> 🔎 **Self-check A3.3 (đây là khoảnh khắc "aha"):**
> - `VERSION AS OF 0` trả về **5 dòng** (trạng thái ban đầu A1.1) — **không** phải 6.
> - Ở v0, `bob` vẫn là `completed`; **không** có `frank`. Số completed ở v0 = **3** (alice, bob, dave), tổng `450.0`.
> - Bảng **hiện tại** (mặc định, không AS OF) vẫn **6 dòng** (A3.1). → **Bạn vừa quay ngược thời gian** đọc lại dữ liệu cũ mà bảng hiện tại không đổi.
>
> **🔗 Đối chiếu Iceberg (Tuần 9):** đây chính là `spark.read.format("iceberg").option("snapshot-id", first_snap).load(...)` ra "3 dòng trước MERGE". **Cùng tư duy time-travel, đổi `snapshot-id` → `versionAsOf`.**

### A3.4 (Tùy chọn) Time-travel theo thời gian & dùng DeltaTable API

```python
# Theo timestamp (lấy timestamp một version từ DESCRIBE HISTORY rồi thay vào):
# df_t = spark.read.option("timestampAsOf", "2026-06-04T10:00:00").table("workspace.default.orders_delta")

# Xem lịch sử bằng API Python (tương đương DESCRIBE HISTORY):
from delta.tables import DeltaTable
dt = DeltaTable.forName(spark, "workspace.default.orders_delta")
dt.history().select("version", "timestamp", "operation").show(truncate=False)
```

> 🔎 **Self-check A3.4:** `dt.history()` liệt kê cùng các version như A3.2 (0 và 1). Đây là cách lập trình để **kiểm tra/khôi phục** trong job thật.

---

## Bước A4 — Dọn dẹp Phần A (nhẹ nhàng — Free Edition $0)

Free Edition không tính tiền, nên không bắt buộc xóa. Nhưng dọn cho gọn là thói quen tốt:

```sql
%sql
-- Xóa bảng đã tạo (giải phóng không gian default storage):
DROP TABLE IF EXISTS workspace.default.orders_delta;
```

> Notebook vẫn còn trong Workspace để bạn xem lại. Vì là serverless + $0, **không có cụm VM nào để "quên tắt"** ở Phần A — đây chính là lý do Free Edition an toàn.
>
> ✅ **Tiêu chí Phần A:** đăng ký Free Edition không cần thẻ; chạy được PySpark (in version); tạo **bảng Delta** `workspace.default.orders_delta` (5 dòng); truy vấn bằng cả SQL & PySpark ra `completed = 3 / 450.0`; tạo version 1 (6 dòng); **time-travel `VERSION AS OF 0` ra lại 5 dòng**; nối được khái niệm với snapshot Iceberg Tuần 9.

---

# PHẦN B — Azure Databricks thật (TÙY CHỌN, CÓ PHÍ)

> ⚠️⚠️ **DỪNG LẠI & ĐỌC:** Phần này **tính tiền thật**. Chỉ làm nếu bạn (1) đã đọc **Mục 5–6 của giáo án**, (2) chấp nhận rủi ro phí, (3) cam kết làm **Bước B5 (teardown)** ngay sau khi xong. **Nếu phân vân → bỏ qua Phần B; Phần A đã đủ đạt mục tiêu.** Mọi con số $/giờ là **ước lượng 🔴** — tự kiểm Azure Pricing Calculator.
>
> 📌 Các bước dưới đây **bám sát file research** (`research/2026-06-04_azure-databricks-dbt_research.md`, Phần A) và **tài liệu Microsoft Learn**. **Chưa chạy tại nơi biên soạn** — bạn tự thực hiện trên tài khoản của mình.

## Bước B0 — COST-SAFETY: dựng lưới an toàn TRƯỚC (BẮT BUỘC trước mọi thứ khác)

> Làm **đúng thứ tự**. Đây là phần cứu bạn khỏi hóa đơn bất ngờ.

### B0.1 Tạo Azure free account & xác nhận lưới an toàn

1. Đăng ký Azure free account (cần **thẻ** + số điện thoại; **thẻ chỉ bị giữ chỗ xác minh, không bị trừ** lúc đăng ký).
2. Vào **Cost Management + Billing → subscription của bạn**, xác nhận thấy **$200 credit** và **spending limit = $200** (bật sẵn).

> 🔎 **Self-check B0.1:** thấy đúng "$200 credit" và "spending limit ON". Đây là **hai lớp bảo vệ** ban đầu (không auto-charge + spending limit). Ghi nhớ: bước B1 (tạo cluster) sẽ **buộc bạn nâng cấp** và **phá lớp bảo vệ thứ hai** — cân nhắc kỹ.

### B0.2 Đặt Budget + cost alerts (chỉ cảnh báo, nhưng bắt buộc)

1. **Cost Management → Budgets → Add.** Scope = subscription của bạn.
2. Số tiền = **$50** (hoặc thấp hơn). Thêm **alert ở 50% / 80% / 100%** (dùng cả *Forecasted* và *Actual*), gửi email cho **chính bạn**.

> ⚠️ **Budget KHÔNG tự tắt tài nguyên — chỉ gửi email.** Nó là chuông báo, không phải cầu dao. Cầu dao thật của bạn là **tự tay Terminate + Delete** (B5).
>
> 🔎 **Self-check B0.2:** budget xuất hiện trong danh sách; bạn nhận được email xác nhận tạo alert (hoặc thấy alert đã cấu hình).

## Bước B1 — Tạo workspace & (chấp nhận) nâng cấp pay-as-you-go

> 🔴 **Đây là điểm mất lưới an toàn.** Subscription Free-Trial có **quota vCPU = 0** và **không xin tăng được** → **không** chạy được classic cluster. Tài liệu Microsoft: phải **(1) nâng subscription lên pay-as-you-go, (2) bỏ spending limit, (3) xin tăng quota vCPU**. Làm bước này = **mở khả năng tính phí vượt credit**. Nếu không muốn → **dừng Phần B tại đây.**

1. **Nâng cấp pay-as-you-go** (Cost Management + Billing → subscription → nâng cấp) và **bỏ spending limit** theo hướng dẫn Microsoft. (Bạn vẫn giữ phần $200 chưa dùng.)
2. **Xin tăng quota vCPU** ở vùng bạn chọn (vd East US): *Subscriptions → Usage + quotas* → tìm hạn mức vCPU của họ VM (vd `Standard DSv2 Family`) → **Request increase** một lượng nhỏ (đủ ~4–8 vCPU cho 1 single-node là dư).
3. Tạo workspace: **Create a resource → Analytics → Azure Databricks**. Đặt **Workspace name**, **Subscription**, **Resource group mới** (vd `rg-dbx-lab`), **Location** = **một** vùng (vd East US), **Pricing Tier = Trial** (miễn DBU 14 ngày — **nhớ VM vẫn tính tiền**) hoặc Premium.
4. **Review + Create → Create** (vài phút). Một **managed resource group** (tên kiểu `databricks-rg-...`) tự sinh ra chứa VM/disk/NSG/DBFS. **Launch workspace.**

> 🔎 **Self-check B1:** workspace mở được. Vào portal thấy **2 resource group**: cái của bạn (`rg-dbx-lab`) và **managed RG** (`databricks-rg-...`). Ghi nhớ tên managed RG — B5 sẽ kiểm nó.

## Bước B2 — Tạo cluster single-node, VM nhỏ, AUTO-TERMINATE

> Đây là nơi tiền bắt đầu chạy khi cluster **Running**. Cấu hình rẻ nhất:

1. Trong workspace: **Compute → Create compute**.
2. **Single node** (0 worker).
3. **Worker/Driver type = `Standard_DS3_v2`** (VM phổ thông nhỏ; chọn nhỏ hơn nếu vùng cho phép).
4. **Auto-terminate sau 15 phút.** **Photon TẮT.** Runtime LTS mặc định.
5. **Create.** Đợi cluster chuyển **Running**.

> ⚠️ **Từ giây phút cluster Running, đồng hồ tính tiền chạy (VM + DBU).** Làm nhanh, gọn, rồi Terminate.
>
> 🔎 **Self-check B2:** cluster **Running**; mục **Auto Termination** ghi **15 min**; **0 workers**; Photon **off**.

## Bước B3 — Tạo ADLS Gen2 & kết nối (Unity Catalog external location)

> Tạo "MinIO của Azure" và cho Databricks đọc/ghi nó qua `abfss://`. Cách an toàn (không nhúng khóa) là dùng **Access Connector + managed identity** + **external location** của Unity Catalog.

1. **Tạo storage account** (portal → Storage account), **cùng vùng** với workspace, **bật Hierarchical namespace** (đây là cái biến nó thành **ADLS Gen2**). Tạo một **container** tên `lake`.
2. **Tạo Access Connector for Azure Databricks** (tài nguyên first-party có managed identity), **cùng vùng**.
3. Trên storage account → **Access Control (IAM) → Add role assignment** → gán managed identity của connector vai trò **Storage Blob Data Contributor**.
4. Trong Databricks → **Catalog → + → Create a credential** (loại *Azure Managed Identity*, dán **Access Connector resource ID**) → rồi **Create an external location** trỏ tới:
   ```
   abfss://lake@<storage-account>.dfs.core.windows.net/
   ```
   (Định dạng: `abfss://<container>@<storage-account>.dfs.core.windows.net/<path>`.)

> 🔎 **Self-check B3:** external location tạo xong; nút **Test connection** (nếu có) báo OK. (Cách "nhanh & bẩn" thay thế: đặt **account access key** vào Spark config rồi đọc `abfss://…` thẳng — **chỉ cho lab vứt-đi**, vì là khóa toàn-quyền.)

## Bước B4 — Notebook đọc/ghi ADLS (Delta trên `abfss://`)

Gắn notebook vào cluster ở B2. Chạy:

```python
base = "abfss://lake@<storage-account>.dfs.core.windows.net"

# Tạo vài dòng (hoặc upload CSV của khóa lên container 'lake' trước rồi đọc)
df = spark.createDataFrame(
    [(1, "alice", 100.0, "completed"),
     (2, "bob",    50.0, "completed"),
     (3, "carol", 220.0, "cancelled")],
    ["order_id", "customer", "amount", "status"],
)

# GHI Delta xuống ADLS Gen2 (đường dẫn abfss://)
(df.write.format("delta").mode("overwrite").save(f"{base}/bronze/orders"))

# ĐỌC lại từ ADLS Gen2
back = spark.read.format("delta").load(f"{base}/bronze/orders")
back.show()
print("Đọc lại từ ADLS, số dòng:", back.count())
```

> 🔎 **Self-check B4:** `back.count()` = **3** (đúng số dòng bạn ghi). **Quan sát thật** trên máy bạn. Đây là bằng chứng notebook Databricks **thật** đọc/ghi được **ADLS Gen2** qua `abfss://` — ánh xạ trực tiếp với `s3a://` + MinIO bạn dùng local.
>
> 📌 **Vì sao Delta (không Iceberg) ở đây:** Databricks là **Delta-native** — dùng Delta cho mọi lab. Iceberg interop (qua Unity Catalog managed Iceberg / UniForm) là **nâng cao/tùy chọn**, người mới không cần.

## Bước B5 — 🔴🔴 TEARDOWN: XÓA SẠCH & kiểm tra "không còn gì chạy" (BẮT BUỘC) 🔴🔴

> **Đây là bước quan trọng nhất của Phần B.** Bỏ qua nó = nguy cơ hóa đơn. Làm **đủ** mọi mục.

### B5.1 Terminate compute

1. **Compute** → cluster của bạn → **Terminate** (đừng chỉ đóng tab — đóng tab KHÔNG dừng cluster).
2. Nếu có **SQL warehouse** nào đang chạy → **Stop**.

> 🔎 **Self-check B5.1:** trong **Compute**, cluster ở trạng thái **Terminated** (không phải Running/Pending). Cluster Terminated = **$0 compute**.

### B5.2 Xóa workspace

1. Azure portal → tài nguyên **Azure Databricks workspace** → **Delete**.
   - Xóa workspace dọn **ngay** VM/disk/networking trong managed RG.
   - ⚠️ **Storage account DBFS & Access Connector có thể bị GIỮ LẠI** nếu không force-delete.
   - (CLI tương đương: `az databricks workspace delete --resource-group rg-dbx-lab --name <ws> --force-deletion`.)

### B5.3 Kiểm MANAGED resource group còn sót gì không (dễ quên nhất!)

1. Portal → mở **managed RG** (`databricks-rg-...` ghi ở B1).
2. Xác nhận nó **rỗng**. Nếu còn **storage account** hoặc **access connector** → **xóa tay** từng cái.
3. Mở **RG của bạn** (`rg-dbx-lab`): xóa **ADLS Gen2 storage account** bạn tạo ở B3 (storage để không **vẫn tính vài cent/GB-tháng**), rồi **xóa cả resource group** nếu không dùng nữa.

> 🔎 **Self-check B5.3:** cả managed RG lẫn `rg-dbx-lab` **không còn tài nguyên nào** (đặc biệt **không VM, không disk, không storage account**). Đây là bằng chứng "không còn gì chạy/tính tiền".

### B5.4 Xác minh chi phí về ~$0

1. **Cost Management → Cost analysis**, lọc theo ngày.
2. Theo dõi **1–2 ngày tới** (dữ liệu chi phí Azure trễ ~8–24h): chi phí ngày phải tụt về **~$0**.

> 🔎 **Self-check B5.4:** sau 1–2 ngày, Cost analysis cho thấy chi phí hằng ngày ~$0. Nếu vẫn phát sinh → còn tài nguyên sót: quay lại B5.3 soát.

### B5.5 (Nếu dừng hẳn) Khóa luôn rủi ro

- Cân nhắc **không bật lại spending limit** chỉ khi bạn còn cần PAYG; nếu không → **giữ spending limit BẬT**, hoặc **hủy subscription** nếu không dùng Azure nữa.

> ✅ **Tiêu chí Phần B:** workspace + cluster nhỏ auto-terminate + ADLS Gen2 chạy được 1 notebook `abfss://` (đọc lại đúng số dòng); **đã teardown đủ 5 mục B5**; **managed RG + RG của bạn rỗng**; Cost analysis về ~$0. **Trình bày trung thực:** ghi rõ bạn đã xóa những gì và đã kiểm "không còn gì chạy" thế nào.

---

## Bảng xử lý lỗi thường gặp

| Phần | Triệu chứng | Khắc phục |
|---|---|---|
| A | Trang đăng ký đòi **thẻ tín dụng** | Bạn đang ở luồng Azure Databricks/trial trả phí, **không phải** Free Edition. Thoát ra, vào đúng trang **Databricks Free Edition** (Databricks tự host, không thẻ). |
| A | `spark` chưa định nghĩa / cell không chạy | Notebook chưa gắn compute → chọn serverless ở góc trên; đợi compute khởi động (vài chục giây) rồi Run lại. |
| A | `TABLE_OR_VIEW_NOT_FOUND` / `SCHEMA_NOT_FOUND` | Tên catalog/schema khác mặc định trên workspace của bạn. Mở **Catalog** ở thanh bên trái xem **tên catalog & schema thực tế**, thay vào `workspace.default.*` cho khớp. |
| A | Vượt **hạn ngạch fair-use** Free Edition | Compute **tạm dừng tới hết ngày** (dữ liệu/cài đặt giữ nguyên). Quay lại hôm sau, hoặc giảm khối lượng. Đây là cơ chế giữ Free Edition $0. |
| A | `VERSION AS OF 0` báo lỗi version không tồn tại | Bạn chưa tạo đủ version, hoặc số version khác. Chạy lại `DESCRIBE HISTORY` xem **version nào thực sự có** rồi thay số đúng. |
| B | **Không tạo được cluster** (lỗi quota / "0 vCPU") | Đúng "cái bẫy": Free-Trial không chạy classic cluster. Phải **nâng pay-as-you-go + bỏ spending limit + xin tăng quota vCPU** (B1). ⚠️ Việc này **mở tính phí** — cân nhắc dừng Phần B. |
| B | `403 / AuthorizationFailure` khi đọc `abfss://` | Thiếu vai trò: gán **Storage Blob Data Contributor** cho managed identity của Access Connector trên **storage account** (B3.3), và external location trỏ đúng container. |
| B | Sau khi xóa workspace, managed RG **vẫn còn** storage/connector | Đúng như cảnh báo — **xóa tay** trong managed RG (B5.3), hoặc dùng `--force-deletion` khi xóa workspace. |
| B | Cost analysis vẫn phát sinh phí sau teardown | Còn tài nguyên sót (storage, VM, IP công cộng…) ở **một trong hai RG** → soát lại B5.3; nhớ dữ liệu chi phí trễ ~8–24h. |

---

## Bài tập tự làm (làm trên Free Edition — Phần A, $0)

Cố gắng tự làm trước khi xem gợi ý.

1. **MERGE/UPSERT Delta (liên hệ Iceberg trực tiếp):** thay vì ghi đè ở A3.1, dùng `MERGE INTO` để cập nhật `bob` và chèn `frank` — đúng như `iceberg_test.py` đã MERGE. Sau đó `DESCRIBE HISTORY` xem operation có phải `MERGE` không, và time-travel về version trước MERGE.
2. **Schema evolution:** `ALTER TABLE workspace.default.orders_delta ADD COLUMNS (channel string)` rồi ghi thêm dữ liệu có cột `channel`. Đọc version cũ (`VERSION AS OF 0`) xem cột `channel` có/không. (Liên hệ: `ALTER TABLE … ADD COLUMNS` ở Iceberg Tuần 9.)
3. **Time-travel theo timestamp:** lấy một `timestamp` từ `DESCRIBE HISTORY`, dùng `spark.read.option("timestampAsOf", "<ts>")` đọc lại. So sánh với cách dùng `versionAsOf`.
4. **RESTORE (khôi phục):** đọc tài liệu `RESTORE TABLE … TO VERSION AS OF 0` (hoặc `DeltaTable.restoreToVersion`) — khôi phục bảng về version cũ (tạo **version mới** mang nội dung cũ). Suy nghĩ: vì sao "khôi phục" lại tạo version mới chứ không xóa lịch sử?
5. **(Nâng cao) UniForm/Iceberg interop:** đọc tài liệu Databricks về **Iceberg reads trên bảng Delta (UniForm)**. Tóm tắt 3 câu: vì sao Databricks là Delta-native nhưng vẫn cho đọc kiểu Iceberg, và khi nào điều đó hữu ích.

<details>
<summary><b>Lời giải gợi ý (bấm để mở)</b></summary>

**Bài 1 — MERGE Delta (giống Iceberg):**
```sql
%sql
-- staging giống iceberg_test.py: update bob, insert frank
CREATE OR REPLACE TEMP VIEW staging AS
SELECT * FROM VALUES
  (2, 'bob',   75.0, 'completed'),
  (6, 'frank',130.0, 'completed') AS s(order_id, customer, amount, status);

MERGE INTO workspace.default.orders_delta t
USING staging s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DESCRIBE HISTORY workspace.default.orders_delta;   -- thấy operation MERGE, version tăng
SELECT * FROM workspace.default.orders_delta VERSION AS OF 0 ORDER BY order_id;  -- vẫn 5 dòng ban đầu
```
*So Iceberg Tuần 9:* cú pháp `MERGE INTO … WHEN MATCHED … WHEN NOT MATCHED …` **gần như y hệt** — đó là điểm "kỹ năng không phí".

**Bài 2 — schema evolution:**
```sql
%sql
ALTER TABLE workspace.default.orders_delta ADD COLUMNS (channel string);
```
Đọc `VERSION AS OF 0`: cột `channel` **không có** ở dữ liệu cũ (hiện `null` hoặc không xuất hiện tùy cách đọc) — vì version 0 ra đời trước khi thêm cột.

**Bài 3 — timestampAsOf:**
```python
# lấy 1 timestamp từ DESCRIBE HISTORY (cột timestamp), vd '2026-06-04T03:21:00.000+00:00'
df = spark.read.option("timestampAsOf", "2026-06-04T03:21:00").table("workspace.default.orders_delta")
df.count()
```
`versionAsOf` chính xác theo số version; `timestampAsOf` tiện khi bạn nhớ "lúc mấy giờ" hơn là nhớ số version.

**Bài 4 — RESTORE:**
```sql
%sql
RESTORE TABLE workspace.default.orders_delta TO VERSION AS OF 0;
DESCRIBE HISTORY workspace.default.orders_delta;   -- xuất hiện operation RESTORE, version MỚI
```
Khôi phục **tạo version mới** mang nội dung cũ → **không phá audit/lineage**; bạn vẫn truy ngược được mọi bước. Đó là triết lý "lịch sử là bất biến, sửa = thêm version".

**Bài 5 — UniForm (gợi ý nội dung):** Delta UniForm sinh **metadata Iceberg song song** cho bảng Delta → công cụ đọc-Iceberg (Trino, Snowflake…) đọc được bảng Databricks **mà không cần copy dữ liệu**. Hữu ích khi tổ chức có nhiều engine, tránh khóa-nhà-cung-cấp về format.

</details>

---

## Nộp gì

1. **Notebook Phần A** (export `.ipynb`/`.dbc`, hoặc ảnh chụp): các cell A1–A3 chạy có kết quả, **đặc biệt cell `VERSION AS OF 0` ra 5 dòng** trong khi bảng hiện tại 6 dòng.
2. **Ghi chú ngắn trả lời:**
   - *(a)* Bạn quan sát `completed` ở version hiện tại = ? đơn / tổng tiền = ? và ở `VERSION AS OF 0` = ? đơn / ? tiền. Có khớp tính tay (530.0 vs 450.0) không?
   - *(b)* So sánh time-travel Delta (`versionAsOf`) với Iceberg (`snapshot-id`, Tuần 9): giống/khác chỗ nào?
   - *(c)* Vì sao Free Edition **không có cụm VM nào để "quên tắt"**, còn Azure Databricks thì có?
3. **(Chỉ nếu làm Phần B)** **Bằng chứng teardown:** ảnh/mô tả cho thấy cluster **Terminated**, workspace đã xóa, **managed RG + RG của bạn rỗng**, và Cost analysis hướng về ~$0. **Đây là phần chấm điểm quan trọng nhất của Phần B** — chứng minh bạn làm cloud an toàn.

> ✅ **Tiêu chí đạt:** Phần A hoàn chỉnh (Delta + time-travel + liên hệ Iceberg, self-check khớp tính tay); trình bày **trung thực** những gì *bạn quan sát thật* trên tài khoản mình. Nếu làm Phần B: có bằng chứng **đã xóa sạch & kiểm tra không còn gì chạy**.

## Ước lượng thời gian

| Bước | Nội dung | Thời gian |
|---|---|---|
| A0 | Đăng ký Free Edition, mở notebook, chạy thử Spark | ~45 phút |
| A1 | Tạo dữ liệu + ghi bảng Delta managed | ~30 phút |
| A2 | Truy vấn SQL + PySpark, đối chiếu | ~30 phút |
| A3 | Tạo version + time-travel + liên hệ Iceberg | ~1h |
| A4 | Dọn dẹp Phần A | ~10 phút |
| **Phần A** | | **~3h** |
| B0–B5 | (Tùy chọn) Azure: cost-safety → workspace → cluster → ADLS → notebook → **teardown** | ~3h |
| Bài tập | 5 bài trên Free Edition + đối chiếu lời giải | ~1h |
| **Tổng** | | **~7h** (Phần A + bài tập; +3h nếu làm Phần B) |

---

> **Tiếp theo — Tuần 12 (Data Quality / Governance + dbt):** bạn sẽ học **dbt** (data build tool) để biến các phép biến đổi SQL thành **model có kiểm thử + tài liệu + lineage**, và đào sâu **chất lượng dữ liệu & quản trị**. Khái niệm **Unity Catalog / lineage** bạn gặp tuần này nối thẳng sang chủ đề governance của Tuần 12. *(Lưu ý: dbt thuộc Tuần 12 — tuần này ta dừng ở Databricks/Delta/cost-safety.)*
