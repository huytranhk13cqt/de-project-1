# Tuần 4 — Data Modeling & Warehousing (Mô hình hóa dữ liệu cho kho phân tích)

> **Tháng 1 — Nền tảng (Foundations) · Khóa Beginner → Junior Data Engineer**
> Đây là tuần **bản lề**: bạn vừa học SQL ở Tuần 3, giờ sẽ dùng SQL để **thiết kế và xây một kho dữ liệu phân tích** đúng chuẩn. Mô hình **star schema** dựng ở đây sẽ được dùng lại nguyên vẹn trong **Dự án 1**, nên ta làm cho thật sạch và tái sử dụng được.

## Thời lượng (~20–25h)

| Khối | Nội dung | Thời gian gợi ý |
|---|---|---|
| Lý thuyết 1 | OLTP vs OLAP; chuẩn hóa vs phi chuẩn hóa | ~3h |
| Lý thuyết 2 | Dimensional Modeling (Kimball): fact, dimension, grain, measures, key | ~4h |
| Lý thuyết 3 | Star vs Snowflake; SCD Type 0/1/2/3; `dim_date` | ~4h |
| Lý thuyết 4 | Kiến trúc kho phân lớp (medallion → ODS/DIM/DWD/DWS/ADS) | ~2h |
| Thực hành | `lab.md`: thiết kế + DDL + ELT + SCD2 + truy vấn phân tích | ~9h |
| Tự kiểm tra & bài tập | Câu hỏi ôn + bài tập mở rộng | ~3h |

## Mục tiêu đầu ra

Kết thúc tuần này, bạn có thể:

1. **Phân biệt** hệ giao dịch (OLTP) và hệ phân tích (OLAP), và giải thích **vì sao** ta mô hình hóa dữ liệu khác nhau cho hai mục đích đó.
2. **Phân tích đánh đổi** giữa chuẩn hóa (1NF/2NF/3NF — bảo toàn toàn vẹn) và phi chuẩn hóa (tăng tốc độ đọc), và biết khi nào chọn cái nào.
3. **Thiết kế star schema** theo Kimball: chọn **grain**, tách **fact** khỏi **dimension**, gắn **surrogate key** và **foreign key** đúng cách.
4. **Phân loại measures** thành additive / semi-additive / non-additive và hiểu hệ quả khi tính tổng.
5. **Cài đặt Slowly Changing Dimension** — đặc biệt **Type 1 (ghi đè)** và **Type 2 (thêm dòng + `effective_date`/`expiry_date`/`is_current`)** — và chọn đúng loại cho từng cột.
6. **Sinh `dim_date`** bằng SQL và giải thích vì sao kho phân tích cần một bảng ngày riêng.
7. **Ánh xạ** kiến trúc kho phân lớp (medallion: raw → staging → core/marts) sang mô hình **5 lớp ODS/DIM/DWD/DWS/ADS** của case study e-commerce.

## Kiến thức cần có trước

- **Tuần 3 (SQL):** `SELECT`, `JOIN` (inner/left), `GROUP BY`, hàm tổng hợp (`SUM`, `COUNT`), `CASE`, hiểu khóa chính (PK) / khóa ngoại (FK). Đã nạp 4 bảng thô (`customers`, `products`, `orders`, `order_items`) vào Postgres.
- **Môi trường Docker** đang chạy: Postgres 16 ở `localhost:5432`, db `dwh`, user `deuser` / pass `depass`; pgAdmin ở `localhost:5050`. (Xem `thang-01/docker/README-setup.md`.)
- **Bộ dữ liệu e-commerce** (xem `thang-01/datasets/README.md`), gồm cả `customer_updates.csv` (25 dòng) để luyện SCD Type 2.

---

## 1. OLTP vs OLAP — vì sao phải mô hình hóa lại dữ liệu?

### 1.1 Hai thế giới, hai mục tiêu

Dữ liệu trong một doanh nghiệp thường sống ở hai loại hệ thống rất khác nhau:

- **OLTP (Online Transaction Processing)** — hệ **giao dịch**. Đây là hệ thống chạy ứng dụng: website bán hàng, app ngân hàng, POS… Mỗi thao tác là một **giao dịch nhỏ, nhanh**: thêm một đơn hàng, cập nhật số dư, sửa địa chỉ. Đặc trưng: rất nhiều lệnh `INSERT`/`UPDATE`/`DELETE` đồng thời, mỗi lệnh đụng **ít dòng**. Yêu cầu hàng đầu là **toàn vẹn dữ liệu** và **độ trễ thấp cho từng giao dịch**.
- **OLAP (Online Analytical Processing)** — hệ **phân tích**. Đây là kho dữ liệu (data warehouse) phục vụ báo cáo, dashboard, phân tích xu hướng. Đặc trưng: chủ yếu là `SELECT` **quét rất nhiều dòng** rồi `GROUP BY` tổng hợp (doanh thu theo tháng, theo ngành hàng…). Yêu cầu hàng đầu là **tốc độ đọc/tổng hợp trên khối lượng lớn**, dữ liệu thường nạp theo mẻ (batch) và **ít khi sửa từng dòng**.

> Ngoài ra còn có **HTAP (Hybrid Transactional/Analytical Processing)** — hệ lai, cố gắng phục vụ cả giao dịch lẫn phân tích trên cùng một nền (ví dụ TiDB, SingleStore). Đây là hướng nâng cao; trong khóa này ta tách bạch OLTP và OLAP cho rõ ràng.

### 1.2 So sánh nhanh

| Tiêu chí | OLTP (giao dịch) | OLAP (phân tích) |
|---|---|---|
| Mục đích | Chạy ứng dụng, ghi giao dịch | Báo cáo, phân tích, ra quyết định |
| Thao tác chính | `INSERT`/`UPDATE` nhiều, đụng ít dòng | `SELECT` + `GROUP BY`, quét nhiều dòng |
| Mô hình dữ liệu | **Chuẩn hóa cao** (3NF) — tránh trùng lặp | **Phi chuẩn hóa** (star schema) — đọc nhanh |
| Số bảng trong 1 truy vấn | Ít | Nhiều JOIN nhưng theo cấu trúc cố định |
| Lịch sử dữ liệu | Thường chỉ giữ trạng thái hiện tại | Giữ **lịch sử** (SCD) để phân tích theo thời gian |
| Ví dụ trong khóa | (giả định) app đặt hàng sinh ra `orders` | Kho `dwh` ta đang xây |

**Vì sao DE cần hiểu điều này?** Vì dữ liệu thô của ta đến từ tư duy OLTP (chuẩn hóa, chỉ giữ trạng thái hiện tại của khách hàng). Nhưng câu hỏi phân tích — *"quý 3/2024 ngành Electronics bán được bao nhiêu?"*, *"khách này lúc còn ở phân khúc Corporate đã mua bao nhiêu?"* — đòi hỏi một cấu trúc khác hẳn. **Công việc cốt lõi của Data Engineer là biến đổi (transform) dữ liệu từ hình dạng OLTP sang hình dạng OLAP.** Đó chính là mô hình hóa chiều (dimensional modeling).

---

## 2. Chuẩn hóa (Normalization) vs Phi chuẩn hóa (Denormalization)

### 2.1 Ba dạng chuẩn đầu tiên (1NF, 2NF, 3NF) — ôn nhanh

Chuẩn hóa là quá trình tách bảng để **loại bỏ dữ liệu trùng lặp** và **tránh bất thường khi cập nhật** (update anomaly). Ba mức quen thuộc:

- **1NF (First Normal Form):** mỗi ô chứa **một giá trị nguyên tử** (không nhồi danh sách vào một cột), mỗi dòng là duy nhất. *Phản ví dụ:* cột `products = "Laptop, Phone, Bag"` trong một dòng đơn hàng → vi phạm 1NF.
- **2NF (Second Normal Form):** đã ở 1NF **và** mọi cột không-khóa phụ thuộc vào **toàn bộ** khóa chính (chỉ áp dụng khi khóa chính gồm nhiều cột). *Phản ví dụ:* bảng `order_items(order_id, product_id, quantity, product_name)` — `product_name` chỉ phụ thuộc `product_id` chứ không phụ thuộc cả `(order_id, product_id)` → tách `product_name` sang bảng `products`.
- **3NF (Third Normal Form):** đã ở 2NF **và** không có cột không-khóa nào phụ thuộc vào cột không-khóa khác (loại bỏ phụ thuộc bắc cầu). *Phản ví dụ:* bảng có `city` và `country`, mà `country` được suy ra từ `city` → tách ra bảng riêng.

Bộ dữ liệu thô của ta gần như đã ở **3NF**: `customers`, `products`, `orders`, `order_items` tách rời, nối nhau bằng khóa ngoại. Đó là cách thiết kế điển hình cho OLTP.

### 2.2 Khi nào nên phi chuẩn hóa?

Chuẩn hóa rất tốt cho **ghi** (mỗi sự thật chỉ lưu một chỗ → sửa một chỗ là xong). Nhưng nó **hại cho đọc phân tích**: để trả lời *"doanh thu theo ngành hàng theo quý"*, ta phải JOIN `order_items → orders` và `order_items → products`, rồi tính toán — lặp đi lặp lại trên hàng triệu dòng.

**Phi chuẩn hóa** cố tình chấp nhận một ít trùng lặp để **đọc nhanh và đơn giản hơn**. Trong star schema, ta gom các thuộc tính mô tả vào **một bảng dimension phẳng** (ví dụ `dim_product` chứa cả `category` lẫn `subcategory` trong cùng một bảng, không tách nhỏ). Truy vấn chỉ cần JOIN bảng fact với vài dimension, không phải lần theo chuỗi bảng dài.

### 2.3 Bảng đánh đổi

| | Chuẩn hóa cao (3NF) | Phi chuẩn hóa (star schema) |
|---|---|---|
| Tối ưu cho | Ghi (OLTP) | Đọc/tổng hợp (OLAP) |
| Trùng lặp dữ liệu | Tối thiểu | Có chủ đích |
| Toàn vẹn khi cập nhật | Cao (sửa 1 chỗ) | Phải cẩn thận (cập nhật ETL/ELT lo) |
| Số JOIN khi phân tích | Nhiều, chuỗi dài | Ít, hình sao, dễ hiểu |
| Người dùng cuối (analyst) | Khó viết truy vấn | Dễ viết truy vấn |

> **Tư duy DE:** trong kho phân tích, **trùng lặp không phải tội lỗi** — nó là khoản đầu tư để đọc nhanh. Cái giá phải trả (giữ cho dữ liệu nhất quán) do **quy trình ELT** của bạn gánh, chứ không đẩy sang người dùng cuối.

---

## 3. Dimensional Modeling (Kimball)

Ralph Kimball đề xuất cách mô hình hóa kho dữ liệu xoay quanh **câu hỏi nghiệp vụ**: ta đo cái gì (measure) và đo theo những chiều nào (dimension). Đây là nền tảng của star schema.

### 3.1 Fact vs Dimension

- **Bảng fact (sự kiện / sự thật):** lưu các **số đo (measures)** của một **sự kiện nghiệp vụ** đã xảy ra — ví dụ "một dòng hàng được bán". Fact thường **dài và hẹp** (rất nhiều dòng, ít cột), chứa các số cộng được (số lượng, doanh thu) và các **khóa ngoại** trỏ tới dimension.
- **Bảng dimension (chiều):** lưu **ngữ cảnh mô tả** — ai (khách hàng), cái gì (sản phẩm), khi nào (ngày). Dimension thường **ngắn và rộng** (ít dòng hơn, nhiều cột mô tả: tên, ngành hàng, thành phố…). Đây là nơi bạn `WHERE` và `GROUP BY`.

Một câu thần chú dễ nhớ: *"Fact là động từ (đã bán, đã giao); dimension là danh từ (khách, sản phẩm, ngày)."*

### 3.2 Grain (độ hạt) — quyết định quan trọng nhất

**Grain = một dòng trong bảng fact đại diện cho điều gì.** Đây là quyết định **đầu tiên và quan trọng nhất** khi thiết kế. Mọi cột trong fact phải đúng với grain đó.

Với dữ liệu của ta, có nhiều mức grain khả dĩ:
- 1 dòng = 1 **đơn hàng** (`order`) → mất chi tiết từng sản phẩm.
- 1 dòng = 1 **dòng hàng trong đơn** (`order_item`) → chi tiết nhất, vẫn cuộn lên (roll-up) được mức đơn hàng.

**Ta chọn grain = 1 dòng `order_item`.** Vì sao? Vì grain mịn cho phép trả lời **mọi** câu hỏi ở mức cao hơn (tổng theo đơn, theo khách, theo ngành hàng) bằng cách `GROUP BY`. Ngược lại, nếu chọn grain thô, bạn **không bao giờ** lấy lại được chi tiết đã mất. *Đánh đổi:* grain mịn → fact nhiều dòng hơn (≈14.858 dòng thay vì 5.000), tốn chỗ hơn, nhưng linh hoạt hơn rất nhiều — và với kho phân tích, **linh hoạt thắng**.

### 3.3 Measures: additive / semi-additive / non-additive

Không phải số nào cũng cộng được theo mọi chiều. Phân loại:

- **Additive (cộng được theo mọi chiều):** cộng đúng dù gộp theo ngày, khách, sản phẩm… Ví dụ: `quantity`, `net_amount` (doanh thu dòng hàng). Đây là loại "ngon" nhất.
- **Semi-additive (bán cộng):** cộng được theo một số chiều nhưng **không theo thời gian**. Ví dụ kinh điển: **số dư tài khoản** hay **mức tồn kho** — cộng tồn kho của 3 kho thì hợp lý, nhưng cộng tồn kho ngày 1 + ngày 2 + ngày 3 thì vô nghĩa (phải lấy số cuối kỳ, hoặc trung bình).
- **Non-additive (không cộng được):** không cộng theo bất kỳ chiều nào. Ví dụ: **tỉ lệ, phần trăm, đơn giá** (`discount` = 0.15). Không cộng `discount` của nhiều dòng được; nếu cần, hãy cộng **tử số và mẫu số** rồi mới chia (ví dụ tổng `discount_amount` / tổng `gross_amount`).

> **Mẹo thiết kế:** ưu tiên lưu measure ở dạng **additive** trong fact. Thay vì lưu `discount` (non-additive), ta lưu `discount_amount` (additive); thay vì lưu chỉ `unit_price`, ta lưu `gross_amount` và `net_amount`. Khi đó người dùng chỉ việc `SUM(...)` mà không sợ sai.

### 3.4 Surrogate key vs Natural key

- **Natural key (khóa tự nhiên):** khóa đến từ hệ nguồn, mang ý nghĩa nghiệp vụ — `customer_id = 75`, `product_id = 46`.
- **Surrogate key (khóa thay thế):** một khóa **nhân tạo, vô nghĩa**, do kho tự sinh — thường là số nguyên tăng dần (`customer_sk`, `product_sk`). Bảng fact trỏ tới dimension qua **surrogate key**, không phải natural key.

**Vì sao DE cần surrogate key?** Ba lý do chính:

1. **SCD Type 2 cần nó.** Khi khách 75 đổi từ "Corporate, Hà Nội" sang "Consumer, Hồ Chí Minh", ta giữ **hai dòng** trong `dim_customer` — cùng `customer_id = 75` nhưng khác `customer_sk`. Fact trỏ tới đúng *phiên bản* nhờ surrogate key. Nếu dùng natural key, không thể phân biệt hai phiên bản.
2. **Cô lập kho khỏi hệ nguồn.** Hệ nguồn có thể đổi kiểu khóa, gộp hệ thống, dùng lại ID cũ — surrogate key của kho không bị ảnh hưởng.
3. **JOIN nhanh & gọn.** Số nguyên nhỏ làm khóa JOIN nhanh hơn và nhẹ hơn chuỗi/khóa ghép.

*Đánh đổi:* phải có bước "tra cứu khóa" (key lookup) khi nạp fact — đổi natural key của hệ nguồn lấy surrogate key của dimension. Đây là một bước ELT chuẩn (ta sẽ làm bằng `JOIN` trong lab).

### 3.5 Foreign key trong fact

Mỗi dòng fact mang một bộ **foreign key** trỏ tới các dimension: `customer_sk`, `product_sk`, `date_sk`. Đây chính là "các nan hoa" nối tâm (fact) ra các "cánh sao" (dimension). Trong Postgres ta khai báo ràng buộc `REFERENCES` để đảm bảo không có fact "mồ côi" (trỏ tới dimension không tồn tại).

> **Degenerate dimension (chiều suy biến):** đôi khi một mã nghiệp vụ (như `order_id`) được giữ **ngay trong bảng fact** mà **không** cần bảng dimension riêng (vì nó không có thuộc tính mô tả nào khác). Đó gọi là *degenerate dimension* — và `order_id` trong `fact_sales` của ta chính là ví dụ kinh điển (nó giúp gom các dòng hàng thuộc cùng một đơn).

---

## 4. Star schema vs Snowflake schema

### 4.1 Star schema (lược đồ hình sao)

Một bảng **fact ở trung tâm**, các bảng **dimension phẳng** vây quanh như cánh sao. Dimension **không** tách nhỏ thêm (đã phi chuẩn hóa). Đây là mô hình mục tiêu của ta:

```
                          ┌───────────────────────────┐
                          │        dim_date           │
                          │───────────────────────────│
                          │ date_sk (PK)  ← YYYYMMDD   │
                          │ full_date, year, quarter   │
                          │ month, month_name, day     │
                          │ day_of_week, is_weekend    │
                          └─────────────▲─────────────┘
                                        │ date_sk (FK)
                                        │
 ┌──────────────────────────┐   ┌──────┴───────────────────────┐   ┌──────────────────────────┐
 │      dim_customer        │   │          fact_sales           │   │       dim_product        │
 │  (SCD Type 2)            │   │───────────────────────────────│   │──────────────────────────│
 │──────────────────────────│   │ sales_sk (PK, surrogate)      │   │ product_sk (PK)          │
 │ customer_sk (PK)         │◄──┤ order_id   (degenerate dim)   │   │ product_id (NK)          │
 │ customer_id (NK)         │   │ customer_sk (FK) ─────────────┼──►│ product_name             │
 │ full_name, city, country │   │ product_sk  (FK) ─────────────┼──►│ category, subcategory    │
 │ segment                  │   │ date_sk     (FK)              │   │ unit_price, cost         │
 │ effective_date           │   │ quantity                      │   └──────────────────────────┘
 │ expiry_date              │   │ gross_amount    (additive)    │
 │ is_current               │   │ discount_amount (additive)    │     PK = Primary Key (surrogate)
 └──────────────────────────┘   │ net_amount      (additive)    │     NK = Natural Key (từ nguồn)
        customer_sk (FK)        │ order_status                  │     FK = Foreign Key
                                └───────────────────────────────┘
```

Hình dạng "ngôi sao" rất dễ đọc với analyst: *"đo `net_amount` (fact), nhóm theo `category` (dim_product) và `quarter` (dim_date)"* → một câu JOIN đơn giản.

### 4.2 Snowflake schema (lược đồ bông tuyết)

Snowflake = star schema nhưng **chuẩn hóa các dimension thành nhiều bảng con**. Ví dụ tách `dim_product` thành `dim_product → dim_subcategory → dim_category`:

```
   fact_sales                dim_product            dim_subcategory          dim_category
 ┌────────────┐   product_sk ┌─────────────┐  subcat_sk ┌──────────────┐ cat_sk ┌─────────────┐
 │ ...        │─────────────►│ product_sk  │───────────►│ subcat_sk    │───────►│ cat_sk      │
 │ product_sk │              │ product_name│            │ subcat_name  │        │ cat_name    │
 │ ...        │              │ subcat_sk ──┼────────────┤ cat_sk ──────┼────────┤             │
 └────────────┘              │ unit_price  │            └──────────────┘        └─────────────┘
                             └─────────────┘
        (một "cánh sao" của star được tách tiếp thành chuỗi → trông như bông tuyết)
```

| | Star schema | Snowflake schema |
|---|---|---|
| Dimension | Phẳng (phi chuẩn hóa) | Chuẩn hóa, tách nhiều bảng |
| Số JOIN khi truy vấn | Ít (1 cấp) | Nhiều (nhiều cấp) |
| Trùng lặp trong dimension | Có (vd "Electronics" lặp lại) | Ít hơn |
| Dễ hiểu/dễ dùng | Rất dễ | Khó hơn cho analyst |
| Khi nào dùng | **Mặc định** cho phần lớn kho | Khi dimension cực lớn / cần tái dùng nhánh chung |

> **Khuyến nghị của khóa:** dùng **star schema**. Snowflake tiết kiệm chút dung lượng nhưng làm truy vấn rối hơn — với quy mô và mục tiêu học của ta, sự đơn giản đáng giá hơn. (Còn một họ mô hình nâng cao là **Data Vault**, tối ưu cho khả năng kiểm toán và tải song song — ta **không** đụng tới trong khóa này.)

---

## 5. Slowly Changing Dimensions (SCD) — xử lý thay đổi theo thời gian

Thuộc tính của dimension **thay đổi chậm** theo thời gian: khách đổi thành phố, sản phẩm đổi ngành hàng. Câu hỏi cốt lõi: *khi giá trị thay đổi, ta xử lý thế nào trong dimension?* Kimball đánh số các chiến lược:

### 5.1 Các loại SCD

- **Type 0 — giữ nguyên (retain).** Không bao giờ đổi. Dùng cho thuộc tính bất biến: `signup_date` (ngày đăng ký gốc), ngày sinh. Giá trị gốc là "sự thật vĩnh viễn".
- **Type 1 — ghi đè (overwrite).** Cập nhật đè lên giá trị cũ, **không giữ lịch sử**. Đơn giản nhất. Dùng khi giá trị cũ là **sai và cần sửa** (gõ nhầm tên), hoặc lịch sử **không quan trọng** cho phân tích.
- **Type 2 — thêm dòng (add new row).** Giữ **toàn bộ lịch sử**: mỗi lần đổi, **đóng** dòng cũ và **thêm** một dòng mới. Dùng các cột mốc thời gian: `effective_date` (có hiệu lực từ), `expiry_date` (hết hiệu lực), `is_current` (cờ phiên bản hiện hành). Đây là loại quan trọng nhất với DE.
- **Type 3 — thêm cột (add new column).** Giữ **giá trị trước đó** trong một cột riêng (vd `previous_segment`). Chỉ giữ được **một** bước lịch sử. Ít dùng; hợp khi cần so sánh "trước vs sau" một sự kiện đổi tên/đổi cơ cấu.

### 5.2 Đào sâu Type 1 (ghi đè)

```sql
-- Type 1: khách 75 đổi phân khúc → GHI ĐÈ, mất dấu giá trị cũ
UPDATE dim_customer
SET    segment = 'Consumer'
WHERE  customer_id = 75;
```

Sau lệnh này, **mọi** truy vấn lịch sử đều coi như khách 75 *luôn luôn* là Consumer — kể cả đơn hàng đặt từ hồi còn là Corporate. Nhanh, gọn, nhưng **xóa lịch sử**.

### 5.3 Đào sâu Type 2 (thêm dòng) — trọng tâm của tuần

Ý tưởng: thay vì sửa, ta **đóng dòng cũ và mở dòng mới**.

```sql
-- Bước 1: ĐÓNG dòng hiện hành (đặt ngày hết hiệu lực = ngày đổi - 1, tắt cờ is_current)
UPDATE dim_customer
SET    expiry_date = DATE '2024-07-10' - 1,   -- = 2024-07-09
       is_current  = false
WHERE  customer_id = 75 AND is_current = true;

-- Bước 2: THÊM dòng mới (phiên bản hiện hành, hiệu lực từ ngày đổi)
INSERT INTO dim_customer (customer_id, full_name, city, country, segment,
                          effective_date, expiry_date, is_current)
VALUES (75, 'Nguyễn An', 'Hồ Chí Minh', 'Vietnam', 'Consumer',
        DATE '2024-07-10', DATE '9999-12-31', true);
```

Kết quả: khách 75 giờ có **hai dòng** với hai `customer_sk` khác nhau, hai khoảng hiệu lực **không chồng lấn**:

```
 customer_sk | customer_id | segment   | effective_date | expiry_date | is_current
-------------+-------------+-----------+----------------+-------------+-----------
     75      |     75      | Corporate | 2023-05-14     | 2024-07-09  | false   ← lịch sử
     508     |     75      | Consumer  | 2024-07-10     | 9999-12-31  | true    ← hiện hành
```

**Điểm mấu chốt (boundary):** dùng `BETWEEN ... AND ...` thì **bao gồm cả hai đầu**, nên phải đặt `expiry_date = effective_date - 1` để hai khoảng **khít nhau, không chồng**. Khi nạp/gắn lại fact, ta tra cứu phiên bản đúng bằng:

```sql
... ON dc.customer_id = o.customer_id
   AND o.order_date BETWEEN dc.effective_date AND dc.expiry_date
```

Nhờ đó, đơn đặt ngày 2024-06-01 gắn vào dòng **Corporate** (lịch sử), còn đơn ngày 2024-08-01 gắn vào dòng **Consumer** (hiện hành). **Đây chính là lý do ta không ghi đè:** báo cáo "khách 75 mua bao nhiêu khi còn là Corporate" trở nên trả lời được. (Cột `is_current` vẫn hữu ích cho truy vấn "trạng thái hôm nay" — hai cách dùng bổ trợ nhau, không loại trừ nhau.)

### 5.4 Chọn Type nào cho cột nào?

| Cột (ví dụ trong khóa) | SCD Type khuyến nghị | Lý do |
|---|---|---|
| `signup_date` | Type 0 | Sự thật gốc, không bao giờ đổi |
| `full_name` (sửa lỗi gõ) | Type 1 | Giá trị cũ là sai, không cần giữ |
| `city`, `country`, `segment` | **Type 2** | Lịch sử quan trọng cho phân tích theo thời gian |

> **Tư duy DE:** SCD không phải "chọn một loại cho cả bảng" — bạn chọn **theo từng cột** tùy lịch sử cột đó có giá trị phân tích hay không. Trong lab, ta áp Type 2 cho `dim_customer` vì `city`/`segment` là chiều phân tích quan trọng.

---

## 6. Bảng `dim_date` — vì sao cần một bảng ngày riêng?

`order_date` đã là kiểu `date` rồi, sao còn cần bảng ngày? Vì **một bảng dimension ngày được xây sẵn** cho ta rất nhiều thứ "miễn phí":

1. **Thuộc tính lịch phong phú:** quý, tên tháng, thứ trong tuần, cờ cuối tuần (`is_weekend`), (mở rộng được: ngày lễ, tuần ISO, năm tài chính…). Analyst chỉ việc `JOIN` và `GROUP BY d.quarter` — không phải gọi hàm `EXTRACT` lặp lại khắp nơi.
2. **Nhất quán toàn kho:** mọi bảng fact dùng chung một định nghĩa "quý", "cuối tuần" → báo cáo không lệch nhau.
3. **Khóa số gọn:** `date_sk` dạng số nguyên **YYYYMMDD** (vd `20240710`) làm khóa JOIN nhanh, dễ phân vùng theo thời gian, dễ đọc bằng mắt.
4. **Có cả ngày không phát sinh giao dịch:** bảng ngày liền mạch cho phép báo cáo "ngày không có đơn" hiện ra số 0, thay vì biến mất khỏi kết quả.

Cách sinh trong Postgres dùng `generate_series` (chi tiết trong lab) — sinh **trọn các năm dương lịch** bao trùm khoảng dữ liệu (2023-01-01 → 2024-12-31), dư ra một chút để tái dùng cho Dự án 1:

```sql
SELECT
    (EXTRACT(YEAR FROM d)*10000 + EXTRACT(MONTH FROM d)*100 + EXTRACT(DAY FROM d))::int AS date_sk,
    d::date AS full_date,
    EXTRACT(ISODOW FROM d)::smallint AS day_of_week,     -- 1=Thứ 2 .. 7=Chủ nhật (ISO)
    (EXTRACT(ISODOW FROM d) >= 6) AS is_weekend
FROM generate_series(DATE '2023-01-01', DATE '2024-12-31', INTERVAL '1 day') AS g(d);
```

> *Ghi chú nhỏ:* `TO_CHAR(d, 'Month')` sinh **tên tháng tiếng Anh** ("January"…). Trong khóa này ta **giữ tiếng Anh** cho `dim_date` vì đó là quy ước phổ biến của kho dữ liệu (dễ chuẩn hóa, dễ chia sẻ).

---

## 7. Kiến trúc kho phân lớp (Layered / Medallion) → 5 lớp ODS/DIM/DWD/DWS/ADS

Không nên nhồi tất cả vào một chỗ. Kho hiện đại chia **nhiều lớp**, dữ liệu "chín dần" qua từng lớp (nên gọi là *medallion*: đồng → bạc → vàng).

### 7.1 Medallion (raw → staging → core/marts)

```
   Nguồn (CSV / OLTP)
        │  nạp thô, không sửa
        ▼
 ┌─────────────────┐   raw / Bronze     : sao chép nguyên trạng, để truy vết & nạp lại
 │  RAW (Bronze)   │   (4 bảng thô của ta: customers, products, orders, order_items)
 └────────┬────────┘
          │  làm sạch, chuẩn kiểu, khử trùng lặp
          ▼
 ┌─────────────────┐   staging / Silver : dữ liệu đã sạch, đã chuẩn hóa nhẹ
 │ STAGING (Silver)│
 └────────┬────────┘
          │  mô hình hóa chiều (fact + dimension), áp SCD
          ▼
 ┌─────────────────┐   core/marts / Gold: star schema sẵn sàng cho phân tích
 │  CORE / MARTS   │   (fact_sales + dim_customer/dim_product/dim_date — ta xây ở đây)
 │   (Gold)        │
 └─────────────────┘
```

**Vì sao phân lớp?** (1) **Truy vết & nạp lại:** lớp raw giữ bản gốc, lỗi ở lớp sau thì dựng lại được. (2) **Tách trách nhiệm:** mỗi lớp một việc → dễ kiểm thử, dễ bảo trì. (3) **Tái dùng:** nhiều mart khác nhau cùng dựa trên lớp core đã làm sạch.

### 7.2 Ánh xạ sang mô hình 5 lớp của case study e-commerce

Trong sách (Cuốn 2, case study E-commerce), kho được chia **5 lớp** với tên gọi phổ biến ở các nền tảng big-data (Hive/Spark):

| Lớp (case study) | Tên đầy đủ | Vai trò | Tương đương medallion | Ví dụ trong khóa |
|---|---|---|---|---|
| **ODS** | Operational Data Store | Bản sao gần như nguyên trạng từ nguồn giao dịch | raw (Bronze) | 4 bảng thô |
| **DIM** | Dimension | Các bảng chiều dùng chung (conformed dimension) | nằm trong core | `dim_customer`, `dim_product`, `dim_date` |
| **DWD** | Data Warehouse Detail | Fact **chi tiết** ở grain mịn nhất, đã làm sạch & gắn khóa | staging→core (Silver→Gold) | `fact_sales` (grain = order_item) |
| **DWS** | Data Warehouse Summary | Fact **tổng hợp sẵn** (pre-aggregated) theo ngày/ngành hàng… | mart (Gold) | bảng tóm tắt "doanh thu theo ngày × category" |
| **ADS** | Application Data Service | Bảng "đóng gói" cho ứng dụng/báo cáo/dashboard cụ thể | mart (Gold) | bảng "Top sản phẩm tháng" cho dashboard |

> **Cách nhớ:** ODS = thô; DIM = chiều dùng chung; DWD = fact chi tiết; DWS = fact đã cộng sẵn; ADS = bảng phục vụ thẳng cho một ứng dụng. Trong Tuần 4, ta tập trung dựng **DIM + DWD** (star schema). DWS/ADS là bước "cộng dồn thêm" mà bạn sẽ chạm tới ở Dự án 1.

> **Conformed dimension (chiều chuẩn hóa dùng chung):** một dimension (như `dim_date`, `dim_customer`) được **nhiều** bảng fact dùng chung với **cùng định nghĩa**. Nhờ đó các fact khác nhau có thể so sánh "cùng một thước đo" — ví dụ doanh thu và lượt trả hàng đều nhóm theo cùng `dim_date`, ráp lại được.

---

## 📚 Ánh xạ nguồn (Source mapping)

> **Cuốn 1 — §2.1 "OLTP vs OLAP vs HTAP" (tr.61–62)** và **§2.2 "Dimensional Modeling & Data Vault" (tr.63–64):** sách cung cấp khung so sánh OLTP/OLAP/HTAP và **DDL Star Schema có sẵn**, kèm **ví dụ SCD Type 1 & Type 2 bằng SQL** (rất ngắn, **không có bài tập**). Tuần này ta **đào sâu và bổ sung** phần thực hành dựa trên đó.
>
> **Sách có nêu tên nhưng không trình bày:** *snowflake schema* và *Data Vault*. → Ta **bổ sung phần snowflake (ngắn, mục 4.2)** để bạn phân biệt được, và **bỏ qua Data Vault** (thuộc nội dung nâng cao, ngoài phạm vi khóa).
>
> **Cuốn 2 — case study E-commerce (Ch6, tr.443–453):** mô hình kho **phân lớp ODS/DIM/DWD/DWS/ADS** (mục 7.2) lấy từ đây.
>
> **Bổ sung ngoài sách (Kimball):** các khái niệm **grain**, **surrogate key vs natural key**, **conformed dimension**, phân loại **measures** (additive/semi/non-additive) là phần **mở rộng** — sách gốc không trình bày chiều sâu này, nhưng đây là kiến thức nền bắt buộc của một DE.

---

## Thuật ngữ (EN – VI)

| Tiếng Anh | Tiếng Việt / Giải thích |
|---|---|
| OLTP / OLAP / HTAP | Hệ giao dịch / Hệ phân tích / Hệ lai giao dịch–phân tích |
| Normalization / Denormalization | Chuẩn hóa / Phi chuẩn hóa |
| 1NF / 2NF / 3NF | Ba dạng chuẩn đầu tiên |
| Dimensional modeling | Mô hình hóa chiều (theo Kimball) |
| Fact table | Bảng sự kiện (chứa số đo) |
| Dimension table | Bảng chiều (chứa ngữ cảnh mô tả) |
| Grain | Độ hạt (1 dòng fact đại diện cho điều gì) |
| Measure | Số đo (số lượng, doanh thu…) |
| Additive / Semi-additive / Non-additive | Cộng được / Bán cộng / Không cộng được |
| Surrogate key (SK) | Khóa thay thế (nhân tạo, do kho sinh) |
| Natural key (NK) | Khóa tự nhiên (từ hệ nguồn) |
| Foreign key (FK) | Khóa ngoại |
| Degenerate dimension | Chiều suy biến (mã nghiệp vụ giữ thẳng trong fact, vd `order_id`) |
| Star schema / Snowflake schema | Lược đồ hình sao / Lược đồ bông tuyết |
| Slowly Changing Dimension (SCD) | Chiều thay đổi chậm |
| Type 0/1/2/3 | Giữ nguyên / Ghi đè / Thêm dòng / Thêm cột |
| `effective_date` / `expiry_date` / `is_current` | Ngày hiệu lực / Ngày hết hiệu lực / Cờ phiên bản hiện hành |
| Conformed dimension | Chiều chuẩn hóa dùng chung |
| Medallion (Bronze/Silver/Gold) | Kiến trúc phân lớp đồng/bạc/vàng (raw/staging/core) |
| ODS / DIM / DWD / DWS / ADS | 5 lớp kho: thô / chiều / fact chi tiết / fact tổng hợp / phục vụ ứng dụng |
| ELT / ETL | Nạp rồi biến đổi / Trích xuất–biến đổi–nạp |

---

## Tóm tắt

- **OLTP tối ưu cho ghi (chuẩn hóa, giữ trạng thái hiện tại); OLAP tối ưu cho đọc (phi chuẩn hóa, giữ lịch sử).** Việc của DE là biến đổi từ dạng này sang dạng kia.
- **Dimensional modeling (Kimball)** xoay quanh **fact** (số đo) và **dimension** (ngữ cảnh). Quyết định quan trọng nhất là **grain** — ta chọn **1 dòng = 1 order_item** (mịn nhất, cuộn lên được).
- **Surrogate key** (không phải natural key) nối fact ↔ dimension; bắt buộc để làm **SCD Type 2**.
- **Star schema** (dimension phẳng) là mặc định; **snowflake** chuẩn hóa dimension nhưng làm truy vấn rối hơn.
- **SCD Type 1 = ghi đè (mất lịch sử); Type 2 = thêm dòng + khoảng hiệu lực (giữ lịch sử).** Chọn theo **từng cột**.
- **`dim_date`** sinh sẵn cho ta thuộc tính lịch dùng chung, nhất quán toàn kho.
- Kho chia **lớp** (medallion) để truy vết, tái dùng, dễ bảo trì; ánh xạ sang **ODS/DIM/DWD/DWS/ADS** của case study.

## Tự kiểm tra

1. Một lệnh "cập nhật số dư tài khoản khi rút tiền" thuộc OLTP hay OLAP? Vì sao kho phân tích không nên dùng cùng mô hình dữ liệu với hệ đó?
2. Nêu một phản ví dụ vi phạm 2NF với bảng `order_items` và cách sửa.
3. Vì sao ta chọn grain = `order_item` thay vì `order`? Nếu lỡ chọn grain = `order`, ta **mất** khả năng trả lời câu hỏi nào?
4. Phân loại các số sau là additive / semi-additive / non-additive: `quantity`, `discount` (=0.15), `net_amount`, mức tồn kho cuối ngày. Giải thích.
5. Liệt kê 3 lý do dùng **surrogate key**. Lý do nào liên quan trực tiếp tới SCD Type 2?
6. Khách hàng đổi `segment` ngày 2024-07-10. Với SCD Type 2, `expiry_date` của dòng cũ nên đặt bằng bao nhiêu, và vì sao **không** đặt bằng đúng 2024-07-10?
7. Star vs snowflake: nêu một tình huống cụ thể mà snowflake **giảm** trùng lặp, và cái giá phải trả khi truy vấn.
8. Vì sao cần `dim_date` riêng thay vì chỉ dùng cột `order_date`? Nêu 2 lợi ích.
9. Ánh xạ: `fact_sales` (grain order_item) tương ứng lớp nào trong ODS/DIM/DWD/DWS/ADS? Còn một bảng "doanh thu theo ngày × ngành hàng" tính sẵn thuộc lớp nào?
10. "Conformed dimension" là gì và vì sao nó giúp so sánh được nhiều bảng fact với nhau?
