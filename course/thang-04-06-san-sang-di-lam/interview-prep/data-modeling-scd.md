# Data Modeling & SCD — Q&A phỏng vấn (vòng riêng của DE)

> Phỏng vấn DE thường có **một vòng data modeling** mà SWE không có. Junior phải nói trơn: OLTP vs OLAP, star vs snowflake, grain, surrogate key, và **SCD Type 1/2**. Tất cả nối thẳng với Tháng 1 (mô hình chiều) + Tháng 3 (Iceberg MERGE).
>
> Câu hỏi (EN) + ý trả lời. Khi phỏng vấn, **trả lời bằng tiếng Anh** + neo vào dự án thật của bạn.

### Q1. OLTP vs OLAP?
- **OLTP** (transactional): nhiều ghi nhỏ, chuẩn hóa cao (3NF), tối ưu cho insert/update đơn lẻ (vd hệ đặt hàng). **OLAP** (analytical): đọc-nhiều, **denormalized** (star schema), tối ưu cho quét/tổng hợp lớn.
- *EN:* "OLTP is normalized for fast single-row writes; OLAP is denormalized — star schemas — for fast aggregations over lots of rows. My warehouse layer is OLAP; the source order system is OLTP."

### Q2. Star vs Snowflake schema?
- **Star:** 1 bảng **fact** ở giữa + các **dimension** denormalized xung quanh (ít JOIN, nhanh). **Snowflake:** dimension được chuẩn hóa thêm (nhiều JOIN, tiết kiệm chỗ, khó query hơn).
- *EN:* "I default to **star** — fewer joins, easier for analysts. I'd snowflake only a dimension that's huge and highly redundant."

### Q3. Fact vs Dimension? Grain là gì?
- **Fact:** sự kiện đo được (sales, events) — chứa **measures** (numeric) + **foreign keys** tới dim. **Dimension:** ngữ cảnh mô tả (customer, product, date).
- **Grain** = "một dòng fact đại diện cho cái gì". Phải **khai báo grain trước tiên**.
- *EN:* "In my project, `fact_sales` is at **order-line grain** — one row per order_item — with measures quantity/gross/discount/net and FKs to dim_customer, dim_product, dim_date."

### Q4. Surrogate key vs natural key?
- **Natural key:** id từ nguồn (vd `customer_id`). **Surrogate key:** khóa nhân tạo (vd `customer_sk` tự tăng) trong warehouse.
- *Vì sao surrogate:* tách warehouse khỏi thay đổi nguồn, và **bắt buộc cho SCD Type 2** (cùng `customer_id` natural nhưng nhiều `customer_sk` qua các phiên bản).

### Q5. ⭐ Slowly Changing Dimension — Type 1 vs 2 vs 3?
- **Type 1:** ghi đè (mất lịch sử). Vd sửa lỗi chính tả tên.
- **Type 2:** **giữ lịch sử** — tạo dòng MỚI khi thuộc tính đổi, dùng `effective_date` / `expiry_date` / `is_current`. Vd khách đổi thành phố → đơn cũ vẫn quy về thành phố *tại thời điểm mua*.
- **Type 3:** giữ giá trị "trước/sau" trong 2 cột (ít dùng).
- *EN:* "Type 2 is the important one. When a customer's city changes, I close the current row (`expiry_date`, `is_current=false`) and insert a new version with a new surrogate key. The fact joins on the surrogate key valid **at the order date**, so historical reports stay correct — that's the whole point of SCD2."

### Q6. ⭐ Làm SCD Type 2 trong thực tế thế nào? (rất hay hỏi code/logic)
Logic (đã làm ở Tháng 1 với SQL và Tháng 3 với Iceberg `MERGE`):
1. So sánh bản ghi nguồn mới với dòng `is_current=true`.
2. Nếu thuộc tính theo dõi **đổi**: `UPDATE` dòng cũ (`expiry_date = today`, `is_current=false`) **và** `INSERT` dòng mới (`effective_date=today`, `is_current=true`, surrogate key mới).
3. Nếu khách mới: insert dòng đầu.
- *EN, neo dự án:* "In Month 3 I implemented this with an Iceberg `MERGE INTO` — matched-and-changed rows get expired, new versions inserted. The fact table picks the surrogate key where `order_date BETWEEN effective_date AND expiry_date`, not the current one."
- **Bẫy quan trọng để nói ra:** gắn fact vào surrogate key **theo thời điểm sự kiện** (`BETWEEN effective/expiry`), KHÔNG phải `is_current=true`. Nói được câu này = bạn thực sự hiểu SCD2.

### Q7. Normalization (3NF) — khi nào dùng ở đâu?
- 3NF cho **OLTP/staging** (toàn vẹn, ít trùng); **denormalize** ở gold/marts cho tốc độ đọc. *EN:* "Normalize on the way in, denormalize on the way out."

### Q8. Medallion (bronze/silver/gold) liên hệ modeling thế nào?
- bronze = raw thô; silver = sạch/chuẩn hóa/dedupe (gần 3NF); **gold = dimensional (star) cho tiêu dùng**. Mô hình chiều sống ở **gold**.

## Đề tự luyện
1. Design a star schema for an e-commerce sales report. State the grain first. (chính là `fact_sales` của bạn)
2. Walk me through implementing SCD Type 2 for a customer dimension.
3. Why surrogate keys? When would natural keys be fine?
4. A report's historical numbers changed after a customer moved cities — what went wrong? (gợi ý: dùng `is_current` thay vì `BETWEEN effective/expiry`)

## Liên hệ khóa học (kể từ kinh nghiệm thật — lợi thế của bạn)
- Tháng 1 (`thang-01/tuan-04-data-modeling/`): bạn đã thiết kế star schema + SCD2 bằng SQL.
- Tháng 3 (`thang-03/tuan-09-lakehouse-iceberg/`): SCD2/upsert bằng Iceberg `MERGE` + time-travel.
→ Khi phỏng vấn, **kể "tôi đã làm cái này"**, không phải "tôi đã đọc về nó".
