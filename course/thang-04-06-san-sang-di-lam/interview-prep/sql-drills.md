# SQL Interview Drills cho Junior DE — ✅ đã verify trên dữ liệu khóa học

> SQL là kỹ năng số 1 ở phỏng vấn DE. Bộ này **tự chứa**: mọi truy vấn **chạy được trên Postgres + dữ liệu e-commerce của khóa** (Tháng 1), và **mọi kết quả mong đợi đã được chạy thật để xác minh** (seed 42). Đề bài viết **tiếng Anh** (giống phỏng vấn thật ở WA); ghi chú tiếng Việt.
>
> 👉 Để **luyện số lượng lớn** (kiểu FAANG, nhiều dạng), dùng **DataLemur** và **StrataScratch** (xem cuối file). Bộ này lo phần *cốt lõi DE* + cho bạn môi trường chạy thật.

## Chuẩn bị dữ liệu (1 lần)
Dựng Postgres + nạp 4 bảng thô (giống lab Tháng 1 Tuần 3):
```bash
cd ../../thang-01/datasets && python generate_data.py           # tạo output/*.csv (seed 42)
cd ../docker && cp .env.example .env && docker compose up -d postgres
# tạo bảng + nạp (xem thang-01/tuan-03-sql/lab.md để có DDL + \copy đầy đủ)
```
Schema: `customers(customer_id, full_name, email, city, country, segment, signup_date)` · `products(product_id, product_name, category, subcategory, unit_price, cost)` · `orders(order_id, customer_id, order_date, order_status, payment_method, ship_city)` · `order_items(order_item_id, order_id, product_id, quantity, unit_price, discount)`.
**Doanh thu thuần 1 dòng = `quantity * unit_price * (1 - discount)`.** Kết nối: `docker compose exec postgres psql -U deuser -d dwh`.

> 💡 Cách luyện: đọc đề → **tự viết SQL trước** → mở `<details>` so lời giải → chạy → đối chiếu số đã verify. Nói to cách bạn nghĩ (interviewer thích nghe quá trình).

---

## Nhóm A — Cơ bản (SELECT / GROUP BY)

### A1. Customers per segment
> *How many customers are in each segment? Order by count descending.*
<details><summary>Lời giải</summary>

```sql
SELECT segment, count(*) AS n
FROM customers GROUP BY segment ORDER BY n DESC;
```
**Verified:** `Home Office 168 · Consumer 167 · Corporate 165` (tổng 500).
</details>

### A2. Order status breakdown
> *Show the count of orders by status.*
<details><summary>Lời giải</summary>

```sql
SELECT order_status, count(*) AS n FROM orders GROUP BY order_status ORDER BY order_status;
```
**Verified:** `cancelled 790 · completed 3375 · returned 835` (tổng 5000). *Điểm phỏng vấn:* nhớ rằng phân tích doanh thu thường **chỉ tính `completed`**.
</details>

---

## Nhóm B — Aggregation + JOIN + HAVING

### B3. Revenue by category (completed only)
> *Total net revenue per product category, completed orders only, highest first.*
<details><summary>Lời giải</summary>

```sql
SELECT p.category,
       round(sum(oi.quantity * oi.unit_price * (1 - oi.discount))) AS revenue
FROM order_items oi
JOIN orders   o ON o.order_id = oi.order_id
JOIN products p ON p.product_id = oi.product_id
WHERE o.order_status = 'completed'
GROUP BY p.category
ORDER BY revenue DESC;
```
**Verified:** Electronics `87,316,984,000` · Sports `26,222,691,650` · Fashion `14,748,188,250` · Home `9,819,792,250` · Books `1,647,266,350`. **Tổng = 139,754,922,500** (self-check khớp số canonical của khóa). *Điểm phỏng vấn:* JOIN 3 bảng + lọc trên bảng `orders` trong khi tổng hợp ở grain `order_items`.
</details>

### B4. Average Order Value (AOV)
> *What is the average order value (net revenue per completed order)?*
<details><summary>Lời giải</summary>

```sql
SELECT round(sum(oi.quantity*oi.unit_price*(1-oi.discount)) / count(DISTINCT o.order_id)) AS aov,
       count(DISTINCT o.order_id) AS completed_orders
FROM order_items oi JOIN orders o ON o.order_id = oi.order_id
WHERE o.order_status = 'completed';
```
**Verified:** `aov = 41,408,866` trên `3,375` đơn completed. *Bẫy:* phải `count(DISTINCT order_id)` (mỗi đơn nhiều dòng hàng) — đừng chia cho số dòng.
</details>

### B5. "Bad order" rate
> *What percentage of all orders are cancelled or returned?*
<details><summary>Lời giải</summary>

```sql
SELECT round(100.0 * count(*) FILTER (WHERE order_status IN ('cancelled','returned')) / count(*), 1) AS bad_rate_pct
FROM orders;
```
**Verified:** `32.5` (%). *Điểm phỏng vấn:* `FILTER (WHERE ...)` của Postgres gọn hơn `CASE`; biết cả hai.
</details>

---

## Nhóm C — JOIN nâng cao / anti-join

### C6. Top 10 spenders
> *Top 10 customers by total completed spend.*
<details><summary>Lời giải</summary>

```sql
SELECT o.customer_id, round(sum(oi.quantity*oi.unit_price*(1-oi.discount))) AS spend
FROM order_items oi JOIN orders o ON o.order_id = oi.order_id
WHERE o.order_status='completed'
GROUP BY o.customer_id ORDER BY spend DESC LIMIT 10;
```
**Verified (top 3):** `#467 → 1,149,799,800` · `#317 → 861,372,850` · `#108 → 775,044,150`.
</details>

### C7. Customers with NO completed order (anti-join)
> *Which customers have never had a completed order?*
<details><summary>Lời giải</summary>

```sql
SELECT c.customer_id, c.full_name
FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM orders o
                  WHERE o.customer_id = c.customer_id AND o.order_status='completed');
```
**Verified:** trả về **0 dòng** trên seed này (mọi khách đều có ≥1 đơn completed). *Điểm phỏng vấn:* đây là **anti-join** — interviewer hỏi 3 cách (`NOT EXISTS`, `LEFT JOIN ... IS NULL`, `NOT IN` (cẩn thận NULL)). `NOT EXISTS` thường an toàn/nhanh nhất. Việc kết quả rỗng là *do dữ liệu sạch*, không phải sai SQL — nói rõ điều này khi trình bày.
</details>

---

## Nhóm D — Window functions (PHẦN TÁCH BẠN KHỎI ỨNG VIÊN KHÁC)

### ⭐ D8. Top-3 products per category (top-N theo nhóm — "bar junior")
> *For each category, list the top 3 products by completed revenue.*
<details><summary>Lời giải</summary>

```sql
WITH prod_rev AS (
  SELECT p.category, oi.product_id,
         sum(oi.quantity*oi.unit_price*(1-oi.discount)) AS rev,
         row_number() OVER (PARTITION BY p.category
                            ORDER BY sum(oi.quantity*oi.unit_price*(1-oi.discount)) DESC) AS rn
  FROM order_items oi
  JOIN orders   o ON o.order_id = oi.order_id
  JOIN products p ON p.product_id = oi.product_id
  WHERE o.order_status='completed'
  GROUP BY p.category, oi.product_id)
SELECT category, product_id, round(rev) AS rev
FROM prod_rev WHERE rn <= 3 ORDER BY category, rn;
```
**Verified:** **15 dòng** (5 category × 3). *Đây là câu **kinh điển nhất** của phỏng vấn DE.* Phải làm trơn tru: `ROW_NUMBER` (loại trùng hạng), `RANK`/`DENSE_RANK` (giữ đồng hạng) — biết khi nào dùng cái nào.
</details>

### D9. Monthly revenue + running total
> *Monthly completed revenue with a cumulative running total.*
<details><summary>Lời giải</summary>

```sql
WITH monthly AS (
  SELECT to_char(o.order_date,'YYYY-MM') AS ym,
         sum(oi.quantity*oi.unit_price*(1-oi.discount)) AS rev
  FROM order_items oi JOIN orders o ON o.order_id = oi.order_id
  WHERE o.order_status='completed' GROUP BY 1)
SELECT ym, round(rev) AS rev,
       round(sum(rev) OVER (ORDER BY ym)) AS running_total
FROM monthly ORDER BY ym;
```
**Verified:** **19 tháng** (2023-06 → 2024-12). 3 tháng đầu: `2023-06 2,948,584,250 / running 2,948,584,250` · `2023-07 2,903,343,700 / 5,851,927,950` · `2023-08 3,172,199,950 / 9,024,127,900`.
</details>

### ⭐ D10. Month-over-month growth % (period-over-period — "bar junior")
> *Month-over-month % change in completed revenue.*
<details><summary>Lời giải</summary>

```sql
WITH monthly AS (
  SELECT to_char(o.order_date,'YYYY-MM') AS ym,
         sum(oi.quantity*oi.unit_price*(1-oi.discount)) AS rev
  FROM order_items oi JOIN orders o ON o.order_id = oi.order_id
  WHERE o.order_status='completed' GROUP BY 1)
SELECT ym, round(rev) AS rev,
       round(100.0*(rev - lag(rev) OVER (ORDER BY ym)) / lag(rev) OVER (ORDER BY ym), 1) AS mom_pct
FROM monthly ORDER BY ym;
```
**Verified (4 tháng đầu):** `2023-06 (—)` · `2023-07 -1.5%` · `2023-08 +9.3%` · `2023-09 +7.5%`. *`LAG` + `top-N per group` (D8) là **hai mẫu phân định junior** — luyện cho nhuyễn.*
</details>

### D11. Rank customers by spend
> *Rank customers by total completed spend (dense rank).*
<details><summary>Lời giải</summary>

```sql
SELECT o.customer_id,
       round(sum(oi.quantity*oi.unit_price*(1-oi.discount))) AS spend,
       dense_rank() OVER (ORDER BY sum(oi.quantity*oi.unit_price*(1-oi.discount)) DESC) AS spend_rank
FROM order_items oi JOIN orders o ON o.order_id = oi.order_id
WHERE o.order_status='completed' GROUP BY o.customer_id ORDER BY spend_rank LIMIT 10;
```
**Verified:** hạng 1 = `#467` (`1,149,799,800`). *Phỏng vấn hay hỏi:* khác nhau `ROW_NUMBER` vs `RANK` vs `DENSE_RANK` khi có đồng hạng.
</details>

---

## Nhóm E — CTE / subquery / NULL / dedup

### E12. Customers above average spend (CTE + subquery)
> *Customers whose total completed spend exceeds the average customer spend.*
<details><summary>Lời giải</summary>

```sql
WITH spend AS (
  SELECT o.customer_id, sum(oi.quantity*oi.unit_price*(1-oi.discount)) AS s
  FROM order_items oi JOIN orders o ON o.order_id = oi.order_id
  WHERE o.order_status='completed' GROUP BY o.customer_id)
SELECT count(*) AS above_avg
FROM spend WHERE s > (SELECT avg(s) FROM spend);
```
**Verified:** `236` khách trên mức trung bình (avg ≈ `279,509,845`). *Điểm phỏng vấn:* CTE cho dễ đọc; subquery scalar `(SELECT avg(s) ...)` cho ngưỡng.
</details>

### E13. Detect duplicate keys (mẫu dedup)
> *Are there duplicate `order_item_id` values? (data-quality check)*
<details><summary>Lời giải</summary>

```sql
SELECT order_item_id, count(*) FROM order_items GROUP BY order_item_id HAVING count(*) > 1;
-- Mẫu dedup giữ-1-dòng (rất hay dùng trong ETL):
-- DELETE pattern: row_number() OVER (PARTITION BY <business_key> ORDER BY <tiebreak>) > 1
```
**Verified:** **0 dòng trùng** (PK sạch). *Điểm phỏng vấn:* nêu được **mẫu dedup bằng `ROW_NUMBER`** — chính là thứ bạn dùng ở silver layer (DE rất hay hỏi).
</details>

### F14. 2nd-highest product per category (DENSE_RANK = 2)
> *Find the second-best-selling product (by revenue) in each category.*
<details><summary>Lời giải</summary>

```sql
WITH r AS (
  SELECT p.category, oi.product_id,
         sum(oi.quantity*oi.unit_price*(1-oi.discount)) AS rev,
         dense_rank() OVER (PARTITION BY p.category
                            ORDER BY sum(oi.quantity*oi.unit_price*(1-oi.discount)) DESC) AS dr
  FROM order_items oi JOIN orders o ON o.order_id=oi.order_id JOIN products p ON p.product_id=oi.product_id
  WHERE o.order_status='completed' GROUP BY p.category, oi.product_id)
SELECT category, product_id, round(rev) FROM r WHERE dr = 2 ORDER BY category;
```
**Verified:** **5 dòng** (mỗi category 1). *Biến thể "Nth-highest" là câu phỏng vấn rất phổ biến — `DENSE_RANK = N`.*
</details>

---

## Checklist tự đánh giá (đạt "bar junior DE" về SQL khi…)
- [ ] Viết trơn **top-N theo nhóm** (D8) và **period-over-period/MoM** (D10) — 2 mẫu phân định.
- [ ] Phân biệt `ROW_NUMBER` / `RANK` / `DENSE_RANK` và nói được khi nào dùng.
- [ ] Làm anti-join 3 cách; biết bẫy `NOT IN` + NULL.
- [ ] `count(DISTINCT ...)` đúng khi grain nhiều dòng/đơn (bẫy AOV).
- [ ] CTE cho truy vấn nhiều tầng; nêu được mẫu **dedup bằng ROW_NUMBER** (ngữ cảnh ETL).

## Luyện thêm (số lượng lớn)
- **DataLemur** (datalemur.com) — câu hỏi SQL kiểu FAANG, có phân loại theo công ty/độ khó. Tập trung dạng window + top-N + period-over-period.
- **StrataScratch** (stratascratch.com) — nhiều bài SQL/Python thực tế, có giải thích.
- Mẹo WA-SME: phỏng vấn SME thường thiên **SQL thực dụng trên dữ liệu nghiệp vụ** (giống bộ này) hơn là câu đố thuật toán — luyện kể *vì sao* bạn viết truy vấn thế, không chỉ viết đúng.
