# Lab Tuần 3 — SQL thực hành trên PostgreSQL 16

> Đi kèm `giao-an.md`. Học lý thuyết tới đâu, mở lab gõ tới đó. **Mọi truy vấn dưới đây đã được chạy thật trên Postgres 16** với bộ dữ liệu seed mặc định — số liệu mẫu của bạn sẽ **trùng khớp**.

## Mục tiêu lab

1. Tạo schema thô (4 bảng) và **nạp 4 file CSV** vào Postgres bằng `\copy`, kiểm tra số dòng.
2. Luyện **30+ truy vấn** tăng dần: từ `SELECT` cơ bản → `GROUP BY` → `JOIN` → subquery/CTE → **window functions** → phân tích thực chiến.
3. Tự làm **6 bài tập** (có lời giải gợi ý) và nộp **1 file `.sql`**.

**Ước lượng thời gian**: ~10–14h (Chuẩn bị ~1h · Nhóm A–E ~7–9h · Bài tập tự làm ~2–3h).

---

## Chuẩn bị

### Bước 0 — Bật môi trường & sinh dữ liệu

```bash
# 1) Bật Postgres (xem docker/README-setup.md nếu lần đầu)
cd thang-01/docker
docker compose up -d postgres
docker compose ps                      # postgres phải "healthy"

# 2) Sinh dữ liệu (nếu output/ chưa có CSV)
cd ../datasets
python generate_data.py                # tạo 4 file CSV + customer_updates.csv vào output/
```

### Bước 1 — Tạo schema thô (DDL cho 4 bảng)

Lưu đoạn dưới thành **`thang-01/docker/initdb/01_schema_raw.sql`**. Nếu DB *mới tạo lần đầu*, Postgres sẽ tự chạy file trong `initdb/`. Nếu DB **đã tồn tại** (bạn đã `up` trước đó), file `initdb/` **không tự chạy lại** — hãy chạy tay (Bước 1b).

```sql
-- thang-01/docker/initdb/01_schema_raw.sql
-- Schema "thô" (raw) của bộ dữ liệu e-commerce — dùng cho Tuần 3.
-- Thứ tự tạo: bảng cha trước (customers, products), bảng con sau (orders, order_items).

DROP TABLE IF EXISTS order_items, orders, products, customers CASCADE;

CREATE TABLE customers (
    customer_id  INTEGER PRIMARY KEY,
    full_name    TEXT,
    email        TEXT,
    city         TEXT,
    country      TEXT,
    segment      TEXT,                 -- Consumer / Corporate / Home Office
    signup_date  DATE
);

CREATE TABLE products (
    product_id   INTEGER PRIMARY KEY,
    product_name TEXT,
    category     TEXT,                 -- Electronics / Home / Fashion / Books / Sports
    subcategory  TEXT,
    unit_price   BIGINT,               -- VND: dùng BIGINT vì giá lớn, tổng tới hàng chục tỉ
    cost         BIGINT
);

CREATE TABLE orders (
    order_id       INTEGER PRIMARY KEY,
    customer_id    INTEGER REFERENCES customers(customer_id),
    order_date     DATE,
    order_status   TEXT,               -- completed (~67%) / cancelled / returned
    payment_method TEXT,
    ship_city      TEXT
);

CREATE TABLE order_items (
    order_item_id INTEGER PRIMARY KEY,
    order_id      INTEGER REFERENCES orders(order_id),
    product_id    INTEGER REFERENCES products(product_id),
    quantity      INTEGER,
    unit_price    BIGINT,              -- giá bán tại thời điểm mua
    discount      NUMERIC(4,2)         -- tỉ lệ giảm giá 0.00–0.15
);
```

#### Bước 1b — Chạy schema bằng tay (cách chắc chắn nhất)

```bash
cd thang-01/docker
# Copy file schema vào container rồi chạy:
docker compose cp initdb/01_schema_raw.sql postgres:/tmp/01_schema_raw.sql
docker compose exec postgres psql -U deuser -d dwh -f /tmp/01_schema_raw.sql
# Kỳ vọng: DROP TABLE / CREATE TABLE × 4 (NOTICE "does not exist, skipping" ở lần đầu là bình thường)
```

> 💡 Hoặc mở **pgAdmin → Query Tool**, dán toàn bộ nội dung file, nhấn ▶ (F5).

### Bước 2 — Copy CSV vào container & nạp bằng `\copy`

`\copy` (meta-command của psql) đọc file ở phía *client*, không cần quyền superuser. Trước tiên đưa 4 CSV vào trong container:

```bash
cd thang-01/docker
docker compose cp ../datasets/output/customers.csv   postgres:/tmp/customers.csv
docker compose cp ../datasets/output/products.csv    postgres:/tmp/products.csv
docker compose cp ../datasets/output/orders.csv      postgres:/tmp/orders.csv
docker compose cp ../datasets/output/order_items.csv postgres:/tmp/order_items.csv
```

Vào psql và nạp (chú ý: `\copy` **không** kết thúc bằng `;`):

```bash
docker compose exec postgres psql -U deuser -d dwh
```
```text
\copy customers   FROM '/tmp/customers.csv'   CSV HEADER
\copy products    FROM '/tmp/products.csv'    CSV HEADER
\copy orders      FROM '/tmp/orders.csv'      CSV HEADER
\copy order_items FROM '/tmp/order_items.csv' CSV HEADER
```
Kỳ vọng in ra: `COPY 500`, `COPY 100`, `COPY 5000`, `COPY 14858`.

### Bước 3 — Kiểm tra số dòng (BẮT BUỘC)

```sql
SELECT 'customers'   AS bang, count(*) FROM customers
UNION ALL SELECT 'products',    count(*) FROM products
UNION ALL SELECT 'orders',      count(*) FROM orders
UNION ALL SELECT 'order_items', count(*) FROM order_items;
```

**Kết quả phải đúng**:

```
    bang     | count
-------------+-------
 customers   |   500
 products    |   100
 orders      |  5000
 order_items | 14858
```

> ❗ Nếu số dòng *không khớp*: nạp lại. Lỗi hay gặp: chạy `\copy` 2 lần ⇒ trùng PK (`duplicate key value violates unique constraint`). Khi đó `TRUNCATE order_items, orders, products, customers;` rồi nạp lại từ đầu. Thứ tự nạp: cha (`customers`, `products`) trước, con (`orders`, `order_items`) sau — nếu không sẽ vướng khóa ngoại.

> 🛟 **Lệnh psql tiện dụng**: `\dt` (liệt kê bảng), `\d orders` (xem cấu trúc bảng), `\x` (bật chế độ hiển thị dọc cho dòng dài), `\timing` (đo thời gian), `\q` (thoát).

---

## Nhóm A — SELECT, WHERE, ORDER BY, LIMIT, DISTINCT *(làm quen)*

### A1. 10 khách hàng đầu tiên (id, tên, thành phố, phân khúc)
```sql
SELECT customer_id, full_name, city, segment
FROM customers
ORDER BY customer_id
LIMIT 10;
```
*Kỳ vọng:* 10 dòng, `customer_id` 1→10.

### A2. Các thành phố (city) khác nhau của khách hàng
```sql
SELECT DISTINCT city FROM customers ORDER BY city;
```
*Kỳ vọng:* **8** thành phố (Cần Thơ, Hà Nội, Hải Phòng, Huế, Hồ Chí Minh, Nha Trang, Đà Lạt, Đà Nẵng).

### A3. Sản phẩm thuộc ngành hàng Electronics, sắp theo giá giảm dần
```sql
SELECT product_name, subcategory, unit_price
FROM products
WHERE category = 'Electronics'
ORDER BY unit_price DESC;
```
*Kỳ vọng:* 22 dòng (số sản phẩm Electronics), giá giảm dần.

### A4. 10 sản phẩm đắt nhất toàn cửa hàng
```sql
SELECT product_name, category, unit_price
FROM products
ORDER BY unit_price DESC
LIMIT 10;
```
*Kỳ vọng:* 10 dòng; giá cao nhất là một sản phẩm Electronics.

### A5. Đơn hàng đặt trong Quý 1/2024 (dùng BETWEEN)
```sql
SELECT order_id, order_date, order_status
FROM orders
WHERE order_date BETWEEN DATE '2024-01-01' AND DATE '2024-03-31'
ORDER BY order_date;
```
*Kỳ vọng:* các đơn có `order_date` nằm trong T1–T3/2024.

### A6. Số ngành hàng, số phương thức thanh toán, số thành phố khác nhau
```sql
SELECT
    (SELECT count(DISTINCT category)       FROM products) AS so_nganh_hang,
    (SELECT count(DISTINCT payment_method) FROM orders)   AS so_pttt,
    (SELECT count(DISTINCT city)           FROM customers) AS so_thanh_pho;
```
*Kỳ vọng:* `5 | 4 | 8`.

---

## Nhóm B — Toán tử lọc, NULL, CASE *(lọc & phân loại)*

### B1. Khách Corporate hoặc Home Office ở Đà Nẵng (chú ý ngoặc với AND/OR)
```sql
SELECT full_name, city, segment
FROM customers
WHERE (segment = 'Corporate' OR segment = 'Home Office')
  AND city = 'Đà Nẵng';
```
*Kỳ vọng:* chỉ khách Đà Nẵng thuộc 1 trong 2 phân khúc.

### B2. Khách thuộc 2 phân khúc trên — viết gọn bằng IN
```sql
SELECT full_name, segment
FROM customers
WHERE segment IN ('Corporate', 'Home Office')
ORDER BY segment;
```
*Kỳ vọng:* tương đương B1 nhưng không ràng buộc thành phố.

### B3. Sản phẩm có mã bắt đầu bằng 'ELE' (LIKE)
```sql
SELECT product_name, category FROM products
WHERE product_name LIKE 'ELE%';
```
*Kỳ vọng:* **22** dòng (mã `ELE-xxxx`).

### B4. Khách ở "Hồ Chí Minh" — không phân biệt hoa/thường, có dấu (ILIKE)
```sql
SELECT full_name, city FROM customers
WHERE city ILIKE '%chí minh%';
```
*Kỳ vọng:* **68** dòng.

### B5. Kiểm tra dữ liệu thiếu: có khách nào thiếu email/segment không? (IS NULL)
```sql
SELECT count(*) AS thieu_email   FROM customers WHERE email   IS NULL;
SELECT count(*) AS thieu_segment FROM customers WHERE segment IS NULL;
```
*Kỳ vọng:* `0` và `0` — dữ liệu sạch (đây là một bước data-quality điển hình).

### B6. Hiển thị segment, thay NULL bằng 'Unknown' (COALESCE)
```sql
SELECT customer_id, COALESCE(segment, 'Unknown') AS segment
FROM customers
ORDER BY customer_id
LIMIT 5;
```
*Kỳ vọng:* dữ liệu này không NULL nên hiện đúng segment — đây là *thói quen phòng thủ* cho dữ liệu thực.

### B7. Phân loại sản phẩm theo phân khúc giá (CASE WHEN)
```sql
SELECT product_name, unit_price,
       CASE
           WHEN unit_price >= 10000000 THEN 'Cao cấp'
           WHEN unit_price >= 2000000  THEN 'Trung cấp'
           ELSE 'Phổ thông'
       END AS phan_khuc_gia
FROM products
ORDER BY unit_price DESC
LIMIT 8;
```
*Kỳ vọng:* sản phẩm đắt nhất gắn nhãn `Cao cấp`.

---

## Nhóm C — Hàm tổng hợp, GROUP BY, HAVING *(tổng hợp)*

### C1. Đếm khách theo từng phân khúc (segment)
```sql
SELECT segment, count(*) AS so_kh
FROM customers
GROUP BY segment
ORDER BY so_kh DESC;
```
*Kỳ vọng:*
```
   segment   | so_kh
-------------+-------
 Home Office |   168
 Consumer    |   167
 Corporate   |   165
```

### C2. Đếm đơn theo trạng thái (order_status)
```sql
SELECT order_status, count(*) AS so_don
FROM orders
GROUP BY order_status
ORDER BY so_don DESC;
```
*Kỳ vọng:* `completed 3375`, `returned 835`, `cancelled 790`.

### C3. Thống kê giá theo ngành hàng (min/avg/max + số SP)
```sql
SELECT category,
       count(*)               AS so_sp,
       min(unit_price)        AS re_nhat,
       round(avg(unit_price)) AS gia_tb,
       max(unit_price)        AS dat_nhat
FROM products
GROUP BY category
ORDER BY gia_tb DESC;
```
*Kỳ vọng:* 5 ngành hàng; `Electronics` có `gia_tb` cao nhất.

### C4. Số đơn theo phương thức thanh toán
```sql
SELECT payment_method, count(*) AS so_don
FROM orders
GROUP BY payment_method
ORDER BY so_don DESC;
```
*Kỳ vọng:* 4 dòng, tổng = 5000.

### C5. Số khách theo (thành phố, phân khúc) — gộp nhiều cột
```sql
SELECT city, segment, count(*) AS so_kh
FROM customers
GROUP BY city, segment
ORDER BY city, segment;
```
*Kỳ vọng:* tối đa 8×3 = 24 dòng tổ hợp.

### C6. Chỉ giữ thành phố có > 60 khách (HAVING)
```sql
SELECT city, count(*) AS so_kh
FROM customers
GROUP BY city
HAVING count(*) > 60
ORDER BY so_kh DESC;
```
*Kỳ vọng:* các thành phố đông khách nhất (mỗi thành phố ~60 khách do chia ngẫu nhiên đều).

---

## Nhóm D — JOIN *(nối bảng — phần quan trọng nhất)*

### D1. Mỗi dòng hàng kèm tên sản phẩm & ngành hàng (INNER JOIN)
```sql
SELECT oi.order_item_id, p.product_name, p.category,
       oi.quantity, oi.unit_price, oi.discount
FROM order_items oi
JOIN products p ON oi.product_id = p.product_id
ORDER BY oi.order_item_id
LIMIT 5;
```
*Kỳ vọng:* 5 dòng đầu của `order_items` được "dán" thêm tên sản phẩm.

### D2. Doanh thu theo ngành hàng — CHỈ đơn completed (JOIN 3 bảng)
```sql
SELECT p.category,
       round(SUM(oi.quantity * oi.unit_price * (1 - oi.discount))) AS doanh_thu
FROM order_items oi
JOIN orders   o ON oi.order_id   = o.order_id
JOIN products p ON oi.product_id = p.product_id
WHERE o.order_status = 'completed'
GROUP BY p.category
ORDER BY doanh_thu DESC;
```
*Kỳ vọng:*
```
  category   |  doanh_thu
-------------+-------------
 Electronics | 87316984000
 Sports      | 26222691650
 Fashion     | 14748188250
 Home        |  9819792250
 Books       |  1647266350
```
*(Tổng 5 dòng = 139.754.922.500 — sẽ tái xuất hiện ở D5/AOV.)*

### D3. Top 10 sản phẩm theo doanh thu (completed)
```sql
SELECT p.product_id, p.product_name, p.category,
       round(SUM(oi.quantity * oi.unit_price * (1 - oi.discount))) AS doanh_thu
FROM order_items oi
JOIN orders   o ON oi.order_id   = o.order_id
JOIN products p ON oi.product_id = p.product_id
WHERE o.order_status = 'completed'
GROUP BY p.product_id, p.product_name, p.category
ORDER BY doanh_thu DESC
LIMIT 10;
```
*Kỳ vọng:* hạng 1 = `ELE-0091` (~8.352.497.200); top 10 đa số là Electronics.

### D4. Doanh thu theo từng khách hàng (JOIN 4 bảng → 1 khách qua nhiều đơn)
```sql
SELECT c.customer_id, c.full_name, c.city,
       round(SUM(oi.quantity * oi.unit_price * (1 - oi.discount))) AS tong_chi
FROM customers c
JOIN orders      o  ON c.customer_id = o.customer_id
JOIN order_items oi ON o.order_id    = oi.order_id
WHERE o.order_status = 'completed'
GROUP BY c.customer_id, c.full_name, c.city
ORDER BY tong_chi DESC
LIMIT 10;
```
*Kỳ vọng:* khách chi nhiều nhất là `customer_id = 467` (Dương Sơn, ~1.149.799.800).

### D5. AOV — giá trị đơn trung bình (completed)
```sql
SELECT count(*)            AS so_don,
       round(SUM(rev))     AS tong_doanh_thu,
       round(AVG(rev))     AS aov
FROM (
    SELECT o.order_id,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS rev
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY o.order_id
) t;
```
*Kỳ vọng:* `so_don = 3375`, `tong_doanh_thu = 139754922500` (khớp D2!), `aov ≈ 41408866`.

### D6. Doanh thu theo phương thức thanh toán (completed)
```sql
SELECT o.payment_method,
       count(DISTINCT o.order_id) AS so_don,
       round(SUM(oi.quantity * oi.unit_price * (1 - oi.discount))) AS doanh_thu
FROM orders o
JOIN order_items oi ON o.order_id = oi.order_id
WHERE o.order_status = 'completed'
GROUP BY o.payment_method
ORDER BY doanh_thu DESC;
```
*Kỳ vọng:* 4 dòng; `bank_transfer` đứng đầu (~37,6 tỉ).

### D7. Anti-join — khách CHƯA TỪNG đặt đơn (LEFT JOIN + IS NULL)
```sql
SELECT c.customer_id, c.full_name
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
WHERE o.order_id IS NULL;
```
*Kỳ vọng:* **0 dòng**. Đây là *bài học*: mọi khách trong bộ dữ liệu này đều có đơn ⇒ toàn vẹn tham chiếu sạch. Câu D8 chứng minh mẫu này *có* trả dòng khi thật sự tồn tại "mồ côi".

### D8. Chứng minh anti-join hoạt động — chèn dữ liệu mồ côi tạm thời rồi HOÀN TÁC
```sql
BEGIN;

-- chèn 1 khách chưa mua + 1 sản phẩm chưa bán (chỉ trong giao dịch này)
INSERT INTO customers(customer_id, full_name, email, city, country, segment, signup_date)
VALUES (9991, 'KH Chưa Mua', 'user9991@example.com', 'Hà Nội', 'Vietnam', 'Consumer', DATE '2024-01-01');
INSERT INTO products(product_id, product_name, category, subcategory, unit_price, cost)
VALUES (9991, 'SP Ế', 'Books', 'Tech', 100000, 60000);

-- LEFT JOIN: khách trái không match đơn nào → các cột của orders = NULL
SELECT c.customer_id, c.full_name, o.order_id
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
WHERE o.order_id IS NULL;                       -- → 1 dòng: khách 9991

-- RIGHT JOIN nhìn từ phía sản phẩm: sản phẩm phải không có dòng hàng nào
SELECT oi.order_item_id, p.product_id, p.product_name
FROM order_items oi
RIGHT JOIN products p ON oi.product_id = p.product_id
WHERE oi.order_item_id IS NULL;                 -- → 1 dòng: sản phẩm 9991

ROLLBACK;                                       -- HỦY mọi thay đổi → dữ liệu về đúng 500/100

-- xác nhận đã hoàn tác:
SELECT count(*) AS so_kh FROM customers;        -- → 500
```
*Kỳ vọng:* trong giao dịch thấy 1 dòng mỗi truy vấn; sau `ROLLBACK`, `customers` trở lại **500**. (Bạn vừa thấy LEFT vs RIGHT JOIN, và `BEGIN/ROLLBACK` an toàn để thử nghiệm.)

> 📐 **Vì sao không demo FULL OUTER JOIN trên 4 bảng này?** Vì khóa ngoại (FK) đảm bảo "mồ côi" chỉ có thể xuất hiện ở **một** phía của mỗi phép nối — nên trên dữ liệu sạch này `FULL` cho kết quả *trùng* `LEFT`/`RIGHT`/`INNER`. Để thấy `FULL` thực sự giữ dòng *cả hai* phía, dùng "bảng tức thời" `VALUES`:

### D8b. FULL OUTER JOIN — thấy rõ trên hai tập nhỏ `{1,2}` và `{2,3}`
```sql
SELECT a.x AS ben_trai, b.y AS ben_phai
FROM (VALUES (1), (2)) AS a(x)
FULL OUTER JOIN (VALUES (2), (3)) AS b(y) ON a.x = b.y
ORDER BY a.x;
```
*Kỳ vọng:* 3 dòng — `(1, NULL)` (chỉ bên trái), `(2, 2)` (khớp), `(NULL, 3)` (chỉ bên phải). Thử đổi `FULL OUTER` thành `INNER` / `LEFT` / `RIGHT` để so sự khác biệt.

### D9. Self-join — cặp sản phẩm cùng ngành hàng (gợi ý "mua kèm")
```sql
SELECT a.product_name AS sp_1, b.product_name AS sp_2, a.category
FROM products a
JOIN products b ON a.category = b.category
               AND a.product_id < b.product_id   -- '<' tránh trùng cặp & tự ghép
WHERE a.category = 'Home'
ORDER BY sp_1, sp_2
LIMIT 10;
```
*Kỳ vọng:* các cặp sản phẩm Home khác nhau, mỗi cặp xuất hiện đúng 1 lần.

---

## Nhóm E — Subquery, CTE, Window functions *(phân tích nâng cao)*

### E1. Sản phẩm đắt hơn giá trung bình toàn bộ (scalar subquery)
```sql
SELECT product_name, unit_price
FROM products
WHERE unit_price > (SELECT avg(unit_price) FROM products)
ORDER BY unit_price DESC;
```
*Kỳ vọng:* các sản phẩm trên mức giá trung bình (đa số Electronics & đồ giá cao).

### E2. Sản phẩm CHƯA TỪNG bán trong đơn completed (NOT EXISTS — an toàn với NULL)
```sql
SELECT p.product_id, p.product_name
FROM products p
WHERE NOT EXISTS (
    SELECT 1 FROM order_items oi
    JOIN orders o ON oi.order_id = o.order_id
    WHERE oi.product_id = p.product_id
      AND o.order_status = 'completed'
);
```
*Kỳ vọng:* **0 dòng** (mọi sản phẩm đều đã bán trong ít nhất 1 đơn completed) — cùng thông điệp như D7.

### E3. AOV viết bằng CTE (dễ đọc hơn D5)
```sql
WITH order_revenue AS (
    SELECT o.order_id,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS revenue
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY o.order_id
)
SELECT count(*)            AS so_don,
       round(AVG(revenue)) AS aov,
       round(SUM(revenue)) AS tong_doanh_thu
FROM order_revenue;
```
*Kỳ vọng:* `3375 | 41408866 | 139754922500`.

### E4. Top-3 sản phẩm theo doanh thu trong MỖI ngành hàng (ROW_NUMBER + PARTITION BY)
```sql
WITH prod_rev AS (
    SELECT p.category, p.product_name,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS revenue
    FROM order_items oi
    JOIN orders   o ON oi.order_id   = o.order_id
    JOIN products p ON oi.product_id = p.product_id
    WHERE o.order_status = 'completed'
    GROUP BY p.category, p.product_name
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY category ORDER BY revenue DESC) AS rn
    FROM prod_rev
)
SELECT category, product_name, round(revenue) AS revenue, rn
FROM ranked
WHERE rn <= 3
ORDER BY category, rn;
```
*Kỳ vọng:* 15 dòng (3 × 5 ngành). Ví dụ Books: `BOO-0014, BOO-0087, BOO-0013`; Home: `HOM-0024, HOM-0004, HOM-0082`.

### E5. Xếp hạng khách theo tổng chi (RANK)
```sql
SELECT c.customer_id, c.full_name,
       round(SUM(oi.quantity * oi.unit_price * (1 - oi.discount))) AS tong_chi,
       RANK() OVER (ORDER BY SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) DESC) AS hang
FROM customers c
JOIN orders      o  ON c.customer_id = o.customer_id
JOIN order_items oi ON o.order_id    = oi.order_id
WHERE o.order_status = 'completed'
GROUP BY c.customer_id, c.full_name
ORDER BY hang
LIMIT 10;
```
*Kỳ vọng:* hạng 1 = khách 467 (~1.149.799.800), hạng 2 = khách 317, hạng 3 = khách 108.

### E6. Doanh thu theo tháng + LŨY KẾ (SUM OVER ORDER BY month)
```sql
WITH monthly AS (
    SELECT date_trunc('month', o.order_date)::date AS thang,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS doanh_thu
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY 1
)
SELECT thang,
       round(doanh_thu)                            AS doanh_thu,
       round(SUM(doanh_thu) OVER (ORDER BY thang)) AS luy_ke
FROM monthly
ORDER BY thang;
```
*Kỳ vọng:* 19 dòng (T6/2023 → T12/2024). Tháng đầu `2023-06-01`: doanh_thu = luy_ke = 2.948.584.250. Dòng cuối `luy_ke` = 139.754.922.500.

### E7. Tăng trưởng doanh thu Tháng-qua-Tháng (LAG)
```sql
WITH monthly AS (
    SELECT date_trunc('month', o.order_date)::date AS thang,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS doanh_thu
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY 1
)
SELECT thang,
       round(doanh_thu)                            AS doanh_thu,
       round(LAG(doanh_thu) OVER (ORDER BY thang)) AS thang_truoc,
       round(100.0 * (doanh_thu - LAG(doanh_thu) OVER (ORDER BY thang))
                   / LAG(doanh_thu) OVER (ORDER BY thang), 1) AS tang_truong_pct
FROM monthly
ORDER BY thang;
```
*Kỳ vọng:* tháng đầu `thang_truoc`/`tang_truong_pct` = NULL; T7/2023 ≈ −1.5%; T8/2023 ≈ +9.3%.

### E8. Tỉ lệ đơn cancelled/returned theo tháng (CASE + GROUP BY)
```sql
SELECT date_trunc('month', order_date)::date AS thang,
       count(*) AS tong_don,
       round(100.0 * SUM(CASE WHEN order_status = 'cancelled' THEN 1 ELSE 0 END)
                   / count(*), 1) AS pct_huy,
       round(100.0 * SUM(CASE WHEN order_status = 'returned'  THEN 1 ELSE 0 END)
                   / count(*), 1) AS pct_tra
FROM orders
GROUP BY 1
ORDER BY 1;
```
*Kỳ vọng:* 19 dòng; T6/2023: tổng 94 đơn, pct_huy 13.8, pct_tra 12.8.

### E9. Cohort — số khách đăng ký theo tháng (date_trunc trên signup_date)
```sql
SELECT date_trunc('month', signup_date)::date AS thang_dang_ky,
       count(*) AS so_kh_moi
FROM customers
GROUP BY 1
ORDER BY 1;
```
*Kỳ vọng:* các tháng từ T1/2023 → T6/2024. T1/2023 = 21, T2/2023 = 25, T3/2023 = 35.

### E10. Số dòng hàng trung bình mỗi đơn (basket size, completed)
```sql
SELECT round(AVG(so_dong), 2) AS so_dong_tb
FROM (
    SELECT o.order_id, count(*) AS so_dong
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY o.order_id
) t;
```
*Kỳ vọng:* `≈ 2.98` dòng hàng / đơn.

### E11. Hàm ngày & chuỗi gộp chung (date_trunc, EXTRACT, interval, split_part)
```sql
SELECT o.order_id,
       o.order_date,
       EXTRACT(YEAR FROM o.order_date)        AS nam,
       date_trunc('month', o.order_date)::date AS dau_thang,
       o.order_date + INTERVAL '7 days'        AS han_giao,
       split_part(c.email, '@', 2)             AS email_domain
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
ORDER BY o.order_id
LIMIT 5;
```
*Kỳ vọng:* 5 dòng; `email_domain` = `example.com`; `han_giao` = `order_date` + 7 ngày.

---

## Nhóm F — Index & EXPLAIN *(vì sao chậm)*

### F1. Xem kế hoạch khi CHƯA có index (Seq Scan)
```sql
EXPLAIN SELECT * FROM orders WHERE customer_id = 467;
```
*Kỳ vọng:* node **`Seq Scan on orders`** kèm `Filter: (customer_id = 467)`. (Con số `cost`/`rows` chỉ minh họa, có thể khác chút trên máy bạn.)

### F2. Tạo index rồi xem lại kế hoạch (chuyển sang Index/Bitmap Scan)
```sql
CREATE INDEX idx_orders_customer_id ON orders(customer_id);
ANALYZE orders;                                  -- cập nhật thống kê để planner chọn đúng
EXPLAIN SELECT * FROM orders WHERE customer_id = 467;
```
*Kỳ vọng:* kế hoạch chuyển sang **`Bitmap Index Scan on idx_orders_customer_id`** (hoặc `Index Scan`) — không còn quét toàn bảng.

### F3. Dọn dẹp (xóa index thử nghiệm)
```sql
DROP INDEX idx_orders_customer_id;
```
*Kỳ vọng:* `DROP INDEX`. (Bài tập này chỉ để *quan sát* sự khác biệt; với 5000 dòng tốc độ chưa rõ rệt — trên triệu dòng thì rất rõ.)

---

## Bài tập tự làm

> Tự viết SQL trước, chạy, rồi mới mở "Lời giải gợi ý". Lưu mọi lời giải vào file nộp (xem §Nộp gì).

**BT1.** Liệt kê **5 thành phố giao hàng (`ship_city`) có nhiều đơn `completed` nhất**, kèm số đơn.

<details><summary>Lời giải gợi ý</summary>

```sql
SELECT ship_city, count(*) AS so_don
FROM orders
WHERE order_status = 'completed'
GROUP BY ship_city
ORDER BY so_don DESC
LIMIT 5;
```
</details>

**BT2.** Tính **lợi nhuận (profit) theo ngành hàng** cho đơn `completed`. Lợi nhuận 1 dòng hàng = `quantity * (oi.unit_price * (1 - discount) - p.cost)`. Sắp giảm dần.

<details><summary>Lời giải gợi ý</summary>

```sql
SELECT p.category,
       round(SUM(oi.quantity * (oi.unit_price * (1 - oi.discount) - p.cost))) AS loi_nhuan
FROM order_items oi
JOIN orders   o ON oi.order_id   = o.order_id
JOIN products p ON oi.product_id = p.product_id
WHERE o.order_status = 'completed'
GROUP BY p.category
ORDER BY loi_nhuan DESC;
```
*Lưu ý:* dùng `p.cost` (giá vốn) từ bảng `products`, và `oi.unit_price` (giá bán) từ `order_items`.
</details>

**BT3.** Với **mỗi phân khúc (segment)**, tìm **khách chi nhiều nhất** (tên + tổng chi, chỉ `completed`). *(Gợi ý: window `ROW_NUMBER() OVER (PARTITION BY segment ORDER BY tong_chi DESC)`.)*

<details><summary>Lời giải gợi ý</summary>

```sql
WITH chi_tieu AS (
    SELECT c.segment, c.customer_id, c.full_name,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS tong_chi
    FROM customers c
    JOIN orders      o  ON c.customer_id = o.customer_id
    JOIN order_items oi ON o.order_id    = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY c.segment, c.customer_id, c.full_name
),
xep_hang AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY segment ORDER BY tong_chi DESC) AS rn
    FROM chi_tieu
)
SELECT segment, full_name, round(tong_chi) AS tong_chi
FROM xep_hang
WHERE rn = 1
ORDER BY tong_chi DESC;
```
</details>

**BT4.** Đếm **số khách đã từng mua** so với **tổng số khách**, và tính **tỉ lệ kích hoạt (%)**. *(Gợi ý: `count(DISTINCT customer_id)` trên `orders` so với `count(*)` trên `customers`.)*

<details><summary>Lời giải gợi ý</summary>

```sql
SELECT
    (SELECT count(*) FROM customers)                       AS tong_kh,
    (SELECT count(DISTINCT customer_id) FROM orders)       AS kh_da_mua,
    round(100.0 * (SELECT count(DISTINCT customer_id) FROM orders)
                / (SELECT count(*) FROM customers), 1)     AS pct_kich_hoat;
```
*Kết quả:* `500 | 500 | 100.0` — mọi khách đều đã mua (khớp bài học D7).
</details>

**BT5.** Tính **doanh thu theo quý** (`completed`) bằng `date_trunc('quarter', ...)`, kèm **% so với tổng** doanh thu toàn kỳ (window `SUM() OVER ()`).

<details><summary>Lời giải gợi ý</summary>

```sql
WITH q AS (
    SELECT date_trunc('quarter', o.order_date)::date AS quy,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS doanh_thu
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY 1
)
SELECT quy,
       round(doanh_thu) AS doanh_thu,
       round(100.0 * doanh_thu / SUM(doanh_thu) OVER (), 1) AS pct_tong
FROM q
ORDER BY quy;
```
*Lưu ý:* `SUM(...) OVER ()` (ngoặc rỗng) = tổng *toàn bộ* các dòng → dùng làm mẫu số tính tỉ trọng.
</details>

**BT6.** *(Thử thách)* Với mỗi ngành hàng, tính **doanh thu tháng** và **% tăng trưởng so với tháng trước trong CÙNG ngành hàng** (`completed`). *(Gợi ý: `PARTITION BY category` kết hợp `LAG(...) OVER (PARTITION BY category ORDER BY thang)`.)*

<details><summary>Lời giải gợi ý</summary>

```sql
WITH cat_month AS (
    SELECT p.category,
           date_trunc('month', o.order_date)::date AS thang,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS doanh_thu
    FROM order_items oi
    JOIN orders   o ON oi.order_id   = o.order_id
    JOIN products p ON oi.product_id = p.product_id
    WHERE o.order_status = 'completed'
    GROUP BY p.category, 2
)
SELECT category, thang,
       round(doanh_thu) AS doanh_thu,
       round(100.0 * (doanh_thu - LAG(doanh_thu) OVER (PARTITION BY category ORDER BY thang))
                   / NULLIF(LAG(doanh_thu) OVER (PARTITION BY category ORDER BY thang), 0), 1)
           AS tang_truong_pct
FROM cat_month
ORDER BY category, thang;
```
*Lưu ý:* `NULLIF(..., 0)` để tránh chia cho 0 nếu tháng trước không có doanh thu.
</details>

---

## Nộp gì

- **1 file `.sql`** đặt tên `tuan-03-loi-giai.sql`, gồm:
  1. Lời giải đầy đủ **6 bài tập tự làm** (BT1–BT6), mỗi bài có comment `-- BTx: <đề bài>` phía trên.
  2. (Khuyến khích) Bất kỳ truy vấn nào trong Nhóm A–F mà bạn thấy khó, kèm 1 dòng ghi chú bạn học được gì.
- File phải **chạy được từ đầu đến cuối** trên DB đã nạp dữ liệu:
  ```bash
  docker compose cp tuan-03-loi-giai.sql postgres:/tmp/loi-giai.sql
  docker compose exec postgres psql -U deuser -d dwh -f /tmp/loi-giai.sql
  ```
- **Tiêu chí chấm**: (1) chạy không lỗi; (2) số liệu khớp "kỳ vọng"; (3) JOIN/HAVING/window dùng đúng ngữ cảnh; (4) chỉ tính doanh thu trên đơn `completed` khi đề yêu cầu.

> 🎯 **Mẹo cuối**: gặp lỗi đừng hoảng — đọc *dòng đầu* của thông báo lỗi (nó chỉ rõ cột/bảng/cú pháp sai và thường gợi ý cách sửa). 90% lỗi người mới là: nháy đơn↔nháy kép, quên cột trong `GROUP BY`, hoặc đặt điều kiện bảng phải vào `WHERE` của `LEFT JOIN`.
