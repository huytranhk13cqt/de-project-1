# Lab Tuần 4 — Xây Star Schema & SCD Type 2 trên Postgres

> Bạn sẽ biến 5 bảng thô e-commerce thành một **star schema** sạch (1 fact + 3 dimension), nạp dữ liệu bằng **ELT thuần SQL**, rồi cài **Slowly Changing Dimension Type 2** cho khách hàng. Mô hình này dùng lại nguyên vẹn ở **Dự án 1** — nên hãy làm cho gọn gàng.
>
> **Mọi câu SQL dưới đây đã được chạy kiểm chứng trên PostgreSQL 16** với bộ dữ liệu mặc định (seed 42: 500 KH, 100 SP, 5.000 đơn, 14.858 dòng hàng, 25 bản cập nhật KH). Số liệu kết quả trong lab là từ lần chạy thật đó.

## Mục tiêu lab

1. Thiết kế (vẽ) star schema từ dữ liệu e-commerce, chốt **grain**.
2. Viết **DDL** tạo `dim_customer` (SCD2), `dim_product`, `dim_date`, `fact_sales` với surrogate key.
3. **ELT bằng SQL** (`INSERT ... SELECT`): nạp dimension & fact từ bảng thô; sinh `dim_date`; gán surrogate key qua key-lookup.
4. Cài **SCD Type 2** dùng `customer_updates`: đóng dòng cũ + thêm dòng mới, rồi gắn lại fact đúng phiên bản.
5. Viết truy vấn phân tích trên star schema và **so sánh** độ dễ so với truy vấn trên bảng thô.

## Chuẩn bị

**1) Môi trường đang chạy** (xem `thang-01/docker/README-setup.md`):

```bash
cd thang-01/docker
docker compose ps        # postgres phải "healthy"
```

**2) Kết nối psql** (hoặc dùng pgAdmin tại http://localhost:5050):

```bash
docker compose exec postgres psql -U deuser -d dwh
```

**3) Kiểm tra 4 bảng thô đã có từ Tuần 3:**

```sql
\dt
-- kỳ vọng thấy: customers, products, orders, order_items
SELECT count(*) FROM order_items;   -- ~14858 (với seed mặc định)
```

**4) Nạp thêm bảng `customer_updates`** (dùng cho SCD2 ở Bước 4). Từ **shell máy thật**:

```bash
# copy CSV vào container
docker compose cp ../datasets/output/customer_updates.csv postgres:/tmp/customer_updates.csv

# tạo bảng + nạp (chạy trong psql)
docker compose exec postgres psql -U deuser -d dwh -c "
CREATE TABLE IF NOT EXISTS customer_updates (
  customer_id    integer,
  new_city       text,
  new_country    text,
  new_segment    text,
  effective_date date
);"
docker compose exec postgres psql -U deuser -d dwh -c \
  "\copy customer_updates FROM '/tmp/customer_updates.csv' WITH (FORMAT csv, HEADER true)"
```

```sql
SELECT count(*) FROM customer_updates;   -- kỳ vọng 25
```

> Tất cả lệnh DDL/ELT bên dưới gom lại sẽ là file nộp **`02_schema_star.sql`**. Vừa làm vừa chép vào file đó (xem mục "Nộp gì").

---

## Bước 1 — Thiết kế star schema (vẽ trước khi gõ)

### 1.1 Chốt grain

Câu hỏi đầu tiên và quan trọng nhất: **một dòng `fact_sales` đại diện cho điều gì?**

- Bảng thô mịn nhất là `order_items` (1 dòng = 1 sản phẩm trong 1 đơn).
- → **Grain = 1 dòng `order_item`.** Mọi thứ ở mức cao hơn (theo đơn, theo khách, theo ngành hàng, theo tháng) đều cuộn lên được bằng `GROUP BY`.

### 1.2 Xác định fact vs dimension

| Câu hỏi | Cột nguồn | Vào đâu? |
|---|---|---|
| Đo cái gì? (measure) | `quantity`, `unit_price`, `discount` | **fact_sales** (số đo) |
| Ai mua? | `customers.*` | **dim_customer** |
| Mua gì? | `products.*` | **dim_product** |
| Khi nào? | `orders.order_date` | **dim_date** |
| Mã đơn (để gom dòng hàng) | `orders.order_id` | **fact_sales** (degenerate dimension) |
| Trạng thái đơn | `orders.order_status` | **fact_sales** |

### 1.3 Sơ đồ mục tiêu

```
                          ┌───────────────────────────┐
                          │        dim_date           │
                          │ date_sk(PK YYYYMMDD)       │
                          │ full_date, year, quarter,  │
                          │ month, month_name, day,    │
                          │ day_of_week, is_weekend    │
                          └─────────────▲─────────────┘
                                        │ date_sk
 ┌──────────────────────────┐   ┌──────┴───────────────────────┐   ┌──────────────────────────┐
 │   dim_customer (SCD2)    │   │          fact_sales           │   │       dim_product        │
 │ customer_sk (PK)         │◄──┤ sales_sk (PK)                 │   │ product_sk (PK)          │
 │ customer_id (NK)         │   │ order_id   (degenerate dim)   │   │ product_id (NK)          │
 │ full_name, city, country │   │ customer_sk (FK) ─────────────┼──►│ product_name             │
 │ segment                  │   │ product_sk  (FK) ─────────────┼──►│ category, subcategory    │
 │ effective_date           │   │ date_sk     (FK)              │   │ unit_price, cost         │
 │ expiry_date              │   │ quantity                      │   └──────────────────────────┘
 │ is_current               │   │ gross_amount    (additive)    │
 └──────────────────────────┘   │ discount_amount (additive)    │
        customer_sk             │ net_amount      (additive)    │
                                │ order_status                  │
                                └───────────────────────────────┘
```

### 1.4 Quy ước số đo (rất quan trọng — chốt một lần)

Với một dòng hàng: `quantity`, `unit_price` (giá bán lúc mua), `discount` (tỉ lệ, vd 0.15).

| Cột fact | Công thức | Loại |
|---|---|---|
| `gross_amount` | `quantity * unit_price` | additive |
| `discount_amount` | `quantity * unit_price * discount` | additive |
| `net_amount` | `quantity * unit_price * (1 - discount)` | additive — **chính là "doanh thu dòng hàng"** |

Luôn đúng: `net_amount = gross_amount - discount_amount`. Ta **không** lưu `discount` (non-additive) trong fact; thay vào đó lưu sẵn 3 số **cộng được** để analyst chỉ việc `SUM`.

> ⚠️ **Tiền là `NUMERIC`, không phải `INT`.** Vì `discount` là số lẻ (0.05/0.1/0.15), nếu để kiểu nguyên thì `(1 - discount)` sẽ làm **cụt** tiền. Ta dùng `numeric(16,2)` cho mọi cột tiền.

---

## Bước 2 — DDL tạo star schema

> Chạy nguyên khối dưới đây. Phần `DROP ... IF EXISTS` giúp bạn **chạy lại từ đầu** không lỗi (idempotent). Thứ tự DROP: fact trước (vì nó tham chiếu các dim), rồi tới dim.

```sql
-- ============ DROP để chạy lại sạch ============
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_date;

-- ============ dim_customer (SCD Type 2) ============
CREATE TABLE dim_customer (
    customer_sk    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- surrogate key
    customer_id    integer       NOT NULL,                           -- natural key (từ nguồn)
    full_name      text,
    city           text,
    country        text,
    segment        text,
    effective_date date          NOT NULL,                           -- có hiệu lực từ
    expiry_date    date          NOT NULL DEFAULT DATE '9999-12-31', -- hết hiệu lực
    is_current     boolean       NOT NULL DEFAULT true               -- cờ phiên bản hiện hành
);
-- Mỗi customer_id chỉ được có ĐÚNG MỘT dòng hiện hành (partial unique index — "clean")
CREATE UNIQUE INDEX ux_dim_customer_current
    ON dim_customer (customer_id) WHERE is_current;
-- Hỗ trợ tra cứu phiên bản theo khoảng ngày
CREATE INDEX ix_dim_customer_nk
    ON dim_customer (customer_id, effective_date, expiry_date);

-- ============ dim_product (SCD Type 1 — không cần giữ lịch sử) ============
CREATE TABLE dim_product (
    product_sk   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id   integer NOT NULL UNIQUE,        -- natural key
    product_name text,
    category     text,
    subcategory  text,
    unit_price   numeric(16,2),
    cost         numeric(16,2)
);

-- ============ dim_date ============
CREATE TABLE dim_date (
    date_sk     integer PRIMARY KEY,             -- dạng YYYYMMDD, vd 20240710
    full_date   date NOT NULL UNIQUE,
    year        smallint,
    quarter     smallint,
    month       smallint,
    month_name  text,
    day         smallint,
    day_of_week smallint,                        -- 1=Thứ 2 .. 7=Chủ nhật (ISO)
    is_weekend  boolean
);

-- ============ fact_sales (grain = 1 order_item) ============
CREATE TABLE fact_sales (
    sales_sk        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id        integer NOT NULL,                                -- degenerate dimension
    customer_sk     bigint  NOT NULL REFERENCES dim_customer(customer_sk),
    product_sk      bigint  NOT NULL REFERENCES dim_product(product_sk),
    date_sk         integer NOT NULL REFERENCES dim_date(date_sk),
    quantity        integer       NOT NULL,
    gross_amount    numeric(16,2) NOT NULL,       -- quantity * unit_price
    discount_amount numeric(16,2) NOT NULL,       -- quantity * unit_price * discount
    net_amount      numeric(16,2) NOT NULL,       -- gross - discount  (= doanh thu)
    order_status    text
);
```

> 💡 **`GENERATED ALWAYS AS IDENTITY` hay `SERIAL`?** Cả hai sinh số tăng dần và đều chạy trên Postgres 16. `IDENTITY` là cú pháp chuẩn SQL hiện đại (được khuyến nghị); `SERIAL` là cú pháp cũ của Postgres. Bạn có thể thay `bigint GENERATED ALWAYS AS IDENTITY` bằng `bigserial` nếu muốn — kết quả tương đương cho bài này.

---

## Bước 3 — ELT bằng SQL (nạp dimension & fact)

Thứ tự nạp: **dimension trước, fact sau** (vì fact tham chiếu surrogate key của dimension).

### 3.1 Sinh `dim_date` bằng `generate_series`

Sinh trọn 2 năm dương lịch 2023–2024 (bao trùm khoảng đơn hàng 2023-06 → 2024-12, dư ra để dùng lại cho Dự án 1):

```sql
INSERT INTO dim_date (date_sk, full_date, year, quarter, month, month_name, day, day_of_week, is_weekend)
SELECT
    (EXTRACT(YEAR FROM d)*10000 + EXTRACT(MONTH FROM d)*100 + EXTRACT(DAY FROM d))::int AS date_sk,
    d::date                                    AS full_date,
    EXTRACT(YEAR    FROM d)::smallint          AS year,
    EXTRACT(QUARTER FROM d)::smallint          AS quarter,
    EXTRACT(MONTH   FROM d)::smallint          AS month,
    TRIM(TO_CHAR(d, 'Month'))                  AS month_name,   -- tên tháng tiếng Anh
    EXTRACT(DAY     FROM d)::smallint           AS day,
    EXTRACT(ISODOW  FROM d)::smallint           AS day_of_week, -- 1=Mon .. 7=Sun
    (EXTRACT(ISODOW FROM d) >= 6)              AS is_weekend
FROM generate_series(DATE '2023-01-01', DATE '2024-12-31', INTERVAL '1 day') AS g(d);

SELECT count(*) FROM dim_date;   -- 731 (= 365 + 366, năm 2024 nhuận)
```

### 3.2 Nạp `dim_product` (chép thẳng + ép kiểu tiền)

```sql
INSERT INTO dim_product (product_id, product_name, category, subcategory, unit_price, cost)
SELECT product_id, product_name, category, subcategory, unit_price, cost
FROM products;

SELECT count(*) FROM dim_product;   -- 100
```

### 3.3 Nạp `dim_customer` — **phiên bản đầu tiên (v1)**

Mỗi khách nạp **một dòng**, coi như có hiệu lực từ ngày đăng ký (`signup_date`), chưa hết hạn, đang là hiện hành:

```sql
INSERT INTO dim_customer (customer_id, full_name, city, country, segment,
                          effective_date, expiry_date, is_current)
SELECT customer_id, full_name, city, country, segment,
       signup_date,            -- effective_date = ngày đăng ký
       DATE '9999-12-31',      -- chưa hết hạn
       true                    -- hiện hành
FROM customers;

SELECT count(*) FROM dim_customer;   -- 500
```

> Vì bộ sinh dữ liệu đảm bảo `order_date >= signup_date`, không đơn nào rơi ra ngoài khoảng hiệu lực của v1 → an toàn.

### 3.4 Nạp `fact_sales` — gán surrogate key qua **key-lookup**

Đây là trái tim của ELT: đổi **natural key** (`product_id`, `customer_id`, ngày) lấy **surrogate key** bằng `JOIN`. Với `dim_customer`, ta tra theo **khoảng hiệu lực** (point-in-time) — đúng bài bản SCD2 ngay từ đầu:

```sql
INSERT INTO fact_sales (order_id, customer_sk, product_sk, date_sk,
                        quantity, gross_amount, discount_amount, net_amount, order_status)
SELECT
    o.order_id,
    dc.customer_sk,
    dp.product_sk,
    (EXTRACT(YEAR FROM o.order_date)*10000 + EXTRACT(MONTH FROM o.order_date)*100
       + EXTRACT(DAY FROM o.order_date))::int                            AS date_sk,
    oi.quantity,
    (oi.quantity * oi.unit_price)::numeric(16,2)                         AS gross_amount,
    (oi.quantity * oi.unit_price * oi.discount)::numeric(16,2)           AS discount_amount,
    (oi.quantity * oi.unit_price * (1 - oi.discount))::numeric(16,2)     AS net_amount,
    o.order_status
FROM order_items oi
JOIN orders       o  ON o.order_id    = oi.order_id
JOIN dim_product  dp ON dp.product_id = oi.product_id
JOIN dim_customer dc ON dc.customer_id = o.customer_id
                    AND o.order_date BETWEEN dc.effective_date AND dc.expiry_date;  -- point-in-time

SELECT count(*) FROM fact_sales;   -- 14858 (đúng bằng số dòng order_items)
```

> 💡 Lúc này mới chỉ có v1, nên mọi fact đều trỏ về v1 — nhưng **mẫu truy vấn point-in-time đã đúng sẵn**. Ở Bước 4, sau khi sinh v2, ta chạy lại đúng logic này để gắn lại fact (chỉ các đơn sau ngày đổi mới chuyển sang v2).

### 3.5 Kiểm tra nhanh chất lượng nạp (data quality)

```sql
-- (a) Không có fact "mồ côi" date_sk (phải = 0)
SELECT count(*) FROM fact_sales f LEFT JOIN dim_date d ON d.date_sk=f.date_sk
WHERE d.date_sk IS NULL;

-- (b) Số học tiền khớp: net = gross - discount_amount (phải = 0 dòng lệch)
SELECT count(*) FROM fact_sales
WHERE round(net_amount,2) <> round(gross_amount - discount_amount, 2);

-- (c) Tổng doanh thu fact khớp với tính lại độc lập từ bảng thô (diff phải = 0.00)
SELECT
  (SELECT sum(net_amount) FROM fact_sales) -
  (SELECT sum((quantity*unit_price*(1-discount))::numeric(16,2)) FROM order_items) AS diff;
```

Kết quả kỳ vọng: `(a)=0`, `(b)=0`, `(c)=0.00`. (Ở lần chạy chuẩn, tổng doanh thu = **206.535.492.400** VND.)

---

## Bước 4 — Triển khai SCD Type 2 với `customer_updates`

Bảng `customer_updates` (25 dòng) ghi nhận khách đổi `city`/`country`/`segment` kể từ `effective_date`. Ta sẽ: **(4a)** đóng dòng cũ → **(4b)** thêm dòng mới → **(4c)** gắn lại fact đúng phiên bản.

### 4a. Đóng dòng hiện hành đang có thay đổi

```sql
UPDATE dim_customer dc
SET expiry_date = cu.effective_date - 1,   -- BETWEEN bao gồm 2 đầu → lùi 1 ngày để không chồng lấn
    is_current  = false
FROM customer_updates cu
WHERE dc.customer_id = cu.customer_id
  AND dc.is_current  = true;
-- UPDATE 25
```

> ⚠️ **Điểm dễ sai nhất:** đặt `expiry_date = effective_date - 1`, **không** đặt `= effective_date`. Vì `BETWEEN a AND b` bao gồm cả `b`; nếu để bằng nhau, một đơn đặt đúng ngày đổi sẽ khớp **cả hai** phiên bản → fact bị nhân đôi (fan-out).

### 4b. Thêm dòng phiên bản mới (hiện hành)

```sql
INSERT INTO dim_customer (customer_id, full_name, city, country, segment,
                          effective_date, expiry_date, is_current)
SELECT cu.customer_id,
       c.full_name,            -- full_name không đổi → lấy từ bảng gốc
       cu.new_city, cu.new_country, cu.new_segment,
       cu.effective_date,      -- hiệu lực từ ngày đổi
       DATE '9999-12-31',
       true
FROM customer_updates cu
JOIN customers c ON c.customer_id = cu.customer_id;
-- INSERT 25

SELECT count(*) AS total,
       count(*) FILTER (WHERE is_current) AS current_rows
FROM dim_customer;   -- total=525, current_rows=500
```

Giờ mỗi khách có thay đổi đã có **2 dòng** với 2 `customer_sk`, hai khoảng hiệu lực **khít nhau**:

```sql
SELECT customer_sk, customer_id, city, segment, effective_date, expiry_date, is_current
FROM dim_customer WHERE customer_id = 75 ORDER BY effective_date;
```

```
 customer_sk | customer_id |    city     |  segment  | effective_date | expiry_date | is_current
-------------+-------------+-------------+-----------+----------------+-------------+-----------
      75     |     75      | Hà Nội      | Corporate | 2023-05-14     | 2024-07-09  | false     ← lịch sử
     508     |     75      | Hồ Chí Minh | Consumer  | 2024-07-10     | 9999-12-31  | true      ← hiện hành
```

### 4c. Gắn lại fact về đúng phiên bản (re-point)

Chạy lại **đúng logic point-in-time** ở Bước 3.4, nhưng dưới dạng `UPDATE`. Chỉ các đơn đặt **từ ngày đổi trở đi** (của 25 khách kia) mới chuyển sang `customer_sk` mới:

```sql
UPDATE fact_sales f
SET customer_sk = dc.customer_sk
FROM orders o, dim_customer dc
WHERE f.order_id   = o.order_id
  AND dc.customer_id = o.customer_id
  AND o.order_date BETWEEN dc.effective_date AND dc.expiry_date;
-- UPDATE 14858  (chạy lại toàn bộ; an toàn vì idempotent)
```

> 💡 **Trong thực tế (production):** pipeline thường dựng `dim_customer` (gồm cả lịch sử) **trước**, rồi nạp fact **một lần** với key-lookup point-in-time — không cần bước re-point. Lab tách 3.4 và 4c ra để bạn thấy rõ **khoảnh khắc "aha"**: *cùng một câu JOIN, sau khi có v2 lại cho ra phiên bản khác.* Đó chính là lý do ta **không ghi đè**.

### 4d. Kiểm chứng SCD2 (3 phép kiểm quyết định đúng/sai)

```sql
-- (1) Mỗi đơn chỉ khớp ĐÚNG 1 phiên bản (max phải = 1 → không chồng lấn khoảng)
SELECT max(cnt) AS max_versions_per_order FROM (
  SELECT o.order_id, count(*) cnt
  FROM orders o JOIN dim_customer dc
    ON dc.customer_id=o.customer_id
   AND o.order_date BETWEEN dc.effective_date AND dc.expiry_date
  GROUP BY o.order_id
) t;
-- => 1

-- (2) Không fact nào trỏ tới phiên bản sai (order_date phải nằm trong khoảng → đếm phải = 0)
SELECT count(*) FROM fact_sales f
JOIN orders o ON o.order_id=f.order_id
JOIN dim_customer dc ON dc.customer_sk=f.customer_sk
WHERE o.order_date NOT BETWEEN dc.effective_date AND dc.expiry_date;
-- => 0

-- (3) PAYOFF: doanh thu khách 75 TÁCH theo 2 phiên bản lịch sử của chính họ
SELECT dc.customer_sk, dc.city, dc.segment, dc.effective_date, dc.expiry_date, dc.is_current,
       count(*) AS line_items, sum(f.net_amount)::bigint AS revenue
FROM fact_sales f
JOIN dim_customer dc ON dc.customer_sk = f.customer_sk
WHERE dc.customer_id = 75
GROUP BY dc.customer_sk, dc.city, dc.segment, dc.effective_date, dc.expiry_date, dc.is_current
ORDER BY dc.effective_date;
```

Kết quả phép (3): 20 dòng hàng (≈253 triệu) gắn vào phiên bản **Hà Nội/Corporate** (lịch sử), 7 dòng hàng (≈70 triệu) gắn vào phiên bản **Hồ Chí Minh/Consumer** (hiện hành). **Đó chính là giá trị của Type 2:** doanh thu lịch sử dính với thuộc tính *tại thời điểm phát sinh*, không bị "viết lại" theo trạng thái mới.

---

## Bước 5 — Truy vấn phân tích & so sánh với bảng thô

### 5.1 Top ngành hàng theo doanh thu (đơn `completed`)

**Trên star schema** — gọn, đọc như tiếng người:

```sql
SELECT dp.category,
       sum(f.net_amount)::bigint AS revenue,
       sum(f.quantity)           AS units
FROM fact_sales f
JOIN dim_product dp ON dp.product_sk = f.product_sk
WHERE f.order_status = 'completed'
GROUP BY dp.category
ORDER BY revenue DESC;
```

Kết quả (lần chạy chuẩn): Electronics ≈ 87,3 tỉ · Sports ≈ 26,2 tỉ · Fashion ≈ 14,7 tỉ · Home ≈ 9,8 tỉ · Books ≈ 1,6 tỉ.

**Trên bảng thô** — phải tự JOIN nhiều bảng và **tự gõ lại công thức doanh thu** ở mọi truy vấn:

```sql
SELECT p.category,
       sum(oi.quantity * oi.unit_price * (1 - oi.discount))::bigint AS revenue,
       sum(oi.quantity)                                             AS units
FROM order_items oi
JOIN orders   o ON o.order_id   = oi.order_id
JOIN products p ON p.product_id = oi.product_id
WHERE o.order_status = 'completed'
GROUP BY p.category
ORDER BY revenue DESC;
```

> **So sánh:** kết quả y hệt, nhưng bản star schema (a) không phải JOIN tới `orders` chỉ để lấy `order_status` (đã nằm sẵn trong fact), (b) không phải lặp lại công thức `quantity*unit_price*(1-discount)` — dễ sai dấu ngoặc, mỗi người gõ mỗi kiểu. Trong kho thật với hàng chục báo cáo, khác biệt này là **tính nhất quán** và **ít lỗi**.

### 5.2 Doanh thu theo năm × quý (sức mạnh của `dim_date`)

```sql
SELECT d.year, d.quarter, sum(f.net_amount)::bigint AS revenue
FROM fact_sales f
JOIN dim_date d ON d.date_sk = f.date_sk
WHERE f.order_status = 'completed'
GROUP BY d.year, d.quarter
ORDER BY d.year, d.quarter;
```

Chỉ cần `GROUP BY d.quarter` — không phải gọi `EXTRACT(QUARTER FROM ...)` rải rác. Muốn lọc cuối tuần? Thêm `AND d.is_weekend`. Đó là lợi ích của một dimension ngày làm sẵn.

### 5.3 Doanh thu theo phân khúc — hai cách, hai ý nghĩa

**(a) Theo phân khúc tại thời điểm mua** (join qua `customer_sk` — tôn trọng lịch sử SCD2):

```sql
SELECT dc.segment,
       count(DISTINCT dc.customer_id) AS customers,
       sum(f.net_amount)::bigint      AS revenue
FROM fact_sales f
JOIN dim_customer dc ON dc.customer_sk = f.customer_sk
GROUP BY dc.segment
ORDER BY revenue DESC;
```

> 🔎 **Lưu ý dạy học:** cộng `count(DISTINCT customer_id)` ở đây ra **511** chứ không phải 500. Vì 11 khách (trong số 25 khách đổi) có đơn ở **cả hai** phiên bản, nên họ được tính ở **hai** phân khúc khác nhau (đúng như lịch sử của họ). Đây **không phải lỗi** — đó là ngữ nghĩa "doanh thu thuộc về phân khúc *lúc bán*".

**(b) Theo phân khúc hiện tại** (chỉ lấy phiên bản `is_current` — báo cáo "trạng thái hôm nay"):

```sql
SELECT cur.segment,
       count(DISTINCT cur.customer_id) AS customers,
       sum(f.net_amount)::bigint       AS revenue
FROM fact_sales f
JOIN dim_customer dc  ON dc.customer_sk = f.customer_sk     -- phiên bản lúc bán (để nối fact)
JOIN dim_customer cur ON cur.customer_id = dc.customer_id   -- bắc cầu sang...
                     AND cur.is_current = true              -- ...phiên bản hiện hành
GROUP BY cur.segment
ORDER BY revenue DESC;
```

> Hai truy vấn ra **kết quả khác nhau** — và cả hai đều đúng, chỉ là trả lời **hai câu hỏi khác nhau**. Biết mình đang hỏi câu nào là một phần quan trọng của nghề DE.

---

## Bài tập tự làm

Làm trên cùng star schema vừa dựng. Cố gắng tự viết trước khi xem gợi ý.

1. **Bảng tóm tắt DWS:** tạo bảng `dws_sales_daily_category(date_sk, category, revenue, units, n_orders)` và nạp bằng `INSERT ... SELECT` từ `fact_sales` + `dim_product` (gom theo ngày × ngành hàng). Đây là một bảng thuộc lớp **DWS** (fact tổng hợp sẵn).
2. **Khách "đổi vùng miền":** liệt kê các khách đã chuyển `city` (xuất hiện > 1 dòng trong `dim_customer`), kèm thành phố cũ → mới và `effective_date`.
3. **Top 10 sản phẩm theo lợi nhuận:** lợi nhuận một dòng = `net_amount - quantity*cost` (lấy `cost` từ `dim_product`). Chỉ tính đơn `completed`.
4. **Tỉ lệ huỷ/trả theo tháng:** dùng `dim_date`, tính `% (cancelled + returned)` trên tổng dòng hàng theo từng `year, month`. (Gợi ý: `discount`/tỉ lệ là **non-additive** → đếm dòng rồi mới chia, đừng cộng tỉ lệ.)
5. **(Nâng cao) Thêm một thay đổi SCD2 thủ công:** tự `INSERT` thêm 1 dòng vào `customer_updates` cho khách bất kỳ với `effective_date` *nằm giữa* khoảng đơn hàng của họ, rồi chạy lại Bước 4 và chứng minh bằng phép kiểm 4d rằng vẫn "mỗi đơn khớp đúng 1 phiên bản".

<details>
<summary><b>Lời giải gợi ý (bấm để mở)</b></summary>

**Bài 1 — bảng tóm tắt DWS:**
```sql
DROP TABLE IF EXISTS dws_sales_daily_category;
CREATE TABLE dws_sales_daily_category (
    date_sk   integer NOT NULL REFERENCES dim_date(date_sk),
    category  text    NOT NULL,
    revenue   numeric(18,2),
    units     integer,
    n_orders  integer,
    PRIMARY KEY (date_sk, category)
);
INSERT INTO dws_sales_daily_category (date_sk, category, revenue, units, n_orders)
SELECT f.date_sk, dp.category,
       sum(f.net_amount)            AS revenue,
       sum(f.quantity)              AS units,
       count(DISTINCT f.order_id)   AS n_orders
FROM fact_sales f
JOIN dim_product dp ON dp.product_sk = f.product_sk
WHERE f.order_status = 'completed'
GROUP BY f.date_sk, dp.category;
-- Truy vấn dashboard sau này chỉ việc đọc bảng này, không quét lại fact.
```

**Bài 2 — khách đổi thành phố:**
```sql
SELECT customer_id,
       string_agg(city, ' -> ' ORDER BY effective_date) AS city_path,
       min(effective_date) FILTER (WHERE NOT is_current) AS first_effective
FROM dim_customer
WHERE customer_id IN (SELECT customer_id FROM dim_customer GROUP BY customer_id HAVING count(*) > 1)
GROUP BY customer_id
ORDER BY customer_id;
```

**Bài 3 — top 10 sản phẩm theo lợi nhuận:**
```sql
SELECT dp.product_id, dp.product_name, dp.category,
       sum(f.net_amount - f.quantity * dp.cost)::bigint AS profit,
       sum(f.net_amount)::bigint                        AS revenue
FROM fact_sales f
JOIN dim_product dp ON dp.product_sk = f.product_sk
WHERE f.order_status = 'completed'
GROUP BY dp.product_id, dp.product_name, dp.category
ORDER BY profit DESC
LIMIT 10;
```

**Bài 4 — tỉ lệ huỷ/trả theo tháng (đếm dòng, không cộng tỉ lệ):**
```sql
SELECT d.year, d.month,
       count(*) AS total_lines,
       count(*) FILTER (WHERE f.order_status IN ('cancelled','returned')) AS bad_lines,
       round(100.0 * count(*) FILTER (WHERE f.order_status IN ('cancelled','returned'))
             / count(*), 2) AS bad_pct
FROM fact_sales f
JOIN dim_date d ON d.date_sk = f.date_sk
GROUP BY d.year, d.month
ORDER BY d.year, d.month;
```

**Bài 5 — thêm thay đổi SCD2 thủ công:** ví dụ chọn khách 100, đặt ngày đổi giữa hai đơn của họ:
```sql
INSERT INTO customer_updates VALUES (100, 'Đà Nẵng', 'Vietnam', 'Corporate', DATE '2024-03-15');
-- chạy lại 4a → 4b → 4c, rồi chạy phép kiểm 4d (1): kết quả vẫn = 1.
-- (Nếu bạn quên 'effective_date - 1' ở 4a, phép kiểm (1) sẽ ra 2 → fan-out → sai.)
```
*Lưu ý:* nếu một khách đổi **nhiều lần**, vòng đóng/mở ở 4a chỉ đóng dòng `is_current`; với nhiều mốc bạn cần lặp xử lý theo thứ tự `effective_date` — logic close/insert vẫn đúng về mặt tổng quát.

</details>

---

## Nộp gì

1. **`02_schema_star.sql`** — một file SQL chạy được từ đầu đến cuối (idempotent), gồm: DDL (Bước 2) + ELT (Bước 3) + SCD2 (Bước 4a/4b/4c). Đặt file này vào `thang-01/docker/initdb/` (sẽ tự chạy khi khởi tạo DB mới) **hoặc** chạy thủ công:
   ```bash
   docker compose cp 02_schema_star.sql postgres:/tmp/02_schema_star.sql
   docker compose exec postgres psql -U deuser -d dwh -f /tmp/02_schema_star.sql
   ```
2. **`queries_tuan04.sql`** — các truy vấn phân tích ở Bước 5 + lời giải các bài tập bạn làm được.
3. (Khuyến khích) một đoạn ghi chú ngắn trả lời: *"Vì sao chọn grain = order_item?"* và *"Truy vấn nào ở Bước 5 dễ hơn rõ rệt trên star schema so với bảng thô, vì sao?"*

> ✅ **Tiêu chí đạt:** `fact_sales` có **14.858** dòng; `dim_customer` có **525** dòng (500 hiện hành); 3 phép kiểm 4d cho kết quả `(1)=1`, `(2)=0`, và phép (3) tách doanh thu khách 75 thành 2 phiên bản.

## Ước lượng thời gian

| Bước | Nội dung | Thời gian |
|---|---|---|
| Chuẩn bị | Bật Docker, nạp `customer_updates` | ~20 phút |
| Bước 1 | Vẽ star schema, chốt grain | ~45 phút |
| Bước 2 | Viết & chạy DDL | ~1h |
| Bước 3 | ELT (dim_date, dim_product, dim_customer, fact) + kiểm tra | ~2h |
| Bước 4 | SCD Type 2 (đóng/mở dòng, re-point, kiểm chứng) | ~2h |
| Bước 5 | Truy vấn phân tích & so sánh | ~1h |
| Bài tập | 5 bài + đối chiếu lời giải | ~2h |
| **Tổng** | | **~9h** |
