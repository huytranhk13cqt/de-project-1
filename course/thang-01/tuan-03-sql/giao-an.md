# Tuần 3 — SQL từ con số 0 (trên PostgreSQL 16)

> **Tháng 1 — Foundations · Tuần 3/4**
> Đây là tuần *quan trọng nhất* của Tháng 1. SQL là kỹ năng **số 1** của một junior Data Engineer (xuất hiện trong ~69% tin tuyển dụng DE). Không cuốn sách nguồn nào của khóa dạy SQL bài bản, nên tuần này được **xây trọn vẹn từ đầu** và hoàn toàn tự chứa.

## Thời lượng (~20–25h)

| Buổi | Nội dung | Thời lượng gợi ý |
|---|---|---|
| 1 | Kết nối Postgres, DDL, nạp CSV bằng `\copy`; `SELECT / FROM / WHERE / ORDER BY / LIMIT / DISTINCT` | 4–5h |
| 2 | Toán tử lọc (AND/OR/NOT, IN, BETWEEN, LIKE/ILIKE); xử lý `NULL` (IS NULL, COALESCE); `CASE WHEN` | 3–4h |
| 3 | Hàm tổng hợp (COUNT/SUM/AVG/MIN/MAX) + `GROUP BY` + `HAVING` | 3–4h |
| 4 | `JOIN` (INNER/LEFT/RIGHT/FULL, self-join, nối nhiều bảng) | 4–5h |
| 5 | Subquery (scalar, IN, EXISTS) + CTE (`WITH`) | 3h |
| 6 | Window functions (ROW_NUMBER/RANK/DENSE_RANK, SUM/AVG OVER, LAG/LEAD, PARTITION BY) | 4–5h |
| 7 | Hàm ngày tháng & chuỗi; giới thiệu index & `EXPLAIN` | 2–3h |

> Phần **lab.md** đi kèm có 30+ truy vấn tăng dần và bài tập tự làm — học lý thuyết tới đâu, mở lab gõ tay tới đó. **SQL chỉ vào đầu khi bạn tự gõ và chạy**, đọc không đủ.

## Mục tiêu đầu ra

Kết thúc tuần, bạn có thể:

1. **Tạo bảng (DDL)** và **nạp dữ liệu CSV** vào PostgreSQL bằng `\copy`, rồi kiểm tra số dòng đã nạp.
2. Viết truy vấn `SELECT` đầy đủ: lọc (`WHERE`), sắp xếp (`ORDER BY`), giới hạn (`LIMIT`), khử trùng (`DISTINCT`).
3. Dùng đúng các toán tử lọc (`AND/OR/NOT`, `IN`, `BETWEEN`, `LIKE/ILIKE`) và **xử lý `NULL` đúng cách** (`IS NULL`, `COALESCE`) — một trong những lỗi phổ biến nhất của người mới.
4. **Tổng hợp dữ liệu** bằng `GROUP BY` + hàm tổng hợp, lọc nhóm bằng `HAVING`, hiểu khác biệt `WHERE` vs `HAVING`.
5. **Kết (JOIN) nhiều bảng** đúng loại (INNER/LEFT/RIGHT/FULL), và dùng anti-join để tìm dữ liệu "mồ côi" (FK gãy).
6. Viết **subquery** (scalar / `IN` / `EXISTS`) và **CTE (`WITH`)** để chia truy vấn phức tạp thành các bước đọc được.
7. Dùng **window functions** để xếp hạng, tính lũy kế, và so sánh kỳ-trước-kỳ (`LAG/LEAD`) — công cụ phân tích "đắt giá" nhất của DE.
8. Đọc được **`EXPLAIN`** ở mức cơ bản và hiểu **vì sao một truy vấn chậm**, biết khi nào cần **index**.

## Kiến thức cần có trước

- **Tuần 1–2 đã hoàn tất**: dùng được terminal/Docker, hiểu CSV là gì.
- **Môi trường đã chạy**: `docker compose up -d` trong `course/thang-01/docker/` (xem `docker/README-setup.md`). Postgres ở `localhost:5432` (db `dwh`, user `deuser`, pass `depass`); pgAdmin ở `localhost:5050`.
- **Dữ liệu đã sinh**: 4 file CSV trong `course/thang-01/datasets/output/` (chạy `python generate_data.py` nếu chưa có). Seed cố định ⇒ kết quả của bạn **trùng khớp số liệu mẫu trong giáo án này**.
- Biết lập trình cơ bản (biến, vòng lặp, hàm). **Không cần biết SQL trước** — ta bắt đầu từ con số 0.

---

## 0. SQL là gì và vì sao DE phải giỏi SQL?

**SQL** (Structured Query Language) là ngôn ngữ để *hỏi chuyện* cơ sở dữ liệu quan hệ: lấy ra, lọc, gộp, biến đổi dữ liệu. Nó **khai báo (declarative)**: bạn mô tả *muốn gì*, còn *làm thế nào* để lấy hiệu quả là việc của bộ tối ưu (query planner).

Với Data Engineer, SQL không chỉ để "truy vấn cho vui":

- **Trích & nạp (ETL/ELT)**: phần lớn pipeline hiện đại biến đổi dữ liệu *ngay trong kho* bằng SQL (dbt, BigQuery, Snowflake, Spark SQL, Hive…).
- **Kiểm thử dữ liệu (data quality)**: "có dòng nào FK gãy không?", "có giá trị âm không?" — đều là câu SQL.
- **Mô hình hóa (Tuần 4)**: star schema, fact/dimension đều được build & nạp bằng SQL.
- **Giao tiếp với analyst/khoa học dữ liệu**: họ sống bằng SQL; bạn phải đọc, sửa, tối ưu được truy vấn của họ.

> **Dữ liệu của tuần này** là một e-commerce thu nhỏ: `customers` (khách) → `orders` (đơn) → `order_items` (dòng hàng) ⟶ `products` (sản phẩm). Quy tắc vàng lặp lại suốt tuần:
>
> **Doanh thu của 1 dòng hàng = `quantity * unit_price * (1 - discount)`.**
>
> Doanh thu của 1 đơn = tổng các dòng hàng của đơn đó. Doanh thu "thật" thường **chỉ tính đơn `completed`** (bỏ `cancelled` và `returned`).

---

## 1. Kết nối, tạo bảng (DDL) và nạp dữ liệu

### 1.1. Hai cách chạy SQL

1. **pgAdmin (GUI)** — http://localhost:5050. Sau khi đăng ký server (xem `docker/README-setup.md`), chuột phải vào DB `dwh` → **Query Tool**, gõ SQL, nhấn ▶ (F5). Thân thiện cho người mới, có bảng kết quả đẹp.
2. **psql (dòng lệnh)** — nhanh, hợp để nạp file:
   ```bash
   docker compose exec postgres psql -U deuser -d dwh
   ```
   Bạn sẽ thấy dấu nhắc `dwh=#`. Gõ SQL kết thúc bằng `;`. Thoát: `\q`.

> 💡 `\copy`, `\dt`, `\d ten_bang`, `\q` là **lệnh của psql** (gọi là *meta-command*), **không phải SQL chuẩn** — chúng không kết thúc bằng `;` và chỉ chạy trong psql, không chạy trong pgAdmin Query Tool. Chi tiết nạp dữ liệu nằm ở **lab.md §Chuẩn bị**.

### 1.2. DDL — định nghĩa bảng

**DDL** (Data Definition Language) là nhóm câu lệnh *tạo/sửa cấu trúc*: `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`. Khác với **DML** (Data Manipulation: `SELECT/INSERT/UPDATE/DELETE`) thao tác trên *dữ liệu*.

Một ví dụ tạo bảng `customers` (bản đầy đủ 4 bảng nằm trong lab):

```sql
CREATE TABLE customers (
    customer_id  INTEGER PRIMARY KEY,   -- khóa chính: duy nhất + không NULL
    full_name    TEXT,
    email        TEXT,
    city         TEXT,
    country      TEXT,
    segment      TEXT,                  -- Consumer / Corporate / Home Office
    signup_date  DATE
);
```

**Kiểu dữ liệu Postgres hay dùng**: `INTEGER`/`BIGINT` (số nguyên), `NUMERIC(p,s)` (số thập phân chính xác — dùng cho tiền/tỉ lệ), `TEXT`/`VARCHAR(n)` (chuỗi), `DATE`/`TIMESTAMP` (ngày/giờ), `BOOLEAN`.

> ⚠️ **Vì sao `unit_price` để `BIGINT` chứ không `INTEGER`?** Giá VND lớn (vài chục triệu) và tổng doanh thu lên tới **hàng chục tỉ** — vượt giới hạn `INTEGER` (~2,1 tỉ). Khi `SUM()` tràn số, Postgres tự nâng kiểu, nhưng để cột gốc là `BIGINT` cho an toàn. `discount` để `NUMERIC(4,2)` (vd `0.15`) để tránh sai số thập phân của kiểu `FLOAT`.

- **Lỗi thường gặp**: chạy lại `CREATE TABLE` khi bảng đã tồn tại → `ERROR: relation "customers" already exists`. Khắc phục: `DROP TABLE IF EXISTS customers CASCADE;` trước, hoặc `CREATE TABLE IF NOT EXISTS`.
- **Lỗi thường gặp**: tạo `orders` *trước* `customers` trong khi `orders` tham chiếu (`REFERENCES`) `customers` → lỗi vì bảng cha chưa có. **Thứ tự: cha trước, con sau** (`customers`, `products`, rồi `orders`, rồi `order_items`).
- ***Vì sao DE cần nó***: DE là người *định hình* nơi dữ liệu đậu xuống. Sai kiểu (để tiền là `INTEGER`, để ngày là `TEXT`) gây tràn số, sai phép tính, không lọc được theo ngày — sửa về sau rất đắt.

### 1.3. Nạp CSV bằng `\copy` (tóm tắt — chi tiết ở lab)

`COPY` là cách nạp dữ liệu hàng loạt **nhanh nhất** của Postgres. Có hai biến thể:
- `COPY ... FROM '/duong/dan'` — lệnh **SQL**, đọc file ở phía **server** (bên trong container).
- `\copy ... FROM '/duong/dan'` — **meta-command của psql**, đọc file ở phía **client**, *không cần quyền superuser*. Người mới nên dùng cái này.

```text
\copy customers FROM '/tmp/customers.csv' CSV HEADER
```

`CSV HEADER` = file có dòng tiêu đề (bỏ qua dòng đầu). Sau khi nạp, **luôn kiểm tra số dòng**:

```sql
SELECT count(*) FROM customers;   -- kỳ vọng: 500
```

| Bảng | Số dòng kỳ vọng |
|---|---|
| `customers` | 500 |
| `products` | 100 |
| `orders` | 5000 |
| `order_items` | 14858 |

- ***Vì sao DE cần nó***: "ingestion" (nạp dữ liệu) là bước đầu của *mọi* pipeline. Việc **đếm dòng sau khi nạp** là dạng kiểm thử dữ liệu sơ khởi nhưng cực kỳ quan trọng — nạp thiếu file là lỗi âm thầm gây sai mọi báo cáo phía sau.

---

## 2. SELECT — câu lệnh xương sống

### 2.1. SELECT / FROM

`SELECT` chọn cột, `FROM` chỉ bảng nguồn.

```sql
SELECT customer_id, full_name, city
FROM customers;
```

`SELECT *` lấy *tất cả* các cột:

```sql
SELECT * FROM products LIMIT 5;
```

**Kết quả mẫu** (5 dòng đầu của `products`):

```
 product_id | product_name | category | subcategory | unit_price |  cost
------------+--------------+----------+-------------+------------+---------
          1 | SPO-0001     | Sports   | Football    |    6038000 | 5082000
          2 | SPO-0002     | Sports   | Cycling     |    3947000 | 2664000
          3 | ...          | ...      | ...         |        ... |     ...
```

- **Lỗi thường gặp**: gõ sai tên cột → `ERROR: column "fullname" does not exist`. Postgres còn gợi ý: *"Perhaps you meant full_name"*. Đọc kỹ gợi ý!
- **Lỗi thường gặp**: tên cột/bảng viết HOA hay có dấu cách phải bọc dấu nháy kép `"Tên Cột"`. Để tránh phiền, **luôn đặt tên cột bằng chữ thường, gạch dưới** (snake_case).
- ***Vì sao DE cần nó***: trong code production, **tránh `SELECT *`** — hãy liệt kê cột cần. `SELECT *` làm pipeline gãy khi ai đó thêm/đổi cột, và kéo dư dữ liệu (tốn I/O). Dùng `*` chỉ để khám phá nhanh.

### 2.2. WHERE — lọc dòng

```sql
SELECT full_name, city, segment
FROM customers
WHERE segment = 'Corporate';
```

So sánh: `=`, `<>` (hoặc `!=`), `<`, `>`, `<=`, `>=`. Chuỗi bọc trong **nháy đơn** `'...'` (nháy kép dành cho tên cột).

```sql
-- Đơn hàng từ năm 2024 trở đi
SELECT order_id, order_date, order_status
FROM orders
WHERE order_date >= DATE '2024-01-01';
```

- **Lỗi thường gặp**: dùng nháy kép cho giá trị chuỗi: `WHERE segment = "Corporate"` → Postgres tưởng `"Corporate"` là **tên cột** → lỗi. Giá trị = nháy **đơn**.
- **Lỗi thường gặp**: `WHERE segment = NULL` → **không bao giờ đúng** (xem §4 về NULL). Phải dùng `IS NULL`.
- ***Vì sao DE cần nó***: lọc đúng = nền tảng của data quality và phân tích. Đa số bug "số liệu sai" thực ra là `WHERE` thiếu/thừa điều kiện (ví dụ quên loại `cancelled`).

### 2.3. ORDER BY — sắp xếp

```sql
SELECT product_name, unit_price
FROM products
ORDER BY unit_price DESC;   -- giảm dần; ASC (mặc định) = tăng dần
```

Sắp theo nhiều cột, hoặc theo **thứ tự cột trong SELECT** (1, 2, …):

```sql
SELECT category, unit_price, product_name
FROM products
ORDER BY category ASC, unit_price DESC;   -- = ORDER BY 1, 2 DESC
```

> **NULL nằm đâu khi sắp xếp?** Mặc định Postgres coi `NULL` là *lớn nhất* (ở cuối khi `ASC`). Điều chỉnh bằng `ORDER BY col ASC NULLS FIRST`.

- ***Vì sao DE cần nó***: "top N" báo cáo (top sản phẩm, khách chi nhiều nhất) đều bắt đầu từ `ORDER BY ... DESC`.

### 2.4. LIMIT (và OFFSET)

```sql
SELECT product_name, unit_price
FROM products
ORDER BY unit_price DESC
LIMIT 10;            -- 10 sản phẩm đắt nhất
```

`OFFSET` bỏ qua N dòng đầu (phân trang): `... LIMIT 10 OFFSET 10` = "trang 2".

- **Lỗi thường gặp**: `LIMIT` *không kèm* `ORDER BY` → "10 dòng bất kỳ", thứ tự **không đảm bảo** giữa các lần chạy. Muốn "top N" phải có `ORDER BY`.
- ***Vì sao DE cần nó***: khi khám phá bảng nhiều triệu dòng, luôn `LIMIT` để khỏi kéo hết về (treo máy, treo trình duyệt pgAdmin).

### 2.5. DISTINCT — khử trùng lặp

```sql
SELECT DISTINCT category FROM products;          -- 5 ngành hàng
SELECT DISTINCT city, country FROM customers;    -- tổ hợp duy nhất (city, country)
```

Đếm số giá trị **khác nhau**:

```sql
SELECT count(DISTINCT city) FROM customers;      -- = 8 thành phố
```

- **Lỗi thường gặp**: tưởng `DISTINCT` chỉ áp cho cột đầu. Thực ra `DISTINCT col1, col2` khử trùng theo **toàn bộ** tổ hợp các cột liệt kê.
- ***Vì sao DE cần nó***: kiểm tra cardinality (số giá trị khác nhau) của cột là bước đầu khi "làm quen" dữ liệu mới — biết một cột có bao nhiêu giá trị giúp chọn cách lưu/đánh index.

---

## 3. Toán tử & lọc nâng cao

### 3.1. AND / OR / NOT

```sql
-- Khách Consumer ở Hà Nội đăng ký từ 2024
SELECT full_name, city, segment, signup_date
FROM customers
WHERE segment = 'Consumer'
  AND city = 'Hà Nội'
  AND signup_date >= DATE '2024-01-01';
```

- **Lỗi thường gặp — thứ tự ưu tiên**: `AND` mạnh hơn `OR`. `WHERE a = 1 OR a = 2 AND b = 3` được hiểu là `a=1 OR (a=2 AND b=3)`. Khi trộn `AND`/`OR`, **luôn dùng ngoặc** để diễn đạt đúng ý:
  ```sql
  WHERE (segment = 'Corporate' OR segment = 'Home Office')
    AND city = 'Đà Nẵng';
  ```
- ***Vì sao DE cần nó***: điều kiện lọc trong pipeline thường phức tạp; ngoặc sai = số liệu sai mà không báo lỗi.

### 3.2. IN, BETWEEN

`IN` thay cho chuỗi `OR` dài:

```sql
SELECT * FROM customers
WHERE segment IN ('Corporate', 'Home Office');
```

`BETWEEN` cho khoảng **bao gồm cả hai đầu**:

```sql
SELECT order_id, order_date
FROM orders
WHERE order_date BETWEEN DATE '2024-01-01' AND DATE '2024-03-31';   -- cả Q1/2024
```

- **Lỗi thường gặp**: quên `BETWEEN` *bao gồm* mốc cuối. Với mốc thời gian theo *ngày-giờ* (`TIMESTAMP`), `BETWEEN '2024-01-01' AND '2024-01-31'` **bỏ sót** dữ liệu chiều ngày 31. Với DE, mẹo an toàn hơn là dùng nửa-mở: `>= '2024-01-01' AND < '2024-02-01'`.
- ***Vì sao DE cần nó***: lọc theo khoảng ngày là thao tác hàng ngày (báo cáo tháng/quý). Sai mốc biên = lệch số.

### 3.3. LIKE / ILIKE — khớp mẫu chuỗi

`LIKE` phân biệt HOA/thường; `ILIKE` **không** phân biệt (đặc trưng Postgres). Ký tự đại diện: `%` (0+ ký tự bất kỳ), `_` (đúng 1 ký tự).

```sql
SELECT product_name FROM products WHERE product_name LIKE 'ELE%';   -- bắt đầu bằng ELE → 22 dòng
SELECT full_name, city FROM customers WHERE city ILIKE '%chí minh%'; -- chứa "chí minh" → 68 dòng
```

- **Lỗi thường gặp**: dùng `=` khi định khớp mẫu (`WHERE name = 'ELE%'` tìm đúng chuỗi `"ELE%"`, không phải tiền tố). Khớp mẫu phải dùng `LIKE`.
- **Lỗi thường gặp**: muốn tìm phân biệt hoa/thường mà lỡ dùng `ILIKE` (hoặc ngược lại). Tên thành phố tiếng Việt có dấu — `ILIKE '%chí minh%'` an toàn hơn.
- ***Vì sao DE cần nó***: dữ liệu thực đầy chuỗi "bẩn" (viết hoa loạn, có/không dấu). `ILIKE` và khớp mẫu là vũ khí làm sạch & dò tìm.

---

## 4. Xử lý NULL — chủ đề "bẫy" số 1 của người mới

`NULL` nghĩa là **"không biết / chưa có giá trị"**, *không phải* số 0, *không phải* chuỗi rỗng. Mọi phép so sánh với `NULL` đều cho kết quả **`UNKNOWN`** (coi như không khớp):

```sql
SELECT NULL = NULL;     -- KHÔNG phải TRUE; kết quả là NULL (UNKNOWN)
SELECT NULL = 5;        -- NULL
SELECT NULL <> 5;       -- NULL
```

Vì vậy phải kiểm tra bằng **`IS NULL` / `IS NOT NULL`**:

```sql
SELECT * FROM customers WHERE email IS NULL;       -- dòng thiếu email (bộ dữ liệu này: 0 dòng)
SELECT * FROM customers WHERE email IS NOT NULL;
```

### 4.1. COALESCE — thay NULL bằng giá trị mặc định

`COALESCE(a, b, c, …)` trả về **đối số không-NULL đầu tiên**:

```sql
-- Nếu thiếu segment thì hiển thị 'Unknown'
SELECT full_name, COALESCE(segment, 'Unknown') AS segment
FROM customers;
```

Rất hay dùng để biến `NULL` thành `0` khi tính toán (ví dụ doanh thu của khách *chưa* mua sau `LEFT JOIN` — xem §6):

```sql
COALESCE(SUM(revenue), 0)
```

> **Họ hàng**: `NULLIF(a, b)` trả `NULL` nếu `a = b` (hữu ích tránh chia cho 0: `x / NULLIF(y, 0)`).

- **Lỗi thường gặp — cạm bẫy lớn nhất**: `WHERE col <> 'X'` **âm thầm bỏ** các dòng có `col IS NULL` (vì `NULL <> 'X'` ra `UNKNOWN`, không lọt). Nếu muốn giữ, viết `WHERE col <> 'X' OR col IS NULL`.
- **Lỗi thường gặp**: `SUM`/`AVG` **bỏ qua** `NULL`, nhưng `count(*)` thì *đếm cả* dòng NULL còn `count(col)` lại *bỏ* dòng `col IS NULL` → kết quả khác nhau (xem §5).
- ***Vì sao DE cần nó***: dữ liệu thực **đầy NULL** (trường thiếu, join không khớp). Hiểu sai NULL là nguyên nhân *hàng đầu* của báo cáo lệch số. Đây là kiến thức "sống còn" của DE.

---

## 5. Hàm tổng hợp + GROUP BY + HAVING

### 5.1. Hàm tổng hợp trên toàn bảng

```sql
SELECT
    count(*)            AS so_san_pham,   -- 100
    avg(unit_price)     AS gia_tb,
    min(unit_price)     AS re_nhat,
    max(unit_price)     AS dat_nhat,
    sum(unit_price)     AS tong_gia
FROM products;
```

> `count(*)` đếm **mọi dòng**. `count(col)` đếm dòng có `col` *khác NULL*. `count(DISTINCT col)` đếm số giá trị *khác nhau*. Ba cái này khác nhau — nhớ kỹ!

### 5.2. GROUP BY — gộp theo nhóm

`GROUP BY` chia dữ liệu thành nhóm; mỗi hàm tổng hợp tính **trong từng nhóm**.

```sql
-- Đếm khách theo segment
SELECT segment, count(*) AS so_kh
FROM customers
GROUP BY segment
ORDER BY so_kh DESC;
```

**Kết quả mẫu** (đúng với bộ dữ liệu seed=42):

```
   segment   | so_kh
-------------+-------
 Home Office |   168
 Consumer    |   167
 Corporate   |   165
```

**Quy tắc vàng**: mọi cột trong `SELECT` mà *không* nằm trong hàm tổng hợp thì **bắt buộc** phải có trong `GROUP BY`.

```sql
-- Giá trung bình & đắt nhất theo ngành hàng
SELECT category,
       round(avg(unit_price)) AS gia_tb,
       max(unit_price)        AS dat_nhat,
       count(*)               AS so_sp
FROM products
GROUP BY category
ORDER BY gia_tb DESC;
```

- **Lỗi thường gặp**: `SELECT category, segment, count(*) ... GROUP BY category` (quên `segment`) →
  `ERROR: column "...segment" must appear in the GROUP BY clause or be used in an aggregate function`. Cứ cột "trần" nào trong SELECT cũng phải vào GROUP BY.
- ***Vì sao DE cần nó***: hầu hết "metric" (doanh thu theo tháng, số đơn theo trạng thái, khách theo vùng) = một câu `GROUP BY`. Đây là *bánh mì và bơ* của phân tích.

### 5.3. HAVING — lọc *sau khi* gộp

`WHERE` lọc **dòng (trước GROUP BY)**; `HAVING` lọc **nhóm (sau GROUP BY)** và được phép dùng hàm tổng hợp.

```sql
-- Chỉ những ngành hàng bán >5000 đơn vị (trong đơn completed)
SELECT p.category, SUM(oi.quantity) AS so_luong_ban
FROM order_items oi
JOIN orders   o ON oi.order_id   = o.order_id
JOIN products p ON oi.product_id = p.product_id
WHERE o.order_status = 'completed'     -- lọc DÒNG trước
GROUP BY p.category
HAVING SUM(oi.quantity) > 5000         -- lọc NHÓM sau
ORDER BY so_luong_ban DESC;
```

**Kết quả mẫu**:

```
  category   | so_luong_ban
-------------+--------------
 Books       |         5867
 Fashion     |         5767
 Electronics |         5282
```

- **Lỗi thường gặp**: nhét điều kiện tổng hợp vào `WHERE`: `WHERE SUM(quantity) > 5000` → `ERROR: aggregate functions are not allowed in WHERE`. Điều kiện trên hàm tổng hợp phải nằm ở `HAVING`.
- **Lỗi thường gặp**: dùng `HAVING` cho điều kiện *không* tổng hợp (vd `HAVING category = 'Books'`) — chạy được nhưng **chậm hơn** (lọc sau khi gộp). Điều kiện trên cột thường nên để ở `WHERE`.
- ***Vì sao DE cần nó***: "chỉ giữ nhóm thỏa ngưỡng" (khách VIP chi > X, sản phẩm bán > Y) là mẫu phân tích cực phổ biến.

---

## 6. JOIN — kết nhiều bảng

Dữ liệu được tách ra nhiều bảng (chuẩn hóa) để tránh lặp. `JOIN` nối chúng lại theo **khóa chung** (thường là FK ↔ PK).

```
customers.customer_id ─┐
                       ├─ orders.customer_id … orders.order_id ─┐
                                                                ├─ order_items.order_id
                                  products.product_id ──────────┴─ order_items.product_id
```

### 6.1. INNER JOIN — chỉ giữ dòng khớp ở *cả hai* bảng

```sql
-- Mỗi dòng hàng kèm tên sản phẩm & ngành hàng
SELECT oi.order_item_id, p.product_name, p.category, oi.quantity, oi.unit_price
FROM order_items oi
JOIN products p ON oi.product_id = p.product_id     -- JOIN = INNER JOIN
LIMIT 5;
```

> **Bí danh bảng (alias)**: `order_items oi` cho phép viết `oi.quantity` gọn hơn. Khi cùng tên cột xuất hiện ở 2 bảng (vd `unit_price` có ở cả `products` lẫn `order_items`), **bắt buộc** ghi rõ `oi.unit_price` / `p.unit_price`, nếu không sẽ `ERROR: column reference "unit_price" is ambiguous`.

**Nối nhiều bảng** — câu "kinh điển" tính doanh thu theo ngành hàng (chỉ đơn `completed`):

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

**Kết quả mẫu** (VND):

```
  category   |  doanh_thu
-------------+-------------
 Electronics | 87316984000
 Sports      | 26222691650
 Fashion     | 14748188250
 Home        |  9819792250
 Books       |  1647266350
```

> **Tự kiểm tra nhanh**: tổng 5 con số trên = **139.754.922.500** — đúng bằng *tổng doanh thu completed* (bạn sẽ thấy lại con số này khi tính AOV ở lab). Khi nhiều phép tính cho cùng một tổng, bạn yên tâm là logic đúng.

### 6.2. LEFT / RIGHT / FULL OUTER JOIN

- **LEFT JOIN**: giữ *mọi* dòng bảng trái; bảng phải không khớp → các cột phải = `NULL`.
- **RIGHT JOIN**: ngược lại (giữ mọi dòng bảng phải).
- **FULL OUTER JOIN**: giữ mọi dòng *cả hai* bên (bên nào không khớp thì cột bên kia = `NULL`).

Ví dụ "đồ chơi" để *thấy ngay* khác biệt 4 loại JOIN trên hai tập số nhỏ `{1,2}` và `{2,3}` (chỉ `2` là chung):

```sql
SELECT a.x AS ben_trai, b.y AS ben_phai
FROM (VALUES (1), (2)) AS a(x)
FULL OUTER JOIN (VALUES (2), (3)) AS b(y) ON a.x = b.y
ORDER BY a.x;
```

**Kết quả** (FULL giữ cả `1` chỉ-bên-trái lẫn `3` chỉ-bên-phải):

```
 ben_trai | ben_phai
----------+----------
        1 |
        2 |        2
          |        3
```

> Đổi `FULL OUTER JOIN` thành `INNER` ⇒ chỉ còn dòng `(2,2)`; `LEFT` ⇒ thêm `(1, NULL)`; `RIGHT` ⇒ thêm `(NULL, 3)`. Dùng `(VALUES …)` như "bảng tức thời" là mẹo học/test JOIN rất tiện vì không phụ thuộc dữ liệu.

Mẫu **anti-join** (tìm dòng "mồ côi" — không có cặp ở bảng kia): `LEFT JOIN` rồi lọc `IS NULL`:

```sql
-- Khách CHƯA TỪNG đặt đơn nào
SELECT c.customer_id, c.full_name
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
WHERE o.order_id IS NULL;     -- chỉ giữ khách không match được đơn nào
```

> 📐 **Trên bộ dữ liệu này, câu trên trả về 0 dòng** — và đó chính là *bài học*: 5000 đơn rải đều trên 500 khách nên **mọi khách đều có đơn** (tương tự, mọi sản phẩm đều đã bán). Kết quả rỗng = **toàn vẹn tham chiếu (referential integrity) sạch**. Trong thực tế, đúng câu anti-join này là cách DE phát hiện **FK gãy** hoặc thực thể "ngủ đông". Ở lab, ta sẽ *cố tình* chèn 1 khách + 1 sản phẩm mồ côi trong một giao dịch `BEGIN … ROLLBACK` để **thấy LEFT/RIGHT/FULL khác nhau ra sao**, rồi hoàn tác để dữ liệu trở lại đúng 500/100.

- **Lỗi thường gặp — bẫy kinh điển**: đặt điều kiện của bảng phải vào `WHERE` thay vì `ON` sẽ **biến LEFT JOIN thành INNER JOIN**. So sánh:
  ```sql
  -- ĐÚNG: vẫn giữ mọi khách, chỉ những đơn 'completed' mới được nối
  LEFT JOIN orders o ON c.customer_id = o.customer_id AND o.order_status = 'completed'
  -- SAI (vô tình thành INNER): khách không có đơn completed bị loại sạch
  LEFT JOIN orders o ON c.customer_id = o.customer_id
  WHERE o.order_status = 'completed'
  ```
- ***Vì sao DE cần nó***: `LEFT JOIN` + `IS NULL` là kỹ thuật kiểm thử dữ liệu *cốt lõi*: "có order_item nào trỏ tới product_id không tồn tại không?", "khách nào trong CRM mà chưa có giao dịch?". Hiểu sai ON vs WHERE là bug join phổ biến nhất.

### 6.3. Self-join — bảng tự nối chính nó

Khi cần so các dòng *trong cùng một bảng*. Ví dụ: tìm các **cặp sản phẩm cùng ngành hàng** (để gợi ý "mua kèm"):

```sql
SELECT a.product_name AS sp_1, b.product_name AS sp_2, a.category
FROM products a
JOIN products b ON a.category = b.category
               AND a.product_id < b.product_id     -- '<' để không trùng cặp & không tự ghép
WHERE a.category = 'Books'
ORDER BY sp_1, sp_2
LIMIT 5;
```

- **Lỗi thường gặp**: quên điều kiện `a.id < b.id` → mỗi cặp xuất hiện 2 lần và sản phẩm tự ghép với chính nó.
- ***Vì sao DE cần nó***: self-join giải các bài "so sánh trong cùng tập" — quan hệ cấp trên/cấp dưới, sự kiện liền kề, dò trùng lặp.

---

## 7. Subquery & CTE

### 7.1. Scalar subquery — truy vấn con trả về *một* giá trị

```sql
-- Các sản phẩm đắt hơn GIÁ TRUNG BÌNH toàn bộ
SELECT product_name, unit_price
FROM products
WHERE unit_price > (SELECT avg(unit_price) FROM products)
ORDER BY unit_price DESC;
```

### 7.2. Subquery với IN / NOT IN

```sql
-- Khách đã từng có ít nhất 1 đơn 'completed'
SELECT customer_id, full_name
FROM customers
WHERE customer_id IN (
    SELECT customer_id FROM orders WHERE order_status = 'completed'
);
```

- **Lỗi thường gặp — `NOT IN` + NULL**: nếu subquery trả về *bất kỳ* giá trị `NULL` nào, `NOT IN` trả **rỗng/toàn bộ sai** một cách bí ẩn. Khi có khả năng NULL, **dùng `NOT EXISTS`** thay cho `NOT IN`.

### 7.3. EXISTS / NOT EXISTS — kiểm tra "có tồn tại không"

`EXISTS` trả `TRUE` ngay khi subquery (tương quan) có ≥ 1 dòng — thường nhanh và an toàn hơn `IN`:

```sql
-- Sản phẩm CHƯA TỪNG bán trong đơn completed (an toàn với NULL)
SELECT p.product_id, p.product_name
FROM products p
WHERE NOT EXISTS (
    SELECT 1
    FROM order_items oi
    JOIN orders o ON oi.order_id = o.order_id
    WHERE oi.product_id = p.product_id
      AND o.order_status = 'completed'
);
-- Bộ dữ liệu này: 0 dòng (mọi sản phẩm đều đã bán) — giống bài học anti-join ở §6.2
```

### 7.4. CTE — `WITH` (Common Table Expression)

CTE đặt tên cho một truy vấn con và đặt nó *lên đầu*, giúp câu phức tạp **đọc như các bước**. Đây là phong cách DE rất ưa dùng.

```sql
-- Doanh thu mỗi đơn (completed) rồi tính AOV (giá trị đơn trung bình)
WITH order_revenue AS (
    SELECT o.order_id,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS revenue
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY o.order_id
)
SELECT count(*)                  AS so_don,        -- 3375
       round(SUM(revenue))       AS tong_doanh_thu, -- 139754922500
       round(AVG(revenue))       AS aov            -- 41408866
FROM order_revenue;
```

**Kết quả mẫu**:

```
 so_don |  tong_doanh_thu  |   aov
--------+------------------+----------
   3375 |     139754922500 | 41408866
```

> **AOV** (Average Order Value) ≈ **41,4 triệu VND/đơn**. Để ý `tong_doanh_thu` khớp y hệt tổng 5 ngành hàng ở §6.1 — bằng chứng logic nhất quán.

- **Lỗi thường gặp**: tưởng CTE nhanh hơn subquery. Về *kết quả* là như nhau; CTE thắng ở **độ đọc được** và cho phép **tái dùng** (tham chiếu nhiều lần) cũng như **đệ quy** (`WITH RECURSIVE`, nâng cao).
- ***Vì sao DE cần nó***: pipeline phân tích thực tế là chuỗi nhiều bước (lọc → gộp → xếp hạng). CTE giúp viết, đọc, debug từng bước — dbt (công cụ DE phổ biến) gần như chỉ là "các CTE/model nối nhau".

---

## 8. Window functions — vũ khí phân tích mạnh nhất

Hàm cửa sổ tính toán **xuyên một nhóm dòng có liên quan** (gọi là *window*) **mà KHÔNG gộp chúng lại** — khác hẳn `GROUP BY`. Bạn vừa giữ được từng dòng chi tiết, vừa có thêm cột "xếp hạng / lũy kế / kỳ trước".

Cú pháp: `ham() OVER (PARTITION BY ... ORDER BY ...)`
- `PARTITION BY` = chia thành các "ô cửa sổ" (giống `GROUP BY` nhưng không thu gọn dòng).
- `ORDER BY` (trong `OVER`) = thứ tự *bên trong* mỗi cửa sổ (cần cho xếp hạng, lũy kế, LAG/LEAD).

### 8.1. ROW_NUMBER / RANK / DENSE_RANK — đánh số & xếp hạng

| Hàm | Khi có giá trị bằng nhau (đồng hạng) |
|---|---|
| `ROW_NUMBER()` | Luôn 1,2,3,4… (không bao giờ trùng số) |
| `RANK()` | 1,2,2,4… (đồng hạng cùng số, **bỏ** số kế tiếp) |
| `DENSE_RANK()` | 1,2,2,3… (đồng hạng cùng số, **không bỏ** số) |

**Bài kinh điển — top-3 sản phẩm theo doanh thu trong MỖI ngành hàng**:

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

**Kết quả mẫu** (trích 2 ngành):

```
 category | product_name |  revenue   | rn
----------+--------------+------------+----
 Books    | BOO-0014     |  153679600 |  1
 Books    | BOO-0087     |  123208400 |  2
 Books    | BOO-0013     |  118085100 |  3
 Home     | HOM-0024     | 1816361800 |  1
 Home     | HOM-0004     | 1681413050 |  2
 Home     | HOM-0082     | 1369475100 |  3
```

> **Vì sao phải bọc trong CTE rồi mới lọc `rn <= 3`?** Vì **không được dùng window function trực tiếp trong `WHERE`** (`WHERE` chạy *trước* khi window được tính). Phải tính ở một tầng (CTE/subquery) rồi lọc ở tầng ngoài. Đây là lỗi người mới hay vấp:
> `ERROR: window functions are not allowed in WHERE`.

### 8.2. SUM/AVG OVER — tổng/trung bình lũy kế (running total)

```sql
-- Doanh thu theo tháng + doanh thu LŨY KẾ (completed)
WITH monthly AS (
    SELECT date_trunc('month', o.order_date)::date AS thang,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS doanh_thu
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY 1
)
SELECT thang,
       round(doanh_thu)                              AS doanh_thu,
       round(SUM(doanh_thu) OVER (ORDER BY thang))   AS luy_ke
FROM monthly
ORDER BY thang;
```

**Kết quả mẫu** (6 tháng đầu trong tổng 19 tháng):

```
   thang    | doanh_thu  |   luy_ke
------------+------------+-------------
 2023-06-01 | 2948584250 |  2948584250
 2023-07-01 | 2903343700 |  5851927950
 2023-08-01 | 3172199950 |  9024127900
 2023-09-01 | 3408917550 | 12433045450
 2023-10-01 | 3685404100 | 16118449550
 2023-11-01 | 4152330850 | 20270780400
```

`SUM(...) OVER (ORDER BY thang)` cộng dồn từ tháng đầu đến tháng hiện tại. Thêm `PARTITION BY` nếu muốn lũy kế **reset theo từng nhóm** (vd lũy kế theo từng năm).

### 8.3. LAG / LEAD — lấy giá trị dòng trước / dòng sau

```sql
-- Tăng trưởng doanh thu Tháng-qua-Tháng (Month-over-Month)
WITH monthly AS (
    SELECT date_trunc('month', o.order_date)::date AS thang,
           SUM(oi.quantity * oi.unit_price * (1 - oi.discount)) AS doanh_thu
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    WHERE o.order_status = 'completed'
    GROUP BY 1
)
SELECT thang,
       round(doanh_thu)                          AS doanh_thu,
       round(LAG(doanh_thu) OVER (ORDER BY thang)) AS thang_truoc,
       round(100.0 * (doanh_thu - LAG(doanh_thu) OVER (ORDER BY thang))
                   / LAG(doanh_thu) OVER (ORDER BY thang), 1) AS tang_truong_pct
FROM monthly
ORDER BY thang;
```

**Kết quả mẫu**:

```
   thang    | doanh_thu  | thang_truoc | tang_truong_pct
------------+------------+-------------+-----------------
 2023-06-01 | 2948584250 |             |
 2023-07-01 | 2903343700 |  2948584250 |            -1.5
 2023-08-01 | 3172199950 |  2903343700 |             9.3
 2023-09-01 | 3408917550 |  3172199950 |             7.5
```

Tháng đầu `thang_truoc` = `NULL` (không có tháng trước) ⇒ `% = NULL`. `LEAD(...)` là phiên bản nhìn *tới* dòng sau.

- **Lỗi thường gặp**: quên `ORDER BY` trong `OVER` của `LAG/LEAD` ⇒ "tháng trước" lấy theo thứ tự ngẫu nhiên ⇒ số tăng trưởng vô nghĩa.
- ***Vì sao DE cần nó***: xếp hạng (RANK), lũy kế (running total), và so-sánh-kỳ (LAG/LEAD) là *bộ ba* mọi dashboard và pipeline phân tích đều cần. Window function biến SQL từ "công cụ truy vấn" thành "công cụ phân tích" thực thụ — đây là phần giúp bạn nổi bật khi phỏng vấn DE.

---

## 9. CASE WHEN — logic if/else trong SQL

`CASE` cho phép phân loại, gắn nhãn, hoặc tính có điều kiện ngay trong câu lệnh.

```sql
-- Gắn nhãn phân khúc giá cho sản phẩm
SELECT product_name, unit_price,
       CASE
           WHEN unit_price >= 10000000 THEN 'Cao cấp'
           WHEN unit_price >= 2000000  THEN 'Trung cấp'
           ELSE 'Phổ thông'
       END AS phan_khuc_gia
FROM products
ORDER BY unit_price DESC
LIMIT 5;
```

**Mẫu "pivot" cực hữu ích — tỉ lệ đơn hủy/trả theo tháng** (`CASE` lồng trong `SUM`):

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

**Kết quả mẫu** (3 tháng đầu):

```
   thang    | tong_don | pct_huy | pct_tra
------------+----------+---------+---------
 2023-06-01 |       94 |    13.8 |    12.8
 2023-07-01 |       91 |    18.7 |    12.1
 2023-08-01 |      112 |    22.3 |    15.2
```

- **Lỗi thường gặp**: quên `100.0` (số thực) mà viết `100` — phép chia số nguyên `/ count(*)` cho ra `0`. Phải để ít nhất một vế là số thực (`100.0`).
- **Lỗi thường gặp**: thiếu `END`, hoặc đặt `ELSE` sai chỗ. Cấu trúc: `CASE WHEN ... THEN ... [WHEN ... THEN ...] [ELSE ...] END`.
- ***Vì sao DE cần nó***: `CASE` là cách "biến đổi" và "phân nhánh" phổ biến nhất trong ELT — chuẩn hóa mã trạng thái, gom nhóm, và xoay bảng (pivot) đếm có điều kiện.

---

## 10. Hàm ngày tháng & chuỗi

### 10.1. Ngày tháng

| Hàm | Ý nghĩa | Ví dụ |
|---|---|---|
| `date_trunc('month', d)` | Cắt về đầu kỳ (đầu tháng/quý/năm) | `2024-05-08` → `2024-05-01` |
| `EXTRACT(YEAR FROM d)` | Lấy thành phần (year/month/day/dow…) | → `2024` |
| `d + INTERVAL '7 days'` | Cộng/trừ khoảng thời gian | hạn giao = ngày đặt + 7 ngày |
| `age(d1, d2)` / `d1 - d2` | Khoảng cách giữa 2 ngày | số ngày |
| `CURRENT_DATE`, `now()` | Hôm nay / bây giờ | |

```sql
SELECT order_id, order_date,
       EXTRACT(YEAR  FROM order_date)        AS nam,
       EXTRACT(MONTH FROM order_date)        AS thang,
       date_trunc('month', order_date)::date AS dau_thang,
       order_date + INTERVAL '7 days'        AS han_giao
FROM orders
ORDER BY order_id
LIMIT 3;
```

> `date_trunc` trả `TIMESTAMP`; ép `::date` để bỏ phần giờ `00:00:00` cho gọn. Đây là hàm **quan trọng nhất** cho báo cáo theo tháng/quý/năm — bạn sẽ gặp nó liên tục.

- **Lỗi thường gặp**: gom nhóm theo `order_date` thô (theo *từng ngày*) trong khi ý là *theo tháng* → ra hàng trăm nhóm vụn. Muốn theo tháng phải `GROUP BY date_trunc('month', order_date)`.

### 10.2. Chuỗi

| Hàm | Ý nghĩa |
|---|---|
| `lower(s)` / `upper(s)` | chữ thường / HOA |
| `length(s)` | độ dài |
| `s1 \|\| s2` | nối chuỗi |
| `concat_ws(sep, a, b, …)` | nối có dấu phân cách, bỏ qua NULL |
| `substring(s FROM 1 FOR 3)` / `left(s, 3)` | cắt chuỗi con |
| `split_part(s, '@', 2)` | tách theo dấu, lấy phần thứ N |
| `trim(s)` | bỏ khoảng trắng đầu/cuối |
| `replace(s, a, b)` | thay thế |

```sql
-- Tách "nhà cung cấp email" từ địa chỉ email
SELECT email, split_part(email, '@', 2) AS email_domain
FROM customers
LIMIT 3;            -- ví dụ: user1@example.com → example.com
```

- ***Vì sao DE cần nó***: dữ liệu nguồn đầy chuỗi cần làm sạch/tách (tách domain email, chuẩn hóa hoa-thường, ghép họ-tên). Hàm chuỗi + hàm ngày là "đồ nghề" biến đổi (transform) hằng ngày của DE.

---

## 11. Index & EXPLAIN — vì sao truy vấn chậm?

Khi bảng lớn (triệu+ dòng), tốc độ truy vấn trở thành vấn đề sống còn. Hai khái niệm nền tảng:

### 11.1. EXPLAIN — xem "kế hoạch thực thi"

`EXPLAIN` cho biết Postgres *dự định* lấy dữ liệu thế nào (không chạy thật); `EXPLAIN ANALYZE` chạy thật và đo thời gian.

```sql
EXPLAIN SELECT * FROM orders WHERE customer_id = 467;
```

Khi **chưa có index** trên `customer_id`, kế hoạch điển hình là **`Seq Scan`** (quét tuần tự — đọc *toàn bộ* bảng để tìm):

```
 Seq Scan on orders  (cost=0.00..108.50 rows=17 width=41)
   Filter: (customer_id = 467)
```

> Con số `cost`/`rows` chỉ mang tính **minh họa** — chúng đổi theo thống kê và phiên bản, nên đừng học thuộc; hãy nhìn **dạng node** (`Seq Scan` vs `Index Scan`).

### 11.2. Index — "mục lục" của bảng

Index giống mục lục cuối sách: thay vì lật từng trang (Seq Scan), nhảy thẳng tới dòng cần.

```sql
CREATE INDEX idx_orders_customer_id ON orders(customer_id);
ANALYZE orders;   -- cập nhật thống kê để planner "biết" nên dùng index
```

Chạy lại `EXPLAIN` ⇒ kế hoạch chuyển sang dùng index (vd `Bitmap Index Scan` / `Index Scan`):

```
 Bitmap Heap Scan on orders  (cost=4.41..38.93 rows=17 width=41)
   Recheck Cond: (customer_id = 467)
   ->  Bitmap Index Scan on idx_orders_customer_id  (...)
         Index Cond: (customer_id = 467)
```

> Trên 5000 dòng khác biệt nhỏ; trên *triệu* dòng đây là khác biệt giữa **mili-giây và phút**.

- **Đánh đổi**: index *tăng tốc đọc* nhưng *làm chậm ghi* (mỗi `INSERT/UPDATE` phải cập nhật index) và *tốn dung lượng*. Đừng đánh index bừa — chỉ index cột hay dùng trong `WHERE`/`JOIN`/`ORDER BY`. **PRIMARY KEY** và **UNIQUE** đã tự có index.
- ***Vì sao DE cần nó***: bảng DE thường khổng lồ. Biết đọc `EXPLAIN` và đặt index đúng là khác biệt giữa pipeline chạy 30 giây và 3 tiếng. Đây mới là *nhập môn*; tối ưu sâu là chủ đề riêng.

---

## 📚 Ánh xạ nguồn (Source mapping) — Tuần 3

> 🔴 **BỔ SUNG HOÀN TOÀN.** Tuần này **không có** trong hai cuốn sách nguồn — được biên soạn mới hoàn toàn cho khóa học.
>
> - **Cuốn 1** chỉ liệt SQL là **điều kiện tiên quyết** (§1.2.4) và *dùng* SQL trong các ví dụ "Level 1" mà **không dạy cú pháp**.
> - **Cuốn 2** dùng **Hive / Spark SQL** trong code minh họa nhưng cũng **không dạy** nền tảng SQL.
> - SQL là **kỹ năng số 1** của junior DE (xuất hiện ~**69%** tin tuyển dụng), nên tuần này **tự xây trọn vẹn** từ con số 0.
> - **Liên hệ khái niệm**: ý niệm **OLTP vs OLAP** (cơ sở dữ liệu giao dịch vs phân tích) bắt nguồn từ **Cuốn 1 §2.1 (tr.61–62)**. Dữ liệu tuần này mang dáng dấp OLTP (đơn hàng chuẩn hóa); **Tuần 4** sẽ tái cấu trúc nó thành mô hình OLAP (star schema) — đó là lý do ta giữ bảng `order_items` ở độ hạt mịn nhất.

---

## Thuật ngữ (EN — VI)

| English | Tiếng Việt | Ghi chú |
|---|---|---|
| Query | Truy vấn | Một câu lệnh hỏi dữ liệu |
| Schema | Lược đồ | Cấu trúc các bảng/cột |
| DDL / DML | Ngôn ngữ định nghĩa / thao tác dữ liệu | `CREATE` vs `SELECT/INSERT` |
| Primary key (PK) | Khóa chính | Định danh duy nhất 1 dòng |
| Foreign key (FK) | Khóa ngoại | Trỏ tới PK bảng khác |
| Predicate / Filter | Điều kiện lọc | Mệnh đề `WHERE` |
| Aggregate function | Hàm tổng hợp | `SUM/COUNT/AVG/MIN/MAX` |
| Grouping | Gộp nhóm | `GROUP BY` |
| Join | Kết / nối bảng | INNER/LEFT/RIGHT/FULL |
| Anti-join | Phản kết | `LEFT JOIN … IS NULL` để tìm dòng mồ côi |
| Cardinality | Lực lượng (số giá trị khác nhau) | `count(DISTINCT col)` |
| Subquery | Truy vấn con | Câu lệnh lồng |
| CTE (Common Table Expression) | Bảng biểu thức tạm | `WITH ... AS (...)` |
| Window function | Hàm cửa sổ | `... OVER (PARTITION BY ...)` |
| Partition | Phân vùng (cửa sổ) | `PARTITION BY` trong `OVER` |
| Running total | Tổng lũy kế | `SUM() OVER (ORDER BY ...)` |
| Query plan | Kế hoạch thực thi | Kết quả của `EXPLAIN` |
| Index | Chỉ mục | Cấu trúc tăng tốc tìm kiếm |
| Sequential scan | Quét tuần tự | Đọc toàn bộ bảng (chậm) |
| Referential integrity | Toàn vẹn tham chiếu | FK luôn trỏ tới dòng tồn tại |
| AOV (Average Order Value) | Giá trị đơn trung bình | Tổng doanh thu / số đơn |
| Cohort | Nhóm thuần tập | Gom theo mốc bắt đầu (vd tháng đăng ký) |
| OLTP / OLAP | CSDL giao dịch / phân tích | Liên hệ Cuốn 1 §2.1 |

---

## Tóm tắt

- **SQL khai báo**: bạn mô tả *muốn gì*, planner lo *làm thế nào*. Trình tự *logic* của một truy vấn: `FROM → WHERE → GROUP BY → HAVING → SELECT → ORDER BY → LIMIT` (vì sao không dùng được alias SELECT trong WHERE, và không dùng window trong WHERE).
- **Nền tảng**: `SELECT/FROM/WHERE/ORDER BY/LIMIT/DISTINCT` + toán tử (`AND/OR/NOT, IN, BETWEEN, LIKE/ILIKE`).
- **NULL** là "không biết": so sánh phải dùng `IS NULL`; `COALESCE` để thay mặc định. Đây là bẫy lớn nhất.
- **Tổng hợp**: `GROUP BY` + `SUM/COUNT/AVG/MIN/MAX`, lọc nhóm bằng `HAVING` (≠ `WHERE`).
- **JOIN** nối bảng theo khóa; phân biệt INNER vs OUTER, và **ON vs WHERE** trong LEFT JOIN; anti-join tìm dữ liệu mồ côi.
- **Subquery & CTE** chia nhỏ bài toán; ưu tiên `EXISTS` hơn `IN` khi dữ liệu có NULL.
- **Window functions** = giữ chi tiết + thêm xếp hạng/lũy kế/kỳ-trước. Không dùng được trực tiếp trong `WHERE` (bọc CTE).
- **CASE** = if/else; **date/string** = đồ nghề transform; **index/EXPLAIN** = vì sao truy vấn chậm.

## Tự kiểm tra (kèm đáp án ngắn)

1. **`count(*)` khác `count(email)` ở điểm nào?**
   <br>→ `count(*)` đếm *mọi* dòng; `count(email)` chỉ đếm dòng có `email` *khác NULL*.
2. **Vì sao `WHERE segment = NULL` không bao giờ trả dòng nào?**
   <br>→ So sánh với `NULL` ra `UNKNOWN`, không phải `TRUE`. Phải dùng `WHERE segment IS NULL`.
3. **Khác biệt giữa `WHERE` và `HAVING`?**
   <br>→ `WHERE` lọc *dòng trước* `GROUP BY`; `HAVING` lọc *nhóm sau* `GROUP BY` và được dùng hàm tổng hợp.
4. **Đặt điều kiện `o.order_status='completed'` trong `WHERE` của một `LEFT JOIN customers→orders` gây hậu quả gì?**
   <br>→ Biến `LEFT JOIN` thành `INNER JOIN` (loại mất khách không có đơn completed). Muốn giữ, đặt điều kiện vào `ON`.
5. **`RANK()` và `DENSE_RANK()` khác nhau ra sao khi có đồng hạng?**
   <br>→ Cả hai cho đồng hạng cùng số; nhưng `RANK` *bỏ* số kế tiếp (1,2,2,4), `DENSE_RANK` *không bỏ* (1,2,2,3).
6. **Vì sao không viết `WHERE row_number() OVER (...) <= 3` được?**
   <br>→ Window function tính *sau* `WHERE`. Phải tính ở CTE/subquery rồi lọc ở tầng ngoài.
7. **Khi nào nên dùng `NOT EXISTS` thay vì `NOT IN`?**
   <br>→ Khi subquery có thể chứa `NULL` — `NOT IN` cho kết quả sai bí ẩn, `NOT EXISTS` an toàn.
8. **Nhìn thấy `Seq Scan` trong `EXPLAIN` của một truy vấn lọc theo `customer_id` trên bảng lớn nghĩa là gì, và làm gì?**
   <br>→ Postgres quét toàn bảng (chậm); cân nhắc `CREATE INDEX` trên `customer_id`.

> ✅ Làm xong phần lý thuyết? Sang **lab.md** để nạp dữ liệu và luyện 30+ truy vấn — đó mới là nơi SQL thực sự "vào đầu".
