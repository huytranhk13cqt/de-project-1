-- Dữ liệu thô NHỎ để chạy/kiểm thử dbt cục bộ mà không cần cả pipeline lớn.
-- Nạp: docker compose exec -T postgres psql -U deuser -d dwh < _seed_raw.sql
-- (Trong thực tế, schema raw do pipeline ingest tạo ra — đây chỉ là seed tiện cho dev.)
CREATE SCHEMA IF NOT EXISTS raw;
DROP TABLE IF EXISTS raw.order_items, raw.orders, raw.products, raw.customers CASCADE;

CREATE TABLE raw.customers (customer_id int, full_name text, email text, city text, country text, segment text, signup_date date);
INSERT INTO raw.customers VALUES
 (1,'Nguyễn An','u1@x.com','Hà Nội','Vietnam','Consumer','2024-01-05'),
 (2,'Trần Bình','u2@x.com','Hồ Chí Minh','Vietnam','Corporate','2024-02-10'),
 (3,'Lê Châu','u3@x.com','Đà Nẵng','Vietnam','Home Office','2024-03-15');

CREATE TABLE raw.products (product_id int, product_name text, category text, subcategory text, unit_price int, cost int);
INSERT INTO raw.products VALUES
 (1,'ELE-001','Electronics','Phone',5000000,3500000),
 (2,'BOO-001','Books','Tech',200000,120000),
 (3,'FAS-001','Fashion','Shoes',800000,500000);

CREATE TABLE raw.orders (order_id int, customer_id int, order_date date, order_status text, payment_method text, ship_city text);
INSERT INTO raw.orders VALUES
 (1,1,'2024-06-02','completed','credit_card','Hà Nội'),
 (2,2,'2024-06-15','completed','cod','Hồ Chí Minh'),
 (3,3,'2024-07-01','cancelled','e_wallet','Đà Nẵng'),
 (4,1,'2024-07-20','completed','credit_card','Hà Nội');

CREATE TABLE raw.order_items (order_item_id int, order_id int, product_id int, quantity int, unit_price int, discount numeric);
INSERT INTO raw.order_items VALUES
 (1,1,1,1,5000000,0.0),
 (2,1,2,2,200000,0.1),
 (3,2,3,1,800000,0.0),
 (4,3,1,1,5000000,0.0),     -- thuộc đơn cancelled -> mart phải loại
 (5,4,2,3,200000,0.05);
