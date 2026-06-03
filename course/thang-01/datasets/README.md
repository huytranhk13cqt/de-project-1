# Bộ dữ liệu e-commerce — dùng xuyên suốt Tháng 1

Đây là dữ liệu **tổng hợp (synthetic)**, sinh bằng `generate_data.py`. Cùng một seed → mọi người có dữ liệu giống hệt nhau (dễ chấm bài, dễ so kết quả).

## Cách sinh dữ liệu

```bash
cd thang-01/datasets
python generate_data.py            # mặc định: 500 KH, 100 SP, 5000 đơn
# hoặc tùy chỉnh quy mô:
python generate_data.py --customers 1000 --orders 20000 --seed 7
```

Kết quả nằm trong `./output/` (5 file CSV). Thư mục `output/` được `.gitignore` — bạn sinh lại bất cứ lúc nào.

## Sơ đồ quan hệ (ERD)

```
┌─────────────┐         ┌──────────────┐         ┌───────────────┐        ┌──────────────┐
│  customers  │ 1     n │    orders    │ 1     n │  order_items  │ n    1 │   products   │
│─────────────│────────<│──────────────│────────<│───────────────│>───────│──────────────│
│ customer_id │         │ order_id     │         │ order_item_id │        │ product_id   │
│ full_name   │         │ customer_id ─┼──┐      │ order_id ─────┼──┐     │ product_name │
│ email       │         │ order_date   │  │ FK   │ product_id ───┼──┼──┐  │ category     │
│ city        │         │ order_status │  │      │ quantity      │  │  │  │ subcategory  │
│ country     │         │ payment_...  │  │      │ unit_price    │  │  │  │ unit_price   │
│ segment     │         │ ship_city    │  │      │ discount      │  │  │  │ cost         │
│ signup_date │         └──────────────┘  │      └───────────────┘  │  │  └──────────────┘
└─────────────┘                           │                         │  │
       ▲                                  └─────────────────────────┘  │
       │ customer_id (đổi thuộc tính theo thời gian)                    │
┌──────┴────────────┐                                                   │
│ customer_updates  │   ← dùng để luyện SCD Type 2 ở Tuần 4             │
└───────────────────┘                                                   │
                                                product_id ─────────────┘
```

## Từ điển dữ liệu (Data Dictionary)

### `customers.csv` (500 dòng)
| Cột | Kiểu | Mô tả |
|---|---|---|
| `customer_id` | int (PK) | Khóa chính khách hàng |
| `full_name` | text | Họ tên |
| `email` | text | Email (duy nhất) |
| `city` | text | Thành phố hiện tại |
| `country` | text | Quốc gia |
| `segment` | text | Phân khúc: `Consumer` / `Corporate` / `Home Office` |
| `signup_date` | date | Ngày đăng ký tài khoản |

### `products.csv` (100 dòng)
| Cột | Kiểu | Mô tả |
|---|---|---|
| `product_id` | int (PK) | Khóa chính sản phẩm |
| `product_name` | text | Mã/tên sản phẩm |
| `category` | text | Ngành hàng: Electronics / Home / Fashion / Books / Sports |
| `subcategory` | text | Nhóm con |
| `unit_price` | int (VND) | Giá niêm yết |
| `cost` | int (VND) | Giá vốn (55–85% giá bán) — dùng tính lợi nhuận |

### `orders.csv` (5.000 dòng)
| Cột | Kiểu | Mô tả |
|---|---|---|
| `order_id` | int (PK) | Khóa chính đơn hàng |
| `customer_id` | int (FK→customers) | Khách đặt đơn |
| `order_date` | date | Ngày đặt (luôn ≥ ngày đăng ký của KH) |
| `order_status` | text | `completed` (~67%) / `cancelled` / `returned` |
| `payment_method` | text | credit_card / cod / e_wallet / bank_transfer |
| `ship_city` | text | Thành phố giao hàng |

### `order_items.csv` (~14.800 dòng) — **đây là bảng có độ hạt mịn nhất (grain = 1 dòng hàng/đơn)**
| Cột | Kiểu | Mô tả |
|---|---|---|
| `order_item_id` | int (PK) | Khóa chính dòng hàng |
| `order_id` | int (FK→orders) | Thuộc đơn nào |
| `product_id` | int (FK→products) | Sản phẩm nào |
| `quantity` | int | Số lượng (1–4) |
| `unit_price` | int (VND) | Giá bán tại thời điểm mua |
| `discount` | float | Tỉ lệ giảm giá (0–0.15) |

> 💡 **Doanh thu một dòng hàng** = `quantity * unit_price * (1 - discount)`.
> Đây là bảng sẽ trở thành **bảng fact (`fact_sales`)** trong mô hình chiều ở Tuần 4.

### `customer_updates.csv` (25 dòng)
| Cột | Kiểu | Mô tả |
|---|---|---|
| `customer_id` | int (FK) | KH thay đổi thông tin |
| `new_city`, `new_country`, `new_segment` | text | Giá trị mới |
| `effective_date` | date | Ngày thay đổi có hiệu lực |

→ Dùng ở Tuần 4 để thực hành **Slowly Changing Dimension Type 2**: khi khách đổi thành phố/phân khúc, ta tạo dòng mới trong `dim_customer` thay vì ghi đè.

## Gợi ý dùng theo tuần
- **Tuần 3 (SQL):** nạp 4 bảng chính vào Postgres, luyện SELECT/JOIN/GROUP BY/window trên dữ liệu này.
- **Tuần 4 (Modeling):** thiết kế star schema (`fact_sales` + `dim_customer/dim_product/dim_date`), áp dụng SCD2 với `customer_updates`.
- **Dự án 1:** đưa CSV thô lên MinIO (data lake) → nạp vào Postgres → dựng mô hình chiều → viết truy vấn phân tích.
