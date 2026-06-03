#!/usr/bin/env python3
"""
Sinh bộ dữ liệu e-commerce tổng hợp cho Tháng 1 (Tuần 3 SQL, Tuần 4 Modeling, Dự án 1).

- CHỈ dùng thư viện chuẩn của Python (không cần pip install) -> chạy được ở mọi máy.
- Có seed cố định -> ai chạy cũng ra DỮ LIỆU GIỐNG NHAU (tái lập được, dễ chấm bài).
- Sinh ra các file CSV trong thư mục ./output/.

Cách chạy:
    python generate_data.py
    python generate_data.py --customers 1000 --orders 20000 --seed 7

Mô hình quan hệ (xem README.md để biết chi tiết):
    customers (1) ──< orders (1) ──< order_items >── (1) products
    customer_updates : một vài thay đổi thuộc tính khách hàng -> để luyện SCD Type 2 ở Tuần 4
"""
from __future__ import annotations

import argparse
import csv
import os
import random
from datetime import date, timedelta

# ----------------------------------------------------------------------------
# Dữ liệu tham chiếu (để giá trị trông thực tế)
# ----------------------------------------------------------------------------
FIRST_NAMES = ["An", "Bình", "Châu", "Dũng", "Giang", "Hà", "Hùng", "Lan", "Linh",
               "Minh", "Nam", "Ngọc", "Phương", "Quân", "Sơn", "Thảo", "Trang",
               "Tuấn", "Vy", "Yến"]
LAST_NAMES = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Phan", "Vũ", "Đặng",
              "Bùi", "Đỗ", "Hồ", "Ngô", "Dương", "Lý"]

CITIES = [("Hà Nội", "Vietnam"), ("Hồ Chí Minh", "Vietnam"), ("Đà Nẵng", "Vietnam"),
          ("Hải Phòng", "Vietnam"), ("Cần Thơ", "Vietnam"), ("Huế", "Vietnam"),
          ("Nha Trang", "Vietnam"), ("Đà Lạt", "Vietnam")]

SEGMENTS = ["Consumer", "Corporate", "Home Office"]

# category -> (subcategories, khoảng giá VND)
CATALOG = {
    "Electronics": (["Phone", "Laptop", "Headphone", "Camera"], (1_500_000, 35_000_000)),
    "Home": (["Kitchen", "Furniture", "Lighting", "Decor"], (150_000, 8_000_000)),
    "Fashion": (["Shirt", "Shoes", "Bag", "Watch"], (200_000, 6_000_000)),
    "Books": (["Fiction", "Tech", "Children", "Comics"], (60_000, 600_000)),
    "Sports": (["Fitness", "Cycling", "Camping", "Football"], (180_000, 12_000_000)),
}

ORDER_STATUS = ["completed", "completed", "completed", "completed",  # ~67% completed
                "cancelled", "returned"]
PAYMENT_METHODS = ["credit_card", "cod", "e_wallet", "bank_transfer"]


def daterange_random(rng: random.Random, start: date, end: date) -> date:
    delta_days = (end - start).days
    return start + timedelta(days=rng.randint(0, delta_days))


def gen_customers(rng: random.Random, n: int) -> list[dict]:
    customers = []
    start = date(2023, 1, 1)
    end = date(2024, 6, 30)
    for cid in range(1, n + 1):
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        city, country = rng.choice(CITIES)
        customers.append({
            "customer_id": cid,
            "full_name": f"{last} {first}",
            "email": f"user{cid}@example.com",
            "city": city,
            "country": country,
            "segment": rng.choice(SEGMENTS),
            "signup_date": daterange_random(rng, start, end).isoformat(),
        })
    return customers


def gen_products(rng: random.Random, n: int) -> list[dict]:
    products = []
    for pid in range(1, n + 1):
        category = rng.choice(list(CATALOG.keys()))
        subcats, (lo, hi) = CATALOG[category]
        unit_price = round(rng.uniform(lo, hi), -3)  # làm tròn về nghìn đồng
        cost = round(unit_price * rng.uniform(0.55, 0.85), -3)  # giá vốn 55-85% giá bán
        products.append({
            "product_id": pid,
            "product_name": f"{category[:3].upper()}-{pid:04d}",
            "category": category,
            "subcategory": rng.choice(subcats),
            "unit_price": int(unit_price),
            "cost": int(cost),
        })
    return products


def gen_orders_and_items(rng: random.Random, customers: list[dict],
                         products: list[dict], n_orders: int):
    orders, items = [], []
    order_start = date(2023, 6, 1)
    order_end = date(2024, 12, 31)
    item_id = 1
    for oid in range(1, n_orders + 1):
        cust = rng.choice(customers)
        # ngày đặt phải sau ngày đăng ký
        signup = date.fromisoformat(cust["signup_date"])
        lo = max(order_start, signup)
        if lo > order_end:
            lo = order_end
        odate = daterange_random(rng, lo, order_end)
        orders.append({
            "order_id": oid,
            "customer_id": cust["customer_id"],
            "order_date": odate.isoformat(),
            "order_status": rng.choice(ORDER_STATUS),
            "payment_method": rng.choice(PAYMENT_METHODS),
            "ship_city": cust["city"],
        })
        # mỗi đơn có 1-5 dòng hàng, sản phẩm không trùng trong cùng đơn
        n_items = rng.randint(1, 5)
        chosen = rng.sample(products, min(n_items, len(products)))
        for prod in chosen:
            qty = rng.randint(1, 4)
            # giá bán tại thời điểm mua = unit_price ± nhiễu nhẹ, có thể có giảm giá
            sale_price = prod["unit_price"]
            discount = rng.choice([0, 0, 0, 0.05, 0.1, 0.15])  # đa số không giảm
            items.append({
                "order_item_id": item_id,
                "order_id": oid,
                "product_id": prod["product_id"],
                "quantity": qty,
                "unit_price": sale_price,
                "discount": discount,
            })
            item_id += 1
    return orders, items


def gen_customer_updates(rng: random.Random, customers: list[dict], n_changes: int):
    """Một vài khách hàng đổi city/segment -> dùng để luyện Slowly Changing Dimension Type 2."""
    updates = []
    sample = rng.sample(customers, min(n_changes, len(customers)))
    for cust in sample:
        new_city, new_country = rng.choice(CITIES)
        updates.append({
            "customer_id": cust["customer_id"],
            "new_city": new_city,
            "new_country": new_country,
            "new_segment": rng.choice(SEGMENTS),
            "effective_date": daterange_random(rng, date(2024, 7, 1), date(2024, 12, 31)).isoformat(),
        })
    return updates


def write_csv(path: str, rows: list[dict]):
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"  ✓ {os.path.basename(path):24s} {len(rows):>7,} dòng")


def main():
    parser = argparse.ArgumentParser(description="Sinh dữ liệu e-commerce cho khóa DE Tháng 1")
    parser.add_argument("--customers", type=int, default=500)
    parser.add_argument("--products", type=int, default=100)
    parser.add_argument("--orders", type=int, default=5000)
    parser.add_argument("--updates", type=int, default=25)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=str, default="output")
    args = parser.parse_args()

    rng = random.Random(args.seed)  # seed cố định -> tái lập được
    os.makedirs(args.out, exist_ok=True)

    print(f"Sinh dữ liệu (seed={args.seed}) vào ./{args.out}/ :")
    customers = gen_customers(rng, args.customers)
    products = gen_products(rng, args.products)
    orders, items = gen_orders_and_items(rng, customers, products, args.orders)
    updates = gen_customer_updates(rng, customers, args.updates)

    write_csv(os.path.join(args.out, "customers.csv"), customers)
    write_csv(os.path.join(args.out, "products.csv"), products)
    write_csv(os.path.join(args.out, "orders.csv"), orders)
    write_csv(os.path.join(args.out, "order_items.csv"), items)
    write_csv(os.path.join(args.out, "customer_updates.csv"), updates)

    print("Xong. Dùng các file này từ Tuần 3 trở đi.")


if __name__ == "__main__":
    main()
