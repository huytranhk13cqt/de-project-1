#!/usr/bin/env python3
"""
Sinh bộ dữ liệu e-commerce QUY MÔ LỚN cho Tháng 2 (Spark + pipeline).

Khác với generator Tháng 1 (giữ mọi dòng trong RAM — chỉ hợp vài nghìn dòng), bản này
**stream-write**: dimension nhỏ giữ trong RAM, còn fact (orders + order_items) ghi thẳng
ra đĩa theo từng dòng. Nhờ vậy bộ nhớ ~O(số dimension) (~vài chục MB) dù sinh hàng triệu dòng.

- CHỈ dùng thư viện chuẩn Python (không cần pip install).
- Seed cố định -> tái lập được.
- Cùng SCHEMA với Tháng 1 (customers/products/orders/order_items) để pipeline kế thừa được.

Cách chạy:
    python generate_big_data.py                      # mặc định 1.000.000 đơn (~3M dòng hàng, ~140MB)
    python generate_big_data.py --orders 3000000     # ~9M dòng hàng
    python generate_big_data.py --customers 100000 --products 8000 --orders 2000000 --seed 7

Tham chiếu hiệu năng (Python 3.10, stdlib csv): ~316k dòng/giây, đỉnh RAM ~13MB ở mức 4M dòng.
"""
from __future__ import annotations

import argparse
import csv
import os
import random
import time
from datetime import date

# ---- Dữ liệu tham chiếu (giống Tháng 1 để nhất quán) ----
FIRST = ["An", "Bình", "Châu", "Dũng", "Giang", "Hà", "Hùng", "Lan", "Linh", "Minh",
         "Nam", "Ngọc", "Phương", "Quân", "Sơn", "Thảo", "Trang", "Tuấn", "Vy", "Yến"]
LAST = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Phan", "Vũ", "Đặng", "Bùi", "Đỗ",
        "Hồ", "Ngô", "Dương", "Lý"]
CITIES = ["Hà Nội", "Hồ Chí Minh", "Đà Nẵng", "Hải Phòng", "Cần Thơ", "Huế", "Nha Trang", "Đà Lạt"]
SEGMENTS = ["Consumer", "Corporate", "Home Office"]
CATALOG = {
    "Electronics": (["Phone", "Laptop", "Headphone", "Camera"], (1_500_000, 35_000_000)),
    "Home": (["Kitchen", "Furniture", "Lighting", "Decor"], (150_000, 8_000_000)),
    "Fashion": (["Shirt", "Shoes", "Bag", "Watch"], (200_000, 6_000_000)),
    "Books": (["Fiction", "Tech", "Children", "Comics"], (60_000, 600_000)),
    "Sports": (["Fitness", "Cycling", "Camping", "Football"], (180_000, 12_000_000)),
}
STATUS = ["completed"] * 4 + ["cancelled", "returned"]   # ~67% completed
PAY = ["credit_card", "cod", "e_wallet", "bank_transfer"]


def main():
    ap = argparse.ArgumentParser(description="Sinh dữ liệu e-commerce lớn (streaming) cho Tháng 2")
    ap.add_argument("--customers", type=int, default=50_000)
    ap.add_argument("--products", type=int, default=5_000)
    ap.add_argument("--orders", type=int, default=1_000_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", type=str, default="output")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    os.makedirs(args.out, exist_ok=True)
    t0 = time.time()
    print(f"Sinh dữ liệu lớn (seed={args.seed}) → ./{args.out}/")

    # ---- DIMENSIONS: nhỏ, giữ trong RAM, ghi một lần ----
    signup_base = date(2023, 1, 1).toordinal()
    customers = []  # (customer_id, full_name, city, country, segment, signup_ordinal)
    with open(os.path.join(args.out, "customers.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["customer_id", "full_name", "email", "city", "country", "segment", "signup_date"])
        for cid in range(1, args.customers + 1):
            name = f"{rng.choice(LAST)} {rng.choice(FIRST)}"
            city = rng.choice(CITIES)
            seg = rng.choice(SEGMENTS)
            signup_ord = signup_base + rng.randint(0, 545)   # ~2023-01 .. 2024-06
            w.writerow([cid, name, f"user{cid}@example.com", city, "Vietnam", seg,
                        date.fromordinal(signup_ord).isoformat()])
            customers.append((cid, city, signup_ord))
    print(f"  ✓ customers.csv  {args.customers:>10,}")

    products = []  # (product_id, unit_price)
    with open(os.path.join(args.out, "products.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["product_id", "product_name", "category", "subcategory", "unit_price", "cost"])
        for pid in range(1, args.products + 1):
            cat = rng.choice(list(CATALOG.keys()))
            subs, (lo, hi) = CATALOG[cat]
            price = int(round(rng.uniform(lo, hi), -3))
            cost = int(round(price * rng.uniform(0.55, 0.85), -3))
            w.writerow([pid, f"{cat[:3].upper()}-{pid:05d}", cat, rng.choice(subs), price, cost])
            products.append((pid, price))
    print(f"  ✓ products.csv   {args.products:>10,}")

    # ---- FACTS: stream orders + order_items CÙNG LÚC, không tích lũy vào list ----
    order_start = date(2023, 6, 1).toordinal()
    order_end = date(2024, 12, 31).toordinal()
    item_id = 0
    with open(os.path.join(args.out, "orders.csv"), "w", newline="", encoding="utf-8") as of, \
         open(os.path.join(args.out, "order_items.csv"), "w", newline="", encoding="utf-8") as itf:
        ow, iw = csv.writer(of), csv.writer(itf)
        ow.writerow(["order_id", "customer_id", "order_date", "order_status", "payment_method", "ship_city"])
        iw.writerow(["order_item_id", "order_id", "product_id", "quantity", "unit_price", "discount"])
        for oid in range(1, args.orders + 1):
            cid, city, signup_ord = customers[rng.randrange(len(customers))]
            lo = min(max(signup_ord, order_start), order_end)   # order_date ≥ signup_date
            odate = date.fromordinal(rng.randint(lo, order_end))
            ow.writerow([oid, cid, odate.isoformat(), rng.choice(STATUS), rng.choice(PAY), city])
            for _ in range(rng.randint(1, 5)):
                item_id += 1
                pid, price = products[rng.randrange(len(products))]
                disc = rng.choice([0, 0, 0, 0.05, 0.1, 0.15])
                iw.writerow([item_id, oid, pid, rng.randint(1, 4), price, disc])
            if oid % 200_000 == 0:
                print(f"    … {oid:,} đơn ({item_id:,} dòng hàng)")

    dt = time.time() - t0
    print(f"  ✓ orders.csv     {args.orders:>10,}")
    print(f"  ✓ order_items.csv{item_id:>10,}")
    print(f"Xong trong {dt:.1f}s  (~{item_id/dt/1000:.0f}k dòng hàng/giây)")
    print(f"Bước tiếp theo: upload ./{args.out}/*.csv lên MinIO bucket 'raw' (xem lab Tuần 6/7).")


if __name__ == "__main__":
    main()
