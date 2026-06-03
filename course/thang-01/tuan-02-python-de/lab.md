# Lab Tuần 2 — Xây pipeline ETL bằng Python & pandas

> **Sản phẩm cuối:** một module `ecom_summary.py` (tách `extract/transform/load`, có `argparse` + `logging`, **idempotent**) đọc dữ liệu e-commerce thật, tính doanh thu, **join** các bảng, tổng hợp doanh thu theo **category** và theo **tháng** (chỉ đơn `completed`), rồi ghi ra **CSV + Parquet**. Sau đó luyện đọc theo **chunk**, đọc bằng **generator**, và đo **vectorization vs vòng lặp**.

**Ước lượng thời gian:** ~9–11h.
| Phần | Nội dung | Thời gian |
|---|---|---|
| Bước 0 | Chuẩn bị môi trường & kiểm tra dữ liệu | ~1h |
| Bước 1–2 | Khám phá dữ liệu bằng pandas | ~1,5h |
| Bước 3–4 | Tính revenue + join + tổng hợp | ~2h |
| Bước 5 | Ghi CSV + Parquet, so sánh | ~1h |
| Bước 6 | Đóng gói thành module `ecom_summary.py` | ~2h |
| Bước 7–8 | Chunk + generator | ~1,5h |
| Bước 9 | Vectorization vs loop (đo thời gian) | ~1h |
| Bài tập | Tự làm + nộp | ~1h |

---

## Mục tiêu lab

Hoàn thành lab, bạn sẽ:

1. Dựng được `venv`, cài thư viện từ `requirements.txt`, và bổ sung `pyarrow`.
2. Đọc & khám phá dữ liệu thật bằng pandas (`read_csv`, `info`, `describe`, `dtypes`, mask).
3. Tạo cột `revenue`, `merge` 3 bảng, lọc `completed`, tổng hợp bằng `groupby().agg()`.
4. Ghi kết quả ra **CSV và Parquet** và tự kiểm chứng Parquet giữ kiểu + nhỏ hơn.
5. Viết một module ETL sạch có `argparse` + `logging`, **chạy lại được nhiều lần** ra cùng kết quả.
6. Đọc CSV theo **chunk** và bằng **generator** mà không nạp cả file vào RAM.
7. Đo và giải thích chênh lệch tốc độ **vectorization vs vòng lặp**.

---

## Chuẩn bị

### 0.1 Vị trí làm việc & cấu trúc thư mục

Tất cả lệnh dưới đây giả định bạn đứng tại thư mục `course/thang-01/tuan-02-python-de/`. Tạo cấu trúc:

```bash
# Từ gốc repo khóa học, đi vào thư mục tuần 2
cd course/thang-01/tuan-02-python-de

mkdir -p src build
```

Bố cục mong muốn:

```
tuan-02-python-de/
├── .venv/         # môi trường ảo (sẽ tạo, KHÔNG commit)
├── src/
│   └── ecom_summary.py   # sẽ viết ở Bước 6
├── build/         # nơi ghi kết quả (KHÔNG commit)
├── explore.py     # script khám phá (Bước 1–5)
└── perf.py        # script đo hiệu năng (Bước 7–9)
```

### 0.2 Tạo & kích hoạt venv, cài thư viện

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\Activate.ps1

# requirements.txt dùng chung của Tháng 1 nằm ở thư mục datasets
pip install -r ../datasets/requirements.txt

# Parquet cần engine pyarrow — file requirements.txt CHƯA có, nên cài thêm:
pip install pyarrow
# (Gợi ý: thêm dòng `pyarrow` vào ../datasets/requirements.txt để lần sau khỏi quên.)
```

**Checkpoint 0.2** — kiểm tra cài đặt:

```bash
python -c "import pandas as pd, pyarrow; print('pandas', pd.__version__, '| pyarrow', pyarrow.__version__)"
```

✅ Mong đợi: in ra `pandas 2.2.2 | pyarrow <phiên bản>` (số pyarrow có thể khác). Dấu nhắc phải có tiền tố `(.venv)`.

> ⚠️ Nếu thấy `ModuleNotFoundError: pandas` → bạn chưa kích hoạt venv hoặc chưa `pip install`. Nếu sau này gặp `ImportError: Unable to find a usable engine` khi ghi Parquet → bạn quên `pip install pyarrow`.

### 0.3 Kiểm tra dữ liệu đã sẵn sàng

Dữ liệu nằm ở `course/thang-01/datasets/output/`. Nếu chưa có, sinh lại:

```bash
# (chỉ chạy nếu thư mục output trống)
cd ../datasets && python generate_data.py && cd ../tuan-02-python-de
```

**Checkpoint 0.3** — đếm dòng các file (dùng pandas cho gọn, đa nền tảng):

```bash
python - <<'PY'
import pandas as pd
from pathlib import Path
D = Path("../datasets/output")
for name in ["customers", "products", "orders", "order_items"]:
    df = pd.read_csv(D / f"{name}.csv")
    print(f"{name:12s} {df.shape}")
PY
```

✅ Mong đợi (chính xác, vì dữ liệu sinh bằng seed cố định):

```
customers    (500, 7)
products     (100, 6)
orders       (5000, 6)
order_items  (14858, 6)
```

---

## Bước 1 — Đọc & khám phá dữ liệu

Tạo file `explore.py` và viết dần theo các bước. Bắt đầu bằng đọc 3 bảng ta cần:

```python
# explore.py
import pandas as pd
from pathlib import Path

DATA = Path("../datasets/output")

order_items = pd.read_csv(DATA / "order_items.csv")
products    = pd.read_csv(DATA / "products.csv")
orders      = pd.read_csv(DATA / "orders.csv", parse_dates=["order_date"])

print("order_items:", order_items.shape)
print(order_items.head(3))
print("\n--- dtypes ---")
print(order_items.dtypes)
print("\n--- describe (quantity, discount) ---")
print(order_items[["quantity", "discount"]].describe())
print("\norders.order_date dtype:", orders["order_date"].dtype)
```

Chạy:

```bash
python explore.py
```

**Checkpoint 1** — bạn phải thấy:

- `order_items: (14858, 6)`
- `dtypes`: tất cả cột là `int64`, riêng `discount` là `float64`.
- `describe`: `quantity` có `min=1, max=4, mean≈2.51`; `discount` có `min=0, max=0.15, mean≈0.05`.
- `orders.order_date dtype: datetime64[ns]` ← nhờ `parse_dates`. Nếu thấy `object` là bạn quên `parse_dates`.

> 💡 Quan sát: vì `parse_dates`, cột ngày đã là kiểu thời gian → lát nữa ta mới trích được "tháng" từ nó.

---

## Bước 2 — Lọc bằng boolean mask

Thêm vào `explore.py` (hoặc thử trong `python` tương tác):

```python
# Có bao nhiêu dòng hàng được giảm giá?
mask = order_items["discount"] > 0
discounted = order_items.loc[mask, ["order_item_id", "discount"]]
print("Số dòng có giảm giá:", len(discounted))

# Kết hợp điều kiện: số lượng >= 3 VÀ có giảm giá (nhớ bọc ngoặc, dùng &)
big_disc = order_items.loc[(order_items["quantity"] >= 3) & (order_items["discount"] > 0)]
print("Dòng qty>=3 và có giảm:", len(big_disc))
```

**Checkpoint 2** — `Số dòng có giảm giá: 7417`. (Con số `big_disc` nhỏ hơn — không cần khớp tuyệt đối, miễn là chạy không lỗi.)

> ⚠️ Nếu gặp `ValueError: The truth value of a Series is ambiguous` → bạn đã dùng `and`/`or` của Python. Đổi sang `&`/`|` và **bọc mỗi vế trong ngoặc tròn**.

---

## Bước 3 — Tạo cột `revenue` (vectorized)

```python
order_items["revenue"] = (
    order_items["quantity"] * order_items["unit_price"] * (1 - order_items["discount"])
)
print("Tổng doanh thu TẤT CẢ dòng:", round(order_items["revenue"].sum(), 2))
print(order_items[["order_item_id", "quantity", "unit_price", "discount", "revenue"]].head(3))
```

**Checkpoint 3** — `Tổng doanh thu TẤT CẢ dòng: 206535492400.0`.

---

## Bước 4 — Join 3 bảng + lọc `completed` + tổng hợp

Đây là phần "transform" cốt lõi. Ta gắn `category` (từ `products`) và `order_status` + `order_date` (từ `orders`) vào từng dòng hàng, rồi chỉ giữ đơn `completed`.

```python
fact = (
    order_items
      .merge(products[["product_id", "category"]], on="product_id", how="left")
      .merge(orders[["order_id", "order_status", "order_date"]], on="order_id", how="left")
)

# Kiểm tra chất lượng: có FK mồ côi không? (cột category/status bị NaN)
missing = int(fact[["category", "order_status"]].isna().any(axis=1).sum())
print("Số dòng thiếu category/status sau join:", missing)

completed = fact[fact["order_status"] == "completed"].copy()
print(f"Lọc completed: {len(completed)} / {len(fact)} dòng")

# Tổng doanh thu theo category, sắp xếp giảm dần
by_category = (
    completed.groupby("category", as_index=False)["revenue"].sum()
             .sort_values("revenue", ascending=False)
             .reset_index(drop=True)
)
print("\n--- Doanh thu theo category ---")
print(by_category.to_string(index=False))

# Tổng doanh thu theo tháng (trích 'YYYY-MM' từ order_date)
completed["month"] = completed["order_date"].dt.to_period("M").astype(str)
by_month = (
    completed.groupby("month", as_index=False)["revenue"].sum()
             .sort_values("month")
             .reset_index(drop=True)
)
print("\n--- Doanh thu theo tháng (5 dòng đầu) ---")
print(by_month.head().to_string(index=False))
print("Số tháng:", len(by_month))
print("Tổng doanh thu completed:", round(completed["revenue"].sum(), 2))
```

**Checkpoint 4** — các con số chính xác (seed cố định):

- `Số dòng thiếu category/status sau join: 0` (dữ liệu sạch, không có FK mồ côi).
- `Lọc completed: 10045 / 14858 dòng`.
- `Số tháng: 19` (từ `2023-06` đến `2024-12`).
- `Tổng doanh thu completed: 139754922500.0`.
- Bảng theo category (giảm dần):

```
   category      revenue
Electronics  8.731698e+10
     Sports  2.622269e+10
    Fashion  1.474819e+10
       Home  9.819792e+09
      Books  1.647266e+09
```

> 💡 Doanh thu in ra dạng khoa học (`8.73e+10`) cho gọn. Muốn đọc dễ hơn:
> `pd.options.display.float_format = "{:,.0f}".format` → Electronics sẽ hiện `87,316,984,000`.

> ⚠️ **Bẫy `.copy()`:** ta gọi `.copy()` khi tạo `completed` để khi gán `completed["month"] = ...` không dính `SettingWithCopyWarning`. Bỏ `.copy()` sẽ thấy cảnh báo này.

---

## Bước 5 — Ghi ra CSV + Parquet và so sánh

```python
from pathlib import Path
OUT = Path("build")
OUT.mkdir(parents=True, exist_ok=True)

by_category.to_csv(OUT / "by_category.csv", index=False)
by_category.to_parquet(OUT / "by_category.parquet", index=False)
by_month.to_csv(OUT / "by_month.csv", index=False)
by_month.to_parquet(OUT / "by_month.parquet", index=False)

# So sánh kích thước & chứng minh Parquet giữ kiểu, trên cùng bảng fact có cột ngày
fact.to_csv(OUT / "fact.csv", index=False)
fact.to_parquet(OUT / "fact.parquet", index=False)

import os
print("fact.csv     :", os.path.getsize(OUT / "fact.csv"), "bytes")
print("fact.parquet :", os.path.getsize(OUT / "fact.parquet"), "bytes")

print("CSV đọc lại  order_date dtype:", pd.read_csv(OUT / "fact.csv")["order_date"].dtype)
print("PQ  đọc lại  order_date dtype:", pd.read_parquet(OUT / "fact.parquet")["order_date"].dtype)
```

**Checkpoint 5**:

- Có 6 file trong `build/`: `by_category.{csv,parquet}`, `by_month.{csv,parquet}`, `fact.{csv,parquet}`.
- `fact.parquet` **nhỏ hơn rõ rệt** so với `fact.csv` (Parquet nén theo cột).
- Đọc lại: **CSV** cho `order_date` kiểu `object` (mất kiểu ngày); **Parquet** cho `datetime64[ns]` (giữ kiểu). Đây là minh chứng "vì sao DE thích Parquet".

> ⚠️ `ImportError: Unable to find a usable engine` ở dòng `to_parquet` ⇒ thiếu `pyarrow`. Chạy `pip install pyarrow` rồi thử lại.

---

## Bước 6 — Đóng gói thành module ETL `src/ecom_summary.py`

Giờ ta gom logic Bước 1→5 thành một module sạch: tách `extract/transform/load`, thêm `argparse` + `logging`, đảm bảo **idempotent** (ghi đè, không append).

Tạo `src/ecom_summary.py`:

```python
"""ETL nhỏ: tổng hợp doanh thu e-commerce theo category và theo tháng."""
from __future__ import annotations
import argparse
import logging
from pathlib import Path
import pandas as pd

logger = logging.getLogger("ecom_summary")
COMPLETED = "completed"


def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )


def extract(input_dir: Path) -> dict[str, pd.DataFrame]:
    logger.info("Extract: đọc CSV từ %s", input_dir)
    order_items = pd.read_csv(input_dir / "order_items.csv")
    products    = pd.read_csv(input_dir / "products.csv")
    orders      = pd.read_csv(input_dir / "orders.csv", parse_dates=["order_date"])
    logger.info("  order_items=%d, products=%d, orders=%d",
                len(order_items), len(products), len(orders))
    return {"order_items": order_items, "products": products, "orders": orders}


def transform(tables: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    oi = tables["order_items"].copy()
    oi["revenue"] = oi["quantity"] * oi["unit_price"] * (1 - oi["discount"])  # vectorized
    logger.info("Transform: tính revenue cho %d dòng hàng", len(oi))

    fact = (
        oi.merge(tables["products"][["product_id", "category"]], on="product_id", how="left")
          .merge(tables["orders"][["order_id", "order_status", "order_date"]], on="order_id", how="left")
    )
    missing = int(fact[["category", "order_status"]].isna().any(axis=1).sum())
    if missing:
        logger.warning("Có %d dòng thiếu category/status sau join (FK mồ côi?)", missing)

    completed = fact[fact["order_status"] == COMPLETED].copy()
    logger.info("Lọc completed: %d / %d dòng", len(completed), len(fact))

    by_category = (
        completed.groupby("category", as_index=False)
                 .agg(revenue=("revenue", "sum"), n_lines=("order_item_id", "count"))
                 .sort_values("revenue", ascending=False)
                 .reset_index(drop=True)
    )
    completed["month"] = completed["order_date"].dt.to_period("M").astype(str)
    by_month = (
        completed.groupby("month", as_index=False)
                 .agg(revenue=("revenue", "sum"), n_lines=("order_item_id", "count"))
                 .sort_values("month")
                 .reset_index(drop=True)
    )
    return {"by_category": by_category, "by_month": by_month}


def load(results: dict[str, pd.DataFrame], output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, df in results.items():
        csv_path = output_dir / f"{name}.csv"
        pq_path = output_dir / f"{name}.parquet"
        df.to_csv(csv_path, index=False)          # ghi đè -> idempotent
        df.to_parquet(pq_path, index=False)       # cần pyarrow
        logger.info("Load: %s (%d dòng) -> %s + .parquet", name, len(df), csv_path.name)


def run(input_dir: Path, output_dir: Path) -> dict[str, pd.DataFrame]:
    tables = extract(input_dir)
    results = transform(tables)
    load(results, output_dir)
    logger.info("Hoàn tất ETL.")
    return results


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Tổng hợp doanh thu e-commerce.")
    p.add_argument("--input-dir", type=Path, default=Path("../datasets/output"),
                   help="Thư mục chứa các file CSV nguồn")
    p.add_argument("--output-dir", type=Path, default=Path("build"),
                   help="Thư mục ghi kết quả")
    p.add_argument("--log-level", default="INFO", help="DEBUG/INFO/WARNING/ERROR")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    setup_logging(args.log_level)
    run(args.input_dir, args.output_dir)


if __name__ == "__main__":
    main()
```

Chạy module:

```bash
python src/ecom_summary.py --input-dir ../datasets/output --output-dir build
```

**Checkpoint 6a** — log ra (giờ giấc sẽ khác):

```
HH:MM:SS | INFO    | ecom_summary | Extract: đọc CSV từ ../datasets/output
HH:MM:SS | INFO    | ecom_summary |   order_items=14858, products=100, orders=5000
HH:MM:SS | INFO    | ecom_summary | Transform: tính revenue cho 14858 dòng hàng
HH:MM:SS | INFO    | ecom_summary | Lọc completed: 10045 / 14858 dòng
HH:MM:SS | INFO    | ecom_summary | Load: by_category (5 dòng) -> by_category.csv + .parquet
HH:MM:SS | INFO    | ecom_summary | Load: by_month (19 dòng) -> by_month.csv + .parquet
HH:MM:SS | INFO    | ecom_summary | Hoàn tất ETL.
```

**Checkpoint 6b — kiểm tra idempotent:** chạy lại **đúng lệnh trên lần nữa**, rồi so kết quả với lần đầu:

```bash
python src/ecom_summary.py --input-dir ../datasets/output --output-dir build
python - <<'PY'
import pandas as pd
pd.options.display.float_format = "{:,.0f}".format   # in số nguyên có dấu phẩy, dễ đọc
print(pd.read_csv("build/by_category.csv").to_string(index=False))
PY
```

✅ Mong đợi: file `by_category.csv` **giống hệt** sau mỗi lần chạy (không nhân đôi doanh thu), `n_lines` cho `Electronics` v.v. không đổi. Đây chính là tính **idempotent** — vì ta **ghi đè** chứ không *append*. Bảng (dùng `float_format` để hiện số nguyên thay vì dạng khoa học `8.7e+10`):

```
   category        revenue  n_lines
Electronics  87,316,984,000     2114
     Sports  26,222,691,650     1913
    Fashion  14,748,188,250     2273
       Home   9,819,792,250     1432
      Books   1,647,266,350     2313
```

> 💡 Thử `--log-level DEBUG` (log nhiều hơn) hoặc `--log-level WARNING` (chỉ cảnh báo/lỗi) để thấy tác dụng của mức log. Thử `python src/ecom_summary.py --help` để xem `argparse` tự sinh hướng dẫn.

---

## Bước 7 — Đọc CSV theo **chunk** (không nạp cả file vào RAM)

Tạo `perf.py`. Mục tiêu: tính tổng doanh thu **tất cả** dòng hàng nhưng mỗi lúc chỉ giữ một mẩu nhỏ trong bộ nhớ.

```python
# perf.py
import pandas as pd
from pathlib import Path

SRC = Path("../datasets/output/order_items.csv")

total = 0.0
nrows = 0
for chunk in pd.read_csv(SRC, chunksize=2000):     # mỗi vòng: DataFrame 2000 dòng
    chunk["revenue"] = chunk["quantity"] * chunk["unit_price"] * (1 - chunk["discount"])
    total += chunk["revenue"].sum()                # cộng dồn, không giữ cả file
    nrows += len(chunk)

print(f"Đọc theo chunk: {nrows} dòng, tổng doanh thu = {round(total, 2)}")
```

**Checkpoint 7** — `Đọc theo chunk: 14858 dòng, tổng doanh thu = 206535492400.0`.
Con số tổng **trùng khớp** với Bước 3 (đọc cả file một lần) — chứng tỏ kết quả đúng mà không cần nạp toàn bộ vào RAM.

---

## Bước 8 — Đọc bằng **generator** (dòng-một-dòng)

Thêm vào `perf.py`. Mục tiêu: đếm số đơn `completed` trong `orders.csv` bằng cách đọc lười từng dòng, RAM gần như không đổi.

```python
import csv

def iter_orders(path):
    """Generator: trả về từng dòng đơn hàng dưới dạng dict, đọc lười."""
    with open(path, newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f)        # mỗi lần lặp -> 1 dict, không nạp cả file

ORDERS = "../datasets/output/orders.csv"
n_completed = sum(1 for row in iter_orders(ORDERS) if row["order_status"] == "completed")
print("Số đơn completed (đọc bằng generator):", n_completed)
```

**Checkpoint 8** — `Số đơn completed (đọc bằng generator): 3375`.

> 💡 Generator **chỉ duyệt được một lần**. Nếu cần dùng lại, gọi lại `iter_orders(...)` để tạo generator mới. Lưu ý dữ liệu từ `csv.DictReader` là **chuỗi** (`row["order_status"]` là `str`) — đây là điểm khác biệt với pandas (tự suy kiểu).

---

## Bước 9 — Vectorization vs vòng lặp (đo thời gian)

Thêm vào `perf.py`. So sánh ba cách tính cùng một cột `revenue`:

```python
import time

oi = pd.read_csv(SRC)

# (a) Vòng lặp + zip
t0 = time.perf_counter()
rev_loop = []
for q, u, d in zip(oi["quantity"], oi["unit_price"], oi["discount"]):
    rev_loop.append(q * u * (1 - d))
t_loop = time.perf_counter() - t0

# (b) iterrows (anti-pattern điển hình)
t0 = time.perf_counter()
acc = 0.0
for _, row in oi.iterrows():
    acc += row["quantity"] * row["unit_price"] * (1 - row["discount"])
t_iter = time.perf_counter() - t0

# (c) Vectorized
t0 = time.perf_counter()
rev_vec = oi["quantity"] * oi["unit_price"] * (1 - oi["discount"])
t_vec = time.perf_counter() - t0

print(f"iterrows   : {t_iter*1000:8.1f} ms")
print(f"zip-loop   : {t_loop*1000:8.1f} ms")
print(f"vectorized : {t_vec*1000:8.2f} ms")
print(f"vectorized nhanh hơn zip-loop ~{t_loop/t_vec:.0f}x, hơn iterrows ~{t_iter/t_vec:.0f}x")
print("Cùng kết quả?", abs(sum(rev_loop) - rev_vec.sum()) < 1e-3)
```

**Checkpoint 9** — thứ tự tốc độ **luôn** là: `iterrows` (chậm nhất) ≫ `zip-loop` ≫ `vectorized` (nhanh nhất). Con số tuyệt đối tùy máy, nhưng tham chiếu đo thật: iterrows ~270 ms, zip-loop ~5 ms, vectorized ~0,3 ms (vectorized nhanh hơn zip-loop khoảng chục lần, hơn iterrows khoảng vài trăm lần). Dòng cuối in `Cùng kết quả? True`.

> **Bài học:** khi thấy mình lặp `for` qua từng dòng DataFrame — đặc biệt `iterrows()` — hãy dừng lại tìm cách vectorized (hoặc `groupby`/`merge`). Trên dữ liệu nhỏ chênh lệch là mili-giây; trên hàng triệu dòng, chạy hằng ngày, đó là chênh lệch **giờ** và chi phí điện toán.

---

## Bài tập tự làm

### Bài tập 1 — Doanh thu theo `payment_method` (lọc completed)
Mở rộng `transform` (hoặc viết script riêng): tính tổng doanh thu theo `payment_method` (chỉ đơn `completed`), kèm số dòng hàng (`n_lines`), sắp xếp giảm dần, ghi ra `build/by_payment.csv` và `build/by_payment.parquet`.
*Gợi ý:* cần merge thêm cột `payment_method` từ `orders`.

<details>
<summary>Lời giải gợi ý</summary>

```python
import pandas as pd
from pathlib import Path

DATA = Path("../datasets/output")
oi = pd.read_csv(DATA / "order_items.csv")
orders = pd.read_csv(DATA / "orders.csv")
oi["revenue"] = oi["quantity"] * oi["unit_price"] * (1 - oi["discount"])

fact = oi.merge(orders[["order_id", "order_status", "payment_method"]], on="order_id", how="left")
completed = fact[fact["order_status"] == "completed"]

by_pay = (
    completed.groupby("payment_method", as_index=False)
             .agg(revenue=("revenue", "sum"), n_lines=("order_item_id", "count"))
             .sort_values("revenue", ascending=False)
             .reset_index(drop=True)
)
print(by_pay.to_string(index=False))

Path("build").mkdir(exist_ok=True)
by_pay.to_csv("build/by_payment.csv", index=False)
by_pay.to_parquet("build/by_payment.parquet", index=False)
```

✅ Kiểm tra: `by_pay["revenue"].sum()` phải bằng `139754922500.0` (tổng = tổng doanh thu completed, vì mỗi đơn có đúng một payment_method). Có đúng 4 dòng (4 phương thức thanh toán).
</details>

### Bài tập 2 — Đếm theo chunk: số dòng giảm giá, không nạp cả file
Dùng `pd.read_csv(..., chunksize=...)` đọc `order_items.csv` theo mẩu và đếm **tổng số dòng có `discount > 0`** mà không bao giờ giữ cả file trong RAM.

<details>
<summary>Lời giải gợi ý</summary>

```python
import pandas as pd
n = 0
for chunk in pd.read_csv("../datasets/output/order_items.csv", chunksize=3000):
    n += int((chunk["discount"] > 0).sum())     # cộng dồn từng mẩu
print("Số dòng có giảm giá:", n)
```

✅ Kết quả: `7417` (khớp với Bước 2 đọc cả file).
</details>

### Bài tập 3 — Generator: tổng doanh thu của riêng category "Electronics"
Viết một generator đọc `order_items.csv` dòng-một-dòng (dùng `csv.DictReader`), kết hợp một **dict lookup** `product_id → category` (tạo từ `products.csv`) để cộng dồn doanh thu **chỉ** cho sản phẩm thuộc `Electronics`. Không dùng pandas để tính tổng (chỉ dùng để tạo dict lookup nếu muốn).

<details>
<summary>Lời giải gợi ý</summary>

```python
import csv
from pathlib import Path

DATA = Path("../datasets/output")

# 1) dict lookup product_id -> category
cat_of = {}
with open(DATA / "products.csv", newline="", encoding="utf-8") as f:
    for row in csv.DictReader(f):
        cat_of[int(row["product_id"])] = row["category"]

# 2) generator đọc order_items dòng-một-dòng
def iter_items(path):
    with open(path, newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f)

# 3) cộng dồn doanh thu cho Electronics
total = 0.0
for r in iter_items(DATA / "order_items.csv"):
    if cat_of.get(int(r["product_id"])) == "Electronics":
        q = int(r["quantity"]); u = int(r["unit_price"]); d = float(r["discount"])
        total += q * u * (1 - d)
print("Doanh thu Electronics (MỌI trạng thái đơn):", round(total, 2))
```

✅ Lưu ý: bài này tính **mọi trạng thái đơn** (chưa lọc `completed`, vì generator đơn lẻ không có cột `order_status`). Vì vậy con số sẽ **lớn hơn** 87,316,984,000 (vốn là doanh thu Electronics chỉ tính completed). Đây là dịp tốt để thấy: lọc theo điều kiện ở bảng khác cần join — và đó là lý do pandas/SQL tiện hơn cho việc này.
</details>

### Bài tập 4 (nâng cao) — Thêm `lru_cache`
Trong Bài tập 3, thay `cat_of.get(...)` (vốn đã nhanh) bằng một hàm `category_of(product_id)` có `@lru_cache`, **giả lập** một lượt tra cứu "đắt" bằng `time.sleep(0.0005)`. In `category_of.cache_info()` để thấy số `hits` lớn hơn `misses` rất nhiều (vì chỉ có 100 product_id nhưng 14.858 dòng).

<details>
<summary>Lời giải gợi ý</summary>

```python
import time
from functools import lru_cache

@lru_cache(maxsize=None)
def category_of(product_id: int) -> str:
    time.sleep(0.0005)            # giả lập tra cứu đắt (API/DB)
    return cat_of[product_id]     # cat_of: dict đã dựng ở Bài tập 3

# ... trong vòng lặp, thay cat_of.get(int(r["product_id"])) bằng:
#     category_of(int(r["product_id"]))

print(category_of.cache_info())   # misses ~ 100 (số product_id), hits ~ phần còn lại
```

✅ Mong đợi: `misses` xấp xỉ **100** (mỗi product_id chỉ "tra đắt" một lần), `hits` rất lớn (≈ 14.758). Nhờ cache, dù 14.858 lần gọi nhưng chỉ ~100 lần thực sự `sleep`.
</details>

---

## Nộp gì (Deliverables)

Đặt trong `course/thang-01/tuan-02-python-de/`:

1. **`src/ecom_summary.py`** — module ETL hoàn chỉnh (Bước 6): có `extract/transform/load`, `argparse`, `logging`, idempotent.
2. **`perf.py`** — chứa lời giải Bước 7, 8, 9 (chunk, generator, đo vectorization vs loop).
3. **Thư mục `build/`** với kết quả: `by_category.{csv,parquet}`, `by_month.{csv,parquet}`, và `by_payment.{csv,parquet}` (Bài tập 1).
4. **`cau-tra-loi.md`** (ngắn) ghi:
   - Output của lần chạy `ecom_summary.py` (dán log + bảng `by_category`).
   - Bằng chứng **idempotent**: khẳng định chạy 2 lần cho kết quả giống hệt.
   - Kết quả Bước 9 (3 con số thời gian + tỉ lệ tăng tốc) kèm **một câu** giải thích vì sao vectorized nhanh hơn.
   - Trả lời ngắn: *vì sao DE thường lưu dữ liệu đã xử lý dưới dạng Parquet thay vì CSV?* (≥2 lý do).
5. **`requirements-lock.txt`** — sinh bằng `pip freeze > requirements-lock.txt` (bằng chứng môi trường tái lập được).

> ✅ **Tiêu chí "đạt":** `python src/ecom_summary.py --input-dir ../datasets/output --output-dir build` chạy không lỗi, log đúng các mốc, `build/by_category.csv` có 5 dòng với tổng doanh thu completed = **139.754.922.500**, và chạy lại cho kết quả y hệt.

> 🧹 **Trước khi commit:** đảm bảo `.venv/` và `build/` nằm trong `.gitignore` (đừng commit môi trường ảo hay dữ liệu sinh ra). Chỉ commit code (`src/`, `perf.py`) và `cau-tra-loi.md`, `requirements-lock.txt`.
