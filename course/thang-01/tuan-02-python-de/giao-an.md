# Tuần 2 — Python cho Data Engineering

> **Tháng 1 · Nền tảng (Foundations).** Tuần 1 bạn đã làm chủ Linux & Git. Tuần này ta học **Python theo góc nhìn của một Data Engineer**: không phải để làm web hay thuật toán thi đấu, mà để **đọc dữ liệu, biến đổi nó, và ghi kết quả** một cách **sạch sẽ, có log, lặp lại được** — đúng tinh thần của một pipeline ETL thật.

**Thời lượng (~20–25h):** ~7h thiết lập + Python nền tảng cho DE · ~9h pandas · ~4h hiệu năng & bộ nhớ · ~5h viết module ETL + tự kiểm tra.

---

## Mục tiêu đầu ra

Học xong tuần này, bạn có thể (đo được):

1. **Dựng môi trường Python sạch**: tạo `venv`, cài thư viện bằng `requirements.txt`, và tổ chức một project Python theo dạng package/module có `if __name__ == "__main__"`.
2. **Đọc & ghi file** bằng thư viện chuẩn (`open`, `csv`, `json`, `pathlib`) và phân biệt khi nào nên dùng cái nào.
3. **Viết code Python "chuẩn production"**: dùng `logging` thay cho `print`, bắt lỗi bằng `try/except/finally`, và chú thích kiểu bằng **type hints**.
4. **Dùng pandas cho các thao tác DE cốt lõi**: `read_csv`, khám phá dữ liệu (`info/describe/dtypes/shape`), lọc (`loc`/`iloc`/boolean mask), `groupby().agg()`, `merge` (join nhiều bảng), xử lý thiếu dữ liệu, tạo cột tính toán.
5. **Ghi dữ liệu ra CSV và Parquet**, và giải thích được **vì sao Parquet** thường tốt hơn cho DE (định dạng cột, nén, giữ kiểu dữ liệu).
6. **Có trực giác về hiệu năng & bộ nhớ**: dùng generator để đọc lười, đọc CSV lớn theo **chunk**, hiểu vì sao **vectorization** nhanh hơn vòng lặp Python, và dùng `functools.lru_cache`.
7. **Đóng gói một pipeline ETL nhỏ** (`ecom_summary.py`) tách bạch `extract / transform / load`, có `argparse`, có logging, và **chạy lại được nhiều lần ra cùng kết quả (idempotent)**.

---

## Kiến thức cần có trước

- Biết lập trình cơ bản: biến, `if/for/while`, hàm, list/dict. (Khóa này giả định bạn **đã từng viết Python đơn giản**.)
- Đã hoàn thành **Tuần 1**: dùng được terminal/Linux, biết `cd`, `ls`, tạo thư mục, và đã clone repo khóa học.
- Đã **chạy `docker compose up -d`** theo `docker/README-setup.md` (chưa bắt buộc dùng Postgres/MinIO tuần này, nhưng nên có sẵn).
- Đã sinh dữ liệu mẫu: `cd thang-01/datasets && python generate_data.py` → có thư mục `datasets/output/` với 5 file CSV.

> Cả tuần ta dùng **bộ dữ liệu e-commerce đã sinh** ở `course/thang-01/datasets/output/`. Quan hệ các bảng (ERD) và từ điển dữ liệu nằm trong `datasets/README.md`. Nhắc lại công thức quan trọng nhất:
> **Doanh thu một dòng hàng = `quantity * unit_price * (1 - discount)`.**

---

## 0. Vì sao Python lại là "ngôn ngữ keo" của Data Engineering?

SQL giỏi việc *truy vấn dữ liệu đã nằm trong database*. Nhưng trong thực tế, dữ liệu hiếm khi tự nhảy vào database: nó nằm rải rác ở **file CSV, API, log, file JSON từ hệ thống khác**. Công việc của DE là **lấy (extract)** dữ liệu từ những nơi đó, **làm sạch & biến đổi (transform)**, rồi **nạp (load)** vào kho dữ liệu. Python là ngôn ngữ phổ biến nhất cho việc "dán" các bước này lại với nhau vì:

- Hệ sinh thái thư viện dữ liệu khổng lồ: `pandas`, `pyarrow`, `boto3` (S3/MinIO), `SQLAlchemy` (DB), `requests` (API).
- Cú pháp ngắn, dễ đọc → pipeline dễ bảo trì, dễ bàn giao.
- Là "lingua franca" giữa DE và Data Scientist/Analyst.

Tuần này ta xây nền tảng để **Tháng 2** chuyển sang **PySpark** (xử lý phân tán) một cách tự nhiên — vì tư duy `extract/transform/load`, vectorization, và "đừng load hết vào RAM" giống nhau ở cả hai.

> **Lưu ý đặt kỳ vọng:** pandas chạy **trên một máy, trong RAM**. Nó tuyệt vời cho tới cỡ vài triệu dòng. Khi dữ liệu vượt RAM, ta dùng kỹ thuật **chunk** (tuần này) hoặc chuyển sang Spark (Tháng 2). pandas là **bước đệm tư duy** trước Spark, không phải đích đến cuối.

---

## 1. Thiết lập môi trường: virtualenv, pip, requirements.txt

### 1.1 Vì sao phải dùng môi trường ảo (virtual environment)?

Mỗi project cần **bộ thư viện riêng, phiên bản riêng**. Nếu cài thẳng vào Python hệ thống, project A cần `pandas 2.2` còn project B cần `pandas 1.5` sẽ **đụng nhau**. `venv` tạo một thư mục cô lập chứa Python + thư viện **chỉ cho project này**.

Với DE điều này còn quan trọng hơn: pipeline phải **tái lập được**. Nếu hôm nay nó chạy đúng với `pandas==2.2.2`, thì 6 tháng sau (hoặc trên máy đồng nghiệp) nó vẫn phải chạy đúng. `requirements.txt` ghi lại **chính xác** phiên bản để ai cũng dựng lại được môi trường giống hệt.

```bash
# Tạo môi trường ảo tên .venv ngay trong project
python3 -m venv .venv

# Kích hoạt (Linux/macOS)
source .venv/bin/activate
# Windows PowerShell:  .venv\Scripts\Activate.ps1

# Sau khi kích hoạt, dấu nhắc có tiền tố (.venv). Kiểm tra:
which python        # phải trỏ vào .../.venv/bin/python
python --version    # Python 3.10+
```

### 1.2 `pip` và `requirements.txt`

```bash
# Cài đúng các thư viện đã khai báo
pip install -r requirements.txt

# Xem các gói đang cài
pip list

# "Đóng băng" phiên bản hiện tại ra file (để chia sẻ môi trường)
pip freeze > requirements.lock.txt
```

Một `requirements.txt` tốt **ghim phiên bản** bằng `==` (ví dụ `pandas==2.2.2`) thay vì để trống — đó là sự khác biệt giữa "chạy được trên máy tôi" và "chạy được ở mọi nơi".

> ⚠️ **Lỗi thường gặp #1 — quên kích hoạt venv.** Bạn gõ `pip install pandas` nhưng quên `source .venv/bin/activate` → gói bị cài vào Python hệ thống, và khi chạy code lại báo `ModuleNotFoundError`. **Luôn nhìn tiền tố `(.venv)` ở dấu nhắc** trước khi `pip install`.

> ⚠️ **Lỗi thường gặp #2 — `to_parquet` thiếu engine.** `requirements.txt` của khóa **chưa có `pyarrow`**. Khi bạn gọi `df.to_parquet(...)` sẽ gặp `ImportError: Unable to find a usable engine; tried using: 'pyarrow', 'fastparquet'`. Cách xử lý: `pip install pyarrow` (và nên thêm dòng `pyarrow` vào `requirements.txt`). Parquet **cần** một engine đọc/ghi; `pyarrow` là lựa chọn chuẩn.

### 1.3 Cấu trúc project Python sạch: module, package, `__main__`

- **Module** = một file `.py`. Tên module = tên file (không có đuôi). `import ecom_summary` nạp file `ecom_summary.py`.
- **Package** = một thư mục chứa nhiều module (theo truyền thống có file `__init__.py`, có thể rỗng) → cho phép `from etl import extract`.
- **`if __name__ == "__main__":`** — đoạn này chỉ chạy khi file được gọi **trực tiếp** (`python ecom_summary.py`), **không** chạy khi file bị `import`. Nhờ đó một file vừa là **thư viện hàm tái dùng**, vừa là **script chạy được**.

```python
# file: src/ecom_summary.py
def transform(df):
    """Hàm này có thể được import & dùng lại ở chỗ khác."""
    ...

def main():
    print("Chạy pipeline...")

if __name__ == "__main__":
    main()   # chỉ chạy khi: python src/ecom_summary.py
```

Bố cục project gợi ý cho tuần này:

```
tuan-02-python-de/
├── .venv/                  # môi trường ảo (KHÔNG commit lên git)
├── src/
│   └── ecom_summary.py     # module ETL chính
├── build/                  # nơi ghi kết quả (KHÔNG commit)
└── notebooks/              # (tùy chọn) thử nghiệm với jupyterlab
```

> 💡 Thêm `.venv/` và `build/` vào `.gitignore` — ta **không** commit môi trường ảo hay dữ liệu sinh ra (đã học `.gitignore` ở Tuần 1).

---

## 2. Python nền tảng cho DE

### 2.1 Kiểu dữ liệu & collections: list / dict / set / tuple

Bốn collection này là "vật liệu" bạn dùng mỗi ngày khi nắn dữ liệu trước khi đưa vào pandas:

| Collection | Đặc điểm | Dùng trong DE khi nào |
|---|---|---|
| `list` | Có thứ tự, **đổi được**, cho trùng | Danh sách bản ghi, danh sách cột cần giữ |
| `dict` | Cặp `key: value`, tra cứu O(1) | Một bản ghi (`{"col": value}`), bảng tra cứu (lookup) |
| `set` | Không trùng, không thứ tự | Lấy giá trị **duy nhất** (distinct), kiểm tra "đã thấy chưa" |
| `tuple` | Có thứ tự, **bất biến** | Khóa ghép, trả về nhiều giá trị từ hàm |

```python
# Một "bản ghi" thường là dict
row = {"category": "Electronics", "revenue": 8_731_698_000}

# Lấy danh sách category duy nhất từ nhiều bản ghi -> set
rows = [{"category": c} for c in ["Books", "Sports", "Books", "Home"]]
distinct_categories = {r["category"] for r in rows}   # {'Books', 'Sports', 'Home'}

# tuple bất biến: hợp làm khóa, hoặc trả về nhiều giá trị
def min_max(values: list[int]) -> tuple[int, int]:
    return min(values), max(values)

lo, hi = min_max([3, 1, 4, 1, 5])     # 1, 5
```

> **Vì sao quan trọng với DE:** dùng đúng collection giúp code **đúng và nhanh**. Cần kiểm tra "ID này đã xử lý chưa?" hàng triệu lần → dùng `set` (O(1)), đừng dùng `list` (O(n), chậm gấp bội). `dict` chính là một **bảng tra cứu (lookup table)** trong bộ nhớ — nền tảng để hiểu join sau này.

> ⚠️ **Lỗi thường gặp:** dùng `list` để khử trùng bằng cách `if x not in mylist` trong vòng lặp lớn → cực chậm. Cứ ép sang `set`.

### 2.2 Comprehensions — biến đổi collection gọn gàng

Comprehension là cách viết "tạo collection mới từ collection cũ" trong một dòng — **đọc xuôi như tiếng Anh** và thường nhanh hơn vòng lặp `for ... append`.

```python
prices = [6_038_000, 3_947_000, 250_000]

# list comprehension: áp VAT 10%
with_vat = [round(p * 1.1) for p in prices]

# có điều kiện lọc: chỉ lấy sản phẩm giá cao
expensive = [p for p in prices if p > 1_000_000]

# dict comprehension: lookup product_id -> giá
catalog = {pid: price for pid, price in zip([1, 2, 3], prices)}

# set comprehension: các mức giá khác nhau
distinct_prices = {p for p in prices}
```

> **Vì sao quan trọng với DE:** bạn sẽ liên tục "nặn" danh sách cột, đổi tên, lọc bản ghi. Comprehension làm bước transform nhỏ trở nên ngắn và dễ kiểm tra. **Đừng lạm dụng**: nếu logic có nhiều bước/nhiều `if`, vòng lặp thường rõ ràng hơn.

### 2.3 Hàm & tham số

```python
def line_revenue(quantity: int, unit_price: int, discount: float = 0.0) -> float:
    """Doanh thu một dòng hàng. discount mặc định = 0."""
    return quantity * unit_price * (1 - discount)

line_revenue(2, 4_101_000)                 # dùng mặc định discount=0
line_revenue(2, 4_101_000, discount=0.15)  # truyền theo tên (keyword) -> rõ nghĩa
```

- **Tham số mặc định** (`discount=0.0`) làm hàm dễ dùng.
- **Truyền theo tên** (`discount=0.15`) làm lời gọi tự giải thích — rất đáng giá trong code DE nhiều tham số.

> ⚠️ **Bẫy kinh điển — mutable default argument.** **Đừng** viết `def f(items=[])` hay `def f(cfg={})`. Giá trị mặc định được tạo **một lần** và **dùng chung** giữa các lời gọi → list/dict bị "nhớ" dữ liệu cũ. Cách đúng:
> ```python
> def collect(item, bucket=None):
>     if bucket is None:
>         bucket = []      # tạo mới mỗi lần gọi
>     bucket.append(item)
>     return bucket
> ```

### 2.4 `pathlib` — làm việc với đường dẫn đúng cách

Đừng nối đường dẫn bằng cách dán chuỗi (`folder + "/" + name`) — sẽ vỡ khi chạy trên hệ điều hành khác. Dùng `pathlib.Path`:

```python
from pathlib import Path

data_dir = Path("datasets/output")
orders_csv = data_dir / "orders.csv"      # nối an toàn, đa nền tảng

orders_csv.exists()          # True/False — kiểm tra trước khi đọc
orders_csv.name              # 'orders.csv'
orders_csv.suffix            # '.csv'

out_dir = Path("build")
out_dir.mkdir(parents=True, exist_ok=True)  # tạo thư mục, không lỗi nếu đã có
```

> **Vì sao quan trọng với DE:** pipeline đọc/ghi hàng chục file. `Path` giúp xử lý đường dẫn an toàn, kiểm tra tồn tại, và tạo thư mục output mà không cần `os.makedirs` rườm rà. `Path` cũng là kiểu lý tưởng cho **type hint** của tham số đường dẫn.

### 2.5 Đọc/ghi file: `open`, module `csv`, module `json`

**`open` thuần** — đọc/ghi văn bản dòng-một-dòng. Luôn dùng `with` để file **tự đóng** kể cả khi có lỗi:

```python
from pathlib import Path

# Đọc: with đảm bảo đóng file an toàn
with open(Path("datasets/output/orders.csv"), encoding="utf-8") as f:
    header = f.readline()         # đọc 1 dòng
    first_data = f.readline()
```

> ⚠️ **Luôn truyền `encoding="utf-8"`.** Dữ liệu có dấu tiếng Việt (`Hà Nội`, `Cần Thơ`). Bỏ qua encoding → trên Windows dễ gặp `UnicodeDecodeError` hoặc chữ bị méo.

**Module `csv`** — hiểu cấu trúc CSV (dấu phẩy, dấu ngoặc kép, có dấu phẩy bên trong ô...). `DictReader` đọc mỗi dòng thành `dict`:

```python
import csv

with open("datasets/output/products.csv", encoding="utf-8") as f:
    reader = csv.DictReader(f)            # dòng đầu = tên cột
    for row in reader:
        # row là dict: {"product_id": "1", "category": "Sports", ...}
        # LƯU Ý: mọi giá trị đều là CHUỖI, cần tự ép kiểu
        price = int(row["unit_price"])
        break
```

> ⚠️ **Lỗi thường gặp:** quên rằng `csv` trả về **toàn chuỗi**. `row["unit_price"] * 2` sẽ **nối chuỗi** chứ không nhân số. Đây chính là một lý do ta thích pandas — nó tự suy luận kiểu.

**Module `json`** — đọc/ghi JSON (cấu hình, kết quả API, metadata):

```python
import json

summary = {"total_lines": 14858, "completed_lines": 10045, "top_category": "Electronics"}

# Ghi ra file JSON (ensure_ascii=False để giữ dấu tiếng Việt; indent cho dễ đọc)
with open("build/summary.json", "w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)

# Đọc lại
with open("build/summary.json", encoding="utf-8") as f:
    data = json.load(f)
print(data["top_category"])      # Electronics
```

> 💡 Phân biệt: `json.dump`/`json.load` làm việc với **file**; `json.dumps`/`json.loads` làm việc với **chuỗi** (nhớ chữ `s` = string).

### 2.6 Xử lý lỗi: `try / except / finally`

Pipeline thật phải lường trước lỗi: file thiếu, dữ liệu sai định dạng, mạng rớt. Bắt lỗi cho phép pipeline **xử lý đàng hoàng** thay vì sập ngang.

```python
def safe_read_first_line(path: str) -> str:
    f = None
    try:
        f = open(path, encoding="utf-8")
        return f.readline().strip()
    except FileNotFoundError:
        return "<không tìm thấy file>"      # xử lý lỗi cụ thể
    except UnicodeDecodeError as exc:
        raise RuntimeError(f"File không phải UTF-8: {path}") from exc
    finally:
        if f is not None:
            f.close()                        # LUÔN chạy: dọn dẹp tài nguyên
```

- Bắt **lỗi cụ thể** (`FileNotFoundError`) thay vì `except Exception` mù mờ — để không nuốt nhầm lỗi mình không lường trước.
- `finally` **luôn chạy** (dù thành công hay lỗi) → nơi lý tưởng để **đóng file/đóng kết nối DB**.
- `raise ... from exc` giữ lại nguyên nhân gốc, giúp debug.

> ⚠️ **Lỗi thường gặp:** `except: pass` (nuốt mọi lỗi, không log gì). Khi pipeline "chạy mà không ra dữ liệu", bạn sẽ mất hàng giờ vì lỗi đã bị giấu. **Tối thiểu phải log lại lỗi.**

### 2.7 `logging` — thay cho `print` trong code production

`print` ổn khi nghịch thử, nhưng **không dùng trong pipeline thật**, vì:

- Không có **mức độ** (DEBUG/INFO/WARNING/ERROR) → không lọc được "chỉ xem lỗi".
- Không có **dấu thời gian** và **nguồn** → không biết dòng log đến từ đâu, lúc nào.
- Không dễ **chuyển hướng** ra file, hay tắt bớt khi chạy thật.

```python
import logging

logging.basicConfig(
    level=logging.INFO,                  # ẩn DEBUG; hiện INFO trở lên
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("ecom_summary")

logger.debug("Chi tiết để debug (bị ẩn khi level=INFO)")
logger.info("Đọc 14858 dòng order_items")           # tiến trình bình thường
logger.warning("Có 12 dòng thiếu category")          # bất thường, chưa chết
logger.error("Không mở được file orders.csv")        # lỗi nghiêm trọng
```

Kết quả ví dụ:

```
14:07:11 | INFO    | ecom_summary | Đọc 14858 dòng order_items
14:07:11 | WARNING | ecom_summary | Có 12 dòng thiếu category
```

> **Vì sao quan trọng với DE:** khi pipeline chạy tự động lúc 2 giờ sáng và lỗi, **log là bằng chứng duy nhất** để biết chuyện gì đã xảy ra. Quy ước thực dụng: `INFO` cho mốc tiến trình (đọc N dòng, lọc còn M dòng), `WARNING` cho bất thường vẫn chạy tiếp được (FK mồ côi, giá trị thiếu), `ERROR` cho lỗi làm dừng pipeline.

### 2.8 Type hints — chú thích kiểu để code tự giải thích

Python **không bắt buộc** kiểu, nhưng *gợi ý kiểu* (type hints) giúp người đọc (và IDE) hiểu hàm nhận gì, trả gì. Đặc biệt giá trị trong DE, nơi dữ liệu chảy qua nhiều hàm.

```python
from pathlib import Path
import pandas as pd

def extract(input_dir: Path) -> dict[str, pd.DataFrame]:
    """Nhận đường dẫn thư mục, trả về dict tên_bảng -> DataFrame."""
    ...

def line_revenue(quantity: int, unit_price: int, discount: float = 0.0) -> float:
    return quantity * unit_price * (1 - discount)
```

- Python 3.10+ cho phép viết gọn: `list[int]`, `dict[str, pd.DataFrame]`, và `str | None` (thay cho `Optional[str]`).
- Type hint **không thực thi lúc chạy** — gõ sai kiểu vẫn chạy. Giá trị nằm ở **đọc hiểu + công cụ** (IDE gợi ý, `mypy` kiểm tra tĩnh nếu muốn).

> **Vì sao quan trọng với DE:** một pipeline có nhiều hàm `extract/transform/load` truyền `DataFrame` qua lại. Type hint biến chữ ký hàm thành tài liệu sống: nhìn `-> dict[str, pd.DataFrame]` là biết ngay hàm trả gì mà không cần đọc thân hàm.

---

## 3. pandas cho Data Engineering

pandas xoay quanh **`DataFrame`** — một bảng dữ liệu trong bộ nhớ (giống một sheet Excel hay một bảng SQL), gồm các **`Series`** (cột). Đây là công cụ làm việc bảng số 1 cho DE quy mô một-máy.

> Các ví dụ dưới đây dùng dữ liệu thật ở `datasets/output/`. Chạy trong `python` hoặc JupyterLab sau khi đã kích hoạt venv.

### 3.1 Đọc dữ liệu: `read_csv`

```python
import pandas as pd
from pathlib import Path

DATA = Path("datasets/output")

order_items = pd.read_csv(DATA / "order_items.csv")
products    = pd.read_csv(DATA / "products.csv")
# parse_dates: ép cột ngày thành kiểu datetime ngay khi đọc (rất quan trọng!)
orders      = pd.read_csv(DATA / "orders.csv", parse_dates=["order_date"])
```

> 💡 `read_csv` có nhiều tham số "cứu mạng": `dtype={...}` (ép kiểu cột), `usecols=[...]` (chỉ đọc cột cần — tiết kiệm RAM), `parse_dates=[...]` (ép ngày), `nrows=1000` (đọc thử ít dòng để xem cấu trúc).

### 3.2 Khám phá: `head / info / describe / dtypes / shape`

**Luôn nhìn dữ liệu trước khi xử lý.** Đây là bước "làm quen" bắt buộc:

```python
order_items.shape          # (14858, 6)  -> (số dòng, số cột)
order_items.head()         # 5 dòng đầu
order_items.dtypes         # kiểu từng cột
order_items.info()         # tổng quan: số dòng, cột, kiểu, bộ nhớ, số ô non-null
order_items[["quantity", "discount"]].describe()   # thống kê cột số
```

`dtypes` của `order_items` (đã kiểm chứng trên dữ liệu thật):

```
order_item_id      int64
order_id           int64
product_id         int64
quantity           int64
unit_price         int64
discount         float64
```

`describe()` cho `quantity` và `discount`:

```
        quantity   discount
count  14858.000  14858.000
mean       2.510      0.050
min        1.000      0.000
50%        3.000      0.000
max        4.000      0.150
```

> **Vì sao quan trọng với DE:** `dtypes` cho biết pandas có hiểu đúng kiểu không (ngày bị đọc thành chuỗi? số bị đọc thành `object`?). `describe()` lộ ngay bất thường (giá âm? discount > 1?). `info()` cho thấy cột nào có **giá trị thiếu** và **dung lượng RAM** đang dùng.

> ⚠️ **Lỗi thường gặp:** cột số bị `read_csv` đọc thành `object` (chuỗi) vì có ký tự lạ (dấu phẩy ngăn nghìn, khoảng trắng). Phát hiện qua `dtypes`, sửa bằng `dtype=` hoặc `pd.to_numeric(..., errors="coerce")`.

### 3.3 Chọn & lọc: `loc`, `iloc`, boolean mask

```python
# Chọn cột
order_items["quantity"]                       # 1 cột -> Series
order_items[["order_id", "quantity"]]         # nhiều cột -> DataFrame

# iloc: theo VỊ TRÍ số (0-based)
order_items.iloc[0]                           # dòng đầu tiên
order_items.iloc[0:5]                         # 5 dòng đầu

# loc: theo NHÃN (label) hàng/cột
order_items.loc[0, "quantity"]                # giá trị ô

# Boolean mask: trái tim của việc lọc trong pandas
mask = order_items["discount"] > 0
discounted = order_items.loc[mask, ["order_item_id", "discount"]]
len(discounted)                               # 7417 dòng có giảm giá

# Kết hợp nhiều điều kiện: dùng & (và), | (hoặc), bọc mỗi vế trong ()
big = order_items.loc[(order_items["quantity"] >= 3) & (order_items["discount"] > 0)]
```

> ⚠️ **Lỗi thường gặp #1:** dùng `and`/`or` của Python thay cho `&`/`|` của pandas → `ValueError: The truth value of a Series is ambiguous`. Với mask của pandas, dùng `&`, `|`, `~` và **bọc mỗi điều kiện trong ngoặc tròn**.

> ⚠️ **Lỗi thường gặp #2 — `SettingWithCopyWarning`.** Khi gán giá trị lên một "lát cắt" (slice) của DataFrame, pandas cảnh báo vì không rõ bạn sửa bản gốc hay bản sao. Quy tắc an toàn: khi muốn tạo bảng con để chỉnh sửa, dùng `.copy()` (vd `completed = fact[fact["order_status"] == "completed"].copy()`).

### 3.4 Tạo cột tính toán: revenue

Đây là bước transform kinh điển — và là dịp đầu tiên thấy sức mạnh **vectorization**: một phép tính áp lên **cả cột** cùng lúc, không cần vòng lặp.

```python
# Vectorized: nhân toàn bộ cột với nhau trong MỘT biểu thức
order_items["revenue"] = (
    order_items["quantity"] * order_items["unit_price"] * (1 - order_items["discount"])
)
order_items["revenue"].sum()      # 206,535,492,400  (tổng doanh thu TẤT CẢ dòng)
```

> **Vì sao quan trọng với DE:** tạo cột phái sinh (derived column) là việc transform diễn ra liên tục. Viết vectorized vừa **ngắn** vừa **nhanh hơn hàng chục lần** so với vòng lặp (xem Mục 4).

### 3.5 Gộp nhóm & tổng hợp: `groupby().agg()`

`groupby` chia dữ liệu theo khóa rồi tính tổng hợp trên từng nhóm — chính là `GROUP BY` của SQL.

```python
# Tổng doanh thu theo category (dạng đơn giản)
by_cat = order_items.groupby("product_id")["revenue"].sum()

# Dạng .agg() với "named aggregation" — tạo nhiều cột tổng hợp, đặt tên rõ ràng
stats = order_items.groupby("product_id").agg(
    revenue=("revenue", "sum"),
    n_lines=("order_item_id", "count"),
    avg_qty=("quantity", "mean"),
)
# Kết quả có 3 cột: revenue, n_lines, avg_qty
```

> 💡 Cú pháp `cột_mới=("cột_nguồn", "hàm")` (named aggregation) là cách viết được khuyên dùng: tên cột kết quả tường minh, dễ đọc, dễ bảo trì. Các hàm hay dùng: `"sum"`, `"mean"`, `"count"`, `"min"`, `"max"`, `"nunique"`.

### 3.6 Nối bảng: `merge` (join)

Dữ liệu thật nằm rải nhiều bảng (theo ERD). `merge` ghép chúng theo khóa — chính là `JOIN` của SQL. Để gắn `category` (từ `products`) và `order_date`/`order_status` (từ `orders`) vào từng dòng hàng:

```python
fact = (
    order_items
      .merge(products[["product_id", "category"]], on="product_id", how="left")
      .merge(orders[["order_id", "order_status", "order_date"]], on="order_id", how="left")
)
```

- `on="product_id"`: cột khóa chung ở cả hai bảng.
- `how="left"`: **giữ mọi dòng** của bảng trái (`order_items`), điền `NaN` nếu bên phải không khớp. Các kiểu khác: `inner` (chỉ giữ dòng khớp cả hai), `right`, `outer`.
- **Chỉ chọn cột cần** (`products[["product_id","category"]]`) trước khi merge → bảng kết quả gọn, tránh lôi theo cột thừa.

> ⚠️ **Lỗi thường gặp #1 — nổ dòng (row explosion).** Nếu khóa bên phải **không duy nhất**, merge sẽ nhân bản dòng bên trái. Trước khi join, hãy chắc khóa join ở bảng "kích thước" (dimension) là **duy nhất**. Kiểm tra nhanh: `products["product_id"].is_unique`.

> ⚠️ **Lỗi thường gặp #2 — FK mồ côi.** Với `how="left"`, nếu một `product_id` ở `order_items` không có trong `products`, cột `category` sẽ là `NaN`. Hãy **đếm số NaN sau join** (`fact["category"].isna().sum()`) và log cảnh báo nếu khác 0 — đây là một bước kiểm tra chất lượng dữ liệu quan trọng.

### 3.7 Sắp xếp: `sort_values`

```python
by_cat = (
    fact[fact["order_status"] == "completed"]
      .groupby("category", as_index=False)["revenue"].sum()
      .sort_values("revenue", ascending=False)      # cao -> thấp
      .reset_index(drop=True)
)
```

Kết quả thật (doanh thu theo category, chỉ đơn `completed`):

```
   category       revenue
Electronics  87,316,984,000
     Sports  26,222,691,650
    Fashion  14,748,188,250
       Home   9,819,792,250
      Books   1,647,266,350
```

> 💡 `as_index=False` giữ khóa nhóm thành **cột thường** (không thành index) → tiện khi ghi ra file. `reset_index(drop=True)` đánh lại số dòng 0,1,2,... cho gọn.

### 3.8 Xử lý thiếu dữ liệu: `isna / fillna / dropna`

Dữ liệu thật thường có ô trống (KH chưa điền thành phố, join không khớp...). pandas dùng `NaN` cho ô thiếu.

```python
import pandas as pd

df = pd.DataFrame({
    "city": ["Hà Nội", None, "Huế"],
    "amount": [10.0, None, 30.0],
})

df.isna().sum()        # đếm ô thiếu mỗi cột -> city:1, amount:1

# fillna: điền giá trị thay thế (khác nhau theo cột)
df.fillna({"city": "(unknown)", "amount": 0})

# dropna: bỏ những dòng có ô thiếu
df.dropna()            # còn 2 dòng
```

> **Vì sao quan trọng với DE:** quyết định "điền hay bỏ" giá trị thiếu là một quyết định **nghiệp vụ**. Điền `0` cho doanh thu thiếu có thể làm sai tổng; bỏ dòng có thể làm mất dữ liệu. Luôn `isna().sum()` trước để biết quy mô vấn đề, rồi mới chọn cách xử lý — và **ghi log** quyết định đó.

> 💡 Bộ dữ liệu e-commerce của khóa **đã sạch** (không có ô thiếu), nên ví dụ trên dùng DataFrame nhỏ tự tạo. Trong thực tế, `NaN` hay xuất hiện **sau merge** (FK mồ côi) — đó là chỗ bạn sẽ gặp nó nhiều nhất.

### 3.9 Ghi kết quả: CSV và **Parquet**

```python
by_cat.to_csv("build/by_category.csv", index=False)        # index=False: không ghi cột số thứ tự
by_cat.to_parquet("build/by_category.parquet", index=False) # cần engine pyarrow
```

**Vì sao Parquet thường tốt hơn CSV cho DE?**

| Tiêu chí | CSV | Parquet |
|---|---|---|
| Cách lưu | Theo **dòng**, văn bản | Theo **cột** (columnar), nhị phân |
| Kích thước | Lớn | Nhỏ (có **nén** sẵn) |
| Giữ kiểu dữ liệu | **Không** (đọc lại thành chuỗi/object) | **Có** (int vẫn là int, ngày vẫn là datetime) |
| Đọc một phần cột | Phải đọc cả file | Chỉ đọc cột cần → nhanh |
| Người đọc bằng mắt | Mở được bằng Notepad/Excel | Cần công cụ |

Kết quả đo thật trên một bảng order_items có thêm cột ngày: CSV ~**566 KB**, Parquet ~**167 KB** (nhỏ hơn ~3,4 lần). Quan trọng hơn về kiểu:

```
# Đọc lại từ CSV: cột ngày BỊ MẤT kiểu, thành object (chuỗi)
pd.read_csv("x.csv")["order_date"].dtype       # dtype('O')

# Đọc lại từ Parquet: cột ngày GIỮ NGUYÊN kiểu datetime
pd.read_parquet("x.parquet")["order_date"].dtype   # datetime64[ns]
```

> **Vì sao quan trọng với DE:** trong data lake (như MinIO ở Dự án 1), ta lưu dữ liệu đã xử lý dưới dạng **Parquet** vì nó nhỏ, đọc nhanh, và **giữ schema** (không phải đoán lại kiểu mỗi lần đọc). CSV vẫn hữu ích cho dữ liệu thô nhỏ và để con người xem nhanh. Quy tắc thực dụng: **thô/dễ xem → CSV; đã xử lý/đem dùng tiếp → Parquet.**

> ⚠️ **Lỗi thường gặp:** `ImportError: Unable to find a usable engine` khi gọi `to_parquet`/`read_parquet`. Nguyên nhân: chưa cài `pyarrow`. Khắc phục: `pip install pyarrow`.

---

## 4. Hiệu năng & bộ nhớ — trực giác cho dữ liệu lớn

Phần này trả lời câu hỏi **"vì sao"** đằng sau những thói quen tốt ở trên. Đây cũng là **cầu nối tư duy sang Spark (Tháng 2)**.

### 4.1 Generator & iterator — đọc "lười" (lazy)

Một `list` chứa toàn bộ dữ liệu trong RAM cùng lúc. Một **generator** sinh **từng phần tử khi được yêu cầu** rồi quên đi — bộ nhớ gần như không đổi dù dữ liệu lớn cỡ nào.

```python
# Generator đọc file CSV DÒNG-MỘT-DÒNG, không nạp cả file vào RAM
def read_lines(path: str):
    with open(path, encoding="utf-8") as f:
        next(f)                       # bỏ dòng header
        for line in f:                # đọc lười từng dòng
            yield line.rstrip("\n").split(",")

# Đếm số đơn 'completed' mà chỉ giữ 1 dòng trong bộ nhớ tại một thời điểm
completed = sum(1 for cols in read_lines("datasets/output/orders.csv")
                if cols[3] == "completed")
# -> 3375
```

- `yield` biến hàm thành generator. Mỗi lần lặp, hàm chạy tới `yield` rồi **tạm dừng**, trả một phần tử.
- Dùng được trực tiếp trong `for`, `sum(...)`, comprehension — nhưng **chỉ duyệt được một lần**.

> **Vì sao quan trọng với DE:** file log/CSV có thể nặng nhiều GB. Generator cho phép xử lý theo luồng (streaming) với RAM cố định. Đây chính là tư duy "đừng vật chất hóa (materialize) toàn bộ dữ liệu" mà Spark áp dụng ở quy mô lớn hơn.

### 4.2 Đọc CSV lớn theo **chunk** với `chunksize`

Khi file CSV lớn hơn RAM, `pd.read_csv(..., chunksize=N)` trả về một **iterator các DataFrame con**, mỗi cái N dòng. Bạn xử lý từng mẩu rồi cộng dồn kết quả.

```python
import pandas as pd

total_revenue = 0.0
for chunk in pd.read_csv("datasets/output/order_items.csv", chunksize=2000):
    chunk["revenue"] = chunk["quantity"] * chunk["unit_price"] * (1 - chunk["discount"])
    total_revenue += chunk["revenue"].sum()      # cộng dồn, không giữ cả file

print(round(total_revenue, 2))     # 206,535,492,400.0  (khớp với cách đọc cả file)
```

> **Vì sao quan trọng với DE:** đây là cách "xử lý dữ liệu lớn hơn RAM" cơ bản nhất, không cần Spark. Mấu chốt: chỉ giữ **một chunk** trong bộ nhớ và **gộp dần** kết quả (đếm, tổng, nhóm). Không phải phép tính nào cũng gộp dễ (vd median khó), nhưng tổng/đếm/groupby-sum thì rất hợp.

### 4.3 Vectorization vs vòng lặp Python — vì sao loop chậm

pandas/NumPy chạy phép tính trên **cả mảng** bằng mã C đã tối ưu (vectorization). Vòng lặp `for` thuần Python chạy chậm vì mỗi vòng phải qua trình thông dịch Python (kiểm kiểu, tạo đối tượng...). Đo trên dữ liệu thật (14.858 dòng), cùng tính cột revenue:

| Cách làm | Thời gian (xấp xỉ) | Nhận xét |
|---|---|---|
| `df.iterrows()` (lặp từng dòng) | ~270 ms | **Chậm nhất** — tránh xa |
| Vòng lặp `for` + `zip` các cột | ~5 ms | Chậm |
| **Vectorized** (`q * p * (1-d)` trên cả cột) | ~0,3 ms | **Nhanh nhất** (~18× so với zip, ~50–900× so với iterrows) |

```python
# CHẬM — đừng làm thế này
rev = []
for q, u, d in zip(df["quantity"], df["unit_price"], df["discount"]):
    rev.append(q * u * (1 - d))

# NHANH — vectorized, một biểu thức trên cả cột
df["revenue"] = df["quantity"] * df["unit_price"] * (1 - df["discount"])
```

> **Vì sao quan trọng với DE:** khác biệt 0,3 ms vs 270 ms nghe nhỏ, nhưng nhân với hàng triệu dòng và chạy hàng ngày thì là **phút vs giờ**, và là tiền điện toán. **Quy tắc vàng:** nếu thấy mình lặp `for` qua từng dòng DataFrame, hãy dừng lại và tìm cách vectorized (hoặc `groupby`, `merge`, hàm sẵn có).

> 💡 `df.iterrows()` đặc biệt chậm vì mỗi dòng được đóng gói thành một `Series` mới. Khi **bắt buộc** phải lặp, `df.itertuples()` nhanh hơn nhiều — nhưng vectorized vẫn nên là lựa chọn đầu tiên.

### 4.4 `functools.lru_cache` — nhớ kết quả của hàm "đắt"

Nếu một hàm hay được gọi lặp lại với **cùng tham số** và việc tính toán **tốn kém** (gọi API, truy vấn DB, đọc file), hãy *cache* kết quả: lần sau cùng tham số đó thì trả ngay, không tính lại.

```python
import time
from functools import lru_cache

@lru_cache(maxsize=None)
def category_of(product_id: int) -> str:
    time.sleep(0.001)             # giả lập một lượt tra cứu "đắt" (API/DB)
    return PRODUCTS[product_id]   # PRODUCTS: dict product_id -> category

ids = [1, 2, 3, 1, 2, 1] * 50     # nhiều product_id lặp lại
results = [category_of(i) for i in ids]

category_of.cache_info()          # CacheInfo(hits=297, misses=3, ...)
```

Với 300 lượt gọi nhưng chỉ 3 product_id khác nhau, hàm chỉ thực sự "tra cứu đắt" **3 lần**; 297 lần còn lại lấy từ cache → nhanh hơn rõ rệt.

> **Vì sao quan trọng với DE:** trong enrichment (làm giàu dữ liệu), bạn hay tra cùng một mã (mã sản phẩm, mã tỉ giá) rất nhiều lần. `lru_cache` là cách thêm caching gần như miễn phí. **Lưu ý:** chỉ cache được hàm có **tham số hashable** (không cache được khi truyền `list`/`DataFrame`), và kết quả phải **tất định** (cùng input → cùng output).

---

## 5. Viết một module ETL nhỏ gọn, sạch

Giờ ta ghép tất cả lại thành một **module ETL** thật — đây cũng là sản phẩm chính của lab. Nguyên tắc thiết kế:

1. **Tách bạch E / T / L** thành ba hàm riêng (`extract`, `transform`, `load`) → dễ đọc, dễ test, dễ sửa từng phần.
2. **`argparse`** để nhận tham số dòng lệnh (đường dẫn vào/ra, mức log) → chạy được trong cron/CI, không phải sửa code.
3. **`logging`** ở mỗi mốc → quan sát được khi chạy tự động.
4. **Idempotent**: chạy lại nhiều lần ra **cùng kết quả** (ở đây: luôn **ghi đè** file output, không cộng dồn) → an toàn khi phải chạy lại sau lỗi.

```python
"""ETL nhỏ: tổng hợp doanh thu e-commerce theo category và theo tháng."""
from __future__ import annotations
import argparse
import logging
from pathlib import Path
import pandas as pd

logger = logging.getLogger("ecom_summary")
COMPLETED = "completed"


def extract(input_dir: Path) -> dict[str, pd.DataFrame]:
    logger.info("Extract: đọc CSV từ %s", input_dir)
    return {
        "order_items": pd.read_csv(input_dir / "order_items.csv"),
        "products":    pd.read_csv(input_dir / "products.csv"),
        "orders":      pd.read_csv(input_dir / "orders.csv", parse_dates=["order_date"]),
    }


def transform(tables: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    oi = tables["order_items"].copy()
    oi["revenue"] = oi["quantity"] * oi["unit_price"] * (1 - oi["discount"])   # vectorized

    fact = (
        oi.merge(tables["products"][["product_id", "category"]], on="product_id", how="left")
          .merge(tables["orders"][["order_id", "order_status", "order_date"]], on="order_id", how="left")
    )
    missing = int(fact[["category", "order_status"]].isna().any(axis=1).sum())
    if missing:
        logger.warning("Có %d dòng thiếu category/status sau join", missing)

    completed = fact[fact["order_status"] == COMPLETED].copy()
    logger.info("Lọc completed: %d / %d dòng", len(completed), len(fact))

    by_category = (completed.groupby("category", as_index=False)["revenue"].sum()
                            .sort_values("revenue", ascending=False)
                            .reset_index(drop=True))
    completed["month"] = completed["order_date"].dt.to_period("M").astype(str)
    by_month = (completed.groupby("month", as_index=False)["revenue"].sum()
                         .sort_values("month").reset_index(drop=True))
    return {"by_category": by_category, "by_month": by_month}


def load(results: dict[str, pd.DataFrame], output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, df in results.items():
        df.to_csv(output_dir / f"{name}.csv", index=False)         # ghi đè -> idempotent
        df.to_parquet(output_dir / f"{name}.parquet", index=False) # cần pyarrow
        logger.info("Load: %s (%d dòng) -> CSV + Parquet", name, len(df))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Tổng hợp doanh thu e-commerce.")
    p.add_argument("--input-dir", type=Path, default=Path("datasets/output"))
    p.add_argument("--output-dir", type=Path, default=Path("build"))
    p.add_argument("--log-level", default="INFO")
    args = p.parse_args(argv)

    logging.basicConfig(level=args.log_level.upper(),
                        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
                        datefmt="%H:%M:%S")
    load(transform(extract(args.input_dir)), args.output_dir)
    logger.info("Hoàn tất ETL.")


if __name__ == "__main__":
    main()
```

Chạy:

```bash
python src/ecom_summary.py \
  --input-dir ../datasets/output \
  --output-dir build
```

> **Idempotent là gì và vì sao cần?** Một bước ETL idempotent là bước mà **chạy 1 lần hay 5 lần cũng ra cùng trạng thái**. Ở đây ta đạt được nhờ **ghi đè** (overwrite) file output mỗi lần, thay vì *append* (nối thêm). Nếu lỡ append, chạy lại sau lỗi sẽ làm **nhân đôi** doanh thu. Trong thực tế, idempotency là tính chất sống còn: pipeline hay phải chạy lại (retry) khi gặp lỗi mạng/tài nguyên.

---

## 📚 Ánh xạ nguồn (Source mapping)

> **Phần "vì sao" về hiệu năng (Mục 4)** — vectorization với NumPy, generators, `functools.lru_cache`, và tư duy "kiến trúc bên trong Python" — dựa trên **Cuốn 1 §1.3 "Kiến trúc bên trong Python cho ML Hiệu năng cao" (tr.51–56)**. Hãy xem Mục 4 như phần "vì sao" đặt ở cuối tuần: hiểu *tại sao* loop chậm và vector nhanh sẽ giúp bạn viết pipeline tốt suốt sự nghiệp.
>
> Cuốn 1 còn nhắc tới **Numba `@jit`** — biên dịch hàm Python số học sang mã máy để tăng tốc vòng lặp không thể vectorized. Tuần này ta **chỉ giới thiệu khái niệm** (Numba không nằm trong bộ thư viện của khóa, nên không có code chạy); demo tăng tốc thực tế ta làm bằng **vectorization của pandas/NumPy** (đã có số đo thật ở Mục 4.3). Numba là "bước tiếp theo" cho ai cần tối ưu sâu.
>
> **Phần beginner DE-Python** — pandas (đọc/ghi file, lọc, groupby, merge, Parquet), module sạch, `logging`, error handling, type hints — là **🔴 BỔ SUNG hoàn toàn**: Python trong Cuốn 1 thiên về tối ưu/ML hiệu năng cao, **không phù hợp người mới vào DE**. Đây là nội dung tự soạn cho lộ trình beginner→junior DE.
>
> Hai cuốn nguồn dùng nhiều **PySpark** (sẽ học ở **Tháng 2**). **pandas tuần này là bước đệm tư duy trước Spark**: cùng triết lý extract/transform/load, vectorization, và "đừng load hết vào RAM" — chỉ khác quy mô (một máy vs phân tán).

---

## Thuật ngữ (EN – VI)

| English | Tiếng Việt / Giải thích |
|---|---|
| virtual environment (`venv`) | môi trường ảo — bộ thư viện cô lập cho từng project |
| package / module | gói (thư mục) / mô-đun (một file `.py`) |
| dependency | thư viện phụ thuộc (khai báo trong `requirements.txt`) |
| pin version | ghim phiên bản (vd `pandas==2.2.2`) |
| type hint | gợi ý kiểu — chú thích kiểu dữ liệu cho biến/hàm |
| logging level | mức log (DEBUG/INFO/WARNING/ERROR) |
| exception handling | xử lý ngoại lệ (`try/except/finally`) |
| comprehension | cú pháp tạo list/dict/set gọn trong một dòng |
| `DataFrame` / `Series` | bảng dữ liệu / một cột trong bảng |
| boolean mask | mặt nạ logic — dãy True/False để lọc dòng |
| `groupby` / aggregation | gộp nhóm / tổng hợp (sum, mean, count...) |
| named aggregation | tổng hợp có đặt tên cột kết quả |
| merge / join | nối bảng theo khóa |
| left/inner/outer join | các kiểu nối (giữ trái / chỉ phần chung / giữ cả hai) |
| derived column | cột phái sinh (tính từ cột khác, vd revenue) |
| missing value (`NaN`) | giá trị thiếu |
| columnar format / Parquet | định dạng lưu theo cột / Parquet |
| vectorization | véc-tơ hóa — tính trên cả mảng/cột cùng lúc |
| generator / lazy evaluation | bộ sinh / tính toán lười (sinh từng phần tử khi cần) |
| chunk / `chunksize` | mẩu dữ liệu / đọc file theo từng mẩu |
| cache (`lru_cache`) | bộ nhớ đệm — nhớ kết quả để khỏi tính lại |
| ETL (Extract/Transform/Load) | trích xuất / biến đổi / nạp dữ liệu |
| idempotent | bất biến lặp — chạy nhiều lần ra cùng kết quả |
| `argparse` | thư viện đọc tham số dòng lệnh |
| FK orphan | khóa ngoại mồ côi — giá trị FK không tồn tại ở bảng cha |

---

## Tóm tắt

- **Môi trường sạch trước tiên:** `venv` + `requirements.txt` ghim phiên bản = pipeline tái lập được. Tổ chức code thành module/package với `if __name__ == "__main__"`.
- **Python nền tảng cho DE:** chọn đúng collection (set cho distinct, dict cho lookup); đọc/ghi bằng `csv`/`json`/`pathlib`; thay `print` bằng `logging`; bắt lỗi bằng `try/except/finally`; chú thích bằng type hints.
- **pandas là công cụ bảng số 1 (một máy):** `read_csv` → khám phá (`info/describe/dtypes`) → lọc (mask) → tạo cột → `groupby().agg()` → `merge` → `sort_values` → ghi **CSV/Parquet**. Parquet nhỏ hơn, nhanh hơn, và **giữ kiểu**.
- **Trực giác hiệu năng:** generator & chunk để không nổ RAM; **vectorization** thay vòng lặp (nhanh ~chục–trăm lần); `lru_cache` cho tra cứu đắt lặp lại.
- **Module ETL sạch:** tách `extract/transform/load`, dùng `argparse` + `logging`, và **idempotent** bằng cách ghi đè output.
- Mọi thứ tuần này là **bệ phóng cho PySpark ở Tháng 2** — cùng tư duy, khác quy mô.

---

## Tự kiểm tra

1. **Vì sao nên dùng `venv` cho mỗi project thay vì cài thư viện vào Python hệ thống?**
   *Đáp:* để cô lập phiên bản thư viện giữa các project (tránh đụng độ) và để pipeline **tái lập được** trên máy khác qua `requirements.txt`.

2. **`if __name__ == "__main__":` dùng để làm gì?**
   *Đáp:* để đoạn code chỉ chạy khi file được gọi **trực tiếp** (`python file.py`), không chạy khi file bị `import`. Nhờ đó một file vừa là thư viện hàm tái dùng, vừa là script.

3. **Khi nào dùng `set` thay vì `list`?**
   *Đáp:* khi cần giá trị **duy nhất** (distinct) hoặc kiểm tra "đã tồn tại chưa" nhiều lần — `set` tra cứu O(1), nhanh hơn nhiều so với `if x in list` (O(n)).

4. **Vì sao DE nên dùng `logging` thay cho `print`?**
   *Đáp:* `logging` có mức độ (lọc INFO/ERROR), có dấu thời gian & nguồn, dễ chuyển hướng ra file — cần thiết để gỡ lỗi pipeline chạy tự động.

5. **Giải thích khác biệt `how="left"` và `how="inner"` trong `merge`. Một rủi ro của `left join` là gì?**
   *Đáp:* `left` giữ **mọi dòng** bảng trái (điền `NaN` nếu phải không khớp); `inner` chỉ giữ dòng **khớp cả hai**. Rủi ro của `left`: sinh `NaN` do **FK mồ côi** → cần đếm `isna()` sau join và xử lý.

6. **Nêu hai lý do Parquet thường tốt hơn CSV cho dữ liệu đã xử lý.**
   *Đáp:* (1) nhỏ hơn nhờ lưu theo cột + nén; (2) **giữ nguyên kiểu dữ liệu** (int, datetime) khi đọc lại — CSV đọc lại thành chuỗi. (Thêm: đọc chọn cột nhanh hơn.)

7. **Vì sao vòng lặp `for`/`iterrows` trên DataFrame chậm hơn nhiều so với vectorization? Khi nào dùng chunk?**
   *Đáp:* loop chạy qua trình thông dịch Python từng dòng (kiểm kiểu, tạo đối tượng), còn vectorization chạy bằng mã C trên cả mảng. Dùng **chunk** (`chunksize`) khi file lớn hơn RAM — xử lý từng mẩu và **gộp dần** kết quả.

8. **"Idempotent" nghĩa là gì với một bước ETL, và làm sao đạt được trong module của tuần này?**
   *Đáp:* chạy nhiều lần cũng ra **cùng kết quả/trạng thái**. Ở đây đạt được bằng cách **ghi đè** file output mỗi lần thay vì *append* (tránh nhân đôi dữ liệu khi chạy lại sau lỗi).
