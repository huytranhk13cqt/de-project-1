# Lab Tuần 1 — Linux & Git trên dataset thật

> Lab này thực hành toàn bộ kỹ năng của `giao-an.md` **trực tiếp trên dữ liệu thật** của khóa học (`customers.csv`, `products.csv`, `orders.csv`, `order_items.csv`). Mọi lệnh viết cho **bash trên Linux**. Hãy gõ tay, đừng copy mù — mục tiêu là *quen tay* dòng lệnh.

## Mục tiêu lab

1. Dùng shell mổ xẻ dataset: đếm dòng/cột, trích cột, tìm giá trị distinct, lọc bản ghi, cộng một cột số bằng `awk`.
2. Viết một **script bash** tóm tắt một file CSV bất kỳ.
3. Tạo **Git repo** cho khóa học: commit, `.gitignore` (bỏ `output/` và `.env`), feature branch, **tạo & giải quyết merge conflict**, push/pull lên remote.

**Ước lượng thời gian:** ~5–7 giờ (Phần A ~2h, Phần B ~1.5h, Phần C ~2–3h).

---

## Chuẩn bị

### Quy ước thư mục (đọc kỹ — mọi lệnh phụ thuộc cái này)

Chúng ta lấy **`course/` làm gốc repo Git** (vì nó chứa toàn bộ `thang-01/…`). Dữ liệu nằm ở `course/thang-01/datasets/output/`.

```
course/                         ← GỐC REPO GIT (ta sẽ git init ở đây)
└── thang-01/
    ├── datasets/output/        ← DỮ LIỆU (customers.csv, orders.csv, ...)
    └── tuan-01-linux-git/      ← scripts & file nộp của bạn nằm ở đây
```

### Đặt biến tiện dụng & kiểm tra dữ liệu

Đặt biến trỏ tới thư mục dữ liệu để các lệnh ngắn gọn. **Thay `<ĐƯỜNG_DẪN_TỚI>/course` bằng đường dẫn thật trên máy bạn** (ví dụ `/home/coffee/Documents/DE-books/course`):

```bash
# Đặt cho session hiện tại
export COURSE=/home/coffee/Documents/DE-books/course      # ← sửa cho đúng máy bạn
export DATA="$COURSE/thang-01/datasets/output"

# Kiểm tra: liệt kê dữ liệu
ls -lah "$DATA"
```

**Checkpoint:** bạn phải thấy `customers.csv`, `products.csv`, `orders.csv`, `order_items.csv` (và `customer_updates.csv`).

---

## Phần A — Mổ xẻ dataset bằng shell (~2h)

### Bước A1 — Nhìn trước khi làm: header & vài dòng đầu

```bash
head -n 3 "$DATA/orders.csv"
head -n 1 "$DATA/order_items.csv"
```

**Kết quả mong đợi:**

```
order_id,customer_id,order_date,order_status,payment_method,ship_city
1,313,2024-05-08,cancelled,credit_card,Hà Nội
2,69,2024-09-13,completed,cod,Cần Thơ
```

```
order_item_id,order_id,product_id,quantity,unit_price,discount
```

> 💡 Luôn `head` trước khi xử lý — bạn cần biết **thứ tự cột** để chọn đúng `-f` cho `cut`/`awk`.

### Bước A2 — Đếm số bản ghi (cẩn thận header!)

```bash
wc -l "$DATA"/*.csv
```

**Kết quả mong đợi (số *dòng*, gồm header):**

```
   501  customers.csv
 14859  order_items.csv
  5001  orders.csv
   101  products.csv
   ...
```

**Checkpoint câu hỏi:** `orders.csv` báo 5001 dòng. Số *đơn hàng* thật là bao nhiêu? Kiểm chứng bằng cách bỏ header:

```bash
tail -n +2 "$DATA/orders.csv" | wc -l       # → 5000
```

> 🐞 Ghi nhớ: `wc -l` đếm cả header. customers = 500 bản ghi, products = 100, orders = 5000, order_items = 14858.

### Bước A3 — Xem một cột bằng `cut`

Lấy cột `ship_city` (cột 4) của 10 đơn đầu:

```bash
tail -n +2 "$DATA/orders.csv" | cut -d',' -f4 | head -n 10
```

Lấy đồng thời `order_id` và `order_status` (cột 1 và 4):

```bash
tail -n +2 "$DATA/orders.csv" | cut -d',' -f1,4 | head -n 5
```

**Kết quả mong đợi (ví dụ):**

```
1,cancelled
2,completed
3,completed
...
```

### Bước A4 — Giá trị distinct & đếm nhóm (`sort | uniq -c`)

Đây là "GROUP BY COUNT(*)" của shell.

**(a) Phân bố trạng thái đơn hàng** (cột 4 của orders.csv):

```bash
tail -n +2 "$DATA/orders.csv" | cut -d',' -f4 | sort | uniq -c
```

**Kết quả mong đợi (CHECKPOINT chính xác):**

```
    790 cancelled
   3375 completed
    835 returned
```

**(b) Top thành phố của khách hàng** (cột 4 của customers.csv), sắp giảm dần:

```bash
tail -n +2 "$DATA/customers.csv" | cut -d',' -f4 | sort | uniq -c | sort -rn | head
```

**Kết quả mong đợi (top đầu):**

```
     69 Cần Thơ
     68 Hồ Chí Minh
     66 Đà Nẵng
     66 Đà Lạt
     59 Hà Nội
     ...
```

> 💡 Tiếng Việt có dấu hiển thị đúng vì file là UTF-8 — kiểm chứng: `file "$DATA/customers.csv"` → `UTF-8 Unicode text`.

### Bước A5 — Lọc bản ghi bằng `grep`

```bash
grep -c 'Nguyễn' "$DATA/customers.csv"       # đếm khách họ chứa "Nguyễn"
grep 'Nguyễn' "$DATA/customers.csv" | head -n 3
```

**Kết quả mong đợi:** số đếm `41`, kèm vài dòng khách hàng có "Nguyễn".

Lọc các đơn KHÔNG completed:

```bash
tail -n +2 "$DATA/orders.csv" | grep -v 'completed' | wc -l    # → 1625 (790+835)
```

### Bước A6 — Cộng một cột số bằng `awk`: tính tổng doanh thu

Doanh thu mỗi dòng `order_items` = `quantity * unit_price * (1 - discount)` = `$4 * $5 * (1-$6)`.

```bash
tail -n +2 "$DATA/order_items.csv" \
  | awk -F',' '{rev += $4*$5*(1-$6)} END {printf "Tong doanh thu = %.0f (tu %d dong)\n", rev, NR}'
```

**Kết quả mong đợi (CHECKPOINT chính xác):**

```
Tong doanh thu = 206535492400 (tu 14858 dong)
```

Thử thêm: **số lượng sản phẩm trung bình mỗi dòng** (cột 4):

```bash
tail -n +2 "$DATA/order_items.csv" \
  | awk -F',' '{q += $4} END {printf "Avg quantity = %.2f\n", q/NR}'
```

> 🐞 **Giới hạn cần nhớ:** `cut -d','`/`awk -F','` đúng ở đây vì dataset không có dấu phẩy trong ô. Với CSV thật có ô như `"Hà Nội, Việt Nam"`, cách này tách cột **sai** — phải dùng parser CSV (Python `csv`/pandas). Bạn sẽ làm từ Tuần 2.

---

## Phần B — Viết script bash tóm tắt một file CSV (~1.5h)

### Bước B1 — Tạo thư mục scripts

```bash
mkdir -p "$COURSE/thang-01/tuan-01-linux-git/scripts"
cd "$COURSE/thang-01/tuan-01-linux-git/scripts"
```

### Bước B2 — Viết script `csv_summary.sh`

Tạo file `csv_summary.sh` với nội dung sau (dùng trình soạn thảo, hoặc `nano csv_summary.sh`):

```bash
#!/usr/bin/env bash
# csv_summary.sh — tóm tắt nhanh một file CSV: dung lượng, số cột, số dòng dữ liệu, danh sách cột.
# Cách dùng: ./csv_summary.sh <duong-dan-file.csv>
set -euo pipefail

# 1) Kiểm tra tham số đầu vào
if [ "$#" -ne 1 ]; then
    echo "Cách dùng: $0 <duong-dan-file.csv>" >&2
    exit 1
fi

FILE="$1"
if [ ! -f "$FILE" ]; then
    echo "Lỗi: không tìm thấy file '$FILE'" >&2
    exit 1
fi

# 2) Số dòng dữ liệu (trừ header)
total_lines=$(wc -l < "$FILE")
data_rows=$(( total_lines - 1 ))

# 3) Header và số cột
header=$(head -n 1 "$FILE")
num_cols=$(head -n 1 "$FILE" | tr ',' '\n' | wc -l)

# 4) Dung lượng file
size=$(du -h "$FILE" | cut -f1)

# 5) In tóm tắt
echo "===== Tóm tắt: $FILE ====="
echo "Dung lượng      : $size"
echo "Số cột          : $num_cols"
echo "Số dòng dữ liệu : $data_rows (đã trừ header)"
echo "Các cột         :"
echo "$header" | tr ',' '\n' | nl -w2 -s'. '
```

### Bước B3 — Cấp quyền & chạy

```bash
chmod +x csv_summary.sh
./csv_summary.sh "$DATA/orders.csv"
```

**Kết quả mong đợi:**

```
===== Tóm tắt: .../orders.csv =====
Dung lượng      : 252K
Số cột          : 6
Số dòng dữ liệu : 5000 (đã trừ header)
Các cột         :
 1. order_id
 2. customer_id
 3. order_date
 4. order_status
 5. payment_method
 6. ship_city
```

> 🐞 Nếu quên `chmod +x`, bạn sẽ gặp `Permission denied` khi gõ `./csv_summary.sh`.

### Bước B4 — Vòng lặp `for`: tóm tắt MỌI file CSV

Tạo thêm `summarize_all.sh`:

```bash
#!/usr/bin/env bash
# summarize_all.sh — chạy csv_summary.sh cho mọi file .csv trong một thư mục.
set -euo pipefail

DIR="${1:-.}"     # tham số 1, mặc định là thư mục hiện tại
SCRIPT_DIR="$(dirname "$0")"

for f in "$DIR"/*.csv; do
    "$SCRIPT_DIR/csv_summary.sh" "$f"
    echo
done
```

```bash
chmod +x summarize_all.sh
./summarize_all.sh "$DATA"
```

**Checkpoint:** in ra tóm tắt lần lượt cho cả 5 file CSV. Lưu kết quả ra file để nộp (Phần C):

```bash
./summarize_all.sh "$DATA" > ../summary_report.txt
cat ../summary_report.txt | head -n 20
```

> ⚠️ Lưu `summary_report.txt` vào `tuan-01-linux-git/`, **KHÔNG** lưu vào `output/` — vì `output/` sẽ bị `.gitignore` bỏ qua, file nộp sẽ không vào được Git.

---

## Phần C — Git: repo khóa học, branch, conflict, remote (~2–3h)

### Bước C1 — Khởi tạo repo & cấu hình danh tính

```bash
cd "$COURSE"
git init -b main                          # tạo repo, nhánh mặc định tên 'main'
git config user.name "Học viên DE"        # (hoặc dùng tên thật của bạn)
git config user.email "ban@example.com"
git status
```

**Kết quả mong đợi:** Git báo `On branch main`, liệt kê nhiều file *Untracked* (gồm cả `thang-01/datasets/output/…`).

> ℹ️ Nếu Git ≥ 2.28 chưa có cờ `-b`: chạy `git init` rồi `git branch -m main`.

### Bước C2 — Viết `.gitignore` (bài học cốt lõi: KHÔNG commit dữ liệu & secret)

Tạo file `.gitignore` ngay tại gốc `course/`:

```gitignore
# Dữ liệu sinh ra — KHÔNG commit (file lớn làm phình repo)
output/

# Secrets — TUYỆT ĐỐI không commit
.env
*.key

# Rác môi trường
__pycache__/
.venv/
venv/
.ipynb_checkpoints/
.DS_Store
```

Kiểm chứng rằng `output/` đã bị loại:

```bash
git status --short | grep 'output/' || echo "OK: output/ KHONG con bi theo doi"
git check-ignore "thang-01/datasets/output/orders.csv"   # in ra đường dẫn = đã bị ignore
```

**Checkpoint:** lệnh đầu in `OK: output/ KHONG con bi theo doi`; lệnh sau in lại đường dẫn file (nghĩa là Git **đang bỏ qua** nó).

> 🐞 `.gitignore` **không** gỡ file đã lỡ commit trước đó. Nếu lỡ, dùng `git rm -r --cached output/` rồi commit lại (file vẫn còn trên đĩa).
>
> 💡 **Dữ liệu vẫn nằm trên đĩa**, các lệnh Phần A/B vẫn đọc được. Ta chỉ *không theo dõi* nó bằng Git — đúng tinh thần "version code bằng Git, version dữ liệu bằng DVC/LFS".

### Bước C3 — Commit đầu tiên

Tạo một README cho repo (ở gốc `course/`):

```bash
printf '# Khóa học Data Engineering\n\nTiêu đề: Khóa học DE\n' > README.md
git add .gitignore README.md thang-01/tuan-01-linux-git/scripts/
git status
git commit -m "init: khởi tạo repo khóa học + scripts tuần 1 + .gitignore"
git log --oneline
```

**Kết quả mong đợi:** `git log` hiện 1 commit; `git status` báo working tree sạch (các file trong `output/` không xuất hiện vì đã ignore).

### Bước C4 — Tạo "remote" cục bộ để push/pull offline

Nếu chưa có GitHub, ta tạo một **bare repo** đóng vai remote (xem biến thể GitHub ở C8).

```bash
# Tạo bare repo NGOÀI thư mục course/ để không tự lồng nhau:
git init --bare -b main "$COURSE/../de-course-remote.git"
git remote add origin "$COURSE/../de-course-remote.git"
git push -u origin main
```

**Checkpoint:** push thành công, dòng cuối báo `branch 'main' set up to track 'origin/main'`.

> 🐞 Lưu ý đã dùng `git init --bare -b main`: nếu tạo bare repo mà HEAD mặc định là `master` rồi push nhánh `main`, lúc `git clone` sẽ ra thư mục rỗng (HEAD trỏ nhầm). Dùng `-b main` để khớp.

### Bước C5 — Feature branch & sửa nội dung

Mô phỏng quy trình thật: làm việc trên nhánh riêng, không đụng `main`.

```bash
git switch -c feature/doc-title       # tạo & chuyển sang nhánh mới
# Sửa DÒNG 3 của README (dòng "Tiêu đề: ...")
printf '# Khóa học Data Engineering\n\nTiêu đề: Khóa học Data Engineering (Beginner -> Junior)\n' > README.md
git commit -am "docs: mở rộng tiêu đề trên feature branch"
git log --oneline --graph --all
```

### Bước C6 — Tạo merge conflict CÓ CHỦ ĐÍCH

Quay về `main` và sửa **đúng dòng 3** (cùng dòng feature đã sửa) → đảm bảo có conflict.

```bash
git switch main
printf '# Khóa học Data Engineering\n\nTiêu đề: DE Bootcamp 3 tháng\n' > README.md
git commit -am "docs: sửa tiêu đề trên main"

# Gộp feature vào main → SẼ XUNG ĐỘT (cùng dòng 3)
git merge feature/doc-title
```

**Kết quả mong đợi (đây là điều ta muốn xảy ra):**

```
Auto-merging README.md
CONFLICT (content): Merge conflict in README.md
Automatic merge failed; fix conflicts and then commit the result.
```

Xem file đang xung đột:

```bash
git status --short        # → UU README.md
cat README.md
```

```
# Khóa học Data Engineering

<<<<<<< HEAD
Tiêu đề: DE Bootcamp 3 tháng
=======
Tiêu đề: Khóa học Data Engineering (Beginner -> Junior)
>>>>>>> feature/doc-title
```

### Bước C7 — Giải quyết conflict

Mở `README.md`, **xóa 3 dấu** `<<<<<<<`, `=======`, `>>>>>>>` và giữ lại nội dung mong muốn (ở đây ta kết hợp cả hai). Có thể làm nhanh:

```bash
printf '# Khóa học Data Engineering\n\nTiêu đề: DE Bootcamp 3 tháng (Beginner -> Junior)\n' > README.md
git add README.md                                   # đánh dấu đã giải quyết
git commit -m "merge: giải quyết conflict tiêu đề README"
git log --oneline --graph
```

**Kết quả mong đợi:** đồ thị log có một commit merge nối hai nhánh:

```
*   merge: giải quyết conflict tiêu đề README
|\
| * docs: mở rộng tiêu đề trên feature branch
* | docs: sửa tiêu đề trên main
|/
* init: khởi tạo repo khóa học ...
```

Dọn nhánh đã gộp & đẩy lên remote:

```bash
git branch -d feature/doc-title
git push origin main
```

### Bước C8 — Kiểm chứng remote bằng cách clone (mô phỏng pull)

```bash
git clone "$COURSE/../de-course-remote.git" "$COURSE/../de-course-clone"
cat "$COURSE/../de-course-clone/README.md"
```

**Checkpoint:** bản clone hiện đúng dòng tiêu đề đã merge (`DE Bootcamp 3 tháng (Beginner -> Junior)`) → chứng tỏ push/lịch sử/merge đã lên remote đầy đủ. Dọn dẹp:

```bash
rm -rf "$COURSE/../de-course-clone"
```

> **Biến thể GitHub (tùy chọn):** thay bare repo bằng repo GitHub:
> ```bash
> # Tạo repo rỗng trên github.com trước, rồi:
> git remote add origin git@github.com:<user>/de-course.git
> git push -u origin main
> ```
> Cơ chế hoàn toàn giống; chỉ khác remote nằm trên mạng.

### Bước C9 — (Mở rộng, không bắt buộc) cron, Git LFS, pre-commit

Chỉ **đọc/giải thích**, không cần để job thật chạy.

```bash
# CRON: xem job hiện có (an toàn). Đọc cú pháp 5 trường, KHÔNG cần thêm job thật.
crontab -l 2>/dev/null || echo "(chưa có job cron nào)"
# Dòng mẫu (chỉ để hiểu): chạy script lúc 2h sáng mỗi ngày, ghi log:
#   0 2 * * * /duong/dan/tuyet/doi/load_daily.sh >> /duong/dan/cron.log 2>&1
```

**Bài tập đọc-hiểu:** dòng `*/15 * * * *` nghĩa là gì? (Đáp án: chạy mỗi 15 phút.)

> 💡 Git LFS / DVC / pre-commit đã giới thiệu ở `giao-an.md` §6. Nếu muốn thử nhanh, cài `pip install pre-commit`, tạo `.pre-commit-config.yaml` với hook `check-added-large-files`, rồi `pre-commit install` — hook này sẽ **tự chặn** nếu bạn lỡ stage một file dữ liệu lớn.

---

## Bài tập tự làm

Làm trên dataset thật. **Thử tự viết lệnh trước**, rồi mới mở gợi ý.

**BT1.** Đếm số đơn hàng theo từng `payment_method` (cột 5 của `orders.csv`), sắp giảm dần.

<details><summary>Lời giải gợi ý</summary>

```bash
tail -n +2 "$DATA/orders.csv" | cut -d',' -f5 | sort | uniq -c | sort -rn
```
</details>

**BT2.** Có bao nhiêu *category* sản phẩm distinct trong `products.csv` (cột 3), và liệt kê chúng.

<details><summary>Lời giải gợi ý</summary>

```bash
tail -n +2 "$DATA/products.csv" | cut -d',' -f3 | sort -u            # liệt kê distinct
tail -n +2 "$DATA/products.csv" | cut -d',' -f3 | sort -u | wc -l    # đếm → 5
```
Kết quả: 5 category — Books, Electronics, Fashion, Home, Sports.
</details>

**BT3.** Tính **tổng doanh thu chỉ của các dòng có discount > 0** trong `order_items.csv`. (Gợi ý: lọc bằng điều kiện `$6 > 0` trong `awk`.)

<details><summary>Lời giải gợi ý</summary>

```bash
tail -n +2 "$DATA/order_items.csv" \
  | awk -F',' '$6 > 0 {rev += $4*$5*(1-$6); n++} END {printf "rev=%.0f tren %d dong co discount\n", rev, n}'
```
`awk` cho phép đặt điều kiện trước `{ }`: chỉ những dòng thỏa `$6 > 0` mới được cộng.
</details>

**BT4.** Tìm `product_id` xuất hiện *nhiều nhất* trong `order_items.csv` (cột 3) — tức sản phẩm được đặt nhiều dòng đơn nhất.

<details><summary>Lời giải gợi ý</summary>

```bash
tail -n +2 "$DATA/order_items.csv" | cut -d',' -f3 | sort | uniq -c | sort -rn | head -n 1
```
Dòng đầu sau khi sắp giảm dần chính là sản phẩm xuất hiện nhiều nhất (số đếm + product_id).
</details>

**BT5.** Mở rộng `csv_summary.sh`: thêm dòng in **3 dòng dữ liệu đầu tiên** (sau header) để xem mẫu.

<details><summary>Lời giải gợi ý</summary>

Thêm vào cuối script:
```bash
echo "3 dòng dữ liệu đầu :"
tail -n +2 "$FILE" | head -n 3
```
</details>

**BT6.** Tạo branch `feature/readme-noidung`, thêm một mục "## Nội dung tuần 1" vào `README.md`, commit, rồi merge vào `main` (lần này **không** trùng dòng với main nên sẽ merge sạch, không conflict). Quan sát khác biệt với Bước C6.

<details><summary>Lời giải gợi ý</summary>

```bash
git switch -c feature/readme-noidung
printf '\n## Nội dung tuần 1\n- Linux & Git cho DE\n' >> README.md   # >> nối vào CUỐI (dòng mới)
git commit -am "docs: thêm mục nội dung tuần 1"
git switch main
git merge feature/readme-noidung      # merge sạch (fast-forward hoặc auto-merge, KHÔNG conflict)
git branch -d feature/readme-noidung
```
Vì lần này sửa ở vùng khác (cuối file) chứ không cùng dòng với main, Git tự gộp được — không có conflict.
</details>

---

## Nộp gì (deliverables để commit vào Git repo)

Commit các mục sau vào repo `course/` (nhánh `main`) và push lên remote:

1. `thang-01/tuan-01-linux-git/scripts/csv_summary.sh` — script tóm tắt CSV (đã `chmod +x`).
2. `thang-01/tuan-01-linux-git/scripts/summarize_all.sh` — script lặp qua mọi CSV.
3. `thang-01/tuan-01-linux-git/summary_report.txt` — kết quả chạy `summarize_all.sh` trên `$DATA`.
4. `.gitignore` ở gốc `course/` (có loại trừ `output/` và `.env`).
5. `README.md` đã qua merge (có dòng tiêu đề kết hợp + mục nội dung từ BT6).
6. `thang-01/tuan-01-linux-git/cau-lenh-shell.txt` — **dán lại các lệnh shell** bạn dùng ở Phần A và các bài tập (kèm kết quả checkpoint quan trọng: 5000 đơn, phân bố trạng thái 790/3375/835, tổng doanh thu 206535492400).

```bash
# Gợi ý commit phần nộp cuối:
cd "$COURSE"
git add thang-01/tuan-01-linux-git/ .gitignore README.md
git commit -m "lab-tuan-01: scripts, summary report, ghi chú lệnh shell"
git push origin main
git log --oneline       # checkpoint: thấy đầy đủ các commit của lab
```

> ✅ **Tự kiểm tra trước khi nộp:** `git status` báo working tree sạch; `git check-ignore thang-01/datasets/output/orders.csv` vẫn in ra đường dẫn (dữ liệu KHÔNG bị commit); và bản clone ở Bước C8 dựng lại được repo đầy đủ từ remote.
