# Tuần 1 — Linux & Git cho Data Engineering

> **Tháng 1 — Nền tảng (Foundations).** Đây là tuần đầu tiên của khóa học. Mục tiêu không phải biến bạn thành sysadmin, mà trang bị **bộ kỹ năng dòng lệnh và quản lý phiên bản** mà *mọi* Data Engineer dùng hằng ngày: mổ xẻ file dữ liệu thô bằng shell, viết script tự động hóa, và cộng tác trên code/pipeline qua Git.

## Thời lượng (~20–25h)

| Khối | Nội dung | Thời lượng gợi ý |
|------|----------|------------------|
| 1 | Linux: filesystem, điều hướng, quyền, tiến trình | ~4h |
| 2 | Pipe, redirection & xử lý text cho dữ liệu (cat/head/cut/sort/uniq/grep/awk/sed) | ~6h |
| 3 | Biến môi trường, PATH, bash scripting, cron | ~4h |
| 4 | Giám sát tài nguyên & vì sao streaming/buffering quan trọng | ~2h |
| 5 | Git: nền tảng, branch/merge, conflict, remote | ~5h |
| 6 | Git LFS, DVC, pre-commit hooks (giới thiệu) | ~2h |
| — | Lab thực hành (xem `lab.md`) | nằm xen kẽ |

## Mục tiêu đầu ra (đo được)

Sau tuần này, học viên có thể:

1. **Điều hướng và thao tác** filesystem Linux (cd/ls/pwd/tree), đọc và chỉnh **quyền** file bằng `chmod`/`chown`, giải thích ý nghĩa `rwx` cho user/group/other.
2. **Quản lý tiến trình**: liệt kê (`ps`/`top`/`htop`), chạy nền (`&`, `jobs`, `bg`/`fg`), và **dừng** tiến trình (`kill`).
3. **Mổ xẻ một file CSV bất kỳ chỉ bằng shell**: ghép lệnh bằng **pipe `|` và redirection `> >> <`** để đếm dòng/cột, trích cột, tìm giá trị distinct, lọc bản ghi, và cộng/tính toán trên một cột số — đồng thời nói được **giới hạn** của cách parse CSV bằng `cut`/`awk`.
4. **Viết một script bash** có tham số đầu vào, vòng lặp `for`, câu điều kiện `if`, và hàm (ví dụ script tóm tắt một CSV), và **lập lịch một job định kỳ** bằng `cron` (đọc/giải thích được cú pháp 5 trường).
5. **Sử dụng Git ở mức cộng tác**: init/clone, add/commit, status/log/diff, viết `.gitignore` (loại trừ `output/` và `.env`), tạo feature branch, **giải quyết một merge conflict**, và push/pull với remote.
6. **Giải thích** vì sao file dữ liệu lớn KHÔNG nên commit thẳng vào Git, và đâu là vai trò của **Git LFS / DVC / pre-commit hooks**.

## Kiến thức cần có trước

- Biết viết Python cơ bản (biến, vòng lặp, hàm) và đã từng thấy SQL.
- Đã cài đặt môi trường khóa học (Docker, Postgres `dwh`, MinIO, Python venv) — xem thư mục `docker/` của khóa học.
- Một terminal Linux/macOS (hoặc WSL2 trên Windows). Mọi lệnh trong tài liệu này viết cho **bash trên Linux**.
- Dataset của khóa học đã được sinh sẵn tại `course/thang-01/datasets/output/`.

---

## Phần 0 — Vì sao một Data Engineer lại cần Linux & Git?

Trước khi gõ lệnh nào, hãy nắm bức tranh lớn.

**Linux.** Gần như toàn bộ hạ tầng dữ liệu chạy trên Linux: server xử lý, container Docker, cụm Spark/Airflow, máy ảo trên cloud (AWS/GCP/Azure). Khi một pipeline lỗi lúc 2 giờ sáng, bạn `ssh` vào máy và **không có giao diện đồ họa** — chỉ có dòng lệnh. Kỹ năng shell quyết định bạn debug trong 5 phút hay 5 giờ. Quan trọng hơn: trước khi nạp một file dữ liệu lạ vào warehouse, một DE giỏi luôn **"nhìn" file đó bằng shell** (bao nhiêu dòng? cột nào? có ký tự lạ? encoding gì?) thay vì mở bằng Excel rồi treo máy với file 2 GB.

**Git.** Pipeline dữ liệu là **code** — script SQL, file cấu hình, DAG của Airflow, định nghĩa dbt. Code thì phải có version control: để quay lui khi đổi sai, để biết "ai đổi dòng này, vì sao", để nhiều người cùng làm mà không ghi đè lên nhau. Không dùng Git nghĩa là gửi file qua Zalo với tên `etl_final_v2_THẬT_dùng_cái_này.py` — đó chính xác là thứ Git sinh ra để xóa bỏ.

```
                 ┌─────────────────────────────────────────┐
   Dữ liệu thô   │  Linux shell: nhìn, lọc, đếm, tính nhanh   │
   (CSV/JSON) ──▶│  ────────────────────────────────────────│──▶  hiểu dữ liệu
                 │  bash script: tự động hóa các bước lặp lại │      trước khi nạp
                 └─────────────────────────────────────────┘
                 ┌─────────────────────────────────────────┐
   Code pipeline │  Git: lịch sử, branch, cộng tác, review    │
   (.py/.sql) ──▶│  ────────────────────────────────────────│──▶  pipeline tin cậy,
                 │  + LFS/DVC cho dữ liệu, pre-commit kiểm tra│      tái lập được
                 └─────────────────────────────────────────┘
```

---

## Phần 1 — Linux filesystem, điều hướng & quyền

### 1.1 Cây thư mục và điều hướng

Linux tổ chức mọi thứ thành **một cây thư mục duy nhất** bắt đầu từ gốc `/`. Không có "ổ C:, ổ D:" như Windows — kể cả USB hay ổ mạng đều được "gắn" (mount) vào một thư mục con của `/`.

```bash
pwd                 # print working directory — bạn đang ở đâu?
ls                  # liệt kê file trong thư mục hiện tại
ls -lah             # -l dạng dài, -a gồm file ẩn (.env, .git), -h dung lượng dễ đọc
cd /duong/dan       # đường dẫn tuyệt đối (bắt đầu bằng /)
cd ../datasets      # đường dẫn tương đối (.. = thư mục cha)
cd ~                # về home directory
cd -                # quay lại thư mục vừa rời
tree -L 2           # xem cây thư mục 2 cấp (nếu chưa có: sudo apt install tree)
```

**Đường dẫn tuyệt đối vs tương đối** là điểm beginner hay vấp. Trong **script và cron**, hãy ưu tiên đường dẫn tuyệt đối: cron chạy job với thư mục làm việc khác hẳn lúc bạn test bằng tay, nên `./data/file.csv` thường "biến mất".

> **🐞 Lỗi thường gặp:** Khoảng trắng và ký tự tiếng Việt trong tên file/thư mục. `cd Tài liệu` sẽ lỗi vì shell tách `Tài` và `liệu` thành hai tham số. Dùng nháy: `cd "Tài liệu"` hoặc escape: `cd Tài\ liệu`.

### 1.2 Quyền truy cập (permissions)

Mỗi file/thư mục có 3 nhóm quyền — **owner (u)**, **group (g)**, **others (o)** — mỗi nhóm có 3 bit: **read (r) / write (w) / execute (x)**.

```
-rwxr-xr--   1 deuser  data   4096  load_data.sh
│└┬┘└┬┘└┬┘
│ │  │  └── others: r--  (chỉ đọc)
│ │  └───── group:  r-x  (đọc + chạy)
│ └──────── owner:  rwx  (đọc + ghi + chạy)
└────────── kiểu: -=file, d=thư mục, l=symlink
```

```bash
chmod +x load_data.sh        # thêm quyền execute cho script bash
chmod 644 config.yaml        # rw-r--r--  (6=rw, 4=r, 4=r) — file cấu hình thường dùng
chmod 600 .env               # rw-------  CHỈ owner đọc/ghi — đúng cho file chứa secret!
chmod 755 scripts/           # rwxr-xr-x  thư mục/ script chạy được
chown deuser:data file.csv   # đổi owner:group (thường cần sudo)
```

Cách đọc số: mỗi chữ số là tổng `r=4, w=2, x=1`. Vậy `7=rwx, 6=rw-, 5=r-x, 4=r--`.

> **Tại sao quan trọng với DE?** Script ingest phải có quyền `x` mới chạy được (`chmod +x`). File `.env` chứa mật khẩu DB (`depass`) **bắt buộc** để `600` — nếu để `644`, mọi user trên server đọc được credential warehouse của bạn. Lỗi `Permission denied` khi pipeline ghi vào thư mục output gần như luôn là vấn đề quyền/owner.

### 1.3 Xem thông tin file & đĩa

```bash
file customers.csv     # đoán kiểu file & encoding: "UTF-8 Unicode text"
stat orders.csv        # chi tiết: kích thước byte, thời điểm sửa, quyền, inode
du -h order_items.csv  # dung lượng 1 file (human-readable)
du -sh output/         # tổng dung lượng cả thư mục (-s = summary)
df -h                  # dung lượng còn trống của các phân vùng đĩa
```

> **Tại sao quan trọng với DE?** Trước khi tải một file 50 GB về, `df -h` cho biết đĩa còn đủ chỗ không. `file` giúp phát hiện sớm file "CSV" thật ra là Latin-1 hay có BOM — nguyên nhân kinh điển khiến tiếng Việt nạp vào DB bị "Hồ Chí Minh".

---

## Phần 2 — Tiến trình, pipe & redirection

### 2.1 Tiến trình (process)

Mỗi chương trình đang chạy là một **process** có **PID** (process ID).

```bash
ps aux                 # liệt kê TẤT CẢ process (a=mọi user, u=chi tiết, x=cả process nền)
ps aux | grep python   # lọc ra các process python
top                    # bảng tiến trình realtime (q để thoát)
htop                   # bản đẹp hơn của top, cuộn được (sudo apt install htop)
kill 12345             # gửi tín hiệu dừng (SIGTERM) tới PID 12345 — dừng "lịch sự"
kill -9 12345          # SIGKILL — dừng cưỡng bức, dùng khi process treo cứng
```

**Foreground vs background.** Mặc định lệnh chạy ở *foreground* (chiếm terminal cho tới khi xong). Với job dữ liệu chạy lâu, ta đẩy xuống *background*:

```bash
python etl_long_job.py &     # & = chạy nền, trả terminal lại ngay
jobs                         # xem các job nền của shell hiện tại
fg %1                        # kéo job số 1 về foreground
bg %1                        # cho job số 1 tiếp tục chạy ở nền
nohup python etl.py &        # nohup = job vẫn sống kể cả khi đóng terminal/ngắt ssh
```

> **Tại sao quan trọng với DE?** Một job backfill có thể chạy nhiều giờ. Nếu bạn `ssh` vào server, chạy foreground rồi mạng rớt → job chết. `nohup … &` (hoặc `tmux`/`screen`) giữ job sống. Và khi một query Spark "ăn" hết RAM làm treo máy, `top` → tìm PID → `kill -9` là cách cứu hỏa.

### 2.2 Redirection: `>`, `>>`, `<`

Linux có 3 luồng chuẩn: **stdin (0)** đầu vào, **stdout (1)** đầu ra bình thường, **stderr (2)** đầu ra lỗi.

```bash
command > out.txt      # ghi stdout ra file, GHI ĐÈ (ban đầu xóa sạch file)
command >> out.txt     # ghi stdout, NỐI THÊM vào cuối file
command < input.txt    # đưa input.txt vào stdin của command
command 2> errors.log  # chuyển riêng stderr ra file log
command > out.txt 2>&1 # gộp cả stdout lẫn stderr vào out.txt
command 2>/dev/null    # vứt bỏ thông báo lỗi (đổ vào "hố đen" /dev/null)
```

> **🐞 Lỗi thường gặp:** Nhầm `>` với `>>`. Một script log dùng `>` trong vòng lặp sẽ **ghi đè** mỗi vòng và bạn chỉ còn dòng cuối. Dùng `>>` để tích lũy log.

### 2.3 Pipe `|` — trái tim của xử lý dữ liệu trên shell

Pipe nối **stdout của lệnh trái** vào **stdin của lệnh phải**, tạo một dây chuyền xử lý mà không cần file trung gian:

```
   cut -d',' -f4   │   sort   │   uniq -c   │   sort -rn   │   head
   ─────────────── ▼ ──────── ▼ ─────────── ▼ ──────────── ▼ ──────
   lấy cột 4       sắp xếp    đếm nhóm      sắp giảm dần    lấy top
```

Đây chính là tư duy **pipeline** mà bạn sẽ gặp lại ở Spark, dbt, Airflow — chỉ khác quy mô. Một dây chuyền nhỏ trên shell chạy được trên file vài GB mà không cần nạp hết vào RAM (xem Phần 4 về streaming).

### 2.4 Bộ công cụ xử lý text cho dữ liệu

Đây là phần **giá trị nhất** của tuần với một DE. Ta thực hành trực tiếp trên CSV khóa học. Giả sử bạn đang ở thư mục chứa dữ liệu (`datasets/output/`).

**Xem nhanh nội dung**

```bash
cat customers.csv               # in cả file (chỉ dùng với file NHỎ!)
head -n 5 orders.csv            # 5 dòng đầu (gồm header) — luôn dùng cái này trước
tail -n 5 orders.csv            # 5 dòng cuối
tail -n +2 orders.csv           # TỪ dòng 2 trở đi — mẹo để BỎ header
less order_items.csv            # xem cuộn được, không nạp hết vào RAM (q để thoát)
```

> **🐞 `cat` một file 5 GB sẽ làm ngập terminal và có thể treo máy.** Phản xạ đúng của DE: `head`/`less`, không `cat`.

**Đếm — `wc`**

```bash
wc -l orders.csv      # đếm SỐ DÒNG  → 5001
wc -lwc orders.csv    # dòng / từ / ký tự
```

> **🐞 Lỗi kinh điển:** `wc -l` đếm **cả dòng header**. `orders.csv` có 5001 dòng = **5000 bản ghi + 1 header**. Số bản ghi thật = `wc -l < file` trừ 1, hoặc `tail -n +2 file | wc -l`. Ngoài ra, nếu file **thiếu newline ở dòng cuối**, `wc -l` đếm thiếu 1 — luôn kiểm tra chéo.

**Trích cột — `cut`**

```bash
head -n 1 orders.csv                       # xem header để biết thứ tự cột
# order_id,customer_id,order_date,order_status,payment_method,ship_city
cut -d',' -f4 orders.csv | head            # -d',' = phân tách bằng dấu phẩy, -f4 = cột 4
cut -d',' -f1,3 orders.csv | head          # nhiều cột: 1 và 3
```

**Sắp xếp & đếm nhóm — `sort` + `uniq`**

Bộ đôi `sort | uniq -c` là "GROUP BY COUNT(*)" của thế giới shell. `uniq` chỉ gộp các dòng **kề nhau giống nhau**, nên **luôn `sort` trước**.

```bash
# Đếm số khách hàng theo từng thành phố (cột 4 của customers.csv), bỏ header:
tail -n +2 customers.csv | cut -d',' -f4 | sort | uniq -c | sort -rn
#   69 Cần Thơ
#   68 Hồ Chí Minh
#   66 Đà Nẵng
#   ...
```

```bash
# Phân bố trạng thái đơn hàng (cột 4 của orders.csv):
tail -n +2 orders.csv | cut -d',' -f4 | sort | uniq -c
#  790 cancelled
# 3375 completed
#  835 returned
```

**Lọc bản ghi — `grep`**

```bash
grep 'Nguyễn' customers.csv          # mọi dòng chứa "Nguyễn"
grep -c 'Nguyễn' customers.csv       # ĐẾM số dòng khớp  → 41
grep -i 'consumer' customers.csv     # -i: không phân biệt hoa/thường
grep -v 'completed' orders.csv       # -v: ĐẢO — các dòng KHÔNG chứa "completed"
grep 'returned\|cancelled' orders.csv # regex: returned HOẶC cancelled
```

> **Tại sao quan trọng với DE?** `grep` là cách nhanh nhất để soi một bản ghi cụ thể giữa hàng triệu dòng log hoặc kiểm tra "khách hàng X có trong file không" trước khi điều tra một lỗi pipeline.

**Tính toán theo cột — `awk` (cơ bản)**

`awk` xử lý **từng dòng**, tự tách thành các trường `$1, $2, …` theo dấu phân tách `-F`. Có hai khối đặc biệt: `BEGIN{}` chạy trước, `END{}` chạy sau khi đọc hết. `NR` = số dòng hiện tại.

```bash
# In cột 2 và 4, ngăn bằng dấu gạch:
awk -F',' '{print $2 "-" $4}' orders.csv | head

# Lọc bằng điều kiện: chỉ đơn completed (cột 4):
awk -F',' '$4=="completed"' orders.csv | head

# CỘNG một cột số — tính TỔNG DOANH THU từ order_items.csv.
# Cột: order_item_id,order_id,product_id,quantity,unit_price,discount
# Doanh thu mỗi dòng = quantity*unit_price*(1-discount) = $4*$5*(1-$6)
tail -n +2 order_items.csv \
  | awk -F',' '{rev += $4*$5*(1-$6)} END {printf "Tong doanh thu = %.0f (tu %d dong)\n", rev, NR}'
# Tong doanh thu = 206535492400 (tu 14858 dong)
```

**Thay thế text — `sed` (cơ bản)**

```bash
sed -n '2,5p' orders.csv                 # in dòng 2..5 (như head/tail kết hợp)
sed 's/completed/done/g' orders.csv      # thay completed → done (g = mọi lần/ dòng)
sed '1d' orders.csv                       # xóa dòng 1 (header) — tương đương tail -n +2
```

> **🐞 LỖI QUAN TRỌNG NHẤT của tuần — parse CSV "ngây thơ":** `cut -d','` và `awk -F','` **giả định mỗi dấu phẩy là một ranh giới cột**. Điều này **sai** với CSV chuẩn RFC-4180 khi một ô chứa dấu phẩy bên trong dấu nháy, ví dụ `"Hà Nội, Việt Nam"` — cột sẽ bị tách nhầm. Dataset của khóa học **không** có dấu phẩy trong ô nên ta dùng `cut`/`awk` an toàn. Nhưng hãy khắc cốt: **shell hợp cho khám phá nhanh; ingest dữ liệu thật phải dùng trình parse CSV đúng chuẩn** (Python `csv`, `pandas`, hay `DuckDB`) — bạn sẽ làm điều đó từ Tuần 2.

---

## Phần 3 — Biến môi trường, PATH, bash scripting & cron

### 3.1 Biến môi trường & PATH

```bash
echo $HOME                       # đọc giá trị một biến môi trường
export DWH_HOST=localhost        # đặt biến cho session hiện tại (và process con)
export DWH_PORT=5432
echo "$DWH_HOST:$DWH_PORT"        # localhost:5432
env | grep DWH                   # liệt kê biến môi trường khớp "DWH"
```

`PATH` là danh sách thư mục, ngăn bằng `:`, mà shell tìm chương trình trong đó khi bạn gõ một lệnh:

```bash
echo $PATH                                  # /usr/local/bin:/usr/bin:/bin:...
export PATH="$HOME/.local/bin:$PATH"        # thêm thư mục vào ĐẦU PATH
```

> **Tại sao quan trọng với DE?** Credential (host, user, **password** DB) phải nằm trong **biến môi trường** hoặc file `.env`, **không** hard-code trong script (và `.env` thì cho vào `.gitignore`). Lỗi "command not found" khi cron chạy script gần như luôn do `PATH` của cron tối giản, không có đường dẫn tới `python`/`psql` — nên trong script hãy dùng đường dẫn tuyệt đối hoặc tự `export PATH`.

### 3.2 Bash scripting cơ bản

Một script bắt đầu bằng **shebang** chỉ định trình thông dịch, và nên bật "chế độ an toàn".

```bash
#!/usr/bin/env bash
set -euo pipefail   # -e: dừng khi có lệnh lỗi; -u: lỗi nếu dùng biến chưa khai báo;
                    # -o pipefail: lỗi nếu BẤT KỲ khâu nào trong pipe thất bại
```

`set -euo pipefail` là **chuẩn vàng** cho script ETL: nó biến "lỗi âm thầm" thành "dừng và báo lỗi" — bạn không muốn một pipeline tiếp tục chạy sau khi bước tải dữ liệu đã thất bại.

**Biến, tham số, điều kiện, vòng lặp, hàm:**

```bash
NAME="orders"               # gán biến (KHÔNG có dấu cách quanh =)
echo "File: ${NAME}.csv"    # dùng biến — nên bọc trong "..." để an toàn khoảng trắng

FILE="$1"                   # $1 = tham số dòng lệnh thứ nhất; $# = số tham số

if [ ! -f "$FILE" ]; then            # -f: file tồn tại? (! = phủ định)
    echo "Không thấy file" >&2       # in ra stderr
    exit 1                           # thoát với mã lỗi khác 0
fi

for f in *.csv; do                   # lặp qua mọi file .csv
    echo "Đang xử lý $f"
done

count_rows() {                       # định nghĩa hàm
    local file="$1"
    echo $(( $(wc -l < "$file") - 1 ))   # $(( )) = số học; trừ header
}
rows=$(count_rows orders.csv)        # gọi hàm, lấy kết quả
```

> **🐞 Lỗi thường gặp:** (1) Đặt dấu cách quanh `=` khi gán biến (`NAME = "x"` sai). (2) Quên `"..."` quanh biến chứa khoảng trắng/đường dẫn → script vỡ khi gặp tên file có dấu cách. (3) Quên `chmod +x` rồi `./script.sh` báo `Permission denied`.

### 3.3 Cron — lập lịch chạy định kỳ

Pipeline dữ liệu thường chạy **theo lịch**: nạp dữ liệu mỗi đêm, tổng hợp báo cáo mỗi sáng. `cron` là bộ lập lịch có sẵn của Linux. Cú pháp **5 trường**:

```
┌───────── phút        (0-59)
│ ┌─────── giờ          (0-23)
│ │ ┌───── ngày-tháng   (1-31)
│ │ │ ┌─── tháng        (1-12)
│ │ │ │ ┌─ thứ          (0-7, 0 và 7 đều = Chủ nhật)
│ │ │ │ │
* * * * *   <lệnh cần chạy>
```

```bash
crontab -l                 # XEM các job đã lên lịch (an toàn, chỉ đọc)
crontab -e                 # MỞ trình soạn để thêm/sửa job

# Ví dụ các dòng lịch:
0 2 * * *   /home/deuser/etl/load_daily.sh >> /home/deuser/etl/cron.log 2>&1
#   ↑ chạy 02:00 mỗi ngày; nối stdout+stderr vào file log
*/15 * * * * /home/deuser/etl/health_check.sh    # mỗi 15 phút
0 6 * * 1   /home/deuser/etl/weekly_report.sh     # 06:00 mỗi Thứ Hai
```

> **Tại sao quan trọng với DE?** Trước khi có Airflow/orchestrator xịn, cron là cách phổ biến nhất để chạy job định kỳ — và đến nay vẫn dùng cho các tác vụ nhỏ. **Hai lỗi kinh điển:** (1) cron chạy với `PATH` tối giản → dùng đường dẫn tuyệt đối tới script và binary; (2) không redirect output → khi job lỗi bạn **không biết gì cả**. Luôn `>> logfile 2>&1`.

---

## Phần 4 — Giám sát tài nguyên & vì sao streaming/buffering quan trọng

### 4.1 Giám sát tài nguyên

```bash
free -h          # RAM còn trống / đã dùng / swap
top              # CPU, RAM theo process, realtime
htop             # đẹp & tương tác hơn
iostat -x 2      # thống kê I/O đĩa mỗi 2 giây (gói sysstat)
du -sh output/   # dung lượng dữ liệu trên đĩa
df -h            # chỗ trống còn lại của phân vùng
```

Trong sách nền tảng, công cụ tương đương trong Python là thư viện **`psutil`** (đọc CPU/RAM/disk theo lập trình) — hữu ích khi bạn muốn pipeline **tự ghi log mức tài nguyên** để cảnh báo trước khi hết RAM.

### 4.2 Vì sao streaming/buffering quyết định khi xử lý file lớn

Đây là một **nguyên lý nền tảng** của Data Engineering. Có hai cách đọc một file:

```
   NẠP HẾT VÀO BỘ NHỚ (eager)          ĐỌC THEO DÒNG / KHỐI (streaming)
   ────────────────────────           ──────────────────────────────
   file 10 GB ──▶ RAM 10 GB ✗         file 10 GB ─┬─▶ đọc khối ─▶ xử lý ─▶ ghi
   (treo máy nếu RAM < file)                       └─ chỉ giữ 1 khối nhỏ trong RAM ✓
```

Các lệnh shell như `head`, `grep`, `awk`, `sort`, hay đọc qua pipe `|` đều **stream**: chúng đọc từng dòng/khối, xử lý, rồi nhả ra — nên một dây chuyền `cut | sort | uniq -c` chạy ngon trên file 50 GB dù RAM chỉ 8 GB. Ngược lại, `cat file_lớn` hay `pandas.read_csv("file_50GB.csv")` cố nạp tất cả vào RAM và sẽ sập với lỗi `MemoryError`/`Killed`.

**Buffering** là việc gom dữ liệu thành khối trước khi đọc/ghi đĩa, vì đọc/ghi từng byte rất chậm. Hệ điều hành và các công cụ làm việc này tự động; điều bạn cần nhớ là: **đọc/ghi theo khối lớn nhanh hơn nhiều so với từng dòng nhỏ lẻ.**

> **Tại sao quan trọng với DE?** 80% sự khác biệt giữa "pipeline chạy được trên laptop" và "pipeline sập trên prod" nằm ở chỗ bạn có **stream** hay không. Tư duy này theo bạn suốt khóa: từ `csv` reader của Python (Tuần 2), tới Spark partition và xử lý theo batch sau này. Hãy ghi nhớ: **đừng nạp cả thế giới vào RAM.**

---

## Phần 5 — Git: nền tảng đến cộng tác

### 5.1 Mô hình ba vùng của Git

Git có **ba vùng** mà mọi thao tác đều xoay quanh:

```
  Working Directory        Staging Area (Index)         Repository (.git)
  ─────────────────        ────────────────────         ─────────────────
  file bạn đang sửa  ──▶   "ảnh chụp" sắp commit   ──▶   lịch sử commit vĩnh viễn
                  git add                    git commit
        ◀──────────────────  git checkout / restore  ──────────────────
```

```bash
git init                 # tạo repo mới trong thư mục hiện tại (sinh thư mục .git/)
git clone <url>          # sao một repo có sẵn từ remote về
git status               # xem file nào đã sửa / đã stage / chưa theo dõi
git add file.py          # đưa thay đổi vào staging
git add .                # stage MỌI thay đổi (cẩn thận!)
git commit -m "thông điệp rõ ràng"   # chốt một "ảnh chụp" vào lịch sử
git log --oneline --graph            # xem lịch sử gọn, có nhánh
git diff                 # khác biệt giữa working và staging (chưa add)
git diff --staged        # khác biệt giữa staging và commit gần nhất
```

> **Commit message tốt** mô tả *vì sao*, không chỉ *cái gì*: `"fix: sửa lỗi parse ngày khi order_date rỗng"` hữu ích hơn `"update"`. Quy ước phổ biến: tiền tố `feat:`, `fix:`, `docs:`, `refactor:`.

### 5.2 `.gitignore` — và bài học cốt lõi: **đừng commit dữ liệu**

`.gitignore` liệt kê những gì Git **bỏ qua, không theo dõi**. Với một dự án DE, hai thứ **bắt buộc** loại trừ:

```gitignore
# Dữ liệu sinh ra / dữ liệu thô — KHÔNG commit vào Git
output/
*.csv
*.parquet

# Secrets — TUYỆT ĐỐI không commit
.env
*.key

# Rác môi trường
__pycache__/
.venv/
venv/
.ipynb_checkpoints/
```

Vì sao bỏ `output/`? Git được thiết kế cho **file text nhỏ thay đổi từng dòng** (code). File dữ liệu thì **lớn và nhị phân**: commit chúng làm repo phình to vô tận (mỗi phiên bản lưu một bản đầy đủ), clone chậm, và diff vô nghĩa. Vì sao bỏ `.env`? Vì nó chứa mật khẩu (`depass`) — đẩy lên GitHub là **rò rỉ credential**, một sự cố bảo mật thật sự.

> **🐞 Lỗi thường gặp:** `.gitignore` **không** xóa file đã được Git theo dõi từ trước. Nếu bạn đã lỡ commit `output/`, phải gỡ khỏi tracking: `git rm -r --cached output/` rồi commit lại (file vẫn còn trên đĩa, chỉ thôi theo dõi).

**Nhưng nếu không commit dữ liệu thì version dữ liệu bằng gì?** → Đó chính là lý do tồn tại của **Git LFS** và **DVC** (Phần 6). Dữ liệu **vẫn nằm trên đĩa local** của bạn — `.gitignore` chỉ khiến Git không theo dõi nó, hoàn toàn không xóa. Lab của tuần này vẫn đọc trực tiếp dữ liệu trong `output/`.

### 5.3 Branch, merge & feature-branch workflow

**Branch** là một nhánh phát triển song song. Tư duy chuẩn trong nhóm DE là **feature-branch workflow**: nhánh `main` luôn "sạch và chạy được"; mọi tính năng/sửa đổi làm trên nhánh riêng rồi mới gộp (merge) vào `main` qua review.

```bash
git switch -c feature/them-validation   # tạo & chuyển sang nhánh mới (Git ≥ 2.23)
# (cách cũ tương đương: git checkout -b feature/them-validation)
# ... sửa code, git add, git commit ...
git switch main                         # quay về main
git merge feature/them-validation       # gộp nhánh feature vào main
git branch -d feature/them-validation   # xóa nhánh đã gộp xong
```

```
        A───B───C   main                A───B───C───────M   main
                 \                                \      /
                  D───E  feature   ──merge──▶       D───E   feature
```

> **Tại sao quan trọng với DE?** Bạn đang sửa SQL của pipeline báo cáo doanh thu trên `feature/`, trong khi đồng nghiệp hotfix một lỗi khác trên `main`. Branch cho phép cả hai làm song song mà không giẫm chân nhau, và `main` không bao giờ "vỡ" giữa chừng.

### 5.4 Merge conflict — và cách xử lý

**Conflict** xảy ra khi hai nhánh sửa **cùng một vùng (cùng dòng)** của cùng một file, và Git không tự quyết được giữ bản nào. Git dừng merge và đánh dấu vùng xung đột:

```
<<<<<<< HEAD
Title: DE Bootcamp 3 thang            ← phiên bản trên nhánh hiện tại (main)
=======
Title: Khoa hoc Data Engineering      ← phiên bản từ nhánh đang merge vào
>>>>>>> feature/doc-title
```

Cách xử lý: **mở file, xóa các dấu `<<<<<<<`, `=======`, `>>>>>>>`**, để lại nội dung đúng (có thể kết hợp cả hai), rồi:

```bash
git add README.md                 # đánh dấu đã giải quyết
git commit -m "merge: giải quyết conflict tiêu đề"   # hoàn tất merge
git merge --abort                 # (lựa chọn khác) HỦY merge, quay lại trạng thái trước
```

> **Tại sao quan trọng với DE?** Conflict là chuyện thường ngày khi nhiều người sửa cùng file dbt/SQL. Biết đọc dấu xung đột và giải quyết bình tĩnh là kỹ năng cộng tác **cốt lõi** — không phải tai họa.

### 5.5 Remote & GitHub

**Remote** là bản sao repo trên server (GitHub, GitLab…) để cả nhóm đồng bộ.

```bash
git remote add origin git@github.com:user/de-course.git   # gắn remote tên "origin"
git remote -v                       # xem các remote đang có
git push -u origin main             # đẩy nhánh main lên (-u nhớ liên kết cho lần sau)
git push                            # các lần sau chỉ cần thế này
git pull                            # kéo thay đổi mới từ remote về (fetch + merge)
git fetch                           # chỉ tải về, chưa merge — an toàn để xem trước
```

> **🐞 Lỗi thường gặp:** `push` bị từ chối (`rejected — fetch first`) vì remote đã có commit mới mà bạn chưa có. Cách xử lý: `git pull` để hòa nhập (có thể phải giải quyết conflict) rồi `push` lại. Đừng dùng `push --force` nếu không hiểu rõ — nó **ghi đè** lịch sử của người khác.

> **Không có GitHub?** Lab cho phép tạo một **"remote" cục bộ** bằng `git init --bare` để thực hành push/pull hoàn toàn offline — cùng cơ chế, không cần mạng.

---

## Phần 6 — Git LFS, DVC & pre-commit hooks (giới thiệu)

Ở §5.2 ta đã loại dữ liệu khỏi Git. Vậy quản lý phiên bản dữ liệu/model bằng gì?

**Git LFS (Large File Storage).** Một tiện ích mở rộng của Git: thay vì lưu trực tiếp file lớn, Git chỉ lưu một **con trỏ (pointer) text nhỏ**, còn nội dung thật để ở kho LFS riêng. Phù hợp với file nhị phân lớn nhưng *không đổi thường xuyên* (ví dụ một file model `.bin`, một dataset cố định).

```bash
git lfs install
git lfs track "*.parquet"     # khai báo: mọi .parquet đi qua LFS
git add .gitattributes        # LFS ghi quy tắc vào file này — nhớ commit nó
```

**DVC (Data Version Control).** Công cụ chuyên cho dữ liệu/ML, dùng *cùng với* Git: Git lưu **metadata** (file `.dvc` nhỏ + `dvc.yaml` mô tả pipeline & dữ liệu), còn dữ liệu thật được đẩy lên **remote storage** (S3/MinIO/GCS…). DVC cho phép `dvc pull`/`dvc push` đúng phiên bản dữ liệu khớp với commit Git — tức là **tái lập được** (reproducible): mỗi commit code gắn với đúng phiên bản dữ liệu đã dùng. Ta sẽ chỉ giới thiệu khái niệm tuần này; thực hành sâu để dành cho phần sau.

```yaml
# dvc.yaml — ví dụ mô tả một bước pipeline (minh họa)
stages:
  clean_orders:
    cmd: python clean.py
    deps: [clean.py, data/raw/orders.csv]
    outs: [data/clean/orders.parquet]
```

| Tiêu chí | Git LFS | DVC |
|----------|---------|-----|
| Mục đích chính | File nhị phân lớn trong repo | Version dữ liệu + pipeline ML |
| Lưu dữ liệu ở đâu | Kho LFS (thường gắn host Git) | Remote tùy chọn: S3/MinIO/GCS… |
| Mô tả pipeline | Không | Có (`dvc.yaml`, deps→outs) |
| Hợp với DE/ML khi | Vài file lớn tĩnh | Dữ liệu đổi theo phiên bản, cần reproducible |

**Pre-commit hooks.** *Hook* là script Git tự chạy tại một thời điểm nhất định. **pre-commit** chạy **ngay trước khi commit**; nếu kiểm tra thất bại, commit bị chặn. Đây là "người gác cổng" chất lượng: chặn bug trước khi nó vào lịch sử. Framework `pre-commit` (Python) cấu hình bằng một file:

```yaml
# .pre-commit-config.yaml — ví dụ
repos:
  - repo: https://github.com/pre-commit/pre-commit-hooks
    rev: v4.6.0
    hooks:
      - id: end-of-file-fixer        # đảm bảo file kết thúc bằng newline
      - id: trailing-whitespace      # xóa khoảng trắng thừa cuối dòng
      - id: check-added-large-files  # CHẶN commit file quá lớn — đúng tinh thần DE!
```

```bash
pip install pre-commit
pre-commit install        # cài hook vào repo (.git/hooks/)
pre-commit run --all-files
```

> **Tại sao quan trọng với DE?** Hook `check-added-large-files` tự động ngăn bạn lỡ tay commit một file CSV 2 GB — đúng bài học §5.2, nhưng được **tự động hóa** thay vì trông chờ trí nhớ. Trong nhóm thật, pre-commit còn chạy format code (black), kiểm tra lint (ruff), quét secret — giữ repo sạch trước khi code chạm tới review.

---

## 📚 Ánh xạ nguồn

> **Bám sát sách (Cuốn 1):**
> - **§1.1 "Kiến trúc bên trong Linux cho Hệ thống Dữ liệu & ML" (tr.14–38):** toàn bộ phần nền tảng OS — filesystem & quyền, **tiến trình / foreground-background / `kill`**, giám sát tài nguyên (`top`/`htop`/`free`, và bản Python tương đương **`psutil`**), nguyên lý **streaming/buffering** khi xử lý file lớn (Phần 1, 2.1, 4).
> - **§1.2 "Chiến lược Git cho dự án ML" (tr.38–50):** nền tảng Git (3 vùng, add/commit, branch/merge/conflict, remote), và **trọn bộ giới thiệu Git LFS vs DVC (`dvc.yaml`) và pre-commit hooks** — đây là các nội dung sách viết sẵn kèm code (Phần 5, 6).
>
> **Lược bỏ cho phù hợp beginner DE:** phần nặng ML/GPU của §1.1 (multiprocessing nâng cao, giám sát GPU) — không thuộc phạm vi Foundations.
>
> **Bổ sung / hiện đại hóa (ngoài sách):** sách thiên về Python, nên **toàn bộ phần xử lý text trên CSV bằng `cut`/`sort`/`uniq`/`grep`/`awk`/`sed` (Phần 2.4)** và **cảnh báo parse CSV ngây thơ (RFC-4180)** là phần bổ sung của khóa. Phần **cron** (Phần 3.3), `.gitignore` cho dữ liệu (§5.2), và việc thực hành trực tiếp trên dataset thật của khóa cũng là bổ sung để gắn lý thuyết với công việc DE.

---

## Thuật ngữ (EN — VI)

| English | Tiếng Việt / Giải thích |
|---------|--------------------------|
| Filesystem | Hệ thống tập tin — cây thư mục bắt đầu từ gốc `/` |
| Permissions (rwx) | Quyền đọc/ghi/thực thi cho owner/group/others |
| Process / PID | Tiến trình / mã định danh tiến trình |
| Foreground / Background | Chạy chiếm terminal / chạy nền (`&`) |
| stdin / stdout / stderr | Luồng vào / ra chuẩn / ra lỗi |
| Pipe `\|` | Nối đầu ra của lệnh này vào đầu vào lệnh kia |
| Redirection | Chuyển hướng luồng ra/vào file (`> >> <`) |
| Environment variable | Biến môi trường |
| PATH | Danh sách thư mục shell tìm lệnh thực thi |
| Shebang | Dòng `#!/usr/bin/env bash` chỉ định trình thông dịch |
| Cron / crontab | Bộ lập lịch chạy job định kỳ / bảng lịch |
| Streaming | Xử lý dữ liệu theo dòng/khối, không nạp hết vào RAM |
| Buffering | Gom dữ liệu thành khối để đọc/ghi hiệu quả |
| Repository (repo) | Kho chứa code + lịch sử Git |
| Working dir / Staging / Commit | Vùng làm việc / vùng chờ / ảnh chụp đã chốt |
| Branch / Merge | Nhánh phát triển / gộp nhánh |
| Merge conflict | Xung đột khi hai nhánh sửa cùng vùng code |
| Remote / origin | Bản repo trên server / tên mặc định của remote chính |
| `.gitignore` | Danh sách file/thư mục Git bỏ qua |
| Git LFS | Lưu file lớn ngoài Git, chỉ giữ con trỏ trong repo |
| DVC | Data Version Control — version dữ liệu + pipeline |
| Pre-commit hook | Script kiểm tra tự chạy trước khi commit |

---

## Tóm tắt

- **Linux** là môi trường mặc định của hạ tầng dữ liệu: bạn điều hướng filesystem, quản quyền (đặc biệt `600` cho `.env`), và quản tiến trình (chạy nền `&`, `nohup`, `kill`).
- **Pipe + redirection + bộ công cụ text** (`head`, `wc`, `cut`, `sort|uniq`, `grep`, `awk`, `sed`) tạo nên những "mini-pipeline" để khám phá dữ liệu nhanh — nhưng nhớ giới hạn parse CSV ngây thơ và bẫy header của `wc -l`.
- **Bash scripting** (`set -euo pipefail`, biến/`if`/`for`/hàm) tự động hóa việc lặp; **cron** lập lịch chạy định kỳ — luôn dùng đường dẫn tuyệt đối và `>> log 2>&1`.
- **Streaming** là tư duy nền tảng: đừng nạp cả file lớn vào RAM.
- **Git** cho version control: ba vùng (working/staging/repo), feature-branch workflow, đọc & giải quyết merge conflict, đồng bộ qua remote. **Không commit dữ liệu/`.env`** (dùng `.gitignore`); để quản phiên bản dữ liệu có **Git LFS / DVC**; để gác chất lượng có **pre-commit hooks**.

---

## Tự kiểm tra

1. **`orders.csv` có 5001 dòng. Có bao nhiêu *bản ghi* đơn hàng thật, và vì sao?**
   <details><summary>Đáp án</summary>5000. `wc -l` đếm cả dòng header nên phải trừ 1 (hoặc dùng `tail -n +2 ... | wc -l`).</details>

2. **Viết một pipeline shell đếm số khách hàng theo từng `country` trong `customers.csv` (cột 5), sắp giảm dần.**
   <details><summary>Đáp án</summary><code>tail -n +2 customers.csv | cut -d',' -f5 | sort | uniq -c | sort -rn</code></details>

3. **Quyền nào nên đặt cho file `.env` chứa mật khẩu DB, và vì sao?**
   <details><summary>Đáp án</summary><code>chmod 600 .env</code> (rw-------): chỉ owner đọc/ghi, ngăn user khác trên máy đọc được credential.</details>

4. **Khác nhau giữa `>` và `>>` khi ghi log? Nêu một lỗi thực tế.**
   <details><summary>Đáp án</summary><code>></code> ghi đè (xóa nội dung cũ), <code>>></code> nối thêm. Dùng <code>></code> trong vòng lặp log sẽ chỉ còn dòng cuối; cần <code>>></code> để tích lũy.</details>

5. **Vì sao `cut -d','` có thể tách cột sai, và khi nào dataset khóa học vẫn an toàn?**
   <details><summary>Đáp án</summary>Vì dấu phẩy bên trong ô có nháy (RFC-4180) bị hiểu nhầm là ranh giới cột. Dataset khóa học không có dấu phẩy trong ô nên an toàn; ingest thật phải dùng parser CSV đúng chuẩn.</details>

6. **`cut -d',' -f4 orders.csv | sort | uniq -c` cho ra gì, và vì sao phải `sort` trước `uniq`?**
   <details><summary>Đáp án</summary>Số đơn theo từng `order_status` (790 cancelled / 3375 completed / 835 returned, kèm dòng header nếu chưa bỏ). <code>uniq</code> chỉ gộp các dòng giống nhau *kề nhau*, nên cần <code>sort</code> trước.</details>

7. **Merge conflict xảy ra khi nào, và 3 dấu hiệu Git chèn vào file là gì?**
   <details><summary>Đáp án</summary>Khi hai nhánh sửa cùng một vùng/dòng của cùng file. Dấu: <code>&lt;&lt;&lt;&lt;&lt;&lt;&lt;</code>, <code>=======</code>, <code>&gt;&gt;&gt;&gt;&gt;&gt;&gt;</code>. Giải quyết: sửa nội dung, xóa dấu, <code>git add</code> rồi <code>git commit</code>.</details>

8. **Vì sao không nên commit thư mục `output/` (CSV) vào Git, và dùng gì để version dữ liệu thay thế?**
   <details><summary>Đáp án</summary>Git tối ưu cho text nhỏ; file dữ liệu lớn/nhị phân làm repo phình to, clone chậm, diff vô nghĩa. Thay bằng <strong>Git LFS</strong> (file lớn tĩnh) hoặc <strong>DVC</strong> (version dữ liệu + pipeline, lưu thật trên S3/MinIO). Cho <code>output/</code> vào <code>.gitignore</code>.</details>
