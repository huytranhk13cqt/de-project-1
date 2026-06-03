# ⭐ Thiết lập môi trường Tháng 1 — ĐỌC TRƯỚC

Môi trường local của khóa học gồm 3 dịch vụ chạy trong Docker. Bạn **không cần cài Postgres hay MinIO trực tiếp** lên máy — Docker lo hết.

## 0. Yêu cầu

- **Docker** + **Docker Compose** (Docker Desktop trên Win/Mac; `docker` + plugin `compose` trên Linux).
  Kiểm tra: `docker --version` và `docker compose version`.
- **Python 3.10+** (cho Tuần 2 và script sinh dữ liệu).

## 1. Khởi động các dịch vụ

```bash
cd thang-01/docker
cp .env.example .env        # tạo file cấu hình (sửa mật khẩu nếu muốn)
docker compose up -d        # tải image (lần đầu ~vài phút) và khởi động
docker compose ps           # kiểm tra: tất cả phải "running"/"healthy"
```

## 2. Bản đồ cổng & cách truy cập

| Dịch vụ | Vai trò trong khóa học | Truy cập | Đăng nhập |
|---|---|---|---|
| **Postgres** | Data Warehouse | `localhost:5432`, DB `dwh` | `deuser` / `depass` |
| **pgAdmin** | GUI viết SQL (Tuần 3–4) | http://localhost:5050 | `admin@example.com` / `admin` |
| **MinIO Console** | Data Lake (xem file) | http://localhost:9001 | `minioadmin` / `minioadmin` |
| **MinIO API** | Endpoint S3 cho code | `localhost:9000` | (như trên) |

### Kết nối pgAdmin tới Postgres (làm 1 lần)
1. Mở http://localhost:5050, đăng nhập.
2. Chuột phải **Servers → Register → Server**.
3. Tab *General*: Name = `dwh`.
4. Tab *Connection*: Host = `postgres` (tên service, KHÔNG phải `localhost` vì pgAdmin chạy trong cùng mạng Docker), Port = `5432`, Username = `deuser`, Password = `depass`. Lưu.

### Kết nối từ công cụ ngoài (DBeaver, psql, code Python)
Dùng Host = `localhost`, Port = `5432` (vì cổng đã được map ra máy thật).
```bash
# Ví dụ dùng psql (nếu có cài client):
psql -h localhost -p 5432 -U deuser -d dwh    # mật khẩu: depass
```

## 3. Kiểm tra nhanh (smoke test)

```bash
# Postgres trả về version?
docker compose exec postgres psql -U deuser -d dwh -c "SELECT version();"

# MinIO đã tạo bucket chưa? (xem log của container init)
docker compose logs minio-init | tail -n 5
# Kỳ vọng thấy: "✅ Đã tạo các bucket: raw, processed, curated"
```

## 4. Vòng đời thường dùng

```bash
docker compose stop         # tạm dừng (giữ nguyên dữ liệu)
docker compose start        # chạy lại
docker compose down         # xóa container (DỮ LIỆU VẪN CÒN trong volume)
docker compose down -v      # ⚠️ xóa luôn dữ liệu (reset sạch)
docker compose logs -f postgres   # xem log real-time
```

## 5. Nạp dữ liệu mẫu vào warehouse

Sau khi sinh dữ liệu (xem `../datasets/README.md`), bạn sẽ nạp CSV vào Postgres ở Tuần 3. Một cách nhanh để nạp 1 file:
```bash
# Copy file vào container rồi dùng \copy (sẽ hướng dẫn chi tiết trong lab Tuần 3)
docker compose cp ../datasets/output/customers.csv postgres:/tmp/customers.csv
```

## 6. Xử lý sự cố thường gặp

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `port is already allocated` | Cổng 5432/5050/9000 đang bị dùng | Đổi cổng trái trong `docker-compose.yml` (vd `5433:5432`) |
| pgAdmin báo "could not connect" | Dùng `localhost` thay vì `postgres` làm Host | Host phải là `postgres` khi cấu hình *trong* pgAdmin |
| `initdb` script không chạy | DB volume đã tồn tại từ trước | `docker compose down -v` rồi `up` lại (chỉ chạy lần tạo DB đầu) |
| MinIO console trắng trang | Truy cập nhầm cổng 9000 | Console ở **9001**, API ở 9000 |

> 💡 Thư mục `./initdb/` (cùng cấp file compose) chứa các script `.sql` tự chạy khi Postgres được tạo lần đầu. Các lab sẽ hướng dẫn đặt file schema vào đây.
