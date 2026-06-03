# Thư mục khởi tạo Postgres

Mọi file `*.sql` hoặc `*.sh` đặt trong thư mục này sẽ được Postgres **tự động chạy MỘT LẦN** khi container tạo database lần đầu (theo thứ tự tên file).

- **Tuần 3 (SQL):** bạn sẽ đặt `01_schema_raw.sql` (tạo 4 bảng thô) vào đây.
- **Tuần 4 (Modeling):** bạn sẽ đặt `02_schema_star.sql` (tạo star schema) vào đây.

> Lưu ý: script chỉ chạy khi DB **chưa tồn tại**. Nếu đã `docker compose up` trước đó, hãy `docker compose down -v` để xóa volume rồi `up` lại, HOẶC chạy file SQL thủ công qua pgAdmin / psql (cách này lab sẽ hướng dẫn).
