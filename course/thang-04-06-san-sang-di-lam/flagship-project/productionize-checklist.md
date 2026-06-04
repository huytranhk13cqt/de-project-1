# Checklist: biến Capstone → Flagship "production-grade"

> Xếp theo **ROI** (làm từ trên xuống — 3 mục đầu rẻ nhất, tác động lớn nhất). Mỗi mục có **"Đạt khi…"** + **cách kiểm chứng** trên stack đã có (`../../thang-03/docker`). Tick dần.

## Tầng 1 — Rẻ nhất, payoff cao nhất (làm trước)
- [ ] **README + sơ đồ kiến trúc + bài toán nghiệp vụ** (tiếng Anh)
  - *Đạt khi:* mở repo thấy sơ đồ (Mermaid) + 1 đoạn "problem → impact → scale" trong **5 giây**. Dùng `README-template-EN.md`.
  - *Kiểm chứng:* mở trên GitHub, Mermaid render được; nhờ 1 người lạ đọc 30s và thuật lại hệ thống làm gì.
- [ ] **Dữ liệu thật/bẩn** (không toy)
  - *Đạt khi:* nguồn có null/late-arriving/schema-drift, hoặc 1 API sống (OpenSky, transit, crypto…). Có thể giữ e-commerce nhưng **bơm nhiễu** (null, trùng, ngày sai) để xử lý thật.
  - *Kiểm chứng:* `SELECT count(*) FROM ... WHERE col IS NULL` ra > 0; pipeline vẫn chạy đúng.
- [ ] **Idempotency**
  - *Đạt khi:* chạy pipeline **2 lần liên tiếp** → số dòng gold KHÔNG đổi.
  - *Kiểm chứng:* trigger 2 lần, `SELECT count(*)` bằng nhau (đã làm ở Capstone — MERGE/overwrite+truncate, partition theo ngày).

## Tầng 2 — Tách bạn khỏi junior "tutorial"
- [ ] **Tests: unit + data**
  - *Đạt khi:* có `/tests` (unit cho hàm transform) + dbt tests (`not_null/unique/relationships/accepted_values`) ≥ ~20 test ý nghĩa.
  - *Kiểm chứng:* `cd dbt-ecommerce && dbt test` → PASS (đã verify mẫu 10/10 ở Tháng 3); thêm pytest cho transform Python.
- [ ] **Demo public** (link sống)
  - *Đạt khi:* có URL ai cũng bấm được (Streamlit Community Cloud / Looker Studio) hiển thị 1 biểu đồ từ bảng gold.
  - *Kiểm chứng:* mở link ở chế độ ẩn danh, thấy dashboard load.
- [ ] **CI/CD (GitHub Actions)**
  - *Đạt khi:* mỗi PR chạy lint (ruff/black) + unit test + (lý tưởng) `dbt build`/DAG-parse; badge xanh trên README.
  - *Kiểm chứng:* mở 1 PR thử, thấy workflow chạy + xanh.

## Tầng 3 — Hoàn thiện "đáng tin cậy ở prod"
- [ ] **Docker + IaC**
  - *Đạt khi:* `docker compose up` dựng lại toàn bộ trên máy sạch; (tùy chọn) Terraform cho 1 tài nguyên cloud.
  - *Kiểm chứng:* clone repo ở thư mục mới → `docker compose up -d` → pipeline chạy (tái dùng compose Tháng 3).
- [ ] **Observability**
  - *Đạt khi:* structured logging (JSON), row-count check trước/sau mỗi tầng, 1 alert khi fail (Slack webhook).
  - *Kiểm chứng:* cố tình làm fail 1 task → thấy log rõ + alert bắn.
- [ ] **Cost-awareness (ghi rõ trong README)**
  - *Đạt khi:* dùng incremental thay vì full recompute; Parquet/Iceberg thay vì CSV; nêu lựa chọn rẻ ("batch 20' tốn $X thắng streaming $Y").
  - *Kiểm chứng:* README có 1 đoạn "Cost & tradeoffs".

## Tầng 4 — Visibility (BẮT BUỘC cho "được tuyển", không chỉ "có project")
- [ ] **Bài viết "How I built X"** (tiếng Anh, dev.to/Medium/LinkedIn) — kiến trúc + quyết định + "what I'd do differently".
- [ ] **GitHub profile README** + **pin 4 repo**; **LinkedIn** project-centric.
- [ ] (Tùy chọn, cộng điểm) **video walkthrough 3–5'** (Loom) đi qua sơ đồ + 1 lần chạy thật.

## Cách dùng checklist này
1. Tháng 4: xong **Tầng 1 + 2** (đây là phần biến "chạy được" → "portfolio-grade").
2. Tháng 5: **Tầng 3 + 4** (deploy, CI, và **visibility** — phần khiến project *được nhìn thấy*).
3. Tháng 6: dùng flagship làm **câu chuyện phỏng vấn** (xem `../interview-prep/`), nói bằng ngôn ngữ production + số liệu.

> Nhắc lại trọng tâm: nút thắt là *ship + show + apply*, không phải học thêm. Một flagship hoàn chỉnh + bài blog + được pin > mười repo nông.
