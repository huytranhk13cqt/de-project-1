# Đặc tả Dự án Flagship — "Production-grade" để gây ấn tượng nhà tuyển dụng

> **Mục tiêu:** biến **Capstone Tháng 3** (`../../thang-03/du-an-capstone/de-bai.md`) thành **MỘT** dự án portfolio đủ "production thinking" để tách bạn khỏi đám đông junior. Không làm 5 project nông — làm **1 cái sâu**, có thật, chạy lại được, và **được nhìn thấy**.
>
> **Ngôn ngữ:** đặc tả này tiếng Việt để bạn hiểu; nhưng **repo, README, blog, commit message của flagship phải bằng tiếng Anh** (nhắm nhà tuyển dụng WA).

## 1. Vì sao 1 flagship, không phải nhiều demo
- Reviewer dành ~5–10 phút cho một portfolio; họ xem **profile README → 4 repo pinned → chất lượng 1 repo**. 2–4 repo chăm kỹ ăn đứt 10+ repo "tutorial clone".
- Junior bị loại nhiều nhất vì: dữ liệu toy, không test, không deploy, không docs/sơ đồ. Flagship của bạn phải **ngược lại tất cả**.

## 2. Bài toán nghiệp vụ (framing cho SME — bắt buộc có)
Đừng mô tả "tôi build pipeline". Hãy mô tả **vấn đề kinh doanh** + **tác động**. Mẫu (chọn 1, viết bằng tiếng Anh trong README):
- *"A retailer's order data lands as messy daily CSVs from 3 systems; analysts spend 4h/day reconciling by hand. This pipeline ingests, validates, models and serves it automatically — refreshed hourly, with data-quality gates."*
- Nêu **quy mô** (vd "~3M order lines, refreshed hourly") và **tác động** ("replaces a 4h manual process", "≈30% less compute via incremental loads").

> 💡 SME tuyển người **giải quyết được vấn đề thật với ít nguồn lực**, không phải người dùng được nhiều buzzword. Một câu chuyện nghiệp vụ rõ ràng > danh sách công cụ.

## 3. Kiến trúc mục tiêu (kế thừa capstone — KHÔNG dựng lại từ đầu)
```
 Nguồn (batch CSV + 1 stream)
        │ ingest
        ▼
 Data Lake MinIO (raw/bronze)  ──Spark──▶  Iceberg lakehouse (silver: clean/dedupe/MERGE)
        │                                          │
        │                                   Spark / dbt
        ▼                                          ▼
 (stream) Kafka → Spark Structured Streaming   Warehouse Postgres (gold: fact + dim)
        │                                          │ dbt tests
        └──────────── Airflow điều phối ───────────┤
                                                   ▼
                              Dashboard (Streamlit/Looker Studio)  +  data-quality gates + lineage
```
Tận dụng nguyên **stack đã kiểm chứng** ở `../../thang-03/docker` (Spark 3.5.8 + Iceberg 1.10.2 + Kafka KRaft + MinIO + Postgres) và `../../thang-03/dbt-ecommerce`.

## 4. Yêu cầu "production-grade" (đây là phần tách bạn khỏi junior khác)
Xem `productionize-checklist.md` để có checklist tick-được. Tối thiểu flagship PHẢI có:
- **Dữ liệu thật/bẩn** (API sống hoặc dữ liệu có null/late/schema-drift) — KHÔNG phải Titanic/NYC-taxi/CSV sạch.
- **Idempotency** — chạy lại không nhân đôi (MERGE/upsert, overwrite+truncate, partition theo ngày).
- **Tests** — unit (transform) + data tests (dbt `not_null/unique/relationships/accepted_values`). 0 test = "tư duy junior".
- **CI/CD** — GitHub Actions chạy lint + test mỗi PR.
- **IaC/Docker** — `docker compose up` dựng lại được trên máy sạch.
- **Observability** — structured logging + row-count checks + 1 alert (Slack webhook là đủ).
- **Cost-awareness** — incremental thay vì full recompute; nêu rõ lựa chọn rẻ hơn (đặc biệt hợp khẩu vị SME).
- **Sơ đồ kiến trúc** (Mermaid, render thẳng trên GitHub) + **README tiếng Anh** (xem `README-template-EN.md`).
- **Demo public** — link sống (Streamlit Community Cloud / Looker Studio) ăn đứt ảnh chụp.

## 5. Tiêu chí "portfolio-ready" (tự chấm)
- [ ] Mở repo, **trong 5 giây** thấy sơ đồ kiến trúc + bài toán nghiệp vụ.
- [ ] `git clone` + `docker compose up` + 1 lệnh → pipeline chạy được trên máy sạch.
- [ ] Có `/tests` với ≥ ~20 test ý nghĩa, CI xanh.
- [ ] Có 1 **bài viết "How I built X"** (tiếng Anh) + link demo sống.
- [ ] README nêu **số liệu** (rows, tần suất, % tiết kiệm) và **tradeoff** ("batch vì rẻ, không cần real-time").
- [ ] Commit history sạch, message có nghĩa (không `update`/`fix` chung chung).

## 6. Nộp gì / để ở đâu
- Repo riêng (public) cho flagship, **pin** trên GitHub profile. (KHÁC với repo khóa học của bạn.)
- 4 repo pinned đề xuất: (1) flagship end-to-end, (2) repo phụ (lifecycle khác, vd streaming), (3) repo tooling nhỏ, (4) đóng góp OSS.

## 7. Đừng (anti-patterns)
- ❌ Dữ liệu sạch/toy; ❌ không deploy/không CI; ❌ không sơ đồ/không docs; ❌ liệt kê kỹ năng không chứng minh được; ❌ 20 repo nông; ❌ README tiếng Việt cho nhà tuyển dụng WA.

> Bước kế tiếp: theo `productionize-checklist.md` (xếp theo ROI) để nâng capstone lên chuẩn này, và dùng `README-template-EN.md` cho repo.
