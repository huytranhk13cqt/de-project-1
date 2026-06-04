# Khóa học Data Engineer: Beginner → Junior trong 3 tháng

> Giáo trình thực hành, thiết kế dựa trên 2 nguồn:
> - **Cuốn 1** — *SGK Hệ Thống AI & Kỹ Thuật Dữ Liệu Nâng Cao* (khung chương trình + nền tảng Linux/Git)
> - **Cuốn 2** — *Giáo trình Big Data v3* (nội dung Big Data + lab PySpark)
>
> Đối chiếu và bổ sung theo yêu cầu thị trường junior DE 2025–2026. Xem báo cáo thiết kế đầy đủ tại `../research/2026-06-04_khoa-hoc-data-engineer-3-thang_research.md`.

---

## 1. Khóa học này dành cho ai

- **Đối tượng:** người mới bắt đầu với Data Engineering, **đã biết lập trình cơ bản** (viết được Python đơn giản, từng nhìn thấy SQL). KHÔNG yêu cầu kinh nghiệm đi làm.
- **Mục tiêu đầu ra:** đạt mức **Junior Data Engineer** — tự xây được pipeline batch end-to-end (ingest → transform → warehouse → orchestrate → dashboard), hiểu kiến trúc Big Data, và có 2–3 dự án portfolio.
- **Cường độ:** **full-time ~20–25 giờ/tuần × 12 tuần ≈ 250–300 giờ** (track *intensive*).

> ⚠️ Nếu bạn học part-time (~8–10h/tuần), 3 tháng chỉ đủ phủ Tháng 1–2; hãy đặt mục tiêu junior-ready ở ~5–6 tháng.

---

## 2. Bản đồ toàn khóa (12 tuần)

| Tháng | Tuần | Chủ đề | Nguồn chính |
|---|---|---|---|
| **1 — Nền tảng** | 1 | Linux + Git cho DE | Cuốn 1 §1.1–1.2 |
| | 2 | Python cho Data Engineering | Cuốn 1 §1.3 + bổ sung |
| | 3 | **SQL từ con số 0** | 🔴 Bổ sung hoàn toàn |
| | 4 | Data Modeling & Warehousing | Cuốn 1 §2.1–2.2 + Cuốn 2 Ch6 |
| **2 — Xử lý & Pipeline** | 5 | Spark foundations | Cuốn 2 Ch3 |
| | 6 | Spark cho DE | Cuốn 2 Ch3 |
| | 7 | ETL/ELT pipeline | Cuốn 2 Ch4 |
| | 8 | **Orchestration với Airflow** | 🔴 Bổ sung (sách dạy DolphinScheduler) |
| **3 — Kiến trúc & Capstone** | 9 | Kiến trúc Big Data | Cuốn 2 Ch2 |
| | 10 | Streaming (Kafka/Spark/Flink) | Cuốn 2 Ch3–4 |
| | 11 | **Cloud + Docker thực hành** | 🔴 Bổ sung |
| | 12 | Data Quality/Governance + **dbt** | Cuốn 2 Ch7 + bổ sung |

**Cắt khỏi khóa (ngoài phạm vi junior DE):** ML/MLOps/LLM (Cuốn 1 Level 3–8). Hadoop/MapReduce chỉ dạy lướt như lịch sử. → Xem mục "Lộ trình tiếp theo" ở cuối.

> 📦 **Repo này chứa ĐẦY ĐỦ cả 3 THÁNG (khóa học hoàn chỉnh).**
> - Tháng 1 (Nền tảng — Linux/Git/Python/SQL/Modeling): xem mục 3 bên dưới.
> - Tháng 2 (Spark → ETL → Airflow): xem **`thang-02/README.md`** — cụm Spark + MinIO + Postgres + Astro/Airflow.
> - Tháng 3 (Iceberg Lakehouse → Streaming Kafka/Flink → Azure Databricks → dbt/Governance → Capstone): xem **`thang-03/README.md`**.
> - **Mở rộng — Tháng 4–6 (Sẵn sàng đi làm / Get-hired):** Flagship project kit + Interview prep kit (SQL drills đã verify, system design, modeling/SCD, behavioral STAR). Nhắm SME Tây Úc, artifact tiếng Anh. Xem **`thang-04-06-san-sang-di-lam/README.md`**. (Dựa trên báo cáo `../research/2026-06-04_lo-trinh-3-thang-tiep-theo-junior-de_research.md`.)
> - 3 dự án portfolio: Dự án 1 (mini-warehouse), Dự án 2 (Spark+Airflow), Capstone (end-to-end).
> - Hạ tầng local của cả 3 tháng đã được **kiểm chứng chạy thật** (trừ phần cloud Azure ở Tuần 11 — cloud có phí, không chạy tại máy biên soạn).

---

## 3. Tháng 1 — Nền tảng & Kỹ năng dữ liệu cốt lõi (chi tiết)

Mục tiêu tháng: đưa bạn từ "biết lập trình cơ bản" lên "thao tác dữ liệu thành thạo bằng shell, Python, và SQL, và biết thiết kế mô hình dữ liệu" — chính là điểm xuất phát mà các tháng sau giả định.

```
thang-01/
├── docker/                    # Môi trường local: Postgres + MinIO + pgAdmin
│   ├── docker-compose.yml
│   ├── .env.example
│   └── README-setup.md        # ⭐ ĐỌC FILE NÀY TRƯỚC KHI BẮT ĐẦU
├── datasets/                  # Bộ dữ liệu e-commerce xuyên suốt tháng
│   ├── generate_data.py       # Script sinh dữ liệu (seeded, tái lập được)
│   ├── requirements.txt
│   └── README.md              # Mô tả schema dữ liệu
├── tuan-01-linux-git/
│   ├── giao-an.md             # Bài giảng
│   └── lab.md                 # Thực hành
├── tuan-02-python-de/
│   ├── giao-an.md
│   └── lab.md
├── tuan-03-sql/
│   ├── giao-an.md
│   └── lab.md
├── tuan-04-data-modeling/
│   ├── giao-an.md
│   └── lab.md
└── du-an-01/
    └── de-bai.md              # Đề bài + rubric chấm điểm Dự án 1
```

### Lịch học gợi ý (mỗi tuần ~20–25h)

| Tuần | Học lý thuyết (giáo án) | Thực hành (lab) | Cuối tuần |
|---|---|---|---|
| 1 | ~8h | ~12h | 6 bài tập Linux/Git |
| 2 | ~8h | ~14h | Module Python sạch |
| 3 | ~6h | ~16h | 30+ truy vấn SQL |
| 4 | ~8h | ~10h | **Bắt đầu Dự án 1** |

---

## 4. Bắt đầu thế nào (Quickstart)

1. **Tuần 1 (Linux/Git)** chạy trực tiếp trên máy Linux của bạn — chỉ cần shell + git.
2. **Tuần 2 (Python)** dùng virtualenv:
   ```bash
   python3 -m venv .venv && source .venv/bin/activate
   pip install -r thang-01/datasets/requirements.txt
   ```
3. **Tuần 3–4 + Dự án 1** cần các dịch vụ Docker (Postgres/MinIO):
   ```bash
   cd thang-01/docker
   cp .env.example .env        # rồi sửa mật khẩu nếu muốn
   docker compose up -d
   ```
   Xem chi tiết trong `thang-01/docker/README-setup.md`.
4. **Sinh dữ liệu** (làm 1 lần, trước Tuần 3):
   ```bash
   cd thang-01/datasets
   python generate_data.py      # tạo các file CSV trong ./output/
   ```

---

## 5. Quy ước & triết lý thiết kế

- **Local-first:** mọi thứ chạy bằng Docker trên máy bạn (Postgres = warehouse, MinIO = data lake). Kiến thức chuyển thẳng sang cloud (AWS S3↔MinIO, Redshift/BigQuery↔Postgres) ở Tháng 3.
- **Spark-first, Airflow-first:** chúng ta học công cụ *chuẩn thị trường*. Sách nguồn dạy DolphinScheduler và nặng Hadoop/MapReduce — ta dùng *khái niệm* từ sách nhưng *công cụ* hiện đại (xem ghi chú "📚 Ánh xạ nguồn" trong mỗi giáo án).
- **Một dataset xuyên suốt:** bộ e-commerce (`customers / products / orders / order_items`) dùng lại từ Tuần 3 đến Dự án 1.
- **Học bằng tay:** mỗi tuần có lab thực hành bắt buộc; lý thuyết chỉ để phục vụ thực hành.
- **Ngôn ngữ:** giảng bằng tiếng Việt, giữ nguyên thuật ngữ tiếng Anh chuẩn ngành (pipeline, schema, partition...).

---

## 6. Lộ trình tiếp theo (sau khi thành junior)

Sau 3 tháng, để tiến xa hơn (theo taxonomy Cuốn 1): **Level 2** Data Analysis nâng cao → **Level 3–4** Machine Learning & ML Engineering → **Level 5** MLOps → **Level 6** LLM & GenAI. Đây là lộ trình ~9–12 tháng của Cuốn 1 và nằm ngoài phạm vi khóa junior DE này.
