# Tháng 4–6 — Sẵn sàng đi làm (Get-hired Junior DE)

> Đây **không phải** tháng học kiến thức mới — mà là pha **biến năng lực thành bằng chứng được nhà tuyển dụng nhìn thấy**, và **luyện đúng các vòng phỏng vấn**. Dựa trên báo cáo `research/2026-06-04_lo-trinh-3-thang-tiep-theo-junior-de_research.md`.

## Vì sao pha này (đọc trước)
Sau khóa 3 tháng, điểm yếu lớn nhất để *được tuyển junior* thường **không phải thiếu kiến thức** mà là **(a) thiếu bằng chứng production-grade và (b) bằng chứng đó chưa được ai thấy**. Vì vậy đòn bẩy cao nhất là:
1. **Đào sâu 1 project flagship** (productionize capstone) — `flagship-project/`
2. **Luyện đúng các vòng phỏng vấn DE** — `interview-prep/`

> Dữ liệu thị trường: đơn "lạnh" ~2–3% ra phỏng vấn vs ~15–20% nếu có referral; ~5–10% ứng viên entry nộp *bất kỳ* portfolio nào → làm tốt **1 project** đã đủ nổi bật. "Project converts, cert screens."

## Lăng kính của pha này
- **Thị trường mục tiêu:** Tây Úc (Perth), **công ty SME** (không nhắm big-tech). SME đề cao *end-to-end ownership*, *dữ liệu thật*, *tư duy nghiệp vụ & chi phí*, *làm được nhiều vai* — **giảm nhẹ** LeetCode/DSA hàn lâm và system-design quy mô FAANG.
- **Ngôn ngữ:** phần *hướng dẫn/giải thích* bằng **tiếng Việt**; nhưng **mọi thứ đưa cho nhà tuyển dụng** (README dự án, blog, câu trả lời phỏng vấn, STAR) viết bằng **tiếng Anh** — vì phỏng vấn/portfolio ở WA bằng tiếng Anh. Mỗi file ghi rõ phần nào tiếng Anh.

## Cấu trúc
```
thang-04-06-san-sang-di-lam/
├── README.md                     # file này
├── flagship-project/
│   ├── spec.md                   # đặc tả dự án flagship (nâng cấp capstone Tháng 3)
│   ├── productionize-checklist.md# checklist tick-được: biến pipeline → portfolio-grade
│   └── README-template-EN.md     # template README tiếng Anh (cho repo flagship của bạn)
└── interview-prep/
    ├── README.md                 # cách dùng kit + lịch ôn
    ├── sql-drills.md             # bộ đề SQL phỏng vấn (chạy trên dữ liệu e-commerce của khóa) ✅ đã verify
    ├── system-design.md          # khung trả lời DE system design + ví dụ từ capstone
    ├── data-modeling-scd.md      # Q&A data modeling / SCD
    └── behavioral-star.md        # ngân hàng STAR (tiếng Anh) + câu hỏi behavioral
```

## Lộ trình 12 tuần (tóm tắt — chi tiết ở báo cáo lộ trình, Mục 6)
| Tháng | Trọng tâm | Dùng thư mục |
|---|---|---|
| **4** | Hoàn thành khóa Ở CHUẨN flagship (README+sơ đồ+dữ liệu thật+idempotency+tests+demo) + luyện SQL hằng ngày | `flagship-project/`, `interview-prep/sql-drills.md` |
| **5** | Chứng chỉ Databricks DE Associate + polish GitHub/LinkedIn + blog "how I built X" + **bắt đầu nộp đơn/xin referral** | `flagship-project/README-template-EN.md` |
| **6** | Mock interview (SQL + system design + behavioral) + **dồn lực networking + nộp đơn** | toàn bộ `interview-prep/` |

> Phân bổ tuần gợi ý: ~50% build/polish flagship · 20% luyện phỏng vấn · 20% visibility+nộp đơn · 10% chứng chỉ. **Đo bằng output** (commit flagship, bài blog, người kết nối, đơn nộp, vòng phỏng vấn) — KHÔNG đo bằng giờ học.

## Phạm vi bản này & phase sau
- **Bản này (đã build):** `flagship-project/` + `interview-prep/` — 2 mảng cốt lõi.
- **Phase sau (chưa build, nói khi cần):** Job-search kit (CV tiếng Anh cho WA SME, LinkedIn, portfolio site, networking/referral playbook, application tracker), kế hoạch chứng chỉ chi tiết, tracker KPI 12 tuần. Track *tuần-theo-tuần đầy đủ* (Tuần 13–24) cũng có thể bổ sung sau.

## Liên hệ phần trước
Flagship **nâng cấp trực tiếp Capstone Tháng 3** (`../thang-03/du-an-capstone/de-bai.md`) trên đúng stack đã kiểm chứng (Spark/Iceberg/Kafka/dbt/Airflow/Postgres/MinIO). Bộ SQL drills chạy trên **dữ liệu e-commerce của khóa** (Tháng 1).
