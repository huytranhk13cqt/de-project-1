# Behavioral Interview — STAR story bank (tiếng Anh)

> Vòng behavioral ("tell me about a time…") junior thường bị xem nhẹ nhưng **quyết định rất nhiều**, đặc biệt ở **SME** (họ thuê người *tự chủ, giao tiếp được, học nhanh* vì team nhỏ). Dùng **STAR**: Situation → Task → Action → Result.
>
> Các story dưới đây **viết bằng tiếng Anh** (bạn sẽ kể bằng tiếng Anh ở WA), **rút từ chính hành trình khóa học + capstone của bạn** — hợp lệ và thuyết phục dù bạn chưa đi làm: dự án cá nhân end-to-end *là* kinh nghiệm. Chỉnh số liệu/chi tiết cho khớp dự án thật của bạn.

## Cách dùng
- Mỗi câu hỏi behavioral map về 1–2 story. Học **ý chính**, đừng học vẹt từng chữ.
- Luôn **đóng bằng Result có số** ("processed ~3M rows", "10/10 dbt tests", "cut a 4h manual step").
- SME thích nghe **ownership + pragmatism + learning fast**. Tránh khoe quy mô.

---

### ⭐ Story 1 — Built an end-to-end pipeline (ownership)
- **S:** "I wanted a portfolio project that proves I can own a pipeline end-to-end, not just write isolated scripts."
- **T:** "Build a production-style e-commerce data platform: ingest → lakehouse → warehouse → dashboard, on a small budget."
- **A:** "I designed a medallion architecture: Spark cleans raw CSVs into an Iceberg silver layer with MERGE upserts; dbt builds a tested star schema in Postgres; Airflow orchestrates it daily with retries and data-quality gates; everything runs locally via Docker so it's reproducible."
- **R:** "It processes ~3M order lines, with ~15 automated tests gating every load, and a dashboard refreshed daily. The whole thing spins up with one `docker compose up`."

### ⭐ Story 2 — Debugged a tricky failure (problem-solving)
- **S:** "While building the streaming part, my Spark job kept hanging with no clear error."
- **T:** "Get Kafka → Spark Structured Streaming working reliably."
- **A:** "I isolated the layer — Kafka was fine (console consumer worked), so it was the Spark side. I found the executors couldn't connect back to the driver because of how the containers were networked, and the checkpoint was on object storage where renames aren't atomic. I moved checkpoints to a local volume and fixed the driver host config."
- **R:** "The job ran cleanly and recovered correctly after restarts. The lesson: with streaming, isolate layer-by-layer and never assume the obvious component is the culprit."

### ⭐ Story 3 — Made a cost/design tradeoff (pragmatism — SME loves this)
- **S:** "I was tempted to make everything real-time streaming because it sounded impressive."
- **T:** "Decide batch vs streaming for the sales pipeline."
- **A:** "I asked what freshness actually mattered. Dashboards only needed daily data, so I chose a daily batch — far cheaper and simpler to operate — and kept streaming only as an optional path for a genuinely real-time use case."
- **R:** "I avoided over-engineering: a simple batch that one person can run and maintain, instead of a streaming system needing constant babysitting. I now default to the simplest thing that meets the requirement."

### ⭐ Story 4 — Learned a new tool fast (learning agility)
- **S:** "My course taught DolphinScheduler, but the market standard — and what I wanted on my CV — is Airflow."
- **T:** "Re-do my orchestration in Airflow without a course to hand-hold me."
- **A:** "I read the official docs, set up an Airflow project, and rebuilt my DAG with the TaskFlow API, retries, and a SQL data-quality check. I hit a networking issue connecting Airflow to my Spark cluster and worked through it from the docs."
- **R:** "I got the DAG running end-to-end and now understand orchestration concepts well enough to pick up any scheduler. I'm comfortable learning tools independently from docs."

### ⭐ Story 5 — Caught/fixed a data-quality issue (attention to detail)
- **S:** "An aggregate in my warehouse looked wrong — revenue was higher than expected."
- **T:** "Find and fix the discrepancy."
- **A:** "I traced it layer by layer and found I was summing gross instead of net (not applying the discount), and cancelled orders weren't filtered out. I added dbt tests — `not_null`, `unique`, `accepted_values` on order status — so it can't regress."
- **R:** "Numbers reconciled exactly to my self-check total, and the tests now gate every run. I learned to encode every bug I find as a test."

### ⭐ Story 6 — Tự học/định hướng nghề (self-direction)
- **S:** "Coming from no industry experience, I had to figure out what actually gets a junior DE hired."
- **T:** "Prioritize my time over three months."
- **A:** "I researched the market and realized the bottleneck was *proof*, not more knowledge — so I focused on making one flagship project production-grade, writing about it, and practising the real interview rounds, instead of collecting more tutorials."
- **R:** "I built a portfolio-ready project with a write-up and a clear interview narrative, and I can explain my design decisions and tradeoffs — which is what the role actually needs."

---

## Câu hỏi behavioral hay gặp → story nào
| Câu hỏi (EN) | Dùng story |
|---|---|
| "Tell me about a project you're proud of." | 1 |
| "Tell me about a hard bug / technical challenge." | 2 |
| "A time you made a tradeoff / kept something simple." | 3 |
| "How do you learn new technologies?" | 4 |
| "A time you caught a mistake / ensured quality." | 5 |
| "Why data engineering? / How did you prepare?" | 6 |
| "A time you worked independently / took ownership." | 1, 4, 6 |
| "What's your biggest weakness?" | (xem dưới) |

## Vài câu "khó" + hướng trả lời (EN)
- **"You have no industry experience — why hire you?"** → *"True, but I've built and operated a full pipeline end-to-end — ingestion, lakehouse, tested models, orchestration, data-quality gates — and I can walk you through every design decision. I'm productive from day one on the fundamentals and I learn tools fast from docs."*
- **"Biggest weakness?"** → chọn cái thật + đang cải thiện: *"I haven't worked at large scale in production yet, so I'm deliberately practising operational thinking — monitoring, idempotency, recovery — in my projects so I'm ready for real on-call situations."* (tránh "tôi quá cầu toàn").
- **"Why our (small) company?"** → SME-tuned: *"I want to own things end-to-end and see real impact, which is hard at a huge company where roles are narrow. A small team is where I'd learn fastest and contribute across the whole stack."*

## Tip riêng cho SME Tây Úc
- Nhấn **ownership + communication + học nhanh + chi phí** (team nhỏ, không có chuyên gia mỗi mảng).
- Kể chuyện gọn (STAR ~2 phút), có **số liệu**, đóng bằng **bài học rút ra**.
- Chuẩn bị 2–3 câu hỏi ngược thông minh ("What does the data stack look like today? What would success in the first 6 months look like?") — thể hiện sự quan tâm thật.
- Tự tin với việc "dự án cá nhân = kinh nghiệm": với junior, một dự án end-to-end *được vận hành thật* là bằng chứng năng lực hợp lệ.
