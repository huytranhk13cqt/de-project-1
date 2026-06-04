# Template README (tiếng Anh) cho repo Flagship

> Copy phần trong khối `===== README.md =====` vào `README.md` của repo flagship, điền `<...>`. **Viết bằng tiếng Anh** (nhà tuyển dụng WA). Phần tiếng Việt ngoài khối là ghi chú cho bạn.

**Nguyên tắc "5 giây":** reviewer phải hiểu hệ thống làm gì trong 5 giây → **sơ đồ + bài toán lên đầu**. Dùng Mermaid (render thẳng trên GitHub).

---
```markdown
# <Project Name> — <one-line: e.g. "Hourly e-commerce lakehouse: messy CSV → tested marts → dashboard">

<1–2 sentences: the BUSINESS problem and the IMPACT. Lead with why, not tools.>
> Example: "Three source systems drop messy daily CSVs; analysts spent ~4h/day reconciling them.
> This pipeline ingests, validates, models and serves the data automatically — refreshed hourly,
> with data-quality gates that stop bad data before it reaches reporting. ~3M order lines/run."

## Architecture
```mermaid
flowchart LR
    SRC[Sources: batch CSV + stream] -->|ingest| LAKE[(MinIO raw / bronze)]
    LAKE -->|Spark clean+MERGE| ICE[(Iceberg silver)]
    KAFKA[Kafka] -->|Spark Structured Streaming| ICE
    ICE -->|dbt models + tests| DWH[(Postgres gold: fact + dim)]
    DWH --> DASH[Dashboard / Looker Studio]
    AF[Airflow] -. orchestrates .-> LAKE & ICE & DWH
    DQ[Data-quality gates] -. block bad data .-> DWH
```

## Stack & why
| Layer | Tool | Why (esp. for a small team / cost) |
|---|---|---|
| Lake / table format | MinIO + Apache Iceberg | ACID, time-travel, MERGE upserts; open format, no lock-in |
| Processing | Apache Spark (PySpark) | Scales the same code from laptop to cluster |
| Streaming | Kafka + Spark Structured Streaming | One engine for batch + stream → less to operate |
| Transform / tests | dbt | Versioned, tested, self-documenting SQL |
| Orchestration | Apache Airflow | Industry-standard scheduling, retries, backfills |
| Warehouse | PostgreSQL | Cheap, ubiquitous, great for a serving layer |

## How to run (reproducible)
```bash
git clone <repo> && cd <repo>
cp .env.example .env
docker compose up -d        # Postgres + MinIO + Spark (+ Kafka)
make pipeline               # or: the documented run command
```
Open the dashboard at <link>. Run tests with `make test` (`dbt test` + `pytest`).

## Results / impact
- Processes **<N>** rows per run, refreshed **<hourly/daily>**.
- Replaces a **<~4h manual>** reconciliation step.
- **<~30%>** less compute via incremental loads (vs full recompute).
- **<NN>** automated data-quality tests gate every load.

## Data quality & idempotency
- Idempotent: re-running a load never duplicates rows (MERGE / overwrite+truncate, date-partitioned).
- Quality gates: `not_null` / `unique` / `relationships` / range checks fail the run before bad data lands.

## Cost & tradeoffs
- Chose **batch (hourly)** over streaming for most tables: a ~20-min batch costs ~$X vs a streaming job at ~$Y/day needing on-call. Streaming only where freshness truly matters.
- <other tradeoff: e.g. Iceberg vs plain Parquet; Postgres vs cloud DWH>

## What I'd do next
- <e.g. add CDC, move serving to BigQuery, add alerting/SLA, Great Expectations suite>

## Tech notes
- CI: GitHub Actions runs lint + unit tests + dbt build on every PR.
- Write-up: <link to "How I built X" blog post>.  Demo: <live link>.
```
---

## Checklist điền template (tự rà)
- [ ] Dòng đầu nêu **bài toán + tác động**, không phải "I built a pipeline".
- [ ] Sơ đồ Mermaid render được trên GitHub (mở repo kiểm tra).
- [ ] Bảng "Stack & why" giải thích **vì sao** (đặc biệt góc *chi phí/ít nguồn lực* — hợp SME).
- [ ] "How to run" chạy được trên máy sạch (`git clone` → `docker compose up`).
- [ ] "Results/impact" có **số liệu thật** (rows, tần suất, %); không bịa — neo vào số đã verify của bạn.
- [ ] Có link **blog** + **demo sống**.
- [ ] Toàn bộ **tiếng Anh**.

> Mẹo: phần "Cost & tradeoffs" và "What I'd do next" là thứ phỏng vấn rất thích hỏi — viết sẵn ở README để bạn có câu trả lời mạch lạc (xem `../interview-prep/system-design.md`).
