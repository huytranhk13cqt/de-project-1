# DE System Design — khung trả lời + ví dụ (cho phỏng vấn junior)

> Vòng "system design" của DE **khác SWE**: họ hỏi về **luồng dữ liệu** (batch vs stream, idempotency, data quality, modeling, chi phí), KHÔNG phải kiến trúc ứng dụng/QPS/load-balancer. Junior không cần thiết kế hệ thống tỉ-record — cần cho thấy **tư duy có hệ thống + thực dụng**.
>
> Phần khung/giải thích bằng tiếng Việt; **các câu nói mẫu để bạn dùng khi phỏng vấn viết bằng tiếng Anh** (vì bạn sẽ trả lời bằng tiếng Anh ở WA).

## Khung 9 bước (đi tuần tự, nói to từng bước)
1. **Clarify requirements** — hỏi trước khi vẽ. *"What's the data volume and how fresh does it need to be? Who consumes the output — dashboards, ML, ad-hoc? What's the budget/team size?"*
2. **Batch-first (mặc định)** — chọn batch trừ khi có lý do real-time rõ ràng. *"I'd default to a scheduled batch — a 20-minute hourly batch costs ~$5 and needs no on-call, versus a streaming job at ~$500/month that someone has to babysit. I'd only stream the parts where minutes-of-freshness changes a decision."* ← **câu này gây ấn tượng mạnh, đặc biệt với SME.**
3. **Ingestion** — nguồn → landing (object storage / raw). Nói về nguồn bẩn: *"I'd land raw immutably first (bronze), so I can always reprocess."*
4. **Storage & layers (medallion)** — bronze (raw) → silver (clean/dedupe/conform) → gold (business marts). *"Each layer is reproducible from the one before."*
5. **Modeling** — gold theo **dimensional** (fact + dim), grain rõ ràng. (Xem `data-modeling-scd.md`.)
6. **Idempotency & reprocessing** — *"Every step is idempotent — re-running never duplicates. I use MERGE/upsert keyed on a business key, or overwrite a date-partition."* ← interviewer **luôn** thăm dò điểm này.
7. **Orchestration** — Airflow DAG: dependencies, retries, `catchup=False`, alerts. *"Scheduling + retries + backfills, with a DQ gate as a task."*
8. **Data quality & recovery** — checks là **cổng chặn** (not_null/unique/range/freshness); fail thì dừng, alert. *"Bad data should fail loudly before it reaches reporting."*
9. **Cost & tradeoffs (chốt hạ)** — nêu rõ đánh đổi: batch vs stream, Parquet/Iceberg vs CSV, incremental vs full. *"For this scale I'd avoid a cloud warehouse and use Postgres + Iceberg on object storage to keep cost near zero."*

> Quy tắc vàng: **luôn nói tradeoff + chi phí**. Junior chỉ liệt kê công cụ; người được tuyển giải thích *vì sao chọn* và *đánh đổi gì*.

## Ví dụ 1 — "Design a daily sales analytics pipeline for a retailer" (dùng chính capstone của bạn)
**Khung trả lời (EN, rút gọn):**
> *"Clarifying: ~millions of order lines/day from a few source systems, consumers are BI dashboards, freshness daily is fine, small team. So I'd go **batch, daily**.
> **Ingest** raw CSV/exports into object storage (bronze, immutable). **Spark** cleans + dedupes into an **Iceberg silver** table — MERGE on a business key so it's idempotent and handles late-arriving rows. **dbt** builds the **gold** star schema (fact_sales at order-line grain + dim_customer/product/date) in Postgres, with `not_null/unique/relationships` tests as a quality gate. **Airflow** orchestrates ingest → transform → dbt test → publish, daily, with retries and a Slack alert on failure; `catchup=False`. A failed DQ test stops the run before bad data hits dashboards.
> **Cost:** batch on a small cluster + Postgres serving keeps it cheap; no streaming because daily freshness is enough. If they later need near-real-time inventory, I'd add a Kafka + Spark Structured Streaming path only for that table."*

→ Đây **chính là capstone của bạn** — bạn kể từ kinh nghiệm thật, không lý thuyết. Đó là lợi thế lớn.

## Ví dụ 2 — "We get clickstream events, how do you handle real-time vs batch?"
**Khung (EN):**
> *"I'd ask how the events are used. For dashboards/reporting, micro-batch every few minutes is usually enough and far simpler. If it drives real-time decisions (fraud, live ops), then streaming. I'd use **Kafka** as the buffer, **Spark Structured Streaming** with event-time **watermarking + tumbling windows** for aggregations, **checkpointing** for exactly-once-ish recovery, and write to an Iceberg/served table. I'd still keep a batch reprocessing path for corrections — streaming for freshness, batch as the source of truth."*

## Ví dụ 3 — "A daily job started failing / producing wrong numbers. Walk me through debugging."
**Khung (EN):** *"First, isolate the layer: is raw landing correct (row counts, schema)? Then silver (dedupe/joins), then gold. I'd check the DQ test that should have caught it, look at the orchestrator logs and the failed task's logs, reproduce on the specific partition/date, and because the pipeline is idempotent I can safely re-run that date once fixed. Then I'd add a test so it can't regress."* ← thể hiện **tư duy vận hành**, rất hợp SME.

## Đề tự luyện (nói to, bấm giờ ~10–15')
1. Design a pipeline to load 3 messy daily CSV feeds into a warehouse for a BI team. (SME-realistic)
2. How would you make a pipeline idempotent? Give two concrete techniques.
3. When would you choose streaming over batch? Give a cost framing.
4. How do you guarantee data quality before numbers reach a dashboard?
5. Design a slowly-changing customer dimension (link sang `data-modeling-scd.md`).

## Sai lầm cần tránh
- ❌ Nhảy vào công cụ/buzzword trước khi clarify.
- ❌ Mặc định streaming "cho ngầu" — interviewer chờ bạn nói **batch rẻ hơn**.
- ❌ Quên idempotency / data quality / chi phí.
- ❌ Vẽ kiến trúc FAANG (Kafka + 5 microservices) cho một bài toán SME nhỏ — **over-engineering là điểm trừ ở SME**.

> Lăng kính WA-SME: SME thích nghe *"tôi giữ nó đơn giản và rẻ, tự dựng + vận hành được một mình"*. Đề cao **pragmatism + ownership**, không phải quy mô.
