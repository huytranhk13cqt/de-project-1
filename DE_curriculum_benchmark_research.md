# Benchmarking a Beginner-to-Junior Data Engineer Curriculum (2025-2026)

Research compiled June 2026. Goal: establish what a beginner-to-junior Data Engineer needs in 2025-2026 and how reputable ~3-month DE courses are structured, to benchmark a curriculum being designed from two Vietnamese textbooks.

Method: 15 web searches + 7 page fetches across course syllabi, DE roadmaps, an orchestration-ecosystem study, and a job-postings analysis. Major claims are attributed inline; disagreements are flagged.

---

## (A) Ranked Core Skills for a Junior DE (2025-2026)

Ranking synthesizes a 943-posting Glassdoor analysis (365 Data Science, April 2026), DataCamp's ranked skills list, Dataquest's beginner roadmap, and roadmap.sh. Tiers reflect both job-posting frequency AND how foundational the skill is (some foundational skills like Git are assumed and under-stated in postings).

> **Scope caveat (important).** The percentage figures below come from the 365 Data Science analysis of the *general* DE job market, where "most jobs require 2-6 years of experience." That dataset therefore over-states the Tier-2/4 expectations (Spark, Kafka, Scala) for a true day-one *junior*. Junior hiring concentrates on Tier 1-2 (SQL, Python, modeling, one cloud, basic warehousing/ETL), which is why this list is **tiered rather than ranked flat** — the percentages indicate market-wide demand and signal what to grow toward, not a junior checklist.

**Tier 1 — Non-negotiable foundations (learn first, everything builds on these)**
1. **SQL** — The single most universal skill. 69% of postings (365 Data Science, 2026); was 79% in 2025. DataCamp ranks it #1 ("a cornerstone... not just a skill"). Includes joins, window functions, aggregations, and increasingly a specific warehouse SQL dialect (Snowflake/BigQuery/Redshift SQL).
2. **Python** — 70% of postings (365 Data Science, 2026), now essentially tied with SQL. DataCamp ranks it #3 and "one of the best choices for learning first." Used for pipelines, automation, APIs, pandas/PySpark.
3. **Data modeling** — DataCamp ranks #2 ("the blueprint for scalable databases and warehouses"). Dimensional modeling (star/snowflake schemas, fact/dimension tables), normalization. Foundational and frequently tested in interviews even when not a posting keyword.

**Tier 2 — Core production stack (the heart of the job)**
4. **Cloud platform (at least one)** — AWS leads US postings at 40.3%, Azure 34.3%, GCP 12.3% (365 Data Science, 2026). "The majority of data systems in 2026 are cloud-based" (DataCamp). Pick one and learn storage + compute + IAM.
5. **Data warehousing** — Cloud warehouses dominate. Snowflake 29.2% of postings, Redshift 21.8%, Databricks 16.8%, BigQuery 6.3% (US Glassdoor, 365 Data Science 2026). Partitioning, clustering, schema design.
6. **ETL/ELT pipelines** — "ETL" appears in 32.4% of postings, "ELT" in 10.3% (365 Data Science, 2026). The modern shift is load-raw-then-transform (ELT) in the warehouse. The conceptual core of the role.
7. **Distributed processing / Spark (PySpark)** — Apache Spark is the most-demanded big-data framework at 38.7% of postings (365 Data Science, 2026), higher than any single warehouse. Dataquest places PySpark in its "Data Systems & Scale" phase. The de-facto large-data processing engine.
8. **Orchestration (Airflow)** — Airflow is the dominant standard by adoption (see Section B). Dataquest: "Apache Airflow is the most widely used orchestration tool." Scheduling, retries, backfills, DAGs.

**Tier 3 — Engineering-craft skills (expected, often assumed rather than listed)**
9. **Git / version control** — Universally assumed. roadmap.sh's data-engineer roadmap stresses strong software-development habits and version control (Git) as baseline; corroborated by DataCamp and lakeFS (2025-2026). Rarely a headline posting keyword precisely because it is taken for granted.
10. **Docker / containerization** — Standard for reproducible environments; "guarantees consistency from local dev to production" (lakeFS/MotherDuck, 2025-2026). Taught in week 1 of the DataTalksClub Zoomcamp.
11. **dbt** — Now a standard analytics-engineering/junior-DE skill (see Section B). Brings testing, version control, and documentation to SQL transformations.
12. **CI/CD basics** — DevOps practices applied to data: automated testing of ETL code, schema validation, deploying models (DataCamp; lakeFS, 2026). Expected at a basic level, deeper for mid-level.

**Tier 4 — Valuable specialization (nice-to-have for most juniors; required for streaming-focused roles)**
13. **Streaming / Kafka** — Kafka appears in ~24% of postings (365 Data Science, 2026). Consensus across sources: batch is the foundation; streaming is a "nice-to-have unless the specific role explicitly requires real-time" (The New Stack; Start Data Engineering). Worth exposure, not deep mastery, for a generalist junior.

**Cross-cutting:** Communication / business acumen is repeatedly called out as undervalued (roadmap.sh, DataCamp, IABAC). Understanding how data feeds ML/BI improves prospects.

---

## (B) Tool Standards — Debates Resolved

### Orchestration: Is Airflow the dominant standard?
**Yes, decisively — by adoption.** The pracdata.io *State of Open Source Workflow Orchestration 2025* (data from PyPI via clickpy.clickhouse.com + GitHub) found:
- **Apache Airflow: ~320M PyPI downloads in 2024 — ~10x its nearest competitor.**
- Prefect: 32M; Dagster: 15M; Luigi: 5.6M (despite being inactive).
- Major clouds standardized on Airflow: **Google Cloud Composer and Amazon MWAA are both managed Airflow.**
- Airflow + Dagster each have 20+ active contributors (healthiest projects).

**Alternatives positioning:** Dagster = best developer experience / asset-aware / observability (2nd most popular). Prefect = simplicity, dynamic flows (3rd). Kestra = fastest-rising in GitHub stars (after an $8M raise), notable for being the Zoomcamp's current choice.

**DolphinScheduler — how common in Western/global postings?** *Rare in the West; concentrated in Asia.* It is an Apache project of Chinese origin (started 2017), and pracdata.io places it in the **"warning zone" (fewer than 5 active contributors in 2024)**. Its production users are predominantly Asian/China-centric — China Unicom, Lenovo, IBM China, Dell, Nokia China, Budweiser (per DolphinScheduler's own materials; The New Stack). Its drag-and-drop visual-DAG model contrasts with Airflow's code-first philosophy. No Western job-posting analysis surveyed (365 Data Science, dbt Labs, DataCamp, Dataquest) lists DolphinScheduler at all. **Implication for the Vietnamese-textbook benchmark:** if the source textbooks emphasize DolphinScheduler, that reflects Asian regional norms, not the global/Western entry-level standard, which is Airflow. Teach Airflow as the primary; DolphinScheduler can be a regional footnote.

**Important nuance (flag):** Despite Airflow's download dominance, Airflow appears as a *keyword* in only 15.8% of the 943 Glassdoor US postings, with generic "ETL" at 32.4% (365 Data Science, 2026). Reconciliation: orchestration is frequently described generically ("build/schedule pipelines") rather than by tool name, and Airflow is often an assumed baseline. Roadmaps and the ecosystem data, not raw keyword counts, are the better guide here — Airflow is the safe thing to learn.

### Cloud data warehouse: Snowflake vs BigQuery vs Redshift?
**Snowflake is the most-asked-for in US postings (29.2%), ahead of Redshift (21.8%); BigQuery is lowest in this US dataset (6.3%)** (365 Data Science, April 2026, Glassdoor US). Databricks (16.8%) is rising as a lakehouse alternative.
- **Caveat / disagreement flag:** This is a US Glassdoor sample, which skews toward AWS (Redshift) and the US Snowflake base. **BigQuery's 6.3% understates its global footprint** — it dominates GCP-heavy and many non-US/APAC markets, and the DataTalksClub Zoomcamp teaches BigQuery as its primary warehouse (driven by free GCP credits). For a curriculum, Snowflake or BigQuery are both defensible "modern cloud warehouse" choices; the transferable concepts (columnar storage, partitioning, clustering, separation of storage/compute) matter more than the specific vendor.

### Is dbt now a standard junior-DE skill?
**Yes.** dbt Labs and multiple independent sources (Medium/Data&Beyond, WeCloudData, StxNext) describe dbt as "central to the data engineer's toolkit" and a must-have for modern ELT. Junior expectation = basic usage (writing/running models, tests, docs); advanced = incremental models, schema-drift handling, custom tests. It is a core module in the Zoomcamp ("Analytics Engineering") and Zach Wilson's bootcamp. **Caveat:** dbt was *not* a distinct keyword in the 365 Data Science Glassdoor breakdown, so posting-frequency evidence is thinner than the roadmap/curriculum consensus — but every curriculum and roadmap now includes it.

### How important is Hadoop/MapReduce for a NEW junior DE in 2025-2026?
**Legacy, not a priority — learn Spark instead. (Sources disagree on emphasis; flagged.)**
- **Majority view (legacy):** "Pure" MapReduce is legacy; new projects use Spark/Flink. MapReduce survives in established enterprises (banks, telecom, government) for maintenance, petabyte archival, and Kerberos-secured regulated settings (TekLeaders, KITRUM, Medium/Towards Data Engineering, 2025). Spark replaced MapReduce as the processing engine; HDFS/YARN persist more than MapReduce itself.
- **Job data:** Hadoop 19.1% and Hive 16.0% of US postings (365 Data Science, 2026) — non-trivial but trailing Spark (38.7%) and clearly declining.
- **Disagreement to flag:** DataCamp's "Essential Skills" article still ranks **Hadoop #4 / "HIGH PRIORITY"** ("powerful, scalable, low-cost"). This is an outlier framing versus the Spark-vs-Hadoop literature and the trend data. **Recommendation:** Treat Hadoop/HDFS/MapReduce as awareness-level context (what it is, why Spark superseded it), not a core hands-on module, for a new junior in 2025-2026. **Vietnamese-textbook note:** older textbooks tend to over-weight Hadoop/MapReduce; modernize toward Spark/PySpark + cloud + dbt.

---

## (C) Representative Week-by-Week ~3-Month Structure (DataTalksClub Zoomcamp, 2026 cohort)

Source: GitHub DataTalksClub/data-engineering-zoomcamp + course docs. Free, ~9 weeks (7 weeks of modules + ~2-3 weeks final project). Self-paced or live cohort (next cohort Jan 12, 2026). Stated effort: ~5-15 h/week (10-15 h/week for live cohort with deadlines). Prereqs: basic coding, SQL familiarity; Python helpful.

| Week | Module | Tools taught |
|------|--------|--------------|
| 1 | Containerization & Infrastructure as Code | Docker & Docker Compose, PostgreSQL, Terraform, GCP |
| 2 | Workflow Orchestration | **Kestra** (note: not Airflow — see flag below) |
| (wk 2-3) | Workshop 1: Data Ingestion | dlt (data load tool) — APIs, incremental loading, normalization |
| 3 | Data Warehousing | BigQuery (partitioning, clustering, ML in BigQuery) |
| 4 | Analytics Engineering | dbt, DuckDB, BigQuery (testing, documentation, deployment, data modeling) |
| 5 | Data Platforms | Bruin — end-to-end ingestion + transformation + quality |
| 6 | Batch Processing | Apache Spark (DataFrames, Spark SQL, joins/groupBy internals) |
| 7 | Streaming | Apache Kafka, Kafka Streams, ksqlDB, Avro (schema management) |
| 8-9 | **Final / Capstone Project** | Apply everything; peer-reviewed |

Each module = video lectures + reading + homework.

**Flag (course-tool vs job-market gap):** The Zoomcamp's orchestration module currently uses **Kestra**, and it has cycled tools across cohorts (Airflow → Prefect/Mage → Kestra). For job-readiness, the dominant *market* orchestrator is **Airflow** (Section B). A benchmarked curriculum should teach Airflow as the primary orchestrator even though the Zoomcamp's latest cohort demonstrates concepts via Kestra. (Older Zoomcamp capstones visibly used Prefect/Mage.)

**Capstone project (typical):** Build an **end-to-end pipeline on a dataset of your choice**: locate data → ingest → store in a data lake + warehouse → transform (dbt) → display in a dashboard (Looker/Metabase/Streamlit), provisioned with IaC (Terraform), containerized (Docker), orchestrated. Peer-reviewed, and each student reviews ≥3 others. Example student projects: Global Terrorism dataset ETL (Prefect→GCP), 20-year Portugal temperature pipeline, S3→Terraform/GCP→Mage→dbt/BigQuery→Looker.

**Cross-reference — Zach Wilson / DataExpert.io bootcamp** (free 6-week community edition; ~100+ hrs of content): Airflow + Trino, Snowflake + dbt, Databricks, Advanced Spark, Analytical Patterns / Advanced SQL, Spark + Kafka streaming, bonus LLMs. Confirms the same core stack (SQL, Spark, dbt, Snowflake, Kafka, Airflow) but uses **Airflow + Snowflake** rather than the Zoomcamp's Kestra + BigQuery.

---

## (D) Realistic Time/Effort: Beginner → Job-Ready Junior

Strongest single source: Dataquest beginner roadmap (2026), which gives explicit dual estimates; corroborated by DataCamp, Zero To Mastery, guvi, DE Academy.

**Headline estimates (true beginner, from scratch):**
- **Full-time (~30-40 h/week): ~6-9 months** (Dataquest). Some intensive academies claim interview-ready in ~3 months via a 12-week roadmap, but typically assuming prior coding.
- **Part-time (~5-10 h/week): ~12-18 months** (Dataquest). "Consistency matters more than speed."
- Career-changer from software/data-analysis background: **~6-8 months** (faster, foundations already in place).

**Dataquest's 4-phase breakdown (total ~11-15 months part-time):**
1. Foundation (2-3 mo): Python (1 mo), CLI & Git (2-3 wk), SQL (2-3 wk).
2. Data Systems & Scale (4-5 mo): production DBs + cloud warehouses, pandas at scale, PySpark.
3. Orchestration & Infrastructure (3-4 mo): Docker/K8s concepts, cloud, **Airflow**.
4. Advanced & Portfolio (2-3 mo): dbt + dimensional modeling, data quality, build 3-5 portfolio projects.

**Is 3 months realistic?** *Yes, but only under specific assumptions — flagged disagreement between course marketing and roadmap data:*
- The **DataTalksClub Zoomcamp compresses the technical content into ~9 weeks at 5-15 h/week** — but it explicitly assumes prerequisites (basic coding + SQL) and does not teach Python/SQL from zero.
- 3 months is realistic for a **career-changer who already has Python + SQL**, studying intensively (full-time or heavy part-time), focused on tools rather than fundamentals.
- For a **true zero-background beginner, 3 months is not realistic to fully job-ready;** expect 6-9 months full-time / 12-18 months part-time. Most professional bootcamps run 16+ weeks (e.g., Spiced Academy 16 weeks full-time) precisely for this reason.
- **Practical framing for the curriculum:** a ~3-month course can take someone with basic programming to job-*competitive* (portfolio + core stack), but a true beginner should expect the 3 months to cover the technical stack on top of a separate Python/SQL foundation phase.

---

## (E) Typical Portfolio Projects for a Junior DE

Consensus: **2-4 well-documented, end-to-end projects** beat many shallow ones (DataCamp; DataExpert.io; Dataquest says 3-5, each in its own GitHub repo). Only ~5-10% of applicants present a portfolio at all (DataExpert.io), so a strong one is a major differentiator.

**The canonical project set (DataExpert.io "5 projects that get hired," corroborated by Start Data Engineering, ProjectPro, KDnuggets):**
1. **Batch ETL pipeline with orchestration** — scheduled, dependency-managed pipeline. Tools: Airflow + (Spark/Databricks) + cloud storage (S3/GCS) + a warehouse. Emphasize modular DAGs, data-quality checks, idempotency.
2. **Data warehouse + analytics engineering (dimensional model)** — staging → intermediate → mart layers. Tools: Snowflake/BigQuery + **dbt** + Git. Emphasize tests, docs, star-schema modeling.
3. **Real-time streaming pipeline + live dashboard** — API producer → Kafka → warehouse/processing → dashboard (Streamlit/Tableau/Looker). Emphasize fault tolerance, schema handling.
4. **Data lake / lakehouse (medallion: Bronze/Silver/Gold)** — Tools: S3 + Glue/Spark + Redshift Spectrum or Delta/Iceberg. Emphasize partitioning, incremental loads, metadata/catalog.
5. **Production pipeline with observability / data quality** — logging, anomaly detection, quality gates (e.g., Great Expectations / Monte Carlo). Emphasize defensive engineering against messy data.

**What makes a project impressive to employers:** end-to-end ownership (source → move → store → model), production-readiness (idempotent, tested, containerized, IaC), clear README + architecture diagram + sample queries/screenshots, and a stated business problem (DataExpert.io). A project should answer: *where did the data come from, how did you move it, where/why did you store it, how did you model it?*

**Minimum viable junior portfolio (recommended for a ~3-month course):** at least one **batch ETL → warehouse → dbt model → dashboard** end-to-end project (mirrors the Zoomcamp capstone), plus ideally one streaming exposure project. This single end-to-end project demonstrates Tier 1-3 skills together.

---

## (F) Sources (title + URL)

1. DataTalksClub — Data Engineering Zoomcamp (GitHub repo, syllabus) — https://github.com/DataTalksClub/data-engineering-zoomcamp/
2. DataTalksClub — Zoomcamp course docs / curriculum — https://datatalks.club/docs/courses/data-engineering-zoomcamp/curriculum/
3. DataTalksClub — Zoomcamp blog (free course + certification overview) — https://datatalks.club/blog/data-engineering-zoomcamp.html
4. pracdata.io — State of Open Source Workflow Orchestration Systems 2025 (Airflow/Prefect/Dagster/Kestra/DolphinScheduler adoption data) — https://www.pracdata.io/p/state-of-workflow-orchestration-ecosystem-2025
5. 365 Data Science — Data Engineer Job Outlook 2026 (943 Glassdoor US postings, April 2026; skill/tool percentages) — https://365datascience.com/career-advice/data-engineer-job-outlook-2025/
6. DataCamp — Essential Data Engineering Skills (ranked skills, incl. Hadoop framing) — https://www.datacamp.com/blog/essential-data-engineering-skills
7. Dataquest — The Data Engineering Roadmap for Beginners (2026) (phases + full-time vs part-time timelines) — https://www.dataquest.io/blog/the-data-engineer-roadmap-for-beginners/
8. roadmap.sh — Data Engineer Roadmap — https://roadmap.sh/data-engineer
9. dbt Labs — Essential data engineering skills for 2025 — https://www.getdbt.com/blog/data-engineer-skills-2025
10. DataExpert.io — Data Engineering Portfolio: 5 Projects That Get Hired — https://www.dataexpert.io/blog/data-engineering-portfolio-projects-get-hired
11. The New Stack — DolphinScheduler Tames Complex Data Workflows (regional adoption) — https://thenewstack.io/dolphinscheduler-tames-complex-data-workflows/
12. ASF Blog / Medium (Apache DolphinScheduler) — project origin & user list — https://medium.com/codex/a-brief-comparison-of-apache-dolphinscheduler-with-other-alternatives-177826a0315c
13. TekLeaders — Spark vs Hadoop MapReduce 2025 — https://tekleaders.com/spark-vs-hadoop-2025/
14. Medium / Towards Data Engineering — Should You Still Be Using Hadoop in 2025? — https://medium.com/towards-data-engineering/the-elephant-never-forgets-should-you-still-be-using-hadoop-in-2025-296f9549521a
15. lakeFS — 15 Data Engineering Best Practices (CI/CD, Docker) — https://lakefs.io/blog/data-engineering-best-practices/
16. DataCamp — CI/CD in Data Engineering — https://www.datacamp.com/blog/ci-cd-in-data-engineering
17. Start Data Engineering — Beginner batch & stream projects — https://www.startdataengineering.com/post/data-engineering-project-for-beginners-batch-edition/
18. Zero To Mastery — How to Become a Data Engineer & Get Hired in 2026 — https://zerotomastery.io/blog/how-to-become-a-data-engineer/
19. DataExpert.io (Zach Wilson) — Free Data Engineering Bootcamp curriculum — https://www.dataexpert.io/
20. The New Stack — Why Python Data Engineers Should Know Kafka and Flink — https://thenewstack.io/why-python-data-engineers-should-know-kafka-and-flink/
