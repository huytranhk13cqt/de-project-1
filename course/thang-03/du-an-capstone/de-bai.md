# 🎓 Capstone cuối khóa — Nền tảng Dữ liệu E-commerce End-to-End

> **Loại:** Dự án tốt nghiệp — tích hợp **toàn bộ 12 tuần** (Tháng 1→3).
> **Thời lượng đề xuất:** 30–45 giờ (cả Tuần 13+, sau khi xong Tuần 12).
> **Vai trò:** đây là **dự án "đinh" trong portfolio** của bạn khi đi xin việc Junior DE.
> **Tiền đề:** đã hoàn thành **Dự án 1** (warehouse + mô hình chiều) và **Dự án 2** (Spark + Airflow batch pipeline).

---

## 1. Bối cảnh

Bạn là Data Engineer của một công ty e-commerce. Sau Dự án 2, công ty đã có batch pipeline (Spark + Airflow) nạp warehouse. Giờ ban lãnh đạo muốn một **nền tảng dữ liệu hoàn chỉnh**:
- **Real-time:** theo dõi đơn hàng/sự kiện ngay khi phát sinh (không chờ batch đêm).
- **Lakehouse:** data lake có ACID, time-travel, "một nguồn sự thật" cho cả batch lẫn streaming.
- **Analytics tin cậy:** lớp mart sạch, có test, có tài liệu cho team BI/Analytics tự phục vụ.
- **Quản trị:** chất lượng dữ liệu, phân quyền, truy vết nguồn gốc (lineage), tuân thủ.
- **(Tùy chọn) Cloud:** sẵn sàng đưa lên cloud (Azure Databricks).

Nhiệm vụ: xây **nền tảng end-to-end** gộp tất cả những gì đã học.

```
                    ┌──────────────────── ORCHESTRATION: Airflow (Astro) ────────────────────┐
                    │                                                                          │
  Nguồn batch ─┐    ▼   ┌─────────────┐   Spark    ┌──────────────────┐  dbt   ┌────────────┐ │
  (CSV/DB)     ├──ingest──▶│ Data Lake   │──────────▶│ Lakehouse (Iceberg)│──────▶│ Warehouse  │─┴─▶ BI/Analytics
  Nguồn stream ┘    ▲   │ MinIO (raw)  │  ETL/medal- │ bronze/silver/gold│ tests │ marts + DQ │
  (Kafka events)────┘   └─────────────┘  lion        └────────┬─────────┘        └────────────┘
       │  Spark Structured Streaming / Flink                  │ time-travel, MERGE
       └──────────────────── real-time ingest ────────────────┘
                    GOVERNANCE: data quality · lineage (dbt DAG + Iceberg snapshots) · RBAC · GDPR
                    (Tùy chọn) CLOUD: ánh xạ sang Azure Databricks + ADLS Gen2
```

---

## 2. Mục tiêu (chứng minh năng lực Junior DE đầy đủ)

| Kỹ năng (tuần) | Thể hiện trong capstone |
|---|---|
| SQL, modeling (T3–4) | Mô hình chiều fact/dim trong warehouse |
| Python, Git (T1–2) | Code sạch, repo chuyên nghiệp |
| Spark, ETL (T5–7) | Batch ETL medallion trên cụm Spark |
| Airflow (T8) | Điều phối toàn pipeline, có lịch/retry/DQ |
| **Iceberg (T9)** | Lakehouse có ACID/MERGE/time-travel |
| **Streaming (T10)** | Real-time ingest (Kafka + Spark Streaming/Flink) |
| **Cloud (T11, tùy chọn)** | Ánh xạ/triển khai Azure Databricks |
| **dbt + Governance (T12)** | Marts có test + lineage + RBAC + DQ |

---

## 3. Yêu cầu kỹ thuật

### Bắt buộc (để "đạt")
1. **Ingest batch:** sinh dữ liệu lớn (`generate_big_data.py`) → MinIO `raw` (bronze).
2. **Lakehouse (Iceberg):** Spark ETL biến raw → **bảng Iceberg** bronze/silver (clean, dedupe, revenue), dùng **MERGE** để cập nhật, tận dụng **partitioning**. (Thay cho Parquet thường của Dự án 2.)
3. **Streaming:** một topic Kafka nhận sự kiện đơn hàng; **Spark Structured Streaming** (hoặc Flink) tổng hợp theo cửa sổ thời gian → ghi xuống lakehouse/warehouse; có **watermark + checkpoint**.
4. **Warehouse + dbt:** nạp fact/dim xuống Postgres; **dbt** dựng lớp **staging → marts** + **tests** (not_null/unique/relationships/accepted_values) + `dbt docs` (lineage).
5. **Orchestration (Airflow/Astro):** một DAG điều phối batch (ingest → Spark ETL → dbt → DQ check), `catchup=False`, retry, idempotent.
6. **Governance:** ≥4 data-quality check (assertion hoặc dbt tests); **RBAC** (≥1 read-only role); ghi chú **lineage** (dbt DAG + Iceberg snapshots) và **1 vấn đề tuân thủ** (vd GDPR right-to-be-forgotten với dữ liệu khách).

### Tùy chọn (điểm thưởng)
- **Cloud (T11):** chạy một phần trên **Databricks Free Edition** (an toàn $0) hoặc Azure Databricks thật (theo COST-SAFETY CHECKLIST — **nhớ xóa tài nguyên**); hoặc ánh xạ kiến trúc local→Azure bằng sơ đồ + IaC phác thảo.
- Streaming → Iceberg trực tiếp (exactly-once); SCD2 dim trong Spark; CDC-lite; data observability.

---

## 4. Nộp gì (deliverables)
- [ ] **Git repo** chuyên nghiệp: `ingest/`, `spark/` (ETL + streaming jobs), `airflow/` (DAG), `dbt/` (project), `docs/`, `README.md`. `.gitignore` đúng. ≥ 15 commit có nghĩa.
- [ ] **README.md**: sơ đồ kiến trúc end-to-end, cách chạy từ con số 0 (build images → up stack → generate → run pipeline → dbt → streaming), và bảng "kỹ năng ↔ thành phần".
- [ ] **Pipeline batch** chạy được trên cụm Spark, ghi Iceberg, nạp warehouse.
- [ ] **Job streaming** chạy được (Kafka → Spark Streaming/Flink → sink), kèm producer sinh sự kiện.
- [ ] **dbt project** `dbt run` + `dbt test` xanh; `dbt docs` cho lineage.
- [ ] **Airflow DAG** điều phối + DQ check (ảnh chụp UI khi xanh).
- [ ] **`docs/governance.md`**: DQ checks, RBAC (GRANT), lineage, 1 phân tích tuân thủ.
- [ ] **`docs/findings.md`** + **bài trình bày ngắn** (5–10 slide hoặc README mở rộng): kiến trúc, quyết định thiết kế, kết quả, "nếu có thêm thời gian tôi sẽ...".

---

## 5. Rubric chấm điểm (100 điểm + 15 thưởng)

| Hạng mục | Tiêu chí | Điểm |
|---|---|---|
| **Lakehouse / Iceberg (T9)** | Bảng Iceberg đúng (JDBC catalog + S3FileIO), MERGE upsert, partitioning, time-travel dùng được | **15** |
| **Batch ETL / Spark (T5–7)** | Medallion bronze→silver→gold trên cụm; broadcast join; không `collect()` dữ liệu lớn; idempotent | **15** |
| **Streaming (T10)** | Kafka + Spark Streaming/Flink; watermark + windowed agg + checkpoint; producer sinh sự kiện | **15** |
| **Warehouse + dbt (T12)** | fact/dim trong Postgres; dbt staging→marts; ≥4 tests xanh; `dbt docs` lineage | **15** |
| **Orchestration / Airflow (T8)** | DAG điều phối end-to-end; retry/catchup=False; DQ check là cổng | **15** |
| **Governance (T12)** | ≥4 DQ checks; RBAC role; lineage + 1 phân tích GDPR/PII | **10** |
| **Repo & tài liệu & trình bày** | README + sơ đồ; chạy lại được từ 0; findings + slide rõ ràng | **15** |
| **Thưởng** | Cloud (Databricks/Azure) · streaming→Iceberg · SCD2-trong-Spark · observability | **+15** |

**Ngưỡng tốt nghiệp:** ≥ **75/100**, bắt buộc có: (a) batch pipeline ghi Iceberg + nạp warehouse, (b) job streaming chạy được, (c) dbt run+test xanh, (d) Airflow điều phối được, (e) tài liệu cho người khác chạy lại.

---

## 6. Lộ trình gợi ý (sau Tuần 12)
1. **Ngày 1–2:** dựng toàn stack (`thang-03/docker`), sinh dữ liệu, dựng khung repo + README + sơ đồ kiến trúc.
2. **Ngày 3–5:** batch ETL → Iceberg lakehouse (nâng cấp pipeline Dự án 2 từ Parquet sang Iceberg + MERGE).
3. **Ngày 6–7:** streaming (Kafka producer + Spark Streaming/Flink window → sink).
4. **Ngày 8–9:** dbt marts + tests + docs; nạp warehouse; governance (RBAC, DQ, lineage, GDPR note).
5. **Ngày 10–11:** Airflow DAG điều phối tất cả; chạy lại từ 0 để chắc reproducible; (tùy chọn) cloud.
6. **Ngày 12:** viết findings + slide; rà rubric; đẩy lên GitHub.

---

## 7. Cạm bẫy (tổng hợp đã kiểm chứng cả khóa)
- Submit Spark **trong container master** (client mode). Checkpoint streaming để **local**, không s3a.
- Iceberg cần `iceberg-aws-bundle` (SDK v2) + `spark.sql.extensions`; catalog JDBC = atomic commit.
- Kafka: trong network `kafka:9092`, host `localhost:9094`.
- dbt: **pin 1.9** (tránh dbt Fusion 2.0-alpha không hỗ trợ Postgres).
- JDBC `overwrite` drop bảng → dùng `truncate=true`. Pipeline phải **idempotent**.
- Cloud (nếu làm): theo **COST-SAFETY CHECKLIST** (Tuần 11) — auto-terminate + **xóa tài nguyên sau khi xong**.

---

## 8. Tiêu chí "portfolio-ready" (gây ấn tượng nhà tuyển dụng)
- End-to-end, chạy lại được bằng vài lệnh; README có **sơ đồ kiến trúc**.
- Có **streaming + lakehouse + dbt tests** — vượt mức nhiều ứng viên junior.
- Code sạch, idempotent, có DQ/governance — thể hiện tư duy production.
- Một đoạn "lessons learned" trung thực: cái gì khó, cái gì sẽ làm khác.

> 🎓 Hoàn thành capstone = bạn đã đi trọn **Data → Mô hình → Hệ thống → Sản xuất → Quy mô**, và có một hệ thống dữ liệu end-to-end thật để kể trong phỏng vấn. Chúc mừng!
