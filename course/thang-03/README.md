# Tháng 3 — Kiến trúc, Streaming, Cloud & Capstone (tháng cuối)

> Tháng cuối khóa: nâng pipeline batch (Tháng 2) lên **lakehouse + real-time + cloud-ready + có quản trị**, rồi gộp tất cả vào **Capstone tốt nghiệp**.

## Tiền đề
- Đã xong **Tháng 1–2**. Đọc **`docker/README-setup.md`** và dựng được hạ tầng (Spark+Iceberg, Kafka, Flink, MinIO, Postgres).

## Hạ tầng Tháng 3 (đã kiểm chứng chạy thật, trừ Azure)
```
   Data Lake/Lakehouse        Cụm Spark (+Iceberg)        Streaming                Warehouse + dbt
   ┌──────────────────┐      ┌────────────────────┐    ┌──────────────────┐      ┌──────────────────┐
   │ MinIO (S3)        │◀────▶│ de-spark:3.5.8     │    │ Kafka (KRaft)    │      │ Postgres dwh     │
   │ raw/processed/    │ S3FileIO + Iceberg JDBC  │    │ Flink (PyFlink)  │      │ dbt staging→marts│
   │ curated/warehouse │      │ catalog (Postgres) │◀──▶│ Spark Streaming  │─────▶│ + tests + docs   │
   └──────────────────┘      └────────────────────┘    └──────────────────┘      └──────────────────┘
                       (Tùy chọn) Cloud: Azure Databricks + ADLS Gen2 — ánh xạ từ stack local
```

## Cấu trúc
```
thang-03/
├── docker/                    # ⭐ Stack: Spark+Iceberg+Kafka (Dockerfile) + Flink (flink/Dockerfile) + compose
│   ├── README-setup.md        # ĐỌC TRƯỚC — build/up/cấu hình/troubleshooting (đã verify)
│   └── jobs/iceberg_test.py   # smoke test Iceberg (đã chạy)
├── datasets/generate_big_data.py   # tái dùng từ Tháng 2 (sinh dữ liệu lớn)
├── dbt-ecommerce/             # ⭐ dbt project (đã verify run+test PASS 10/10) — pin dbt 1.9
├── tuan-09-lakehouse-iceberg/ giao-an.md + lab.md
├── tuan-10-streaming/         giao-an.md + lab.md
├── tuan-11-azure-databricks/  giao-an.md + lab.md   (cloud — xem cảnh báo chi phí)
├── tuan-12-dbt-governance/    giao-an.md + lab.md
└── du-an-capstone/de-bai.md   # 🎓 Capstone tốt nghiệp (gộp 12 tuần)
```

## Lộ trình 4 tuần + Capstone
| Tuần | Chủ đề | Trọng tâm | Nguồn |
|---|---|---|---|
| 9 | Lakehouse với **Iceberg** | Lake/Warehouse/Lakehouse, Lambda/Kappa; Iceberg MERGE/time-travel/schema-evolution | Cuốn 2 Ch2 + 🔴 Iceberg |
| 10 | **Streaming** | Kafka; Spark Structured Streaming; Flink/PyFlink; batch vs micro-batch vs true-streaming | Cuốn 2 Ch3–4 |
| 11 | **Cloud: Azure Databricks** | map local→Azure; Databricks Free Edition ($0) + Azure thật (cost-safety) | 🔴 Bổ sung |
| 12 | **dbt + Governance** | dbt staging→marts+tests+docs; data quality, lineage, RBAC, GDPR | dbt 🔴 + Cuốn 2 Ch7 |
| 🎓 | **Capstone** | Nền tảng e-commerce end-to-end: batch+streaming+lakehouse+dbt+Airflow+governance | gộp tất cả |

## ⚠️ Lưu ý quan trọng
- **Tuần 11 (Azure) là cloud THẬT, có tính phí** — máy biên soạn không chạy. Đường chính an toàn $0 = **Databricks Free Edition**; Azure thật là tùy chọn, **bám sát COST-SAFETY CHECKLIST + xóa tài nguyên sau khi học**.
- **dbt phải pin 1.9** (bản không pin kéo dbt Fusion 2.0-alpha — chưa hỗ trợ Postgres).
- 3/4 tuần (Iceberg, Streaming, dbt) **đã kiểm chứng chạy thật** trên hạ tầng local.

## 🎉 Hoàn thành Tháng 3 = hoàn thành khóa học
Đi trọn **Dữ liệu → Mô hình → Hệ thống → Sản xuất → Quy mô**. Bạn có 3 dự án portfolio (mini-warehouse, batch pipeline Spark+Airflow, và capstone end-to-end) — đủ tự tin ứng tuyển Junior Data Engineer.
