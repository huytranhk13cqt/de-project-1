"""
Smoke test Apache Iceberg trên Spark 3.5.8 + MinIO (S3FileIO) + Postgres (JDBC catalog).
Kiểm: CREATE TABLE iceberg, INSERT, MERGE (upsert), time-travel, schema metadata.

Chạy: docker compose exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /opt/spark/jobs/iceberg_test.py
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("iceberg-test")
    .master("spark://spark-master:7077")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lakehouse.type", "jdbc")
    .config("spark.sql.catalog.lakehouse.uri", "jdbc:postgresql://postgres:5432/dwh")
    .config("spark.sql.catalog.lakehouse.jdbc.user", "deuser")
    .config("spark.sql.catalog.lakehouse.jdbc.password", "depass")
    .config("spark.sql.catalog.lakehouse.warehouse", "s3://warehouse/iceberg")
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000")
    .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
    .config("spark.sql.catalog.lakehouse.s3.access-key-id", "minioadmin")
    .config("spark.sql.catalog.lakehouse.s3.secret-access-key", "minioadmin")
    .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
    .config("spark.sql.defaultCatalog", "lakehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print(">>> [1] CREATE NAMESPACE + TABLE (hidden partitioning)")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.db")
spark.sql("DROP TABLE IF EXISTS lakehouse.db.orders")
spark.sql("""
CREATE TABLE lakehouse.db.orders (
  order_id bigint, customer string, amount double, status string, ts timestamp
) USING iceberg PARTITIONED BY (days(ts))
""")

print(">>> [2] INSERT")
spark.sql("""INSERT INTO lakehouse.db.orders VALUES
  (1,'alice',100.0,'NEW',TIMESTAMP '2026-06-01 10:00:00'),
  (2,'bob',50.0,'NEW',TIMESTAMP '2026-06-01 11:30:00'),
  (3,'carol',220.0,'NEW',TIMESTAMP '2026-06-02 09:15:00')""")
v1 = spark.table("lakehouse.db.orders").count()
print(f"    sau INSERT: {v1} dòng")

print(">>> [3] MERGE INTO (upsert: update bob, insert dave)")
spark.sql("""CREATE OR REPLACE TEMP VIEW staging AS SELECT * FROM VALUES
  (2,'bob',75.0,'PAID',TIMESTAMP '2026-06-01 11:30:00'),
  (4,'dave',300.0,'NEW',TIMESTAMP '2026-06-03 14:00:00') AS s(order_id,customer,amount,status,ts)""")
spark.sql("""MERGE INTO lakehouse.db.orders t USING staging s ON t.order_id=s.order_id
  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
v2 = spark.table("lakehouse.db.orders").count()
bob = spark.sql("SELECT status FROM lakehouse.db.orders WHERE order_id=2").first()[0]
print(f"    sau MERGE: {v2} dòng, bob.status={bob} (kỳ vọng 4 dòng, PAID)")

print(">>> [4] SCHEMA EVOLUTION (ADD COLUMN)")
spark.sql("ALTER TABLE lakehouse.db.orders ADD COLUMNS (channel string)")

print(">>> [5] TIME TRAVEL (đọc snapshot đầu tiên)")
snaps = spark.sql("SELECT snapshot_id, committed_at, operation FROM lakehouse.db.orders.snapshots ORDER BY committed_at").collect()
print(f"    số snapshot: {len(snaps)} (kỳ vọng >=2: append + overwrite/merge)")
first_snap = snaps[0]["snapshot_id"]
old = spark.read.format("iceberg").option("snapshot-id", first_snap).load("lakehouse.db.orders").count()
print(f"    đọc snapshot đầu (id={first_snap}): {old} dòng (kỳ vọng 3 — trước MERGE)")

assert v1 == 3 and v2 == 4 and bob == "PAID" and len(snaps) >= 2 and old == 3, "ICEBERG TEST FAILED"
print("\n🎉 ICEBERG TEST PASSED — JDBC catalog + S3FileIO(MinIO) + MERGE + time-travel OK.")
spark.stop()
