"""
Smoke test cụm Spark: kiểm tra 3 thứ khó nhất một lần.
  1) Job chạy được trên cụm standalone (spark://spark-master:7077)
  2) Đọc/ghi MinIO qua S3A (s3a://...)
  3) Ghi PostgreSQL qua JDBC

Chạy (driver chạy TRONG container master để executor kết nối ngược về được):
  docker compose exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 /opt/spark/jobs/smoke_test.py
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("smoke-test")
    .master("spark://spark-master:7077")
    # --- MinIO / S3A (dùng tên service `minio`, http, path-style cho MinIO) ---
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print(">>> [1/4] Tạo DataFrame & ghi Parquet lên MinIO (s3a://processed/smoke/)")
df = spark.range(0, 1000).withColumnRenamed("id", "n")
df.write.mode("overwrite").parquet("s3a://processed/smoke/")

print(">>> [2/4] Đọc lại Parquet từ MinIO")
back = spark.read.parquet("s3a://processed/smoke/")
assert back.count() == 1000, "S3A roundtrip FAILED"
print("    ✓ S3A đọc/ghi OK:", back.count(), "dòng")

print(">>> [3/4] Ghi bảng tổng hợp xuống PostgreSQL qua JDBC")
from pyspark.sql import functions as F
summary = back.withColumn("bucket", (F.col("n") % 10)).groupBy("bucket").count().orderBy("bucket")
(summary.write.format("jdbc")
    .option("url", "jdbc:postgresql://postgres:5432/dwh")
    .option("dbtable", "public.smoke_test")
    .option("user", "deuser").option("password", "depass")
    .option("driver", "org.postgresql.Driver")
    .mode("overwrite").option("truncate", "false")
    .save())
print("    ✓ JDBC ghi OK (bảng public.smoke_test, 10 dòng)")

print(">>> [4/4] Đọc lại từ Postgres để xác nhận")
chk = (spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://postgres:5432/dwh")
    .option("dbtable", "public.smoke_test")
    .option("user", "deuser").option("password", "depass")
    .option("driver", "org.postgresql.Driver").load())
assert chk.count() == 10, "JDBC readback FAILED"
print("    ✓ JDBC đọc lại OK:", chk.count(), "dòng")

print("\n🎉 SMOKE TEST PASSED — cụm Spark + S3A(MinIO) + JDBC(Postgres) đều hoạt động.")
spark.stop()
