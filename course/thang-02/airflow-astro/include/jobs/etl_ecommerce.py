"""
ETL e-commerce bằng PySpark — chạy trên cụm Spark standalone, đọc MinIO (S3A), ghi MinIO + Postgres.

Luồng medallion:
  raw (CSV trên MinIO)  ──▶  silver (Parquet sạch trên MinIO)  ──▶  gold (tổng hợp: Parquet + bảng Postgres)

Chạy độc lập (để học/kiểm thử):
  docker compose exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 /opt/spark/jobs/etl_ecommerce.py

Cũng chính là job được Airflow gọi qua SparkSubmitOperator ở Tuần 8 (xem dags/ecommerce_etl_dag.py).
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import broadcast


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("etl-ecommerce")
        # Khi chạy bằng spark-submit --master ... thì .master() ở đây là tùy chọn,
        # nhưng để rõ ràng ta vẫn nêu cấu hình S3A cho MinIO:
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # ---------- 1) EXTRACT: đọc raw CSV từ MinIO ----------
    orders = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/orders.csv")
    items = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/order_items.csv")
    products = spark.read.option("header", True).option("inferSchema", True).csv("s3a://raw/products.csv")
    print(f"[extract] orders={orders.count():,} items={items.count():,} products={products.count():,}")

    # ---------- 2) TRANSFORM (silver): làm sạch + tính doanh thu ----------
    items_clean = (items
        .dropDuplicates(["order_item_id"])
        .withColumn("revenue", F.col("quantity") * F.col("unit_price") * (1 - F.col("discount"))))

    fact = (items_clean
        .join(orders.select("order_id", "order_date", "order_status"), "order_id", "inner")
        .join(broadcast(products.select("product_id", "category")), "product_id", "inner")  # products nhỏ -> broadcast
        .filter(F.col("order_status") == "completed")
        .withColumn("order_month", F.date_format("order_date", "yyyy-MM")))

    # Ghi silver (Parquet, phân vùng theo tháng) lên MinIO
    (fact.select("order_id", "product_id", "category", "quantity", "revenue", "order_date", "order_month")
        .repartition("order_month")
        .write.mode("overwrite").partitionBy("order_month")
        .parquet("s3a://processed/fact_sales/"))
    print("[silver] đã ghi s3a://processed/fact_sales/ (Parquet, partition theo order_month)")

    # ---------- 3) GOLD: tổng hợp doanh thu theo tháng × category ----------
    gold = (fact.groupBy("order_month", "category")
        .agg(F.round(F.sum("revenue"), 0).alias("revenue"),
             F.countDistinct("order_id").alias("orders"))
        .orderBy("order_month", "category"))

    gold.write.mode("overwrite").parquet("s3a://curated/revenue_by_month_category/")
    total = gold.agg(F.sum("revenue")).first()[0]
    print(f"[gold] doanh thu completed (tổng) = {total:,.0f} | {gold.count()} dòng (tháng×category)")

    # ---------- 4) LOAD: nạp bảng gold xuống Postgres (warehouse) ----------
    (gold.write.format("jdbc")
        .option("url", "jdbc:postgresql://postgres:5432/dwh")
        .option("dbtable", "public.revenue_by_month_category")
        .option("user", "deuser").option("password", "depass")
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite").option("truncate", "false")
        .save())
    print("[load] đã nạp public.revenue_by_month_category vào Postgres")

    spark.stop()
    print("✅ ETL hoàn tất.")


if __name__ == "__main__":
    main()
