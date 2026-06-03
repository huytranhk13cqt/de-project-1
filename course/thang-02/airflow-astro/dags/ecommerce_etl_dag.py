"""
DAG điều phối ETL e-commerce: chạy job PySpark trên cụm Spark, rồi kiểm tra chất lượng dữ liệu.

  start ─▶ spark_etl (SparkSubmitOperator) ─▶ dq_check (SQLTableCheckOperator)

Job PySpark (include/jobs/etl_ecommerce.py) ĐÃ được kiểm thử độc lập trên cụm Spark.
DAG này gọi lại chính job đó qua SparkSubmitOperator (driver chạy trong container scheduler ở client mode).

Yêu cầu: đã `docker compose up -d` ở thang-02/docker (tạo network de_shared + cụm Spark),
và `astro dev start` ở thư mục này. Xem README-astro.md.
"""
from datetime import timedelta

from airflow.sdk import dag, task           # Airflow 3 (Task SDK). Airflow 2.x: from airflow.decorators import dag, task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLTableCheckOperator
from pendulum import datetime

# Cấu hình S3A cho MinIO + driver-host (driver chạy trong scheduler ở client mode)
SPARK_CONF = {
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.access.key": "minioadmin",
    "spark.hadoop.fs.s3a.secret.key": "minioadmin",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.aws.credentials.provider":
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    # QUAN TRỌNG (bật sẵn): driver chạy trong container `scheduler` — vốn nối CẢ HAI mạng
    # (`airflow` của Astro + `de_shared` của cụm Spark). Mặc định Spark có thể quảng bá IP thuộc
    # mạng `airflow` mà executor trên `de_shared` KHÔNG với tới → job treo ở "Failed to connect to
    # driver". Ép driver quảng bá đúng hostname `scheduler` (phân giải được trên de_shared) +
    # lắng nghe mọi interface. Đây là điểm hay vướng nhất khi nối Astro với cụm Spark riêng.
    "spark.driver.host": "scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
}


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,                                  # không chạy bù quá khứ
    default_args={"retries": 2, "retry_delay": timedelta(minutes=3)},
    tags=["spark", "ecommerce", "thang-02"],
)
def ecommerce_etl():
    @task
    def start() -> str:
        return "Bắt đầu pipeline ETL e-commerce"

    spark_etl = SparkSubmitOperator(
        task_id="spark_etl",
        conn_id="spark_default",
        application="/usr/local/airflow/include/jobs/etl_ecommerce.py",
        name="ecommerce-etl",
        conf=SPARK_CONF,
        total_executor_cores=4,
        executor_cores=2,
        executor_memory="2g",
        verbose=True,
    )

    # Data-quality: bảng gold phải có dữ liệu sau khi ETL chạy xong
    dq_check = SQLTableCheckOperator(
        task_id="dq_check",
        conn_id="postgres_dwh",
        table="public.revenue_by_month_category",
        checks={"row_count_positive": {"check_statement": "COUNT(*) > 0"}},
    )

    start() >> spark_etl >> dq_check


ecommerce_etl()
