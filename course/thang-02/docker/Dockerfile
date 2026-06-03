# Ảnh Spark tùy biến cho khóa học = apache/spark chính chủ + 3 jar khớp phiên bản.
# Vì sao KHÔNG dùng bitnami/spark: Broadcom đã gỡ bitnami/spark khỏi Docker Hub miễn phí (2025).
# Vì sao Spark 3.5.8 (không phải 4.x): chạy Java 11/17, dùng AWS SDK v1 (đa số tài liệu MinIO+S3A
#   theo SDK v1), ANSI tắt mặc định (ít lỗi khó hiểu cho người mới), LTS tới 11/2027.
#
# Build: docker build -t de-spark:3.5.8 .
FROM apache/spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root
ARG SPARK_JARS=/opt/spark/jars

# S3A connector — PHẢI khớp Hadoop 3.3.4 mà Spark 3.5.8 đóng gói sẵn (đừng đổi sang 3.4.x):
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar ${SPARK_JARS}/
# AWS SDK v1 bundle mà hadoop-aws:3.3.4 khai báo (compile scope):
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ${SPARK_JARS}/
# JDBC driver cho PostgreSQL:
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ${SPARK_JARS}/

RUN chmod 644 ${SPARK_JARS}/hadoop-aws-3.3.4.jar \
              ${SPARK_JARS}/aws-java-sdk-bundle-1.12.262.jar \
              ${SPARK_JARS}/postgresql-42.7.4.jar

USER spark
