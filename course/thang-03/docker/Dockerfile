# Ảnh Spark Tháng 3 = ảnh Tháng 2 (S3A + JDBC) + Apache Iceberg + Kafka connector.
# Là SIÊU TẬP của ảnh Tháng 2 — build lại sẽ ghi đè tag de-spark:3.5.8 (M2 vẫn chạy được).
#
# Build: docker build -t de-spark:3.5.8 .
FROM apache/spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root
ARG J=/opt/spark/jars

# --- (Tháng 2) S3A + AWS SDK v1 + Postgres JDBC ---
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar ${J}/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ${J}/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ${J}/

# --- (Tháng 3) Apache Iceberg 1.10.2 cho Spark 3.5 (Scala 2.12) ---
#   iceberg-aws-bundle BẮT BUỘC: S3FileIO của Iceberg cần AWS SDK v2 (khác SDK v1 ở trên, KHÔNG xung đột).
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.2/iceberg-spark-runtime-3.5_2.12-1.10.2.jar ${J}/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.2/iceberg-aws-bundle-1.10.2.jar ${J}/

# --- (Tháng 3) Spark Structured Streaming + Kafka (Spark 3.5.8) + deps bắc cầu ---
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar ${J}/
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.8/spark-token-provider-kafka-0-10_2.12-3.5.8.jar ${J}/
ADD https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar ${J}/
ADD https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ${J}/

RUN chmod 644 ${J}/*.jar

USER spark
