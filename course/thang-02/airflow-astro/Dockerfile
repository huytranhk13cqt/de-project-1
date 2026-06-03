# Ảnh Astro Runtime (Airflow 3.2.x) + Java + Spark client để chạy SparkSubmitOperator.
# `astro dev start` sẽ tự build ảnh này. KHÔNG cần build tay.
FROM quay.io/astronomer/astro-runtime:3.2-5

USER root

# 1) Java + tiện ích (spark-submit cần Java; procps cung cấp `ps` cho Spark)
RUN apt-get update && apt-get install -y --no-install-recommends \
      openjdk-17-jdk-headless procps wget && rm -rf /var/lib/apt/lists/*

# 2) Cài đặt Spark client (để có spark-submit) — KHỚP phiên bản cụm: 3.5.8
ENV SPARK_VERSION=3.5.8 HADOOP_VERSION=3
RUN wget -q "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" -O /tmp/spark.tgz && \
    tar -xzf /tmp/spark.tgz -C /opt && \
    ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark && \
    rm /tmp/spark.tgz

# 3) Bake 3 jar (giống ảnh cụm) để DRIVER chạy trong scheduler cũng nói được S3A + JDBC
ARG J=/opt/spark/jars
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar ${J}/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ${J}/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ${J}/
RUN chmod 644 ${J}/hadoop-aws-3.3.4.jar ${J}/aws-java-sdk-bundle-1.12.262.jar ${J}/postgresql-42.7.4.jar

ENV SPARK_HOME=/opt/spark
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${SPARK_HOME}/bin:${PATH}"

USER astro
