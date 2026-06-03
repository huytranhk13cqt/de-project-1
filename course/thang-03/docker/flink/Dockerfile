# Ảnh Flink + PyFlink (ảnh flink gốc KHÔNG có Python; PyFlink cần JDK headers + compiler cho pemja).
# Build: docker build -t de-flink:1.20.4 ./flink
FROM flink:1.20.4-java11

USER root
# Python 3 + công cụ build + JDK đầy đủ (pemja của PyFlink biên dịch JNI -> cần jni.h + gcc)
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
      python3 python3-pip python3-dev build-essential openjdk-11-jdk-headless && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/bin/python3 /usr/bin/python
# JAVA_HOME trỏ JDK (có headers) cho lúc build pemja
RUN JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 \
    pip3 install --no-cache-dir apache-flink==1.20.4

# Kafka connector (fat/shaded jar) cho Flink 1.20
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/
RUN chmod 644 /opt/flink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar

USER flink
