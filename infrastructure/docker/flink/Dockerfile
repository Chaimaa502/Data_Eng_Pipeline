FROM flink:1.18.1-scala_2.12

ARG ICEBERG_VERSION=1.6.1
ARG HADOOP_VERSION=3.3.6
ARG KAFKA_CONNECTOR_VERSION=3.1.0-1.18

RUN curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.18/${ICEBERG_VERSION}/iceberg-flink-runtime-1.18-${ICEBERG_VERSION}.jar" \
      -o /opt/flink/lib/iceberg-flink-runtime.jar \
    && curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      -o /opt/flink/lib/iceberg-aws-bundle.jar \
    && curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
      -o /opt/flink/lib/hadoop-aws.jar \
    && curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/${HADOOP_VERSION}/hadoop-client-api-${HADOOP_VERSION}.jar" \
      -o /opt/flink/lib/hadoop-client-api.jar \
    && curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/${HADOOP_VERSION}/hadoop-client-runtime-${HADOOP_VERSION}.jar" \
      -o /opt/flink/lib/hadoop-client-runtime.jar \
    && curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
      -o /opt/flink/lib/flink-sql-connector-kafka.jar

# The checkpoint directory is backed by a named volume. Docker creates an empty
# volume as root-owned, but the Flink process runs as the unprivileged "flink"
# user, so the directory must exist with the right ownership in the image.
RUN mkdir -p /opt/flink/checkpoints \
    && chown -R flink:flink /opt/flink/checkpoints

COPY infrastructure/docker/flink/flink-conf.yaml /opt/flink/conf/flink-conf.yaml
