# Spark 3.5.3 / Scala 2.12 / Java 17 / Python 3.10 (Ubuntu base of the official image).
# Connector versions must match Spark+Scala: spark-sql-kafka-0-10_2.12:3.5.3, hadoop-aws 3.3.4 (Hadoop of Spark 3.5.3).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
ARG MVN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars && \
    curl -fsSLO $MVN/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSLO $MVN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSLO $MVN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -fsSLO $MVN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar && \
    curl -fsSLO $MVN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSLO $MVN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PROJECT_ROOT=/app PYTHONPATH=/app/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
RUN pip install --no-cache-dir "numpy==1.26.4" "pandas==2.2.3" "pyarrow==17.0.0" "pyyaml==6.0.2" \
    "jsonschema==4.23.0" "redis==5.2.1" "boto3==1.35.99" "kafka-python==2.0.2" "pytest==8.3.4" "fakeredis==2.26.2"
COPY pyproject.toml ./
COPY src ./src
COPY scripts ./scripts
COPY config ./config
COPY schemas ./schemas
COPY tests ./tests
COPY data/sample ./data/sample
RUN mkdir -p /checkpoints && chown -R spark:spark /checkpoints /app
USER spark
