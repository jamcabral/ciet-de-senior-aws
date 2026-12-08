# Ambiente local equivalente ao AWS Glue 6.1:
# Spark 4.1.3, Python 3.14, Java 17, Scala 2.13 e Apache Iceberg 1.11.0.
FROM python:3.14-slim-bookworm

ARG SPARK_VERSION=4.1.3
ARG ICEBERG_VERSION=1.11.0

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    pyspark==${SPARK_VERSION} \
    pytest==8.3.4 \
    ruff==0.8.4

# O runtime do Iceberg entra na pasta de jars do PySpark: fica disponível sem --packages
# (a demonstração não depende de internet).
RUN SPARK_JARS="$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && curl -fsSL -o "${SPARK_JARS}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar"

ENV PYTHONPATH=/workspace/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SALDO_AMBIENTE=local \
    SALDO_WAREHOUSE=/workspace/.warehouse

WORKDIR /workspace
