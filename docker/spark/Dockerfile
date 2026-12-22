# Image unique pour Spark Master, Spark Workers et Jupyter (driver).
# Même Python, même Spark, mêmes jars partout -> pas de conflit driver/executors.
# Image officielle Apache Spark multi-architecture (amd64 + arm64 / Apple Silicon).
FROM spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# ---- Jars supplémentaires ---------------------------------------------------
# S3A (MinIO)       : hadoop-aws doit correspondre à Hadoop 3.3.4 embarqué dans Spark 3.5.3
# Kafka (Parties 4-5): connecteur Structured Streaming
# Delta Lake (P5)   : delta-spark 3.2.0 (compatible Spark 3.5.x)
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; cd /opt/spark/jars; \
    wget -q ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar; \
    wget -q ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar; \
    wget -q ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar; \
    wget -q ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar; \
    wget -q ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar; \
    wget -q ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; \
    wget -q ${MAVEN}/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar; \
    wget -q ${MAVEN}/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar; \
    chmod 644 /opt/spark/jars/*.jar

# ---- Python : Jupyter + bibliothèques d'analyse -------------------------------
RUN pip3 install --no-cache-dir \
        jupyterlab==4.2.5 \
        numpy==1.26.4 \
        pandas==2.2.3 \
        pyarrow==17.0.0 \
        matplotlib==3.9.2 \
        kafka-python==2.0.2

# PySpark est fourni par la distribution Spark (même version que le cluster)
ENV SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH
RUN test -f /opt/spark/python/lib/py4j-0.10.9.7-src.zip && python3 -c "import pyspark; print('pyspark', pyspark.__version__)"

# ---- GraphFrames (Partie 6) ----------------------------------------------------
# 0.10.1 : version pour Spark 3 / Scala 2.12, publiée sur Maven Central en deux jars.
# --no-deps : numpy est déjà installé, et pyspark ne doit pas être remplacé.
ARG GRAPHFRAMES=0.10.1
RUN set -eux; cd /opt/spark/jars; \
    wget -q ${MAVEN}/io/graphframes/graphframes-spark3_2.12/${GRAPHFRAMES}/graphframes-spark3_2.12-${GRAPHFRAMES}.jar; \
    wget -q ${MAVEN}/io/graphframes/graphframes-graphx-spark3_2.12/${GRAPHFRAMES}/graphframes-graphx-spark3_2.12-${GRAPHFRAMES}.jar; \
    chmod 644 graphframes-*.jar; \
    pip3 install --no-cache-dir --no-deps graphframes-py==${GRAPHFRAMES}

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

WORKDIR /workspace
