# Una sola imagen para master, workers y cliente. Spark 3.5 + Delta 3.2 + Scala 2.12
FROM eclipse-temurin:17-jdk-jammy
ENV SPARK_VERSION=3.5.3 DELTA_VERSION=3.2.1 DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y python3 python3-pip curl procps && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir pyspark==${SPARK_VERSION} delta-spark==${DELTA_VERSION}
RUN ln -s $(python3 -c "import pyspark,os;print(os.path.dirname(pyspark.__file__))") /opt/spark
ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin PYSPARK_PYTHON=python3
# Descargamos las jars de Delta al construir la imagen (así los workers no necesitan internet después)
RUN curl -fL -o $SPARK_HOME/jars/delta-spark_2.12-${DELTA_VERSION}.jar https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar \
 && curl -fL -o $SPARK_HOME/jars/delta-storage-${DELTA_VERSION}.jar https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar
WORKDIR /app
