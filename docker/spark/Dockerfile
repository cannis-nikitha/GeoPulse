# GeoPulse Spark runtime: Apache Spark 3.5.6 (Java 17, Python 3) + Kafka connector.
FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu

USER root

# Python libraries needed by PySpark ML (numpy) and pandas interop.
RUN pip install --no-cache-dir "numpy<2.3" "pandas>=2.1,<2.4" "pyarrow>=15,<21" python-dotenv "happybase>=1.2" "pytest>=8"

# Bake the Kafka source/sink connector into the image so streaming jobs need no
# runtime Maven download (versions match Spark 3.5.6 / Scala 2.12).
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.6/spark-sql-kafka-0-10_2.12-3.5.6.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.6/spark-token-provider-kafka-0-10_2.12-3.5.6.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/workspace \
    PYSPARK_PYTHON=python3 \
    PATH="/opt/spark/bin:${PATH}"
WORKDIR /workspace
