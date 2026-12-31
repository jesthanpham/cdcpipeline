ARG SPARK_VERSION
FROM apache/spark:${SPARK_VERSION}-scala2.13-java17-python3-ubuntu
ARG ICEBERG_VERSION
USER root
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar /opt/spark/jars/
COPY spark-defaults.conf /opt/spark/conf/
COPY *.py /jobs/
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
