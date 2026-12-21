# One image for every role: HDFS NameNode/DataNode, YARN ResourceManager/NodeManager,
# history servers and the edge (client) node that submits Spark jobs.
#   Hadoop 3.5.0 + Java 17 + Python 3.12 (from apache/hadoop) + Spark 4.1 (pip) + this project.
# NodeManagers need the same Python and packages as the driver, so PySpark executors run
# the exact environment the job was tested in.
ARG BASE_IMAGE=apache/hadoop:3.5.0
FROM ${BASE_IMAGE}
ARG SPARK_VERSION=4.1.1

USER root
COPY requirements.lock /tmp/requirements.lock
RUN python3 -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir "pyspark==${SPARK_VERSION}" -r /tmp/requirements.lock
ENV PATH=/opt/venv/bin:$PATH \
    SPARK_HOME=/opt/venv/lib/python3.12/site-packages/pyspark \
    SPARK_CONF_DIR=/opt/spark-conf \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYTHONUNBUFFERED=1

COPY docker/hadoop/conf/*.xml /opt/hadoop/etc/hadoop/
COPY docker/spark/spark-defaults.conf /opt/spark-conf/spark-defaults.conf
COPY docker/hadoop/start.sh /usr/local/bin/start-role
RUN mkdir -p /data/nn /data/dn /data/tmp /opt/hadoop/logs \
    && chown -R hadoop /data /opt/hadoop/logs /opt/spark-conf

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN /opt/venv/bin/pip install --no-cache-dir --no-deps . && chown -R hadoop /app
COPY config ./config
COPY mapreduce ./mapreduce
COPY scripts ./scripts
COPY tests ./tests
COPY benchmarks ./benchmarks
USER hadoop
ENTRYPOINT ["start-role"]
CMD ["client"]
