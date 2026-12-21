#!/bin/bash
# Entrypoint for every Hadoop role in docker-compose: one image, role chosen by argument.
set -euo pipefail
role=${1:?role}
case "$role" in
  namenode)
    if [ ! -d /data/nn/current ]; then
      echo "formatting HDFS namenode"
      hdfs namenode -format -nonInteractive -force -clusterId isd-cluster
    fi
    exec hdfs namenode ;;
  datanode)         exec hdfs datanode ;;
  resourcemanager)  exec yarn resourcemanager ;;
  nodemanager)      exec yarn nodemanager ;;
  historyserver)
    # MapReduce job history + Spark history server (event logs on HDFS).
    hdfs dfsadmin -safemode wait
    hdfs dfs -mkdir -p /spark-logs /yarn-logs /mr-history /apps/spark
    mapred historyserver &
    exec /opt/venv/bin/spark-class org.apache.spark.deploy.history.HistoryServer ;;
  client)           exec sleep infinity ;;
  *) exec "$@" ;;
esac
