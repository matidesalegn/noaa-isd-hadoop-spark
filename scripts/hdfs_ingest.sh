#!/usr/bin/env bash
# Copy downloaded ISD-Lite files from the landing folder into HDFS, one year at a time.
# Idempotent: a year whose file count and total size already match is skipped (NOAA extends the
# files of the current year, so the count alone would hide new data); otherwise the year is
# staged in a temp dir and swapped in with a rename, so readers never see half a year.
# Usage (on the edge node): scripts/hdfs_ingest.sh 2023 2024
set -euo pipefail
LANDING=${LANDING:-/landing}
RAW=${RAW:-/data/raw/isd-lite}
META=${META:-/data/raw/isd-metadata}

hdfs dfsadmin -safemode wait >/dev/null
hdfs dfs -mkdir -p "$RAW" "$META"
hdfs dfs -put -f "$LANDING/isd-metadata/isd-history.csv" "$META/isd-history.csv"

# Upload Spark's jars once so every YARN job reuses them from HDFS (spark.yarn.archive)
if ! hdfs dfs -test -e /apps/spark/spark-jars.zip; then
  tmp=$(mktemp -d); (cd "$SPARK_HOME/jars" && python3 -m zipfile -c "$tmp/spark-jars.zip" .)
  hdfs dfs -mkdir -p /apps/spark && hdfs dfs -put -f "$tmp/spark-jars.zip" /apps/spark/ && rm -rf "$tmp"
fi

for year in "$@"; do
  src="$LANDING/isd-lite/year=$year"
  local_n=$(find "$src" -name '*.gz' | wc -l)
  local_bytes=$(find "$src" -name '*.gz' -printf '%s\n' | awk '{n += $1} END {print n + 0}')
  read -r hdfs_n hdfs_bytes < <(hdfs dfs -count "$RAW/year=$year" 2>/dev/null | awk '{print $2, $3}' || true; echo "0 0")
  if [ "$local_n" -gt 0 ] && [ "$local_n $local_bytes" = "$hdfs_n $hdfs_bytes" ]; then
    echo "year $year: $hdfs_n files already in HDFS, skipping"; continue
  fi
  echo "year $year: uploading $local_n files"
  start=$(date +%s)
  hdfs dfs -rm -r -f -skipTrash "$RAW/_staging_$year" >/dev/null
  hdfs dfs -mkdir -p "$RAW/_staging_$year"
  # -t: parallel upload threads; small files are latency bound, not bandwidth bound
  hdfs dfs -put -t 16 "$src"/*.gz "$RAW/_staging_$year/"
  hdfs dfs -rm -r -f -skipTrash "$RAW/year=$year" >/dev/null
  hdfs dfs -mv "$RAW/_staging_$year" "$RAW/year=$year"
  echo "year $year: done in $(( $(date +%s) - start ))s"
done
hdfs dfs -count -h "$RAW"/*
