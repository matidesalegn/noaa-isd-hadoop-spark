#!/usr/bin/env bash
# Classic MapReduce on YARN: yearly temperature extremes per station with Hadoop Streaming,
# read straight from the raw gzip files.
#
# Default input is WMO block 6 (USAF ids 600000-699999, African stations): ~1,000 files.
# Each gzip file becomes one map task (gzip is not splittable, and the station id lives
# only in the file name, so files cannot be combined into one split without losing it).
# That makes this job a direct measurement of the small-files cost on YARN.
#
# Usage: mapreduce/run_streaming.sh 2024 ['6*'] [reducers]
set -euo pipefail
year=${1:?year}; pattern=${2:-6*}; reducers=${3:-2}
out=/data/mr/station_extremes/year=$year
hdfs dfs -rm -r -f -skipTrash "$out" >/dev/null
start=$(date +%s)
mapred streaming \
  -D mapreduce.job.name="isd-station-extremes-$year" \
  -D mapreduce.job.reduces="$reducers" \
  -files mapreduce/mapper.py,mapreduce/reducer.py \
  -input "/data/raw/isd-lite/year=$year/$pattern.gz" \
  -output "$out" \
  -mapper "/opt/venv/bin/python mapper.py" \
  -reducer "/opt/venv/bin/python reducer.py"
echo "streaming job for $year ($pattern) finished in $(( $(date +%s) - start ))s"
hdfs dfs -cat "$out/part-*" | sort -t$'\t' -k2,2nr | head -5
