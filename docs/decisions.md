# Design decisions

## 1. A real Hadoop cluster, not Spark local mode

The point of this project is to show work on HDFS and YARN: block placement and replication,
container sizing, the small-files cost, MapReduce and Spark sharing one resource manager.
docker-compose runs 1 NameNode, 2 DataNodes (replication 2), 1 ResourceManager, 2
NodeManagers, the MapReduce job history server, the Spark history server and an edge node.
All roles use one image (Hadoop 3.5.0, Java 17, Python 3.12, Spark 4.1), so YARN executors
run exactly the Python environment the driver was tested with.

## 2. Container sizing

Each NodeManager offers 2 vcores and 5.5 GB. Spark runs 2 executors x 2 cores x 3 GB
(+768 MB overhead), and the YARN application master takes 768 MB, so a job fills the cluster
without over-committing memory. YARN places containers by memory only here, the default of
Hadoop's `capacity-scheduler.xml`; the 2 vcores per node are reported, not enforced. That is
what lets both 2-core executors and the application master fit on 4 vcores, and it is why the
MapReduce job ran more than four map tasks at a time on 4 cores (10,500 task-seconds in 1,607
seconds). Spark's jars are uploaded once to HDFS
(`spark.yarn.archive`), so a submit does not copy 300 MB of jars every time.

## 3. The small-files problem, and why bronze exists

ISD-Lite is one gzip file per station per year: about 13,000 files a year averaging 50 KB.
On HDFS every file and block costs NameNode heap, and since gzip cannot be split, each file
is at least one task's worth of open-read-close overhead. Bronze rewrites every line,
unchanged, into Parquet files sized to the 128 MB block, partitioned by year. The benchmark
`small_files` measures the same query on both layouts.

## 4. MapReduce with one mapper per file

The station id exists only in the file name. Hadoop Streaming exports the input file name to
the mapper process once, at start-up, so combining several files into one split
(`CombineTextInputFormat`) would attribute every line to the first file's station. The
streaming job therefore keeps one map task per file. That is correct, and it doubles as a
measurement of the small-files cost on YARN. Spark has no such limit: `input_file_name()` is
evaluated per row.

## 5. Idempotent, partitioned writes

Every job writes with `partitionOverwriteMode=dynamic`: re-running a year replaces only that
year's (or month's) partitions. Silver is partitioned by year and month and sorted by station
and time inside each file, so station and time filters skip most row groups.

## 6. Parse defensively (Spark 4 ANSI mode)

Spark 4 enables ANSI SQL, where a bad cast or an out-of-range array index fails the job. The
parser uses `try_cast`, `get` and `try_make_timestamp`, flags malformed lines (`parse_ok`),
and nulls physically impossible values instead of crashing on one bad line in 150 million. The
quality report counts malformed lines, lines that gave no row for any reason, and hours without
a temperature (which includes the impossible ones).

## 7. Derived variables a climate analyst would ask for

Relative humidity (Magnus formula) and wet-bulb temperature (Stull 2011) are added in silver.
Gold counts extreme-heat days (≥ 40 °C) and days with a wet-bulb maximum ≥ 28 °C, a common
threshold for dangerous outdoor work, per country and month, with an Africa view.

## 8. Measure, don't assume

`isd-bench` runs each tuning question (file format, partition pruning, join strategy, AQE,
skew handling) as A/B variants of the same query, uses the `noop` sink so writing results is
not timed, repeats each variant and reports the median. Results are committed under
`benchmarks/results/` with the cluster shape they were measured on.
