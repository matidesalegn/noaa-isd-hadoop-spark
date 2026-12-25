# NOAA ISD on Hadoop: HDFS, YARN, PySpark and MapReduce at scale

Hourly weather from about 13,000 stations worldwide (NOAA Integrated Surface Database,
ISD-Lite), processed on a real Hadoop cluster: HDFS with replication, YARN scheduling Spark
and MapReduce side by side, small-file compaction, partitioned Parquet, and measured
performance tuning. The gold layer includes an Africa heat-stress mart (extreme-heat and
dangerous wet-bulb days per country and month).

![Walkthrough](docs/images/walkthrough.gif)

[Watch the 1080p walkthrough (MP4)](docs/video/walkthrough.mp4) or [on YouTube](https://youtu.be/b957QpN2IrM). It is a captioned slideshow made
from saved benchmark results and figures from this README, not a screen recording.

```
make up && make download-full YEARS="2023 2024" && make ingest pipeline YEARS="2023 2024"
```

## Architecture

```mermaid
flowchart LR
  S3[NOAA ISD-Lite on AWS<br/>13k gzip files per year] -->|download_isd_lite.py| L[landing]
  L -->|hdfs_ingest.sh<br/>staged + atomic rename| RAW[(HDFS raw<br/>small files)]
  subgraph YARN[YARN: 2 NodeManagers x 5.5 GB, 4 cores in all]
    B[bronze<br/>compaction to 128 MB Parquet]
    SV[silver<br/>typed hourly, year/month partitions]
    G[gold<br/>station-day, country-month,<br/>Africa heat stress]
    MR[MapReduce<br/>Hadoop Streaming]
    BEN[isd-bench<br/>tuning experiments]
  end
  RAW --> B --> SV --> G
  RAW --> MR
  SV --> BEN
  subgraph HDFS[HDFS: NameNode + 2 DataNodes, replication 2]
    RAW
  end
  HS[Spark + MapReduce<br/>history servers]
  YARN -.event logs.-> HS
```

| Service | Role | UI |
|---|---|---|
| namenode | HDFS metadata | http://localhost:9870 |
| datanode1, datanode2 | HDFS blocks (replication 2) | |
| resourcemanager | YARN scheduler | http://localhost:8088 |
| nodemanager1, nodemanager2 | YARN containers, 5.5 GB each, placed by memory | |
| historyserver | Spark history (event logs on HDFS) + MapReduce job history | http://localhost:18080 |
| client | edge node: `hdfs`, `spark-submit`, `mapred streaming` | |

## Results on real data

ISD-Lite 2023 and 2024: 26,533 gzip files, 1.33 GB, 148,254,275 hourly observations.
Measured on the cluster above, running in a 4-vCPU, 16 GB cloud container.

| Step | Input | Output | Time |
|---|---|---|---:|
| ingest into HDFS (`-put -t 16`) | 26,533 files | 2 year directories | 2 min 30 s |
| bronze: compaction | 26,533 gzip files | 14 Parquet files (~110 MB each) | 4 min 45 s |
| silver: parse, validate, de-duplicate, sort | 148.3M lines | 148,254,275 rows, 24 month partitions | 11 min 24 s to 11 min 46 s |
| gold: station-day, country-month, Africa | 148.3M rows | 5,585 country-months | 1 min 11 s |

All quality checks passed: no unparseable lines, no duplicate station-hours, 1.6% of hours without an air temperature
(limit 25%), and one row per station and hour.

### MapReduce vs Spark on the same small files

`mapreduce/run_streaming.sh` computes each station's yearly temperature extremes with Hadoop
Streaming, straight from the raw gzip files of the 1,003 African stations (WMO block 6) for
2024: 32 MB, 3.48M lines, one map task per file.

| Engine | Input | Time |
|---|---|---:|
| MapReduce (Hadoop Streaming, Python mapper and reducer) | 1,003 files | 26 min 47 s |
| Spark (same input, same result) | 1,003 files | 13.4 s |

The MapReduce job spent 10,500 task-seconds in its 1,003 map tasks, about 10 seconds each,
almost all of it starting a JVM and a Python process for a 32 KB file. YARN places
containers by memory here, so about six or seven of them shared the 4 cores at a time. That is
the small-files problem in one number. The raw output also surfaced 59 to 60 °C readings at
South African stations, so silver now nulls anything above 57 °C (the world record is 56.7 °C).

### Tuning experiments

`isd-bench --year 2024` on 73.7M hourly rows, each variant run twice, median shown.
Full results: [benchmarks/results/](benchmarks/results/).

| Question | Variant A | Variant B | Result |
|---|---|---|---|
| Small files | raw: 13,174 gzip files, 126.4 s | bronze: 7 Parquet files, 42.3 s | **3.0x faster** after compaction |
| File format (one year, selective query) | CSV gzip: 1,006 MB, 31.5 s | Parquet zstd: 591 MB, 0.34 s | **41% smaller, ~90x faster** (column pruning + row-group statistics) |
| Compression codec | Parquet snappy: 662 MB, 0.59 s | Parquet zstd: 591 MB, 0.34 s | zstd 11% smaller; ORC zstd was 739 MB |
| Join strategy (73M rows x stations) | sort-merge: 32.9 s | broadcast hash: 7.0 s | **4.7x faster** |
| Adaptive Query Execution (400 shuffle partitions) | AQE off: 11.2 s | AQE on: 7.4 s | **1.5x faster** (coalesces empty partitions) |
| Skewed join key (US = 30% of rows) | no handling: 28.5 s | AQE skew join: 26.7 s, salting: 24.9 s | 6% and 13% faster |

Two honest notes. Partitioning silver by month gave no extra speed for the month-and-station
filter (0.44 s against 0.34 s unpartitioned), because the files are sorted by station and
Parquet statistics already skip almost everything at this size; partitioning pays off for
reprocessing and retention. The skew gains are small because with 4 cores the skewed task
is only one of a few running at once; on a wider cluster the straggler dominates.

### Tuning I did along the way

- **Silver: one shuffle instead of two.** The first version de-duplicated with a window on
  `(station_id, obs_ts)` and then repartitioned by `(year, month)` for the write: two full
  shuffles of 148M rows. Keying the window on `(year, month, station_id, obs_ts)` lets the
  single `repartition(year, month)` satisfy it, and the final sort reuses the window's order.
  The physical plan went from two exchanges to one, and silver from 794 s to 684 s.
- **A YARN outage caused by disk, not memory.** The first silver run lost every executor.
  The NodeManagers had marked themselves unhealthy because shuffle spills pushed the shared
  disk past the 98% utilisation limit I had set (YARN's default is 90%). I moved the health check to a free-space
  threshold (2 GB), freed space, and cut the shuffle above.
- **A data quality check that cost as much as the job.** The bad-line check re-ran the whole
  parse twice. It now filters bronze on the column count alone.

## Engineering practices

- One image for every Hadoop role, so YARN executors run exactly the tested Python environment.
- Idempotent writes everywhere: dynamic partition overwrite for Spark, staged directory plus
  atomic rename for HDFS ingest, skip-if-complete downloads.
- Small files compacted to block-sized Parquet before any heavy processing.
- Defensive parsing for Spark 4 ANSI mode (`try_cast`, `get`, `try_make_timestamp`).
- Data quality results appended to a Parquet table on HDFS; error checks stop the job.
- Spark jars uploaded once to HDFS (`spark.yarn.archive`); event logs on HDFS for the
  history server; YARN log aggregation on.
- Unit tests for parsing, derived variables, gold logic and the MapReduce mapper and reducer,
  passing locally. The CI workflow is set up to run lint, the unit tests and the whole cluster end
  to end on a slice of real data; it has not run on GitHub yet.

Design choices are explained in [docs/decisions.md](docs/decisions.md).

## Quick start

Needs Docker with Compose, 4 cores and about 12 GB of free memory.

```bash
make build up                      # HDFS + YARN + history servers + edge node
make download-sample               # 500 station files of 2024 (~30 MB), spread over the world
make ingest pipeline YEARS=2024
make mapreduce YEARS=2024          # Hadoop Streaming on African stations (WMO block 6)
make bench YEARS=2024              # tuning experiments -> benchmarks/results/
```

Full scale: `make download-full YEARS="2015 2016 ... 2025"` (about 74M rows a year), then
`make ingest pipeline` with the same years.

## Project layout

```
docker/Dockerfile               one image: Hadoop 3.5 + Java 17 + Python 3.12 + Spark 4.1
docker/hadoop/conf/             core, hdfs, yarn, mapred site files
docker/spark/spark-defaults.conf  Spark on YARN settings
scripts/                        download_isd_lite.py, hdfs_ingest.sh
src/isd_pipeline/
  parsing.py                    ISD-Lite parsing, humidity, wet-bulb (pure functions)
  jobs/                         bronze (compaction), silver, gold
  quality.py                    data quality checks
  bench.py                      tuning experiments
mapreduce/                      Hadoop Streaming mapper, reducer, runner
benchmarks/results/             measured results (JSON + Markdown)
tests/                          unit tests
```

## Data and licences

- Code: MIT License, copyright (c) 2026 Matiwos Desalegn. See [LICENSE](LICENSE).
- Data: [NOAA Integrated Surface Database (ISD-Lite)](https://www.ncei.noaa.gov/products/land-based-station/integrated-surface-database),
  read from the NOAA Open Data Dissemination bucket on AWS. NOAA data are U.S. Government
  works; some non-U.S. data carry WMO sharing conditions, so this repository stores none of
  it. ISD-Lite is a subset of ISD with only basic quality control, which is why silver
  applies its own bounds.
- Every component is open source: Apache Hadoop, Apache Spark, Python.
