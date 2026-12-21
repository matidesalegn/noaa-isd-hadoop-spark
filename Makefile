# NOAA ISD-Lite on Hadoop (HDFS + YARN) with PySpark. `make help` lists targets.
SHELL := /bin/bash
YEARS ?= 2024
DC := docker compose
EDGE := $(DC) exec -T client

.PHONY: help build up down reset status download-sample download-full ingest pipeline mapreduce bench test lint shell

help:  ## Show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

build:  ## Build the single Hadoop + Spark image
	$(DC) build namenode

up:  ## Start HDFS, YARN, history servers and the edge node
	$(DC) up -d --wait
	@echo "NameNode http://localhost:9870  YARN http://localhost:8088  Spark history http://localhost:18080"

down:  ## Stop the cluster (keeps HDFS data)
	$(DC) down

reset:  ## Stop the cluster AND delete HDFS volumes
	$(DC) down --volumes

status:  ## HDFS and YARN health
	$(EDGE) hdfs dfsadmin -report | head -20
	$(EDGE) yarn node -list

download-sample:  ## 500 station files of 2024 (~30 MB), for a quick run
	python3 scripts/download_isd_lite.py --years 2024 --limit 500 --out data/landing/isd-lite

download-full:  ## Every station, YEARS (about 700 MB and 110M rows per year)
	python3 scripts/download_isd_lite.py --years $(YEARS) --out data/landing/isd-lite

ingest:  ## Copy landing files into HDFS (idempotent per year)
	$(EDGE) scripts/hdfs_ingest.sh $(YEARS)

pipeline:  ## bronze (compaction) -> silver (typed) -> gold (marts) on YARN
	$(EDGE) isd-pipeline all --years $(YEARS)

mapreduce:  ## Hadoop Streaming job on the raw files of the first year in YEARS
	$(EDGE) mapreduce/run_streaming.sh $(firstword $(YEARS))

bench:  ## Tuning experiments; results land in benchmarks/results
	$(EDGE) isd-bench --year $(firstword $(YEARS)) --repeats 3

test:  ## Unit tests inside the image (local Spark, no cluster needed)
	docker run --rm -e SPARK_CONF_DIR=/tmp --entrypoint python isd-hadoop/hadoop-spark:local -m pytest -q tests

lint:  ## Ruff
	ruff check src tests mapreduce scripts

shell:  ## Shell on the edge node
	$(DC) exec client bash
