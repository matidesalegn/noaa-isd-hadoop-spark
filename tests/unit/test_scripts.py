"""The download sample, the HDFS ingest and the YARN settings, without a cluster."""
import importlib.util
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def downloader():
    spec = importlib.util.spec_from_file_location("download_isd_lite", ROOT / "scripts" / "download_isd_lite.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_sample_reaches_the_african_stations_the_mapreduce_job_reads():
    # 13,174 files as in 2024: ids from 000000 up, about 1 in 13 of them in WMO block 6.
    keys = [(f"isd-lite/data/2024/{i * 75:06d}-99999-2024.gz", 1) for i in range(13_174)]
    picked = downloader().sample(keys, 500)
    assert len(picked) == len(set(picked)) == 500
    assert sum(Path(k).name.startswith("6") for k, _ in picked) >= 30
    assert picked == downloader().sample(keys[::-1], 500)  # same files on every run
    assert downloader().sample(keys, 0) == keys and downloader().sample(keys, 99_999) == keys


FAKE_HDFS = """#!/usr/bin/env bash
echo "$*" >> "$CALLS"
if [ "$2" = "-count" ] && [ "$3" != "-h" ]; then echo "1 $HDFS_COUNT $3"; fi
"""


@pytest.mark.skipif(not shutil.which("bash"), reason="needs bash")
@pytest.mark.parametrize(("in_hdfs", "uploads"), [
    ("2 30", False),  # same files, same bytes: skip
    ("2 25", True),  # same number of files, but NOAA added hours to one of them
    ("1 10", True),
    ("", True),  # the year is not in HDFS yet
])
def test_ingest_skips_a_year_only_when_nothing_changed(tmp_path, in_hdfs, uploads):
    year = tmp_path / "landing" / "isd-lite" / "year=2026"
    year.mkdir(parents=True)
    (year / "600010-99999-2026.gz").write_bytes(b"x" * 10)
    (year / "600020-99999-2026.gz").write_bytes(b"x" * 20)
    fake = tmp_path / "bin" / "hdfs"
    fake.parent.mkdir()
    fake.write_text(FAKE_HDFS if in_hdfs else FAKE_HDFS.replace('echo "1 $HDFS_COUNT $3"', "exit 1"))
    fake.chmod(0o755)
    calls = tmp_path / "calls"
    env = {**os.environ, "PATH": f"{fake.parent}:{os.environ['PATH']}", "CALLS": str(calls), "HDFS_COUNT": in_hdfs,
           "LANDING": str(tmp_path / "landing")}
    subprocess.run(["bash", str(ROOT / "scripts" / "hdfs_ingest.sh"), "2026"], env=env, check=True,  # noqa: S603, S607
                   capture_output=True)
    assert ("-put -t 16" in calls.read_text()) is uploads


def test_yarn_site_sets_nothing_the_scheduler_file_overrides():
    # capacity-scheduler.xml is loaded after yarn-site.xml, so these settings would have no effect here.
    # The image has no docker/ folder: there the file is where Hadoop reads it, in HADOOP_CONF_DIR.
    folders = [ROOT / "docker" / "hadoop" / "conf", Path(os.environ.get("HADOOP_CONF_DIR", "/nonexistent"))]
    found = [f / "yarn-site.xml" for f in folders if (f / "yarn-site.xml").exists()]
    if not found:
        pytest.skip("no yarn-site.xml in the repository or in HADOOP_CONF_DIR")
    text = found[0].read_text()
    assert "<name>yarn.resourcemanager.hostname</name>" in text  # this project's file, not Hadoop's empty default
    assert "<name>yarn.scheduler.capacity." not in text
