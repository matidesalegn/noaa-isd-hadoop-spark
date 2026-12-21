import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "mapreduce"


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_mapper_reads_station_from_file_name_and_skips_missing():
    m = load("mapper")
    lines = ["2024 01 01 00   -70  -130 10208   318    61 -9999 -9999 -9999",
             "2024 01 01 01 -9999  -130 10208   318    61 -9999 -9999 -9999",
             "short line"]
    out = list(m.map_lines(lines, "hdfs://nn/data/raw/isd-lite/year=2024/600010-99999-2024.gz"))
    assert out == ["600010-99999\t-70"]
    assert list(m.map_lines(lines, "unknown.txt")) == []


def test_reducer_groups_sorted_keys():
    r = load("reducer")
    sorted_input = ["A\t10\n", "A\t-50\n", "A\t300\n", "B\t5\n"]
    assert list(r.reduce_lines(sorted_input)) == ["A\t30.0\t-5.0\t3", "B\t0.5\t0.5\t1"]


def test_map_then_reduce_end_to_end():
    m, r = load("mapper"), load("reducer")
    lines = [f"2024 01 01 {h:02d}   {t}  -130 10208   318    61 -9999 -9999 -9999" for h, t in [(0, 100), (1, 250)]]
    mapped = sorted(m.map_lines(lines, "/x/634500-99999-2024.gz"))
    assert list(r.reduce_lines(mapped)) == ["634500-99999\t25.0\t10.0\t2"]
