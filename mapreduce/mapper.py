#!/usr/bin/env python3
"""Hadoop Streaming mapper: ISD-Lite line -> "station_id<TAB>air_temp_tenths".

The station id is only in the input file name, which Hadoop Streaming exposes as the
environment variable mapreduce_map_input_file.
"""
import os
import re
import sys

MISSING = "-9999"
FILE_RE = re.compile(r"([0-9A-Z]{6})-([0-9]{5})-([0-9]{4})\.gz$")


def station_id(path: str) -> str | None:
    m = FILE_RE.search(path)
    return f"{m.group(1)}-{m.group(2)}" if m else None


def map_lines(lines, path: str):
    sid = station_id(path)
    if sid is None:
        return
    for line in lines:
        fields = line.split()
        if len(fields) != 12 or fields[4] == MISSING:
            continue
        yield f"{sid}\t{fields[4]}"


if __name__ == "__main__":
    for out in map_lines(sys.stdin, os.environ.get("mapreduce_map_input_file", "")):
        print(out)
