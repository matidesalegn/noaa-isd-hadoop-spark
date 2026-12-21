#!/usr/bin/env python3
"""Hadoop Streaming reducer: per station, max/min air temperature (deg C) and hour count.

Input arrives sorted by key, so one station's values are contiguous.
"""
import sys


def reduce_lines(lines):
    current, tmax, tmin, n = None, None, None, 0
    for line in lines:
        key, _, value = line.rstrip("\n").partition("\t")
        if not value:
            continue
        v = int(value)
        if key != current:
            if current is not None:
                yield f"{current}\t{tmax / 10:.1f}\t{tmin / 10:.1f}\t{n}"
            current, tmax, tmin, n = key, v, v, 0
        tmax, tmin, n = max(tmax, v), min(tmin, v), n + 1
    if current is not None:
        yield f"{current}\t{tmax / 10:.1f}\t{tmin / 10:.1f}\t{n}"


if __name__ == "__main__":
    for out in reduce_lines(sys.stdin):
        print(out)
