#!/usr/bin/env python3
"""Download NOAA ISD-Lite station-year files from the NOAA Open Data Dissemination
bucket on AWS (public, no credentials needed).

Idempotent: a file that already exists with the expected size is skipped, so the
script can be re-run after a failure and only fetches what is missing.

Usage:
    python scripts/download_isd_lite.py --years 2023 2024 --out data/landing/isd-lite
    python scripts/download_isd_lite.py --years 2024 --limit 500   # sample mode
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import logging
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

BUCKET_URL = "https://noaa-isd-pds.s3.amazonaws.com"
METADATA_FILES = ("isd-history.csv",)
_KEY_RE = re.compile(r"<Key>([^<]+)</Key>.*?<Size>(\d+)</Size>", re.S)
_TOKEN_RE = re.compile(r"<NextContinuationToken>([^<]+)</NextContinuationToken>")

log = logging.getLogger("download_isd_lite")


def _get(url: str, retries: int = 4, timeout: int = 60) -> bytes:
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 (fixed https host)
                return resp.read()
        except Exception as exc:  # network errors are retried with backoff
            if attempt == retries:
                raise
            wait = 2**attempt
            log.warning("GET %s failed (%s), retry %d in %ss", url, exc, attempt, wait)
            time.sleep(wait)
    raise RuntimeError("unreachable")


def list_year(year: int) -> list[tuple[str, int]]:
    """Return (key, size) for every ISD-Lite file of a year, following pagination."""
    keys: list[tuple[str, int]] = []
    token = None
    while True:
        params = {"list-type": "2", "prefix": f"isd-lite/data/{year}/", "max-keys": "1000"}
        if token:
            params["continuation-token"] = token
        body = _get(f"{BUCKET_URL}/?{urllib.parse.urlencode(params)}").decode()
        keys += [(k, int(s)) for k, s in _KEY_RE.findall(body) if k.endswith(".gz")]
        m = _TOKEN_RE.search(body)
        if not m:
            return keys
        token = m.group(1)


def sample(keys: list[tuple[str, int]], limit: int) -> list[tuple[str, int]]:
    """`limit` files spread evenly over the sorted list, the same ones on every run.

    Station ids follow WMO blocks, so the first few hundred are mostly in northern Europe. An even
    spread keeps every region, including block 6 (Africa), which the MapReduce job reads.
    """
    keys = sorted(keys)
    if not limit or limit >= len(keys):
        return keys
    return [keys[i * len(keys) // limit] for i in range(limit)]


def fetch(key: str, size: int, out_dir: Path) -> int:
    year = key.split("/")[2]
    target = out_dir / f"year={year}" / Path(key).name
    if target.exists() and target.stat().st_size == size:
        return 0
    target.parent.mkdir(parents=True, exist_ok=True)
    data = _get(f"{BUCKET_URL}/{key}")
    if len(data) != size:
        raise OSError(f"size mismatch for {key}: {len(data)} != {size}")
    tmp = target.with_suffix(".part")
    tmp.write_bytes(data)
    tmp.replace(target)  # atomic rename: no half-written files in landing
    return size


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--years", type=int, nargs="+", required=True)
    p.add_argument("--out", type=Path, default=Path("data/landing/isd-lite"))
    p.add_argument("--limit", type=int, default=0, help="files per year, spread over all stations (0 = all)")
    p.add_argument("--workers", type=int, default=32)
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    args.out.mkdir(parents=True, exist_ok=True)
    meta_dir = args.out.parent / "isd-metadata"
    meta_dir.mkdir(parents=True, exist_ok=True)
    for name in METADATA_FILES:
        (meta_dir / name).write_bytes(_get(f"{BUCKET_URL}/{name}"))

    todo: list[tuple[str, int]] = []
    for year in args.years:
        keys = sample(list_year(year), args.limit)
        log.info("year %s: %d files, %.1f MB", year, len(keys), sum(s for _, s in keys) / 1e6)
        todo += keys

    started, fetched, failed = time.time(), 0, []
    with cf.ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(fetch, k, s, args.out): k for k, s in todo}
        for i, fut in enumerate(cf.as_completed(futures), 1):
            try:
                fetched += fut.result()
            except Exception as exc:
                failed.append(futures[fut])
                log.error("failed %s: %s", futures[fut], exc)
            if i % 2000 == 0:
                log.info("%d/%d files done", i, len(todo))
    log.info("done: %d files, %.1f MB new, %.0fs, %d failed",
             len(todo), fetched / 1e6, time.time() - started, len(failed))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
