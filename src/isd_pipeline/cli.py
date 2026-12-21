"""isd-pipeline <bronze|silver|gold|all> --years 2023 2024 [--set key=value ...]"""
from __future__ import annotations

import argparse
import logging
import sys


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="isd-pipeline", description=__doc__)
    p.add_argument("command", choices=["bronze", "silver", "gold", "all"])
    p.add_argument("--years", type=int, nargs="+", required=True)
    p.add_argument("--config", default=None)
    p.add_argument("--set", nargs="*", default=[], help="override config, e.g. paths.raw=file:///x")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    from isd_pipeline import config
    from isd_pipeline.jobs import bronze, gold, silver
    from isd_pipeline.jobs.common import new_run_id, spark_session

    cfg = config.load(args.config, config.parse_set(args.set))
    run_id = new_run_id()
    spark = spark_session(f"isd-{args.command}-{'-'.join(map(str, args.years))}")
    try:
        steps = {"bronze": [bronze], "silver": [silver], "gold": [gold], "all": [bronze, silver, gold]}
        for mod in steps[args.command]:
            mod.run(spark, cfg, args.years, run_id)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
