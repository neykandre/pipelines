from __future__ import annotations

import argparse
import json

from _common import create_base_table, get_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--format", required=True, choices=["delta", "iceberg", "hudi"])
    parser.add_argument("--case-name", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = get_spark(args.format, f"prepare-{args.format}-concurrency")
    try:
        create_base_table(spark, args.format, args.case_name)
        print(json.dumps({"status": "ok", "format": args.format, "case_name": args.case_name}, ensure_ascii=False))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())