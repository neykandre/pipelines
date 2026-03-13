from __future__ import annotations

import argparse
import json

from pyspark.sql import functions as F

from _common import get_spark, load_source_meta, load_table_df, save_json
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--format", required=True, choices=["delta", "iceberg", "hudi"])
    parser.add_argument("--case-name", required=True)
    parser.add_argument("--fraction", type=float, required=True)
    parser.add_argument("--result-path", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    meta = load_source_meta()
    n_rows = int(meta["n_rows"])

    spark = get_spark(args.format, f"validate-{args.format}-concurrency")
    try:
        final_df = load_table_df(spark, args.format, args.case_name)
        affected_limit = int(round(n_rows * args.fraction))

        counts = (
            final_df
            .filter(F.col("id") < affected_limit)
            .groupBy("updated_marker")
            .count()
            .orderBy("updated_marker")
            .toPandas()
            .to_dict(orient="records")
        )

        payload = {
            "status": "ok",
            "format": args.format,
            "fraction": args.fraction,
            "final_marker_counts": counts,
        }
        save_json(Path(args.result_path), payload)
        print(json.dumps(payload, ensure_ascii=False))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())