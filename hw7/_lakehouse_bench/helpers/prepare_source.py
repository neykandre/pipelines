
from __future__ import annotations

import argparse
import json

from _common import ensure_dirs, get_spark, build_source_df, source_dir, source_meta_path, clean_path, save_json


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-rows", type=int, required=True)
    parser.add_argument("--num-partitions", type=int, required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    ensure_dirs()
    clean_path(source_dir())

    spark = get_spark("plain", "prepare-source-dataset")
    try:
        df = build_source_df(spark, args.n_rows, args.num_partitions)
        (
            df.repartition(args.num_partitions)
            .write
            .mode("overwrite")
            .parquet(str(source_dir()))
        )
        payload = {
            "n_rows": args.n_rows,
            "num_partitions": args.num_partitions,
            "source_path": str(source_dir()),
        }
        save_json(source_meta_path(), payload)
        print(json.dumps(payload, ensure_ascii=False))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
