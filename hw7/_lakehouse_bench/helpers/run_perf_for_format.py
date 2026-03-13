
from __future__ import annotations

import argparse
import json
from statistics import mean
from pathlib import Path

from pyspark.sql import functions as F

from _common import (
    apply_updates,
    create_base_table,
    force_full_scan,
    get_spark,
    human_mb,
    load_source_meta,
    load_table_df,
    now,
    path_size_bytes,
    read_source_df,
    build_updates_df,
    results_root,
    save_json,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--format", required=True, choices=["delta", "iceberg", "hudi"])
    parser.add_argument("--read-repeats", type=int, required=True)
    parser.add_argument("--fractions", nargs="+", type=float, required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    meta = load_source_meta()
    n_rows = int(meta["n_rows"])
    case_name = "performance"

    spark = get_spark(args.format, f"perf-{args.format}")
    try:
        t0 = now()
        spec = create_base_table(spark, args.format, case_name)
        initial_write_sec = now() - t0

        storage_bytes = path_size_bytes(spec["path"])
        storage_mb = human_mb(storage_bytes)

        # warm-up before read benchmark
        force_full_scan(load_table_df(spark, args.format, case_name))

        read_times = []
        for _ in range(args.read_repeats):
            t1 = now()
            force_full_scan(load_table_df(spark, args.format, case_name))
            read_times.append(now() - t1)

        update_rows = []
        for i, fraction in enumerate(args.fractions, start=1):
            spec = create_base_table(spark, args.format, case_name)
            source_df = read_source_df(spark)
            updates_df = build_updates_df(
                source_df=source_df,
                n_rows=n_rows,
                fraction=fraction,
                writer_tag=f"upd_{int(round(fraction * 100))}",
                ts_bump_days=i,
            )

            t2 = now()
            apply_updates(
                spark=spark,
                format_name=args.format,
                case_name=case_name,
                updates_df=updates_df,
            )
            update_sec = now() - t2

            observed = (
                load_table_df(spark, args.format, case_name)
                .filter(F.col("id") < int(round(n_rows * fraction)))
                .filter(F.col("updated_marker") == f"upd_{int(round(fraction * 100))}")
                .count()
            )

            update_rows.append(
                {
                    "fraction": fraction,
                    "fraction_pct": int(round(fraction * 100)),
                    "update_sec": update_sec,
                    "updated_rows_observed": int(observed),
                }
            )

        payload = {
            "format": args.format,
            "initial_write_sec": initial_write_sec,
            "storage_bytes": storage_bytes,
            "storage_mb": storage_mb,
            "read_times_sec": read_times,
            "read_mean_sec": mean(read_times),
            "updates": update_rows,
        }

        out_path = results_root() / f"performance_{args.format}.json"
        save_json(out_path, payload)
        print(json.dumps(payload, ensure_ascii=False))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
