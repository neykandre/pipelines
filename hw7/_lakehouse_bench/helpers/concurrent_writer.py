
from __future__ import annotations

import argparse
import json
import time
import traceback
from pathlib import Path
from py4j.protocol import Py4JJavaError

from _common import (
    apply_updates,
    build_updates_df,
    get_spark,
    load_source_meta,
    read_source_df,
    save_json,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--format", required=True, choices=["delta", "iceberg", "hudi"])
    parser.add_argument("--case-name", required=True)
    parser.add_argument("--writer-tag", required=True)
    parser.add_argument("--fraction", type=float, required=True)
    parser.add_argument("--ts-bump-days", type=int, required=True)
    parser.add_argument("--start-ts", type=float, required=True)
    parser.add_argument("--result-path", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    meta = load_source_meta()
    n_rows = int(meta["n_rows"])

    while time.time() < args.start_ts:
        time.sleep(0.05)

    spark = get_spark(args.format, f"concurrent-{args.format}-{args.writer_tag}")
    payload = {
        "format": args.format,
        "writer_tag": args.writer_tag,
        "fraction": args.fraction,
    }

    try:
        source_df = read_source_df(spark)
        updates_df = build_updates_df(
            source_df=source_df,
            n_rows=n_rows,
            fraction=args.fraction,
            writer_tag=args.writer_tag,
            ts_bump_days=args.ts_bump_days,
        )

        t0 = time.perf_counter()
        apply_updates(
            spark=spark,
            format_name=args.format,
            case_name=args.case_name,
            updates_df=updates_df,
            hudi_concurrency_mode="occ_filesystem" if args.format == "hudi" else None,
        )
        elapsed = time.perf_counter() - t0

        payload.update(
            {
                "status": "success",
                "elapsed_sec": elapsed,
                "error": None,
            }
        )
        save_json(Path(args.result_path), payload)
        print(json.dumps(payload, ensure_ascii=False))
        return 0

    except Exception as exc:
        java_error = None
        if isinstance(exc, Py4JJavaError):
            try:
                java_error = exc.java_exception.toString()
            except Exception:
                java_error = None
        payload.update({
            "status": "failed",
            "elapsed_sec": None,
            "error": str(exc),
            "java_error": java_error,
            "traceback": traceback.format_exc(),
        }
        )
        save_json(Path(args.result_path), payload)
        print(json.dumps(payload, ensure_ascii=False))
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
