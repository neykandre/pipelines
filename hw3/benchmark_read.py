import argparse
import time
import statistics
from typing import Callable, Dict, List, Tuple

from pyspark.sql import SparkSession, functions as F, types as T


def json_schema():
    return T.StructType([
        T.StructField("row_id", T.LongType(), True),
        T.StructField("user_id", T.IntegerType(), True),
        T.StructField("item_id", T.IntegerType(), True),
        T.StructField("session_id", T.IntegerType(), True),
        T.StructField("ts", T.TimestampType(), True),
        T.StructField("dt", T.DateType(), True),
        T.StructField("country", T.StringType(), True),
        T.StructField("amount", T.DoubleType(), True),
        T.StructField("is_fraud", T.BooleanType(), True),
        T.StructField("payload", T.StringType(), True),
        T.StructField("meta", T.StructType([
            T.StructField("device", T.StringType(), True),
            T.StructField("app_ver", T.StringType(), True),
            T.StructField("campaign", T.StringType(), True),
        ]), True),
        T.StructField("tags", T.ArrayType(T.StringType(), True), True),
    ])


def read_df(spark: SparkSession, fmt: str, path: str):
    r = spark.read
    if fmt == "json":
        return r.schema(json_schema()).json(path)
    if fmt == "parquet":
        return r.parquet(path)
    if fmt == "avro":
        return r.format("avro").load(path)
    raise ValueError(f"Unknown format: {fmt}")


def measure(action: Callable[[], float], repeats: int) -> Dict[str, float]:
    times = []
    last_val = None
    for _ in range(repeats):
        t0 = time.perf_counter()
        last_val = action()
        dt = time.perf_counter() - t0
        times.append(dt)
    return {
        "seconds_median": float(statistics.median(times)),
        "seconds_min": float(min(times)),
        "seconds_max": float(max(times)),
        "result": float(last_val if last_val is not None else float("nan")),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json_path", required=True)
    ap.add_argument("--parquet_path", required=True)
    ap.add_argument("--avro_path", required=True)

    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1)

    ap.add_argument("--country", default="NL")
    ap.add_argument("--dt_from", default="2024-02-01")
    ap.add_argument("--dt_to", default="2024-02-08")
    ap.add_argument("--amount_min", type=float, default=400.0)
    ap.add_argument("--user_bucket_mod", type=int, default=1000)

    ap.add_argument("--out_csv_dir", default="read_benchmark_results")
    ap.add_argument("--shuffle_partitions", type=int, default=256)
    ap.add_argument("--adaptive", default="true", choices=["true", "false"])
    ap.add_argument("--explain_parquet", action="store_true", help="Печатает explain для parquet-сценариев фильтрации.")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("read-benchmark-expanded").getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
    spark.conf.set("spark.sql.adaptive.enabled", args.adaptive)

    formats = [
        ("json", args.json_path),
        ("parquet", args.parquet_path),
        ("avro", args.avro_path),
    ]

    dt_from = F.to_date(F.lit(args.dt_from))
    dt_to = F.to_date(F.lit(args.dt_to))
    country = F.lit(args.country)
    amount_min = F.lit(float(args.amount_min))

    # ---------- Scenarios ----------
    # Каждый сценарий: функция (df) -> scalar, чтобы можно было measure()
    scenarios: List[Tuple[str, Callable]] = []

    # --- FULL SCANS (реально читают данные) ---
    scenarios.append((
        "full_scan_sum_amount(select amount)",
        lambda df: df.select("amount").agg(F.sum("amount")).collect()[0][0] or 0.0
    ))

    scenarios.append((
        "full_scan_sum_payload_len(select payload)",
        lambda df: df.select("payload").agg(F.sum(F.length("payload"))).collect()[0][0] or 0.0
    ))

    scenarios.append((
        "full_scan_sum_amount_and_payload_len(select amount,payload)",
        lambda df: df.select("amount", "payload")
                    .agg(F.sum("amount"), F.sum(F.length("payload")))
                    .collect()[0][0] or 0.0
    ))

    # --- FILTERS (pushdown + pruning) ---
    scenarios.append((
        f"filter_dt_country_sum_amount(dt=[{args.dt_from},{args.dt_to}), country={args.country})",
        lambda df: (
            df.select("dt", "country", "amount")
              .where((F.col("country") == country) & (F.col("dt") >= dt_from) & (F.col("dt") < dt_to))
              .agg(F.sum("amount"))
              .collect()[0][0] or 0.0
        )
    ))

    scenarios.append((
        f"filter_amount_ge_{args.amount_min}_count(select amount)",
        lambda df: (
            df.select("amount")
              .where(F.col("amount") >= amount_min)
              .count()
        )
    ))

    scenarios.append((
        "filter_is_fraud_true_sum_amount(select is_fraud,amount)",
        lambda df: (
            df.select("is_fraud", "amount")
              .where(F.col("is_fraud") == F.lit(True))
              .agg(F.sum("amount"))
              .collect()[0][0] or 0.0
        )
    ))

    scenarios.append((
        "filter_country_eq_count(select country)",
        lambda df: (
            df.select("country")
              .where(F.col("country") == country)
              .count()
        )
    ))

    # --- GROUPBYS / AGGS ---
    scenarios.append((
        "groupby_country_sum_amount(select country,amount)",
        lambda df: (
            df.select("country", "amount")
              .groupBy("country")
              .agg(F.sum("amount").alias("amount_sum"))
              .collect()  # 8 строк — ок
            and 8.0
        )
    ))

    scenarios.append((
        "groupby_dt_count(select dt)",
        lambda df: (
            df.select("dt")
              .groupBy("dt")
              .agg(F.count("*").alias("n"))
              .count()  # кол-во дней (обычно <= 365)
        )
    ))

    scenarios.append((
        "groupby_country_is_fraud_count(select country,is_fraud)",
        lambda df: (
            df.select("country", "is_fraud")
              .groupBy("country", "is_fraud")
              .agg(F.count("*").alias("n"))
              .count()  # 8 * 2 = 16 групп (примерно)
        )
    ))

    scenarios.append((
        "groupby_user_bucket_sum_amount(select user_id,amount)",
        lambda df: (
            df.select("user_id", "amount")
              .withColumn("bucket", F.pmod(F.col("user_id"), F.lit(args.user_bucket_mod)))
              .groupBy("bucket")
              .agg(F.sum("amount").alias("amount_sum"))
              .count()  # args.user_bucket_mod групп
        )
    ))

    scenarios.append((
        "groupby_country_avg_payload_len(select country,payload)",
        lambda df: (
            df.select("country", "payload")
              .groupBy("country")
              .agg(F.avg(F.length("payload")).alias("avg_pl"))
              .count()  # 8 групп
        )
    ))

    # ---------- Run ----------
    rows: List[Dict[str, object]] = []

    for fmt, path in formats:
        for scenario_name, scenario_fn in scenarios:

            def action_closure(fmt=fmt, path=path, scenario_fn=scenario_fn, scenario_name=scenario_name):
                spark.catalog.clearCache()
                df0 = read_df(spark, fmt, path)

                if args.explain_parquet and fmt == "parquet" and scenario_name.startswith("filter_"):
                    df_preview = df0.select("dt", "country", "amount").where(
                        (F.col("country") == country) & (F.col("dt") >= dt_from) & (F.col("dt") < dt_to)
                    )
                    df_preview.explain("formatted")

                return scenario_fn(df0)

            for _ in range(args.warmup):
                _ = action_closure()

            stats = measure(action_closure, args.repeats)
            rows.append({
                "format": fmt,
                "scenario": scenario_name,
                **stats,
            })

    out_df = spark.createDataFrame(rows)
    out_df.coalesce(1).write.mode("overwrite").option("header", True).csv(args.out_csv_dir)

    print("DONE. Results saved to directory:", args.out_csv_dir)
    spark.stop()


if __name__ == "__main__":
    main()
