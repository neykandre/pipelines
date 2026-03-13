import argparse
import math
from pyspark.sql import SparkSession, functions as F, types as T


def hdfs_dir_size_bytes(spark: SparkSession, path: str) -> int:
    """
    Работает и для локальной FS (file:/...), и для HDFS/S3 при корректной конфигурации.
    """
    sc = spark.sparkContext
    jvm = sc._jvm
    conf = sc._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(conf)
    p = jvm.org.apache.hadoop.fs.Path(path)
    if not fs.exists(p):
        return 0
    return fs.getContentSummary(p).getLength()


def make_df(spark: SparkSession, n_rows: int, payload_len: int):
    """
    Синтетический датасет с числами + строками + вложенными полями, чтобы JSON был «тяжёлый».
    Spark 4: element_at требует INT индекс.
    """
    base = spark.range(0, n_rows).withColumnRenamed("id", "row_id")

    countries = F.array(
        F.lit("NL"), F.lit("DE"), F.lit("FR"), F.lit("ES"),
        F.lit("IT"), F.lit("PL"), F.lit("SE"), F.lit("UK")
    )
    devices = F.array(F.lit("ios"), F.lit("android"), F.lit("web"))

    country_idx = (F.pmod(F.col("row_id"), F.lit(8)) + F.lit(1)).cast("int")
    device_idx  = (F.pmod(F.col("row_id"), F.lit(3)) + F.lit(1)).cast("int")

    base_epoch = F.lit(1704067200)

    df = (
        base
        .withColumn("user_id", F.pmod(F.col("row_id"), F.lit(50_000_000)).cast("int"))
        .withColumn("item_id", F.pmod(F.col("row_id") * F.lit(17), F.lit(2_000_000)).cast("int"))
        .withColumn("session_id", (F.lit(100_000) + F.pmod(F.col("row_id"), F.lit(900_000))).cast("int"))

        .withColumn("country", F.element_at(countries, country_idx))
        .withColumn("device",  F.element_at(devices, device_idx))

        .withColumn(
            "ts",
            F.from_unixtime(base_epoch + F.pmod(F.col("row_id"), F.lit(365 * 24 * 3600))).cast("timestamp")
        )
        .withColumn("dt", F.to_date(F.col("ts")))
        .withColumn("amount", (F.rand(42) * F.lit(500)).cast("double"))
        .withColumn("is_fraud", (F.pmod(F.col("row_id"), F.lit(97)) == F.lit(0)).cast("boolean"))

        .withColumn("payload", F.rpad(F.sha2(F.col("row_id").cast("string"), 256), payload_len, F.lit("x")))

        .withColumn(
            "meta",
            F.struct(
                F.col("device").alias("device"),
                F.concat(F.lit("v"), F.pmod(F.col("row_id"), F.lit(30)).cast("string")).alias("app_ver"),
                F.concat(F.lit("camp_"), F.pmod(F.col("row_id"), F.lit(10)).cast("string")).alias("campaign"),
            )
        )
        .withColumn(
            "tags",
            F.array(
                F.concat(F.lit("t"), F.pmod(F.col("row_id"), F.lit(50)).cast("string")),
                F.concat(F.lit("t"), F.pmod(F.col("row_id") * F.lit(3), F.lit(50)).cast("string")),
                F.concat(F.lit("t"), F.pmod(F.col("row_id") * F.lit(7), F.lit(50)).cast("string")),
            )
        )
        .drop("device")
        .select(
            "row_id", "user_id", "item_id", "session_id",
            "ts", "dt", "country", "amount", "is_fraud", "payload", "meta", "tags"
        )
    )
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, help="Путь для JSON (директория). Пример: data/json_10gb")
    ap.add_argument("--target_gb", type=float, default=10.0, help="Целевой объём JSON в GiB (1024^3).")
    ap.add_argument("--payload_len", type=int, default=220, help="Длина строкового payload (влияет на размер).")
    ap.add_argument("--sample_rows", type=int, default=300_000, help="Сколько строк для калибровки размера.")
    ap.add_argument("--write_partitions", type=int, default=200, help="Сколько партиций/файлов при записи.")
    ap.add_argument("--compression", default="none", choices=["none", "gzip"], help="Компрессия JSON.")
    ap.add_argument("--shuffle_partitions", type=int, default=400, help="spark.sql.shuffle.partitions")
    args = ap.parse_args()

    spark = (
        SparkSession.builder
        .appName("gen-json-10gb")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))

    target_bytes = int(args.target_gb * (1024 ** 3))

    tmp_path = args.out.rstrip("/") + "__tmp_sample"
    df_sample = make_df(spark, args.sample_rows, args.payload_len).repartition(args.write_partitions)

    w = df_sample.write.mode("overwrite")
    if args.compression != "none":
        w = w.option("compression", args.compression)
    w.json(tmp_path)

    sample_bytes = hdfs_dir_size_bytes(spark, tmp_path)
    if sample_bytes <= 0:
        raise RuntimeError(f"Не удалось измерить размер sample по пути: {tmp_path}")

    bytes_per_row = sample_bytes / float(args.sample_rows)
    est_rows = int(math.ceil(target_bytes / bytes_per_row))

    df_full = make_df(spark, est_rows, args.payload_len).repartition(args.write_partitions)

    w2 = df_full.write.mode("overwrite")
    if args.compression != "none":
        w2 = w2.option("compression", args.compression)
    w2.json(args.out)

    out_bytes = hdfs_dir_size_bytes(spark, args.out)

    print("==== DONE ====")
    print(f"Sample rows: {args.sample_rows:,}")
    print(f"Sample size: {sample_bytes / (1024**3):.3f} GiB")
    print(f"Bytes/row:   {bytes_per_row:.2f}")
    print(f"Est rows:    {est_rows:,}")
    print(f"Output path: {args.out}")
    print(f"Output size: {out_bytes / (1024**3):.3f} GiB")
    print(f"Tmp sample:  {tmp_path}  (можно удалить)")
    spark.stop()


if __name__ == "__main__":
    main()
