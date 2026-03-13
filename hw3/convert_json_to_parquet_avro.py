#!/usr/bin/env python3
import argparse
from pyspark.sql import SparkSession, types as T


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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--in_json", required=True, help="Папка с JSON (output от генератора).")
    ap.add_argument("--out_parquet", required=True, help="Папка для Parquet.")
    ap.add_argument("--out_avro", required=True, help="Папка для Avro.")
    ap.add_argument("--write_partitions", type=int, default=128, help="Сколько файлов примерно получить.")
    ap.add_argument("--parquet_compression", default="snappy", help="snappy|gzip|zstd (если есть)")
    ap.add_argument("--avro_compression", default="snappy", help="snappy|deflate (зависит от Spark)")
    ap.add_argument("--shuffle_partitions", type=int, default=256, help="spark.sql.shuffle.partitions")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("json-to-parquet-avro").getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))

    df = (
        spark.read
        .schema(json_schema())
        .json(args.in_json)
        .repartition(args.write_partitions)
    )

    # Parquet
    (
        df.write
        .mode("overwrite")
        .option("compression", args.parquet_compression)
        .parquet(args.out_parquet)
    )

    # Avro
    (
        df.write
        .mode("overwrite")
        .format("avro")
        .option("compression", args.avro_compression)
        .save(args.out_avro)
    )

    print("DONE")
    print("JSON    :", args.in_json)
    print("Parquet :", args.out_parquet, "compression=", args.parquet_compression)
    print("Avro   :", args.out_avro, "compression=", args.avro_compression)

    spark.stop()


if __name__ == "__main__":
    main()
