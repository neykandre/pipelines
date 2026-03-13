
from __future__ import annotations

import json
import os
import shutil
import time
from pathlib import Path
from typing import Dict

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

DELTA_VERSION = "3.3.2"
ICEBERG_VERSION = "1.10.1"
HUDI_VERSION = "1.1.1"
SCALA_BINARY = "2.12"
SPARK_MINOR = "3.5"

BASE_TS = 1704067200  # 2024-01-01 00:00:00 UTC


def project_root() -> Path:
    return Path(os.environ["LAKEHOUSE_BENCH_ROOT"]).resolve()


def bench_root() -> Path:
    return project_root() / "_lakehouse_bench"


def generated_root() -> Path:
    return bench_root() / "generated"


def source_dir() -> Path:
    return generated_root() / "source_parquet"


def source_meta_path() -> Path:
    return generated_root() / "source_meta.json"


def tables_root() -> Path:
    return generated_root() / "tables"


def iceberg_warehouse() -> Path:
    return generated_root() / "iceberg_warehouse"


def spark_warehouse() -> Path:
    return generated_root() / "spark_warehouse"


def results_root() -> Path:
    return bench_root() / "results"


def ensure_dirs() -> None:
    for path in [
        bench_root(),
        generated_root(),
        source_dir(),
        tables_root(),
        iceberg_warehouse(),
        spark_warehouse(),
        results_root(),
    ]:
        path.mkdir(parents=True, exist_ok=True)


def file_uri(path: Path) -> str:
    return path.resolve().as_uri()


def clean_path(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path)


def path_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for p in path.rglob("*"):
        if p.is_file():
            total += p.stat().st_size
    return total


def human_mb(num_bytes: int) -> float:
    return num_bytes / (1024 ** 2)


def load_source_meta() -> dict:
    return json.loads(source_meta_path().read_text(encoding="utf-8"))


def base_builder(app_name: str) -> SparkSession.Builder:
    ensure_dirs()
    return (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", "8g")
        .config("spark.driver.maxResultSize", "2g")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.default.parallelism", "16")
        .config("spark.ui.showConsoleProgress", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.sql.warehouse.dir", f"file://{spark_warehouse()}")
    )


def get_spark(format_name: str, app_name: str) -> SparkSession:
    ensure_dirs()

    if format_name == "plain":
        return base_builder(app_name).getOrCreate()

    if format_name == "delta":
        from delta import configure_spark_with_delta_pip

        builder = (
            base_builder(app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        return configure_spark_with_delta_pip(builder).getOrCreate()

    if format_name == "iceberg":
        packages = (
            f"org.apache.iceberg:iceberg-spark-runtime-"
            f"{SPARK_MINOR}_{SCALA_BINARY}:{ICEBERG_VERSION}"
        )
        return (
            base_builder(app_name)
            .config("spark.jars.packages", packages)
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.defaultCatalog", "local")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", f"file://{iceberg_warehouse()}")
            .getOrCreate()
        )

    if format_name == "hudi":
        packages = f"org.apache.hudi:hudi-spark{SPARK_MINOR}-bundle_{SCALA_BINARY}:{HUDI_VERSION}"
        return (
            base_builder(app_name)
            .config("spark.jars.packages", packages)
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
            )
            .config(
                "spark.sql.extensions",
                "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
            )
            .getOrCreate()
        )

    raise ValueError(f"Unsupported format: {format_name}")


def build_source_df(spark: SparkSession, n_rows: int, num_partitions: int) -> DataFrame:
    base = spark.range(0, n_rows, 1, numPartitions=num_partitions)

    return (
        base
        .withColumnRenamed("id", "id")
        .withColumn("group_id", (F.col("id") % 1000).cast("int"))
        .withColumn("category", F.concat(F.lit("cat_"), F.lpad((F.col("id") % 20).cast("string"), 2, "0")))
        .withColumn("event_day", F.date_add(F.lit("2024-01-01").cast("date"), (F.col("id") % 365).cast("int")))
        .withColumn("amount", F.round((F.col("id") % 10000) / F.lit(100.0) + ((F.col("id") * 17) % 13), 2))
        .withColumn("qty", ((F.col("id") % 7) + 1).cast("int"))
        .withColumn("is_active", ((F.col("id") % 10) < 8))
        .withColumn(
            "status",
            F.when((F.col("id") % 5) == 0, F.lit("new"))
             .when((F.col("id") % 5) == 1, F.lit("open"))
             .when((F.col("id") % 5) == 2, F.lit("closed"))
             .when((F.col("id") % 5) == 3, F.lit("hold"))
             .otherwise(F.lit("paid"))
        )
        .withColumn(
            "payload",
            F.sha2(F.concat_ws("||", F.col("id").cast("string"), F.col("category"), F.col("group_id").cast("string")), 256),
        )
        .withColumn("version_ts", F.to_timestamp(F.from_unixtime(F.lit(BASE_TS) + F.col("id"))))
        .withColumn("updated_marker", F.lit("base"))
    )


def read_source_df(spark: SparkSession) -> DataFrame:
    return spark.read.parquet(str(source_dir()))


def update_row_count(n_rows: int, fraction: float) -> int:
    return int(round(n_rows * fraction))


def build_updates_df(
    source_df: DataFrame,
    n_rows: int,
    fraction: float,
    writer_tag: str,
    ts_bump_days: int,
) -> DataFrame:
    rows_to_update = update_row_count(n_rows, fraction)

    return (
        source_df
        .filter(F.col("id") < F.lit(rows_to_update))
        .withColumn("amount", F.round(F.col("amount") + F.lit(10.0 * fraction + ts_bump_days / 10.0), 2))
        .withColumn("qty", (F.col("qty") + F.lit(ts_bump_days)).cast("int"))
        .withColumn("status", F.lit(f"{writer_tag}_updated"))
        .withColumn("updated_marker", F.lit(writer_tag))
        .withColumn(
            "version_ts",
            F.to_timestamp(F.from_unixtime(F.lit(BASE_TS + 86400 * ts_bump_days) + F.col("id")))
        )
    )


def table_spec(format_name: str, case_name: str) -> Dict[str, str]:
    ensure_dirs()
    case_slug = case_name.replace("-", "_")
    case_root = tables_root() / case_slug / format_name
    lock_root = tables_root() / case_slug / "locks" / format_name

    spec = {
        "format": format_name,
        "case_name": case_name,
        "path": case_root,
        "lock_path": lock_root,
    }

    if format_name == "iceberg":
        table_name = f"{case_slug}_{format_name}"
        spec["namespace"] = "local.bench"
        spec["table_name"] = table_name
        spec["table"] = f"local.bench.{table_name}"
        spec["path"] = iceberg_warehouse() / "bench" / table_name
    elif format_name == "hudi":
        spec["table_name"] = f"{case_slug}_{format_name}"

    return spec


def hudi_common_options(spec: dict) -> dict:
    return {
        "hoodie.table.name": spec["table_name"],
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.precombine.field": "version_ts",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.insert.shuffle.parallelism": "8",
        "hoodie.upsert.shuffle.parallelism": "8",
    }


def create_base_table(
    spark: SparkSession,
    format_name: str,
    case_name: str,
) -> dict:
    spec = table_spec(format_name, case_name)
    src = read_source_df(spark)

    if format_name == "delta":
        clean_path(spec["path"])
        src.write.format("delta").mode("overwrite").save(str(spec["path"]))
        return spec

    if format_name == "iceberg":
        spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bench")
        try:
            spark.sql(f"DROP TABLE IF EXISTS {spec['table']}")
        except Exception:
            pass
        clean_path(spec["path"])
        src.createOrReplaceTempView("src_input")
        spark.sql(
            f"""
            CREATE TABLE {spec['table']}
            USING iceberg
            TBLPROPERTIES ('format-version'='2')
            AS
            SELECT * FROM src_input
            """
        )
        spark.catalog.dropTempView("src_input")
        return spec

    if format_name == "hudi":
        clean_path(spec["path"])
        clean_path(spec["lock_path"])
        opts = hudi_common_options(spec)
        opts["hoodie.datasource.write.operation"] = "bulk_insert"
        src.write.format("hudi").options(**opts).mode("overwrite").save(str(spec["path"]))
        return spec

    raise ValueError(format_name)


def load_table_df(spark: SparkSession, format_name: str, case_name: str) -> DataFrame:
    spec = table_spec(format_name, case_name)

    if format_name == "delta":
        return spark.read.format("delta").load(str(spec["path"]))

    if format_name == "iceberg":
        return spark.table(spec["table"])

    if format_name == "hudi":
        return spark.read.format("hudi").load(str(spec["path"]))

    raise ValueError(format_name)


def force_full_scan(df: DataFrame) -> dict:
    row = (
        df
        .select(
            F.sum("amount").alias("sum_amount"),
            F.avg("qty").alias("avg_qty"),
            F.max("version_ts").alias("max_version_ts"),
            F.percentile_approx("amount", 0.5).alias('median_amount'),
            F.count("*").alias("row_count"),
        )
        .collect()[0]
    )
    return row.asDict(recursive=True)


def apply_updates(
    spark: SparkSession,
    format_name: str,
    case_name: str,
    updates_df: DataFrame,
    hudi_concurrency_mode: str | None = None,
) -> None:
    spec = table_spec(format_name, case_name)

    if format_name == "delta":
        from delta.tables import DeltaTable

        target = DeltaTable.forPath(spark, str(spec["path"]))
        (
            target.alias("t")
            .merge(updates_df.alias("s"), "t.id = s.id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        return

    if format_name == "iceberg":
        updates_df.createOrReplaceTempView("updates_input")
        spark.sql(
            f"""
            MERGE INTO {spec['table']} t
            USING updates_input s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        spark.catalog.dropTempView("updates_input")
        return

    if format_name == "hudi":
        opts = hudi_common_options(spec)
        opts["hoodie.datasource.write.operation"] = "upsert"

        if hudi_concurrency_mode == "occ_filesystem":
            spec["lock_path"].mkdir(parents=True, exist_ok=True)
            opts.update(
                {
                    "hoodie.cleaner.policy.failed.writes": "LAZY",
                    "hoodie.write.concurrency.mode": "optimistic_concurrency_control",
                    "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider",
                    "hoodie.write.lock.filesystem.path": str(spec["lock_path"]),
                    "hoodie.write.lock.filesystem.expire": "10",
                }
            )

        updates_df.write.format("hudi").options(**opts).mode("append").save(str(spec["path"]))
        return

    raise ValueError(format_name)


def save_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def now() -> float:
    return time.perf_counter()
