"""One small interface over the lake: read, overwrite, replace a batch, upsert.

Delta is the real format. The parquet fallback exists so the logic can run on a machine that
cannot download the Delta jars; it is single-writer and local only.
"""

import os
import shutil
import uuid
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import config


def spark_session() -> SparkSession:
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return SparkSession.builder.getOrCreate()
    builder = (
        SparkSession.builder.appName("fulfillment-lakehouse")
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "2g").config("spark.databricks.delta.snapshotPartitions", "2")
    )
    if config.table_format() == "delta":
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class Lake:
    def __init__(self, spark: SparkSession, root: str | None = None, fmt: str | None = None):
        self.spark = spark
        self.root = root or config.lake_root()
        self.fmt = fmt or config.table_format()

    def path(self, name: str) -> str:
        return f"{self.root}/{name.replace('.', '/')}"

    def exists(self, name: str) -> bool:
        if self.fmt == "delta":
            from delta.tables import DeltaTable

            return DeltaTable.isDeltaTable(self.spark, self.path(name))
        return (Path(self.path(name)) / "_CURRENT").exists()

    def read(self, name: str) -> DataFrame:
        if self.fmt == "delta":
            return self.spark.read.format("delta").load(self.path(name))
        return self.spark.read.parquet(f"{self.path(name)}/{self._current(name)}")

    def overwrite(self, df: DataFrame, name: str):
        if self.fmt == "delta":
            # Synapse serverless SQL cannot read deletion vectors, so they stay off.
            (
                df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
                .option("delta.enableDeletionVectors", "false").save(self.path(name))
            )
        else:
            self._publish(df, name)

    def replace_batch(self, df: DataFrame, name: str, batch_id: str):
        """Write one batch so that running it twice leaves one copy, not two."""
        if self.fmt == "delta":
            writer = df.write.format("delta").partitionBy("_batch_id").mode("overwrite")
            if self.exists(name):
                writer = writer.option("replaceWhere", f"_batch_id = '{batch_id}'").option("mergeSchema", "true")
            writer.save(self.path(name))
        else:
            if self.exists(name):
                df = self.read(name).where(F.col("_batch_id") != batch_id).unionByName(df, allowMissingColumns=True)
            self._publish(df, name)

    def upsert(self, df: DataFrame, name: str, keys: list[str], version: str | None = None):
        """Insert new keys and update existing ones.

        With `version`, an incoming row wins only if it is at least as new as the stored one,
        so replaying an old batch can never overwrite newer data.
        """
        if not self.exists(name):
            return self.overwrite(df, name)
        if self.fmt == "delta":
            from delta.tables import DeltaTable

            on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
            newer = f"s.{version} >= t.{version}" if version else None
            (
                DeltaTable.forPath(self.spark, self.path(name)).alias("t")
                .merge(df.alias("s"), on)
                .whenMatchedUpdateAll(condition=newer)
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            both = self.read(name).withColumn("_src", F.lit(0)).unionByName(df.withColumn("_src", F.lit(1)))
            order = [F.col(version).desc()] if version else []
            window = Window.partitionBy(*keys).orderBy(*order, F.col("_src").desc())
            merged = both.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn", "_src")
            self._publish(merged, name)

    # ---- parquet fallback: write a new version folder, then switch the pointer atomically
    def _current(self, name: str) -> str:
        return (Path(self.path(name)) / "_CURRENT").read_text()

    def _publish(self, df: DataFrame, name: str):
        base = Path(self.path(name))
        version = f"v-{uuid.uuid4().hex[:10]}"
        df.write.parquet(str(base / version))
        old = self._current(name) if self.exists(name) else None
        (base / "_NEXT").write_text(version)
        os.replace(base / "_NEXT", base / "_CURRENT")
        for folder in base.glob("v-*"):  # keep one previous version for readers in flight
            if folder.name not in (version, old):
                shutil.rmtree(folder)
