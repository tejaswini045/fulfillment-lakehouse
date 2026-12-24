"""Landing -> bronze: keep exactly what arrived, plus where and when it arrived.

The record stays an untyped JSON string. A source can add, drop or retype a field and this
layer still loads, which means history can always be re-parsed later.
"""

from pyspark.sql import functions as F

from . import config
from .store import Lake


def load(lake: Lake, batch_id: str):
    for obj in config.OBJECTS:
        df = (
            lake.spark.read.text(f"{lake.root}/landing/{obj.name}/batch_id={batch_id}")
            .select(
                F.col("value").alias("payload"),
                F.col("_metadata.file_path").alias("_source_file"),
                F.current_timestamp().alias("_ingested_at"),
                F.lit(batch_id).alias("_batch_id"),
            )
        )
        lake.replace_batch(df, f"bronze.{obj.name}", batch_id)
