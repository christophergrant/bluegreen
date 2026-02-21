"""Databricks runtime entrypoint for the demo streaming job."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, current_timestamp, sha2

from bluegreen import StreamOperator, StructuredStream


def build_stream(spark: SparkSession) -> StructuredStream:
    checkpoint_base = spark.conf.get("checkpoint_base")
    output_base = spark.conf.get("output_base")
    stream_name = spark.conf.get("stream_name", "stream_main")
    rows_per_batch = spark.conf.get("stream_rows_per_batch", "1200")
    num_partitions = spark.conf.get("stream_num_partitions", "4")

    df = (
        spark.readStream.format("rate-micro-batch")
        .option("rowsPerBatch", rows_per_batch)
        .option("numPartitions", num_partitions)
        .load()
        .withColumn("processing_time", current_timestamp())
        .withColumn(
            "record_hash",
            sha2(
                concat_ws(
                    "_",
                    col("timestamp").cast("string"),
                    col("value").cast("string"),
                ),
                256,
            ),
        )
    )

    return StructuredStream(
        name=stream_name,
        stream=df,
        checkpoint_location=f"{checkpoint_base}/{stream_name}",
        output=f"{output_base}.{stream_name}",
    )


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    StreamOperator(spark).run([build_stream(spark)])


if __name__ == "__main__":
    main()
