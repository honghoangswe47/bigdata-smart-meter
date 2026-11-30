"""WBS 2.4.1: Spark Structured Streaming ingestion, JSON parsing, validation, and filtering."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import MapType, StringType

from src.common.rules import (
    MAX_FUTURE_SKEW_SECONDS,
    MAX_VALID_KWH,
    MAX_VALID_VOLTAGE,
    MIN_VALID_KWH,
    MIN_VALID_VOLTAGE,
    MIN_VALID_YEAR,
)
from src.spark_jobs.config import PipelineConfig


def read_raw_stream(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Read raw JSON line records from Kafka or from a local JSONL directory."""
    if config.source_mode == "kafka":
        kafka_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
            .option("subscribe", config.kafka_topic)
            .option("startingOffsets", config.kafka_starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
        )
        return kafka_df.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("partition").alias("source_partition"),
            F.col("offset").alias("source_offset"),
            # Contract C2: producer send time (Kafka CreateTime), used for end-to-end latency
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
        )

    if config.source_mode == "file":
        file_df = (
            spark.readStream.format("text")
            .option("maxFilesPerTrigger", config.max_files_per_trigger)
            .load(config.input_dir)
        )
        return file_df.select(
            F.col("value").alias("raw_value"),
            F.lit(0).alias("source_partition"),
            F.lit(-1).cast("long").alias("source_offset"),
            F.lit(None).cast("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
        )

    raise ValueError(f"Unsupported source_mode: {config.source_mode!r}. Use 'kafka' or 'file'.")


def _is_non_finite(col_name: str):
    c = F.col(col_name)
    return (
        c.isNull()
        | F.isnan(c)
        | (c == F.lit(float("inf")))
        | (c == F.lit(float("-inf")))
    )


def parse_and_validate(
    raw_df: DataFrame,
    enforce_future_check: bool = False,
) -> tuple[DataFrame, DataFrame]:
    """Parse raw JSON strings and split into (valid_df, invalid_df).

    Expects `raw_df` to contain at least `raw_value` (string). If `ingested_at`
    is absent, attaches `current_timestamp()`; if `kafka_timestamp` is absent
    (file source, tests), it is added as a null timestamp.
    """
    # Parse as MapType so Spark handles malformed JSON as NULL and supports both
    # canonical "kWh" and lowercase "kwh" without case-insensitive StructType collisions.
    json_map_schema = MapType(StringType(), StringType())
    base = raw_df
    if "ingested_at" not in base.columns:
        base = base.withColumn("ingested_at", F.current_timestamp())
    if "kafka_timestamp" not in base.columns:
        base = base.withColumn("kafka_timestamp", F.lit(None).cast("timestamp"))

    parsed_df = (
        base.withColumn("parsed", F.from_json(F.col("raw_value"), json_map_schema))
        .withColumn("meter_id", F.trim(F.col("parsed").getItem("meter_id")))
        .withColumn("district", F.trim(F.col("parsed").getItem("district")))
        .withColumn("raw_timestamp", F.col("parsed").getItem("timestamp"))
        .withColumn("event_time", F.to_timestamp(F.col("raw_timestamp")))
        .withColumn(
            "kwh",
            F.coalesce(F.col("parsed").getItem("kWh"), F.col("parsed").getItem("kwh")).cast("double"),
        )
        .withColumn("voltage", F.col("parsed").getItem("voltage").cast("double"))
    )

    reason_expr = (
        F.when(F.col("parsed").isNull(), F.lit("malformed_json"))
        .when(F.col("meter_id").isNull() | (F.length(F.col("meter_id")) == 0), F.lit("missing_meter_id"))
        .when(F.col("district").isNull() | (F.length(F.col("district")) == 0), F.lit("missing_district"))
        .when(F.col("event_time").isNull(), F.lit("invalid_timestamp"))
        .when(F.year(F.col("event_time")) < F.lit(MIN_VALID_YEAR), F.lit("timestamp_too_old"))
    )

    if enforce_future_check:
        max_allowed = F.expr(f"ingested_at + INTERVAL {int(MAX_FUTURE_SKEW_SECONDS)} SECONDS")
        reason_expr = reason_expr.when(F.col("event_time") > max_allowed, F.lit("timestamp_in_future"))

    reason_expr = (
        reason_expr.when(_is_non_finite("kwh"), F.lit("invalid_kwh"))
        .when(
            (F.col("kwh") < F.lit(MIN_VALID_KWH)) | (F.col("kwh") > F.lit(MAX_VALID_KWH)),
            F.lit("kwh_out_of_range"),
        )
        .when(_is_non_finite("voltage"), F.lit("invalid_voltage"))
        .when(
            (F.col("voltage") < F.lit(MIN_VALID_VOLTAGE)) | (F.col("voltage") > F.lit(MAX_VALID_VOLTAGE)),
            F.lit("voltage_out_of_range"),
        )
        .otherwise(F.lit(None).cast("string"))
    )

    annotated = parsed_df.withColumn("invalid_reason", reason_expr)

    valid_df = annotated.filter(F.col("invalid_reason").isNull()).select(
        "meter_id",
        "event_time",
        "kwh",
        "voltage",
        "district",
        F.hour("event_time").alias("hour_of_day"),
        "kafka_timestamp",
        "ingested_at",
    )

    invalid_df = annotated.filter(F.col("invalid_reason").isNotNull()).select(
        "raw_value",
        "meter_id",
        "raw_timestamp",
        "invalid_reason",
        "kafka_timestamp",
        "ingested_at",
    )

    return valid_df, invalid_df
