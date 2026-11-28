"""WBS 2.4.4: Stream-static join integrating meter readings with static metadata."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.common.schemas import get_metadata_schema


def load_meter_metadata(spark: SparkSession, metadata_path: str | Path) -> DataFrame:
    """Load static meter metadata table (CSV or Parquet) with canonical schema."""
    path_str = str(metadata_path)
    if path_str.lower().endswith(".parquet"):
        df = spark.read.parquet(path_str)
    else:
        df = spark.read.csv(path_str, header=True, schema=get_metadata_schema())

    return df.select(
        F.trim(F.col("meter_id")).alias("meter_id"),
        F.trim(F.col("district")).alias("district"),
        F.trim(F.col("customer_type")).alias("customer_type"),
        F.col("contract_capacity_kw").cast("double").alias("contract_capacity_kw"),
        F.trim(F.col("tariff_group")).alias("tariff_group"),
    ).dropDuplicates(["meter_id"])


def enrich_with_metadata(readings_df: DataFrame, metadata_df: DataFrame) -> DataFrame:
    """Broadcast left-outer join enriching readings with district, customer_type & contract specs.

    Handles unmatched meters gracefully by keeping the Kafka reading's district,
    assigning customer_type='unknown', and flagging metadata_matched=False.
    """
    meta_prepared = metadata_df.select(
        F.col("meter_id"),
        F.col("district").alias("_meta_district"),
        F.col("customer_type").alias("_meta_customer_type"),
        F.col("contract_capacity_kw").alias("_meta_contract_capacity_kw"),
        F.col("tariff_group").alias("_meta_tariff_group"),
    )

    joined = readings_df.join(F.broadcast(meta_prepared), on="meter_id", how="left")

    return (
        joined.withColumn("metadata_matched", F.col("_meta_customer_type").isNotNull())
        .withColumn("district", F.coalesce(F.col("_meta_district"), F.col("district")))
        .withColumn("customer_type", F.coalesce(F.col("_meta_customer_type"), F.lit("unknown")))
        .withColumn("contract_capacity_kw", F.col("_meta_contract_capacity_kw"))
        .withColumn("tariff_group", F.coalesce(F.col("_meta_tariff_group"), F.lit("UNKNOWN")))
        .drop(
            "_meta_district",
            "_meta_customer_type",
            "_meta_contract_capacity_kw",
            "_meta_tariff_group",
        )
    )
