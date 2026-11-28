"""WBS 2.4.3: Watermarked windowed consumption aggregates per meter and per district."""

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

from src.common.rules import (
    DEFAULT_SLIDE_DURATION,
    DEFAULT_WATERMARK_DELAY,
    DEFAULT_WINDOW_DURATION,
)


def _window_expr(window_duration: str, slide_duration: str | None):
    if slide_duration and slide_duration != window_duration:
        return F.window(F.col("event_time"), window_duration, slide_duration)
    return F.window(F.col("event_time"), window_duration)


def compute_meter_window_aggregates(
    df: DataFrame,
    window_duration: str = DEFAULT_WINDOW_DURATION,
    slide_duration: str | None = DEFAULT_SLIDE_DURATION,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
) -> DataFrame:
    """Compute watermarked per-meter consumption aggregates (answers Q2: top consumers)."""
    group_cols = [_window_expr(window_duration, slide_duration).alias("win"), F.col("meter_id"), F.col("district")]
    has_ctype = "customer_type" in df.columns
    if has_ctype:
        group_cols.append(F.col("customer_type"))

    agg_df = (
        df.withWatermark("event_time", watermark_delay)
        .groupBy(*group_cols)
        .agg(
            F.round(F.sum("kwh"), 4).alias("total_kwh"),
            F.round(F.avg("kwh"), 4).alias("avg_kwh"),
            F.round(F.max("kwh"), 4).alias("max_kwh"),
            F.round(F.min("kwh"), 4).alias("min_kwh"),
            F.round(F.avg("voltage"), 2).alias("avg_voltage"),
            F.round(F.min("voltage"), 2).alias("min_voltage"),
            F.round(F.max("voltage"), 2).alias("max_voltage"),
            F.count(F.lit(1)).alias("reading_count"),
        )
    )

    select_cols = [
        F.col("win.start").alias("window_start"),
        F.col("win.end").alias("window_end"),
        F.col("meter_id"),
        F.col("district"),
    ]
    if has_ctype:
        select_cols.append(F.col("customer_type"))
    select_cols.extend(
        [
            F.col("total_kwh"),
            F.col("avg_kwh"),
            F.col("max_kwh"),
            F.col("min_kwh"),
            F.col("avg_voltage"),
            F.col("min_voltage"),
            F.col("max_voltage"),
            F.col("reading_count"),
        ]
    )
    return agg_df.select(*select_cols)


def compute_district_window_aggregates(
    df: DataFrame,
    window_duration: str = DEFAULT_WINDOW_DURATION,
    slide_duration: str | None = DEFAULT_SLIDE_DURATION,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
) -> DataFrame:
    """Compute watermarked per-district load aggregates (answers Q1: peak load & Q4: daily profile).

    Uses `approx_count_distinct` because exact `countDistinct` is unsupported on
    Spark Structured Streaming DataFrames.
    """
    win = _window_expr(window_duration, slide_duration).alias("win")
    agg_df = (
        df.withWatermark("event_time", watermark_delay)
        .groupBy(win, F.col("district"))
        .agg(
            F.round(F.sum("kwh"), 4).alias("total_kwh"),
            F.round(F.avg("kwh"), 4).alias("avg_kwh"),
            F.round(F.max("kwh"), 4).alias("max_reading_kwh"),
            F.round(F.avg("voltage"), 2).alias("avg_voltage"),
            F.approx_count_distinct("meter_id").alias("active_meters"),
            F.count(F.lit(1)).alias("reading_count"),
        )
    )

    return agg_df.select(
        F.col("win.start").alias("window_start"),
        F.col("win.end").alias("window_end"),
        F.col("district"),
        F.col("total_kwh"),
        F.col("avg_kwh"),
        F.col("max_reading_kwh"),
        F.col("avg_voltage"),
        F.col("active_meters"),
        F.col("reading_count"),
    )
