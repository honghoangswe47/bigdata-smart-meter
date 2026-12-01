"""WBS 2.4.5: Hybrid real-time anomaly detection (rolling z-score + threshold rules).

Supports two execution patterns sharing one alert schema:
1. `detect_anomalies_rolling_batch`: True per-meter rolling mean/stddev via Spark
   Window (`rowsBetween(-lookback, -1)`) with cold-start fallback to hourly load
   profiles from WBS 2.1.3. Used in batch tests and inside `foreachBatch` via
   `StatefulRollingAnomalyDetector`.
2. `detect_anomalies_streaming`: Pure declarative Spark Structured Streaming
   anomaly detector using broadcast hourly profile baselines + voltage/drop/capacity
   thresholds (zero stateful window overhead).
3. `missing_readings_windows` + `MissingReadingsDetector`: watermarked per-meter tumbling
   windows that alert when a meter sent fewer readings than window length / reading
   interval (outages). `detect_missing_readings` is the stateless variant.

Units (contract C1): `kwh` is the energy in one reading interval, so profile baselines
and the zero-drop thresholds are scaled by interval_seconds / 3600.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Callable

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.common.rules import (
    CAPACITY_EXCEED_FACTOR,
    DEFAULT_MIN_ROLLING_SAMPLES,
    DEFAULT_ROLLING_LOOKBACK,
    DEFAULT_WATERMARK_DELAY,
    DEFAULT_WINDOW_DURATION,
    DEFAULT_ZSCORE_THRESHOLD,
    HIGH_SEVERITY_ZSCORE,
    KWH_ALERT_TYPES,
    MIN_STD_EPSILON,
    ROLLING_STD_FLOOR_FACTOR,
    VOLTAGE_HIGH_ANOMALY,
    VOLTAGE_LOW_ANOMALY,
    ZERO_DROP_EXPECTED_MIN_KWH,
    ZERO_DROP_KWH_THRESHOLD,
    expected_readings_per_window,
    missing_readings_tolerance,
    parse_duration_seconds,
)
from src.common.schemas import build_profile_baseline_rows, get_profile_baseline_schema


def load_profile_baselines(
    spark: SparkSession,
    profiles_path: str | Path,
    interval_seconds: float = 3600.0,
) -> DataFrame:
    """Load WBS 2.1.3 load_profiles.json as hourly baselines scaled to the reading interval."""
    data = json.loads(Path(profiles_path).read_text(encoding="utf-8"))
    rows = build_profile_baseline_rows(data, interval_seconds=interval_seconds)
    return spark.createDataFrame(rows, schema=get_profile_baseline_schema())


def _attach_profile_baselines(df: DataFrame, profile_baseline_df: DataFrame | None) -> DataFrame:
    if profile_baseline_df is None:
        return (
            df.withColumn("profile_expected_kwh", F.lit(None).cast("double"))
            .withColumn("profile_expected_std", F.lit(None).cast("double"))
        )

    base_cols = df
    if "hour_of_day" not in base_cols.columns:
        base_cols = base_cols.withColumn("hour_of_day", F.hour(F.col("event_time")))
    if "customer_type" not in base_cols.columns:
        base_cols = base_cols.withColumn("customer_type", F.lit("residential"))

    return base_cols.join(
        F.broadcast(
            profile_baseline_df.select(
                "customer_type",
                "hour_of_day",
                "profile_expected_kwh",
                "profile_expected_std",
            )
        ),
        on=["customer_type", "hour_of_day"],
        how="left",
    )


def _build_anomaly_alerts_df(
    scored_df: DataFrame,
    z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
    interval_minutes: float = 60.0,
) -> DataFrame:
    """Convert a DataFrame with `expected_kwh`, `expected_std`, `baseline_source` into alert rows."""
    has_cap = "contract_capacity_kw" in scored_df.columns
    cap_col = F.col("contract_capacity_kw") if has_cap else F.lit(None).cast("double")
    hours = interval_minutes / 60.0
    max_interval_kwh = cap_col * F.lit(hours * CAPACITY_EXCEED_FACTOR)
    zero_expected_min = ZERO_DROP_EXPECTED_MIN_KWH * hours
    zero_kwh_threshold = ZERO_DROP_KWH_THRESHOLD * hours
    kafka_ts_col = (
        F.col("kafka_timestamp")
        if "kafka_timestamp" in scored_df.columns
        else F.lit(None).cast("timestamp")
    )

    z_expr = F.when(
        F.col("expected_kwh").isNotNull()
        & F.col("expected_std").isNotNull()
        & (F.col("expected_std") >= F.lit(MIN_STD_EPSILON)),
        (F.col("kwh") - F.col("expected_kwh")) / F.col("expected_std"),
    ).otherwise(F.lit(None).cast("double"))

    with_z = scored_df.withColumn("z_score", F.round(z_expr, 4))

    voltage_alert = (
        F.when(
            F.col("voltage") < F.lit(VOLTAGE_LOW_ANOMALY),
            F.struct(
                F.lit("voltage_sag").alias("anomaly_type"),
                F.when(F.col("voltage") < F.lit(195.0), F.lit("high"))
                .otherwise(F.lit("medium"))
                .alias("severity"),
                F.lit(None).cast("double").alias("alert_z_score"),
                F.concat(
                    F.lit("voltage "),
                    F.round(F.col("voltage"), 2).cast("string"),
                    F.lit(f"V below {VOLTAGE_LOW_ANOMALY:.1f}V"),
                ).alias("reason"),
            ),
        )
        .when(
            F.col("voltage") > F.lit(VOLTAGE_HIGH_ANOMALY),
            F.struct(
                F.lit("voltage_swell").alias("anomaly_type"),
                F.when(F.col("voltage") > F.lit(265.0), F.lit("high"))
                .otherwise(F.lit("medium"))
                .alias("severity"),
                F.lit(None).cast("double").alias("alert_z_score"),
                F.concat(
                    F.lit("voltage "),
                    F.round(F.col("voltage"), 2).cast("string"),
                    F.lit(f"V above {VOLTAGE_HIGH_ANOMALY:.1f}V"),
                ).alias("reason"),
            ),
        )
    )

    kwh_alert = (
        F.when(
            F.col("expected_kwh").isNotNull()
            & (F.col("expected_kwh") >= F.lit(zero_expected_min))
            & (F.col("kwh") <= F.lit(zero_kwh_threshold)),
            F.struct(
                F.lit("sudden_zero_drop").alias("anomaly_type"),
                F.lit("high").alias("severity"),
                F.col("z_score").alias("alert_z_score"),
                F.concat(
                    F.lit("near-zero kWh ("),
                    F.round(F.col("kwh"), 6).cast("string"),
                    F.lit(") vs expected "),
                    F.round(F.col("expected_kwh"), 6).cast("string"),
                ).alias("reason"),
            ),
        )
        .when(
            F.col("z_score").isNotNull() & (F.col("z_score") >= F.lit(z_threshold)),
            F.struct(
                F.lit("consumption_spike").alias("anomaly_type"),
                F.when(F.col("z_score") >= F.lit(HIGH_SEVERITY_ZSCORE), F.lit("high"))
                .otherwise(F.lit("medium"))
                .alias("severity"),
                F.col("z_score").alias("alert_z_score"),
                F.concat(
                    F.lit("z-score "),
                    F.round(F.col("z_score"), 2).cast("string"),
                    F.lit(f" >= {z_threshold:.1f} (expected "),
                    F.round(F.col("expected_kwh"), 2).cast("string"),
                    F.lit(" kWh)"),
                ).alias("reason"),
            ),
        )
        .when(
            F.col("z_score").isNotNull() & (F.col("z_score") <= F.lit(-z_threshold)),
            F.struct(
                F.lit("consumption_drop").alias("anomaly_type"),
                F.when(F.abs(F.col("z_score")) >= F.lit(HIGH_SEVERITY_ZSCORE), F.lit("high"))
                .otherwise(F.lit("medium"))
                .alias("severity"),
                F.col("z_score").alias("alert_z_score"),
                F.concat(
                    F.lit("z-score "),
                    F.round(F.col("z_score"), 2).cast("string"),
                    F.lit(f" <= -{z_threshold:.1f} (expected "),
                    F.round(F.col("expected_kwh"), 2).cast("string"),
                    F.lit(" kWh)"),
                ).alias("reason"),
            ),
        )
    )

    capacity_alert = F.when(
        cap_col.isNotNull() & (cap_col > F.lit(0.0)) & (F.col("kwh") > max_interval_kwh),
        F.struct(
            F.lit("capacity_exceeded").alias("anomaly_type"),
            F.lit("high").alias("severity"),
            F.lit(None).cast("double").alias("alert_z_score"),
            F.concat(
                F.lit("kWh "),
                F.round(F.col("kwh"), 2).cast("string"),
                F.lit(" exceeds contract limit "),
                F.round(max_interval_kwh, 2).cast("string"),
            ).alias("reason"),
        ),
    )

    alerts_arr = F.filter(
        F.array(voltage_alert, kwh_alert, capacity_alert),
        lambda item: item.isNotNull(),
    )

    return (
        with_z.withColumn("_alerts", alerts_arr)
        .filter(F.size(F.col("_alerts")) > 0)
        .withColumn("_alert", F.explode(F.col("_alerts")))
        .select(
            F.col("meter_id"),
            F.col("district"),
            F.coalesce(F.col("customer_type"), F.lit("unknown")).alias("customer_type"),
            F.col("event_time"),
            F.col("kwh"),
            F.col("voltage"),
            F.round(F.col("expected_kwh"), 6).alias("expected_kwh"),
            F.round(F.col("expected_std"), 6).alias("expected_std"),
            F.col("baseline_source"),
            F.col("_alert.anomaly_type").alias("anomaly_type"),
            F.col("_alert.severity").alias("severity"),
            F.col("_alert.alert_z_score").alias("z_score"),
            F.col("_alert.reason").alias("reason"),
            F.current_timestamp().alias("detected_at"),
            kafka_ts_col.alias("kafka_timestamp"),
        )
    )


def detect_anomalies_streaming(
    enriched_df: DataFrame,
    profile_baseline_df: DataFrame,
    z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
    interval_minutes: float = 60.0,
) -> DataFrame:
    """Declarative streaming anomaly detector using broadcast hourly profiles + thresholds."""
    scored = (
        _attach_profile_baselines(enriched_df, profile_baseline_df)
        .withColumn("expected_kwh", F.col("profile_expected_kwh"))
        .withColumn("expected_std", F.col("profile_expected_std"))
        .withColumn("baseline_source", F.lit("hourly_profile"))
    )
    return _build_anomaly_alerts_df(scored, z_threshold=z_threshold, interval_minutes=interval_minutes)


def detect_anomalies_rolling_batch(
    batch_df: DataFrame,
    profile_baseline_df: DataFrame | None = None,
    z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
    rolling_lookback: int = DEFAULT_ROLLING_LOOKBACK,
    min_rolling_samples: int = DEFAULT_MIN_ROLLING_SAMPLES,
    interval_minutes: float = 60.0,
) -> DataFrame:
    """Compute per-meter rolling z-score + threshold anomalies on a static/micro-batch DataFrame.

    Uses the previous `rolling_lookback` readings per meter (`rowsBetween(-lookback, -1)`),
    with the rolling std floored at ROLLING_STD_FLOOR_FACTOR x profile std.
    Falls back to hourly load-profile baselines during meter cold start (< min_rolling_samples).
    """
    with_profiles = _attach_profile_baselines(batch_df, profile_baseline_df)

    # Preceding readings only (-lookback .. -1) so a spike does not contaminate its own baseline
    meter_win = (
        Window.partitionBy("meter_id")
        .orderBy("event_time")
        .rowsBetween(-int(rolling_lookback), -1)
    )

    with_rolling = (
        with_profiles.withColumn("_roll_count", F.count("kwh").over(meter_win))
        .withColumn("_roll_mean", F.avg("kwh").over(meter_win))
        .withColumn("_roll_std", F.stddev_samp("kwh").over(meter_win))
    )

    use_rolling = (
        (F.col("_roll_count") >= F.lit(int(min_rolling_samples)))
        & F.col("_roll_std").isNotNull()
        & (F.col("_roll_std") >= F.lit(MIN_STD_EPSILON))
    )
    # Floor the rolling std at a fraction of the profile std (F.greatest skips nulls,
    # so meters without a profile keep their raw rolling std).
    floored_roll_std = F.greatest(
        F.col("_roll_std"),
        F.col("profile_expected_std") * F.lit(ROLLING_STD_FLOOR_FACTOR),
    )

    scored = (
        with_rolling.withColumn(
            "expected_kwh",
            F.when(use_rolling, F.col("_roll_mean")).otherwise(F.col("profile_expected_kwh")),
        )
        .withColumn(
            "expected_std",
            F.when(use_rolling, floored_roll_std).otherwise(F.col("profile_expected_std")),
        )
        .withColumn(
            "baseline_source",
            F.when(use_rolling, F.lit("rolling_meter"))
            .when(F.col("profile_expected_kwh").isNotNull(), F.lit("hourly_profile"))
            .otherwise(F.lit("threshold_only")),
        )
    )

    if "_is_current_batch" in scored.columns:
        scored = scored.filter(F.col("_is_current_batch"))

    return _build_anomaly_alerts_df(scored, z_threshold=z_threshold, interval_minutes=interval_minutes)


class StatefulRollingAnomalyDetector:
    """Maintains bounded per-meter recent history across micro-batches for foreachBatch."""

    def __init__(
        self,
        profile_baseline_df: DataFrame | None,
        sink_fn: Callable[[DataFrame, int], None],
        z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
        rolling_lookback: int = DEFAULT_ROLLING_LOOKBACK,
        min_rolling_samples: int = DEFAULT_MIN_ROLLING_SAMPLES,
        interval_minutes: float = 60.0,
    ) -> None:
        self.profile_baseline_df = profile_baseline_df
        self.sink_fn = sink_fn
        self.z_threshold = z_threshold
        self.rolling_lookback = rolling_lookback
        self.min_rolling_samples = min_rolling_samples
        self.interval_minutes = interval_minutes
        self._history_df: DataFrame | None = None

    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        current = batch_df.withColumn("_is_current_batch", F.lit(True))
        if self._history_df is not None:
            combined = self._history_df.withColumn("_is_current_batch", F.lit(False)).unionByName(
                current, allowMissingColumns=True
            )
        else:
            combined = current

        alerts_df = detect_anomalies_rolling_batch(
            combined,
            profile_baseline_df=self.profile_baseline_df,
            z_threshold=self.z_threshold,
            rolling_lookback=self.rolling_lookback,
            min_rolling_samples=self.min_rolling_samples,
            interval_minutes=self.interval_minutes,
        )
        # Materialise once: the alerts feed both the sink and the history filter.
        alerts_df = alerts_df.localCheckpoint(eager=True)
        self.sink_fn(alerts_df, batch_id)

        # A reading that raised a kWh alert goes into the history clipped to the edge of its
        # band (expected +/- z x std), not dropped. One injected spike then moves the baseline
        # by at most z sigma / lookback, while a real level shift (new appliance, tenant)
        # still pulls the mean and std towards the new level, so the meter re-baselines
        # after a few readings instead of alerting on every reading from then on.
        flagged = (
            alerts_df.filter(F.col("anomaly_type").isin(*sorted(KWH_ALERT_TYPES)))
            .groupBy("meter_id", "event_time")
            .agg(
                F.first("expected_kwh", ignorenulls=True).alias("_clip_mean"),
                F.first("expected_std", ignorenulls=True).alias("_clip_std"),
                F.lit(True).alias("_flagged"),
            )
        )
        band = F.lit(float(self.z_threshold)) * F.col("_clip_std")
        clipped_kwh = F.greatest(
            F.least(F.col("kwh"), F.col("_clip_mean") + band),
            F.col("_clip_mean") - band,
            F.lit(0.0),
        )
        has_band = F.col("_clip_mean").isNotNull() & F.col("_clip_std").isNotNull()

        # Keep only the latest `rolling_lookback` readings per meter to bound memory
        rank_win = Window.partitionBy("meter_id").orderBy(F.col("event_time").desc())
        keep_cols = [c for c in batch_df.columns if c != "_is_current_batch"]
        new_history = (
            combined.select(*keep_cols)
            .join(flagged, on=["meter_id", "event_time"], how="left")
            # No baseline to clip to (threshold-only alert): leave the reading out, as before.
            .filter(F.col("_flagged").isNull() | has_band)
            .withColumn("kwh", F.when(F.col("_flagged").isNotNull(), clipped_kwh).otherwise(F.col("kwh")))
            .drop("_clip_mean", "_clip_std", "_flagged")
            .withColumn("_rn", F.row_number().over(rank_win))
            .filter(F.col("_rn") <= F.lit(self.rolling_lookback))
            .drop("_rn")
            .localCheckpoint(eager=True)
        )
        self._history_df = new_history


def missing_readings_windows(
    enriched_df: DataFrame,
    interval_seconds: float,
    window_duration: str = DEFAULT_WINDOW_DURATION,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
) -> DataFrame:
    """Per meter and tumbling window: reading count and whether the window starts with a gap.

    Watermarked, so in append mode each window is emitted once, when it is final.
    `starts_late` is true when the meter's first reading in the window arrives one interval
    or more after the window start: either the meter (or the pipeline) started mid-window,
    or the meter was silent across the window boundary.
    """
    has_ctype = "customer_type" in enriched_df.columns
    kafka_ts = (
        F.max("kafka_timestamp") if "kafka_timestamp" in enriched_df.columns else F.lit(None).cast("timestamp")
    )
    interval_ms = int(round(interval_seconds * 1000))
    return (
        enriched_df.withWatermark("event_time", watermark_delay)
        .groupBy(F.window(F.col("event_time"), window_duration).alias("win"), F.col("meter_id"))
        .agg(
            F.count(F.lit(1)).alias("reading_count"),
            F.min("event_time").alias("first_seen"),
            F.first("district", ignorenulls=True).alias("district"),
            (F.first("customer_type", ignorenulls=True) if has_ctype else F.lit("unknown")).alias("customer_type"),
            F.sum("kwh").alias("total_kwh"),
            F.avg("voltage").alias("avg_voltage"),
            kafka_ts.alias("kafka_timestamp"),
        )
        .withColumn("window_start", F.col("win.start"))
        .withColumn(
            "starts_late",
            F.col("first_seen") >= F.col("win.start") + F.expr(f"INTERVAL {interval_ms} MILLISECONDS"),
        )
        .drop("win")
    )


def missing_readings_alerts(
    windows_df: DataFrame,
    interval_seconds: float,
    window_duration: str = DEFAULT_WINDOW_DURATION,
    judge_late_start=None,
) -> DataFrame:
    """Alert rows for windows with reading_count < expected - tolerance.

    A window that starts with a gap is judged only where `judge_late_start` (a boolean
    Column) is true; by default it is never judged.
    """
    window_seconds = parse_duration_seconds(window_duration)
    expected = expected_readings_per_window(window_seconds, interval_seconds)
    tolerance = missing_readings_tolerance(expected)
    judged = ~F.col("starts_late")
    if judge_late_start is not None:
        judged = judged | judge_late_start
    filtered = windows_df.filter(
        F.lit(expected >= 2) & judged & (F.col("reading_count") < F.lit(expected - tolerance))
    )
    return filtered.select(
        F.col("meter_id"),
        F.col("district"),
        F.coalesce(F.col("customer_type"), F.lit("unknown")).alias("customer_type"),
        F.col("window_start").alias("event_time"),
        F.round(F.col("total_kwh"), 6).alias("kwh"),
        F.round(F.col("avg_voltage"), 2).alias("voltage"),
        F.lit(None).cast("double").alias("expected_kwh"),
        F.lit(None).cast("double").alias("expected_std"),
        F.lit("window_count").alias("baseline_source"),
        F.lit("missing_readings").alias("anomaly_type"),
        F.when(F.col("reading_count") <= F.lit(expected / 2.0), F.lit("high")).otherwise(F.lit("medium")).alias(
            "severity"
        ),
        F.lit(None).cast("double").alias("z_score"),
        F.concat(
            F.col("reading_count").cast("string"),
            F.lit(f" of {expected} expected readings in window"),
        ).alias("reason"),
        F.current_timestamp().alias("detected_at"),
        F.col("kafka_timestamp"),
    )


def detect_missing_readings(
    enriched_df: DataFrame,
    interval_seconds: float,
    window_duration: str = DEFAULT_WINDOW_DURATION,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
) -> DataFrame:
    """Streaming-safe missing-readings alerts, stateless version (WBS scope: "missing readings").

    Per meter and tumbling window, expected = window length / interval; a window alerts when
    reading_count < expected - tolerance. Every window that starts with a gap is skipped, so
    an outage that crosses a window boundary is only seen in its first window. The pipeline
    uses `MissingReadingsDetector`, which judges those windows too after a meter's first window.
    Meters that send nothing in a window produce no row and are not reported.
    Returns an empty-schema stream when the interval is longer than half the window.
    """
    windows = missing_readings_windows(enriched_df, interval_seconds, window_duration, watermark_delay)
    return missing_readings_alerts(windows, interval_seconds, window_duration)


class MissingReadingsDetector:
    """foreachBatch judge for `missing_readings_windows` (append mode: final windows only).

    A window that starts with a gap is skipped only when it is the meter's first window in
    this run, which is when the pipeline or the meter started mid-window. Any later window
    that starts with a gap is a meter that went silent across the window boundary, and is
    judged like a complete one. The set of meters seen so far lives in the driver; after a
    restart it is empty again, which is right, because the restart is a mid-window start.
    """

    def __init__(
        self,
        sink_fn: Callable[[DataFrame, int], None],
        interval_seconds: float,
        window_duration: str = DEFAULT_WINDOW_DURATION,
    ) -> None:
        self.sink_fn = sink_fn
        self.interval_seconds = interval_seconds
        self.window_duration = window_duration
        self._seen: set[str] = set()

    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        batch_df = batch_df.persist()
        try:
            spark = batch_df.sparkSession
            seen = spark.createDataFrame([(m,) for m in self._seen] or [("",)], "meter_id string").withColumn(
                "_seen_before", F.lit(True)
            )
            first_in_batch = F.row_number().over(Window.partitionBy("meter_id").orderBy("window_start")) == 1
            flagged = (
                batch_df.join(F.broadcast(seen), on="meter_id", how="left")
                .withColumn("_first_window", first_in_batch & F.col("_seen_before").isNull())
            )
            alerts = missing_readings_alerts(
                flagged,
                self.interval_seconds,
                self.window_duration,
                judge_late_start=~F.col("_first_window"),
            )
            self.sink_fn(alerts, batch_id)
            self._seen.update(r["meter_id"] for r in batch_df.select("meter_id").distinct().collect())
        finally:
            batch_df.unpersist()
