"""Configuration and SparkSession factory for Member B stream analytics."""

from __future__ import annotations

import os
from dataclasses import dataclass

from src.common.rules import (
    DEFAULT_HASH_BUCKETS,
    DEFAULT_MIN_ROLLING_SAMPLES,
    DEFAULT_RESERVOIR_SIZE,
    DEFAULT_ROLLING_LOOKBACK,
    DEFAULT_SAMPLE_RATE,
    DEFAULT_SLIDE_DURATION,
    DEFAULT_WATERMARK_DELAY,
    DEFAULT_WINDOW_DURATION,
    DEFAULT_ZSCORE_THRESHOLD,
)
from src.common.schemas import KAFKA_TOPIC


@dataclass
class PipelineConfig:
    """Runtime settings for the PySpark Structured Streaming pipeline."""

    app_name: str = "smart-meter-stream-analytics"
    master: str = os.getenv("SPARK_MASTER", "local[2]")
    shuffle_partitions: int = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))

    # Source: "file" (Member B offline harness) or "kafka" (Member A stack)
    source_mode: str = os.getenv("SOURCE_MODE", "file")
    input_dir: str = os.getenv("INPUT_DIR", "data/sample")
    max_files_per_trigger: int = int(os.getenv("MAX_FILES_PER_TRIGGER", "1"))
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", KAFKA_TOPIC)
    kafka_starting_offsets: str = os.getenv("KAFKA_STARTING_OFFSETS", "latest")

    # Static assets (WBS 2.1.3 & 2.4.4)
    metadata_path: str = os.getenv("METADATA_PATH", "data/metadata/meters_metadata.csv")
    profiles_path: str = os.getenv("PROFILES_PATH", "data/profiles/load_profiles.json")

    # Analytics parameters (WBS 2.4.1 - 2.4.5)
    enforce_future_check: bool = os.getenv("ENFORCE_FUTURE_CHECK", "false").lower() == "true"
    sample_method: str = os.getenv("SAMPLE_METHOD", "hash")  # "hash" or "reservoir"
    sample_rate: float = float(os.getenv("SAMPLE_RATE", str(DEFAULT_SAMPLE_RATE)))
    hash_buckets: int = int(os.getenv("HASH_BUCKETS", str(DEFAULT_HASH_BUCKETS)))
    reservoir_size: int = int(os.getenv("RESERVOIR_SIZE", str(DEFAULT_RESERVOIR_SIZE)))
    watermark_delay: str = os.getenv("WATERMARK_DELAY", DEFAULT_WATERMARK_DELAY)
    window_duration: str = os.getenv("WINDOW_DURATION", DEFAULT_WINDOW_DURATION)
    slide_duration: str = os.getenv("SLIDE_DURATION", DEFAULT_SLIDE_DURATION)
    zscore_threshold: float = float(os.getenv("ZSCORE_THRESHOLD", str(DEFAULT_ZSCORE_THRESHOLD)))
    rolling_lookback: int = int(os.getenv("ROLLING_LOOKBACK", str(DEFAULT_ROLLING_LOOKBACK)))
    min_rolling_samples: int = int(os.getenv("MIN_ROLLING_SAMPLES", str(DEFAULT_MIN_ROLLING_SAMPLES)))
    interval_minutes: float = float(os.getenv("READING_INTERVAL_MINUTES", "60.0"))

    # Sink & checkpointing
    sink_mode: str = os.getenv("SINK_MODE", "parquet")  # "parquet", "json", "console", "elasticsearch"
    output_dir: str = os.getenv("OUTPUT_DIR", "output")
    checkpoint_dir: str = os.getenv("CHECKPOINT_DIR", "checkpoints")
    elasticsearch_url: str = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")
    trigger_interval: str = os.getenv("TRIGGER_INTERVAL", "5 seconds")
    run_once: bool = False


def create_spark_session(config: PipelineConfig):
    """Build a laptop-tuned SparkSession (WBS 2.2.2 low-memory friendly)."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(config.app_name)
        .master(config.master)
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "1g"))
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
