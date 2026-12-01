"""Unified Spark Structured Streaming entrypoint wiring Member B's WBS 2.4.1 -> 2.4.5.

Dataflow (matching the WBS architecture diagram):
  Kafka (`meter-readings`) or Local File Stream
    -> [2.4.1] Parse, validate & filter bad readings (valid + invalid audit branch)
    -> [2.4.2] Sample the stream (hash-by-meter branch)
    -> [2.4.4] Stream-static broadcast join with meter metadata
    -> [2.4.3] Watermarked windowed aggregates (per meter & per district)
    -> [2.4.5] Real-time anomaly detection (rolling z-score + threshold rules)
    -> Sinks (Parquet / JSON / Console / Elasticsearch)
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from src.common.rules import DEFAULT_ZSCORE_THRESHOLD
from src.common.schemas import (
    INDEX_ANOMALY_ALERTS,
    INDEX_DISTRICT_WINDOWS,
    INDEX_ENRICHED_READINGS,
    INDEX_INVALID_READINGS,
    INDEX_METER_WINDOWS,
    INDEX_MISSING_ALERTS,
    INDEX_SAMPLED_READINGS,
    parse_outputs,
)
from src.spark_jobs.anomaly_detection import (
    MissingReadingsDetector,
    StatefulRollingAnomalyDetector,
    detect_anomalies_streaming,
    load_profile_baselines,
    missing_readings_windows,
)
from src.spark_jobs.config import PipelineConfig, create_spark_session, default_interval_seconds
from src.spark_jobs.enrichment import enrich_with_metadata, load_meter_metadata
from src.spark_jobs.ingest_filter import parse_and_validate, read_raw_stream
from src.spark_jobs.sampling import sample_hash_by_meter
from src.spark_jobs.sinks import start_stream_sink, write_static_batch
from src.spark_jobs.windowed_aggregates import (
    compute_district_window_aggregates,
    compute_meter_window_aggregates,
)


def run_pipeline(config: PipelineConfig, anomaly_mode: str = "rolling", spark=None) -> list:
    """Build and start all Member B streaming queries; wait until termination."""
    if anomaly_mode not in ("rolling", "profile"):
        raise ValueError(f"Unsupported anomaly_mode: {anomaly_mode!r}. Use 'rolling' or 'profile'.")
    owns_spark = spark is None
    if owns_spark:
        spark = create_spark_session(config)
    try:
        from src.monitoring.progress_listener import maybe_register_progress_listener

        maybe_register_progress_listener(spark)  # no-op unless PIPELINE_PROGRESS_LOG / --progress-log is set
        raw_df = read_raw_stream(spark, config)
        valid_df, invalid_df = parse_and_validate(
            raw_df,
            enforce_future_check=config.enforce_future_check,
        )

        # WBS 2.4.4: Stream-static broadcast join with meter metadata
        metadata_df = load_meter_metadata(spark, config.metadata_path)
        enriched_df = enrich_with_metadata(valid_df, metadata_df)

        # WBS 2.4.2: Hash-by-meter sampled stream (parallel branch so anomaly detection keeps 100% coverage)
        sampled_df = sample_hash_by_meter(
            enriched_df,
            sample_rate=config.sample_rate,
            buckets=config.hash_buckets,
        )

        # WBS 2.4.3: Watermarked windowed consumption aggregates
        meter_win_df = compute_meter_window_aggregates(
            enriched_df,
            window_duration=config.window_duration,
            slide_duration=config.slide_duration,
            watermark_delay=config.watermark_delay,
        )
        district_win_df = compute_district_window_aggregates(
            enriched_df,
            window_duration=config.window_duration,
            slide_duration=config.slide_duration,
            watermark_delay=config.watermark_delay,
        )

        # WBS 2.4.5: Anomaly detection (rolling z-score with cold-start profile fallback, or pure profile).
        # Baselines are scaled to the reading interval (contract C1).
        profile_baseline_df = load_profile_baselines(
            spark, config.profiles_path, interval_seconds=config.interval_seconds
        )

        # `--outputs`: start only the selected queries (each query reads the source on its own).
        outputs = parse_outputs(",".join(config.outputs))
        queries = []
        if "invalid" in outputs:
            queries.append(start_stream_sink(invalid_df, INDEX_INVALID_READINGS, config, is_aggregated=False))
        if "enriched" in outputs:
            queries.append(start_stream_sink(enriched_df, INDEX_ENRICHED_READINGS, config, is_aggregated=False))
        if "sampled" in outputs:
            queries.append(start_stream_sink(sampled_df, INDEX_SAMPLED_READINGS, config, is_aggregated=False))
        if "meter_windows" in outputs:
            queries.append(start_stream_sink(meter_win_df, INDEX_METER_WINDOWS, config, is_aggregated=True))
        if "district_windows" in outputs:
            queries.append(start_stream_sink(district_win_df, INDEX_DISTRICT_WINDOWS, config, is_aggregated=True))
        if "anomalies" in outputs:
            # Missing readings: final windows only (append mode), judged in foreachBatch so a
            # window that starts with a gap is skipped only as a meter's first window.
            missing_windows = missing_readings_windows(
                enriched_df,
                interval_seconds=config.interval_seconds,
                window_duration=config.window_duration,
                watermark_delay=config.watermark_delay,
            )
            missing_detector = MissingReadingsDetector(
                sink_fn=lambda batch_alerts, _bid: write_static_batch(batch_alerts, INDEX_MISSING_ALERTS, config),
                interval_seconds=config.interval_seconds,
                window_duration=config.window_duration,
            )
            queries.append(
                missing_windows.writeStream.queryName(INDEX_MISSING_ALERTS)
                .outputMode("append")
                .option("checkpointLocation", str(Path(config.checkpoint_dir) / INDEX_MISSING_ALERTS))
                .trigger(**({"availableNow": True} if config.run_once else {"processingTime": config.trigger_interval}))
                .foreachBatch(missing_detector.process_batch)
                .start()
            )

        run_anomalies = "anomalies" in outputs
        if run_anomalies and anomaly_mode == "profile":
            anomalies_df = detect_anomalies_streaming(
                enriched_df,
                profile_baseline_df,
                z_threshold=config.zscore_threshold,
                interval_minutes=config.interval_minutes,
            )
            queries.append(start_stream_sink(anomalies_df, INDEX_ANOMALY_ALERTS, config, is_aggregated=False))
        elif run_anomalies:
            detector = StatefulRollingAnomalyDetector(
                profile_baseline_df=profile_baseline_df,
                sink_fn=lambda batch_alerts, _bid: write_static_batch(batch_alerts, INDEX_ANOMALY_ALERTS, config),
                z_threshold=config.zscore_threshold,
                rolling_lookback=config.rolling_lookback,
                min_rolling_samples=config.min_rolling_samples,
                interval_minutes=config.interval_minutes,
            )
            checkpoint = str(Path(config.checkpoint_dir) / INDEX_ANOMALY_ALERTS)
            trigger_kwargs = (
                {"availableNow": True} if config.run_once else {"processingTime": config.trigger_interval}
            )
            queries.append(
                enriched_df.writeStream.queryName(INDEX_ANOMALY_ALERTS)
                .outputMode("append")
                .option("checkpointLocation", checkpoint)
                .trigger(**trigger_kwargs)
                .foreachBatch(detector.process_batch)
                .start()
            )

        if config.run_once:
            for q in queries:
                q.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
        return queries
    finally:
        if config.run_once and owns_spark:
            spark.stop()


def parse_args() -> tuple[PipelineConfig, str]:
    parser = argparse.ArgumentParser(description="Member B: Smart Meter Spark Structured Streaming Pipeline")
    parser.add_argument("--source", choices=["file", "kafka"], default="file")
    parser.add_argument("--input-dir", default="data/sample")
    parser.add_argument("--kafka-bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"))
    parser.add_argument("--kafka-topic", default=os.getenv("KAFKA_TOPIC", "meter-readings"))
    parser.add_argument("--kafka-offsets", default="latest")
    parser.add_argument("--metadata", default="data/metadata/meters_metadata.csv")
    parser.add_argument("--profiles", default="data/profiles/load_profiles.json")
    parser.add_argument("--sink", choices=["parquet", "json", "console", "elasticsearch", "both"], default="parquet")
    parser.add_argument("--progress-log", default=os.getenv("PIPELINE_PROGRESS_LOG"),
                        help="Append StreamingQueryProgress events as JSONL to this path (perf harness).")
    parser.add_argument("--output-dir", default="output")
    parser.add_argument("--checkpoint-dir", default="checkpoints")
    parser.add_argument("--es-url", default=os.getenv("ELASTICSEARCH_URL", "http://es01:9200"))
    parser.add_argument("--sample-rate", type=float, default=0.10)
    parser.add_argument("--window-duration", default="5 minutes")
    parser.add_argument("--slide-duration", default="5 minutes")
    parser.add_argument("--watermark-delay", default="2 minutes")
    parser.add_argument(
        "--zscore-threshold",
        type=float,
        default=float(os.getenv("ZSCORE_THRESHOLD", str(DEFAULT_ZSCORE_THRESHOLD))),
        help="z-score for consumption spike/drop alerts (default from src/common/rules.py, env ZSCORE_THRESHOLD).",
    )
    parser.add_argument("--anomaly-mode", choices=["rolling", "profile"], default="rolling")
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=default_interval_seconds(),
        help="Seconds between readings of one meter; kWh = energy in that interval (env READING_INTERVAL_SECONDS).",
    )
    parser.add_argument(
        "--outputs",
        default=os.getenv("PIPELINE_OUTPUTS", "all"),
        help="Comma list of queries to start: enriched,sampled,invalid,meter_windows,district_windows,anomalies "
        "(default all).",
    )
    parser.add_argument("--run-once", action="store_true", help="Process available files and exit cleanly.")
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[2]"))
    args = parser.parse_args()
    if args.progress_log:
        os.environ["PIPELINE_PROGRESS_LOG"] = args.progress_log

    cfg = PipelineConfig(
        master=args.master,
        source_mode=args.source,
        input_dir=args.input_dir,
        kafka_bootstrap_servers=args.kafka_bootstrap,
        kafka_topic=args.kafka_topic,
        kafka_starting_offsets=args.kafka_offsets,
        metadata_path=args.metadata,
        profiles_path=args.profiles,
        sink_mode=args.sink,
        output_dir=args.output_dir,
        checkpoint_dir=args.checkpoint_dir,
        elasticsearch_url=args.es_url,
        sample_rate=args.sample_rate,
        window_duration=args.window_duration,
        slide_duration=args.slide_duration,
        watermark_delay=args.watermark_delay,
        zscore_threshold=args.zscore_threshold,
        run_once=args.run_once,
        interval_seconds=args.interval_seconds,
        outputs=parse_outputs(args.outputs),
    )
    return cfg, args.anomaly_mode


def main() -> None:
    cfg, anomaly_mode = parse_args()
    run_pipeline(cfg, anomaly_mode=anomaly_mode)


if __name__ == "__main__":
    main()
