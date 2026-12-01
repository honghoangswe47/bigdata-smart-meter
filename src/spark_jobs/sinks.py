"""WBS 2.4.6: sinks from the Spark analytics to storage (Interface 2).

Modes:
- `parquet` / `json`: Spark file sinks, for offline runs and tests.
- `console`: debugging.
- `elasticsearch`: the live indices, written with the ES-Hadoop connector.
- `both`: Elasticsearch (live) + Parquet under `output/<dataset>/` (history for the report).

Elasticsearch writes are idempotent (decision C3): every document gets a deterministic
`_id`, so a window that Spark updates again, or a micro-batch replayed after a restart,
overwrites its document instead of adding a copy.

ES-Hadoop 9.x is built against Spark 3.4. Its streaming sink (`writeStream.format("es")`)
fails on Spark 3.5 with NoSuchMethodError RowEncoder.apply, so every micro-batch is written
with the connector's batch writer inside `foreachBatch`.
"""

from __future__ import annotations

from pathlib import Path
from urllib.parse import urlparse

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.streaming import StreamingQuery

from src.spark_jobs.config import PipelineConfig

ES_SINK_MODES = ("elasticsearch", "both")
FILE_SINK_MODES = ("parquet", "json")

_TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS"


def _ts(col_name: str):
    return F.date_format(F.col(col_name), _TS_FORMAT)


def doc_id_column(df: DataFrame, dataset_name: str):
    """Deterministic Elasticsearch `_id` per dataset (decision C3), or None if the keys are missing."""
    cols = set(df.columns)
    if dataset_name in ("meter-readings-enriched", "meter-readings-sampled") and {"meter_id", "event_time"} <= cols:
        return F.concat_ws(":", F.col("meter_id"), _ts("event_time"))
    if dataset_name == "meter-window-aggregates" and {"meter_id", "window_start"} <= cols:
        return F.concat_ws(":", F.col("meter_id"), _ts("window_start"))
    if dataset_name == "district-window-aggregates" and {"district", "window_start"} <= cols:
        return F.concat_ws(":", F.col("district"), _ts("window_start"))
    # meter-anomaly-alerts and meter-anomaly-alerts-missing (event_time = window start there)
    if dataset_name.startswith("meter-anomaly-alerts") and {"meter_id", "event_time", "anomaly_type"} <= cols:
        return F.concat_ws(":", F.col("meter_id"), _ts("event_time"), F.col("anomaly_type"))
    if dataset_name == "meter-readings-invalid" and "raw_value" in cols:
        # Stable across replays once kafka_timestamp (C2) is present; otherwise per processing time.
        stamp = F.col("kafka_timestamp") if "kafka_timestamp" in cols else F.col("ingested_at")
        return F.sha2(F.concat_ws("|", F.coalesce(F.col("raw_value"), F.lit("")), stamp.cast("string")), 256)
    return None


def es_options(es_url: str) -> dict[str, str]:
    parsed = urlparse(es_url if "://" in es_url else f"http://{es_url}")
    return {
        "es.nodes": parsed.hostname or "es01",
        "es.port": str(parsed.port or 9200),
        "es.nodes.wan.only": "true",          # talk to the given node only (Docker network)
        "es.batch.write.retry.count": "5",
        "es.batch.write.retry.wait": "2s",
        "es.index.auto.create": "true",
    }


def write_to_elasticsearch(df: DataFrame, dataset_name: str, es_url: str) -> None:
    """Batch-write one DataFrame to the dataset's index with deterministic ids."""
    options = es_options(es_url)
    id_col = doc_id_column(df, dataset_name)
    if id_col is not None:
        df = df.withColumn("doc_id", id_col)
        options.update({"es.mapping.id": "doc_id", "es.mapping.exclude": "doc_id"})
    df.write.format("es").options(**options).mode("append").save(dataset_name)


def write_static_batch(df: DataFrame, dataset_name: str, config: PipelineConfig, is_aggregated: bool = False) -> None:
    """Write a static DataFrame (e.g. one micro-batch inside foreachBatch) to the configured sink."""
    mode = config.sink_mode
    if mode == "console":
        print(f"\n=== [{dataset_name}] ===")
        df.show(truncate=False)
        return

    if mode in FILE_SINK_MODES:
        if df.isEmpty():
            return
        dest = str(Path(config.output_dir) / dataset_name)
        getattr(df.write.mode("append"), mode)(dest)
        return

    if mode in ES_SINK_MODES:
        # One batch feeds several writes: cache it so Kafka is not read again per write.
        df = df.persist()
        try:
            if df.isEmpty():
                return
            write_to_elasticsearch(df, dataset_name, config.elasticsearch_url)
            if mode == "both":
                history = df.withColumn("emitted_at", F.current_timestamp()) if is_aggregated else df
                history.write.mode("append").parquet(str(Path(config.output_dir) / dataset_name))
        finally:
            df.unpersist()
        return

    raise ValueError(f"Unsupported sink_mode: {mode!r}")


def start_stream_sink(
    df: DataFrame,
    dataset_name: str,
    config: PipelineConfig,
    is_aggregated: bool = False,
) -> StreamingQuery:
    """Start a Structured Streaming query writing to parquet, json, console, elasticsearch or both.

    Aggregates use `update` mode on Elasticsearch (live windows refresh in place thanks to the
    deterministic ids). In `both` mode their Parquet history therefore holds every emitted
    version with an `emitted_at` column; the latest version per key is the final window.
    """
    checkpoint = str(Path(config.checkpoint_dir) / dataset_name)
    trigger_kwargs = {"availableNow": True} if config.run_once else {"processingTime": config.trigger_interval}
    writer = df.writeStream.queryName(dataset_name).option("checkpointLocation", checkpoint).trigger(**trigger_kwargs)

    if config.sink_mode in FILE_SINK_MODES:
        dest = str(Path(config.output_dir) / dataset_name)
        return writer.format(config.sink_mode).outputMode("append").option("path", dest).start()

    if config.sink_mode == "console":
        return (
            writer.format("console")
            .outputMode("update" if is_aggregated else "append")
            .option("truncate", "false")
            .start()
        )

    if config.sink_mode in ES_SINK_MODES:
        return (
            writer.outputMode("update" if is_aggregated else "append")
            .foreachBatch(lambda batch_df, _bid: write_static_batch(batch_df, dataset_name, config, is_aggregated))
            .start()
        )

    raise ValueError(f"Unsupported sink_mode: {config.sink_mode!r}")
