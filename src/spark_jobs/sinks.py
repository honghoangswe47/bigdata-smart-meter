"""Sink adapters decoupling Member B's Spark analytics from Member A's storage layer.

Supports local sinks (`parquet`, `json`, `console`) for offline verification and
an HTTP Bulk API adapter (`elasticsearch`) compatible with Member A's live indices.
"""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from src.spark_jobs.config import PipelineConfig


def _send_partition_to_es(rows, es_url: str, index_name: str, batch_size: int = 500) -> None:
    import requests

    endpoint = f"{es_url.rstrip('/')}/{index_name}/_bulk"
    headers = {"Content-Type": "application/x-ndjson"}
    buffer: list[str] = []

    def _flush() -> None:
        if not buffer:
            return
        payload = "\n".join(buffer) + "\n"
        resp = requests.post(endpoint, data=payload.encode("utf-8"), headers=headers, timeout=15)
        resp.raise_for_status()
        buffer.clear()

    for row in rows:
        doc = row.asDict(recursive=True)
        for k, v in list(doc.items()):
            if hasattr(v, "isoformat"):
                doc[k] = v.isoformat()
        buffer.append(json.dumps({"index": {}}))
        buffer.append(json.dumps(doc, default=str))
        if len(buffer) >= batch_size * 2:
            _flush()
    _flush()


def write_static_batch(df: DataFrame, dataset_name: str, config: PipelineConfig) -> None:
    """Write a static DataFrame (e.g. inside foreachBatch) to the configured sink."""
    if df.isEmpty():
        return

    if config.sink_mode == "console":
        print(f"\n=== [{dataset_name}] ===")
        df.show(truncate=False)
        return

    if config.sink_mode == "parquet":
        dest = str(Path(config.output_dir) / dataset_name)
        df.write.mode("append").parquet(dest)
        return

    if config.sink_mode == "json":
        dest = str(Path(config.output_dir) / dataset_name)
        df.write.mode("append").json(dest)
        return

    if config.sink_mode == "elasticsearch":
        es_url = config.elasticsearch_url
        df.foreachPartition(lambda part: _send_partition_to_es(part, es_url, dataset_name))
        return

    raise ValueError(f"Unsupported sink_mode: {config.sink_mode!r}")


def start_stream_sink(
    df: DataFrame,
    dataset_name: str,
    config: PipelineConfig,
    is_aggregated: bool = False,
) -> StreamingQuery:
    """Start a Structured Streaming query writing to parquet, json, console, or elasticsearch."""
    checkpoint = str(Path(config.checkpoint_dir) / dataset_name)
    trigger_kwargs = {"availableNow": True} if config.run_once else {"processingTime": config.trigger_interval}

    if config.sink_mode in ("parquet", "json"):
        dest = str(Path(config.output_dir) / dataset_name)
        return (
            df.writeStream.queryName(dataset_name)
            .format(config.sink_mode)
            .outputMode("append")
            .option("path", dest)
            .option("checkpointLocation", checkpoint)
            .trigger(**trigger_kwargs)
            .start()
        )

    if config.sink_mode == "console":
        mode = "update" if is_aggregated else "append"
        return (
            df.writeStream.queryName(dataset_name)
            .format("console")
            .outputMode(mode)
            .option("truncate", "false")
            .option("checkpointLocation", checkpoint)
            .trigger(**trigger_kwargs)
            .start()
        )

    if config.sink_mode == "elasticsearch":
        mode = "update" if is_aggregated else "append"
        return (
            df.writeStream.queryName(dataset_name)
            .outputMode(mode)
            .option("checkpointLocation", checkpoint)
            .trigger(**trigger_kwargs)
            .foreachBatch(lambda batch_df, _bid: write_static_batch(batch_df, dataset_name, config))
            .start()
        )

    raise ValueError(f"Unsupported sink_mode: {config.sink_mode!r}")
