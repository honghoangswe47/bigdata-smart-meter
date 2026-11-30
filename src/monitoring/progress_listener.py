"""Write Spark StreamingQueryProgress events to a JSONL file (WBS 2.6.3 throughput and lag).

Spark's Kafka source does not commit offsets to a Kafka consumer group, so lag cannot be read
with kafka-consumer-groups.sh. Instead every progress event records the per-partition
`endOffset` the query has processed; perf/lag_monitor.py compares it with the topic's log-end offsets.

Enable with `pipeline.py --progress-log <path>` or env PIPELINE_PROGRESS_LOG. The driver runs in
the spark-master container, so use a path under /opt/app (the mounted repo), e.g.
/opt/app/perf/results/<run>/progress.jsonl.
"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any


def progress_record(progress: Any) -> dict[str, Any]:
    """Flatten a StreamingQueryProgress (or its parsed JSON dict) into one JSONL record."""
    data = json.loads(progress.json) if hasattr(progress, "json") else dict(progress)
    end_offsets: dict[str, dict[str, int]] = {}
    for src in data.get("sources", []) or []:
        offset = src.get("endOffset")
        if isinstance(offset, str):
            try:
                offset = json.loads(offset)
            except json.JSONDecodeError:
                offset = None
        if isinstance(offset, dict):  # Kafka: {"topic": {"0": 123, "1": 456}}
            for topic, parts in offset.items():
                if isinstance(parts, dict):
                    end_offsets[topic] = {str(k): int(v) for k, v in parts.items()}
    return {
        "timestamp": data.get("timestamp"),
        "query": data.get("name"),
        "run_id": data.get("runId"),
        "batch_id": data.get("batchId"),
        "num_input_rows": data.get("numInputRows", 0),
        "input_rows_per_second": data.get("inputRowsPerSecond", 0.0),
        "processed_rows_per_second": data.get("processedRowsPerSecond", 0.0),
        "batch_duration_ms": (data.get("durationMs") or {}).get("triggerExecution"),
        "end_offsets": end_offsets,
    }


def make_listener(path: str | Path):
    from pyspark.sql.streaming import StreamingQueryListener

    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()

    class JsonlProgressListener(StreamingQueryListener):
        def onQueryStarted(self, event):  # noqa: N802 (PySpark API name)
            pass

        def onQueryProgress(self, event):  # noqa: N802
            record = progress_record(event.progress)
            with lock, out.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record) + "\n")

        def onQueryIdle(self, event):  # noqa: N802
            pass

        def onQueryTerminated(self, event):  # noqa: N802
            pass

    return JsonlProgressListener()


def maybe_register_progress_listener(spark, path: str | None = None):
    """Register the JSONL listener if a path is given (argument or PIPELINE_PROGRESS_LOG)."""
    path = path or os.environ.get("PIPELINE_PROGRESS_LOG")
    if not path:
        return None
    listener = make_listener(path)
    spark.streams.addListener(listener)
    print(f"[progress] writing query progress to {path}", flush=True)
    return listener
