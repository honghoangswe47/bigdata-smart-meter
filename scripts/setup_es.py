"""Create Elasticsearch index templates and the `indexed_at` ingest pipeline (WBS 2.4.6 / 2.5.1).

Decision C4: ids and categories are `keyword`, times are `date`. Every template sets
`index.default_pipeline` to `meter-indexed-at`, which stamps `indexed_at` with the time
Elasticsearch received the document. End-to-end latency = indexed_at − kafka_timestamp (C2).

Idempotent: templates and the pipeline are overwritten on every run. Indices that already
exist keep their old mappings; pass --recreate to delete the project indices first.

Run:  docker compose run --rm tools python scripts/setup_es.py [--recreate]
      (scripts/run_pipeline.sh runs it automatically inside spark-master)
"""

from __future__ import annotations

import argparse
import os
import sys

import requests

PIPELINE_ID = "meter-indexed-at"

KW = {"type": "keyword"}
DATE = {"type": "date"}
DBL = {"type": "double"}
LONG = {"type": "long"}

READING_FIELDS = {
    "meter_id": KW, "district": KW, "customer_type": KW, "tariff_group": KW,
    "event_time": DATE, "ingested_at": DATE, "kafka_timestamp": DATE, "indexed_at": DATE,
    "kwh": DBL, "voltage": DBL, "contract_capacity_kw": DBL,
    "metadata_matched": {"type": "boolean"}, "hour_of_day": {"type": "integer"},
    "sample_method": KW, "sample_rate": DBL,
}
INVALID_FIELDS = {
    "raw_value": {"type": "text"}, "meter_id": KW, "raw_timestamp": KW, "invalid_reason": KW,
    "ingested_at": DATE, "kafka_timestamp": DATE, "indexed_at": DATE,
}
METER_WINDOW_FIELDS = {
    "window_start": DATE, "window_end": DATE, "meter_id": KW, "district": KW, "customer_type": KW,
    "total_kwh": DBL, "avg_kwh": DBL, "max_kwh": DBL, "min_kwh": DBL,
    "avg_voltage": DBL, "min_voltage": DBL, "max_voltage": DBL, "reading_count": LONG, "indexed_at": DATE,
}
DISTRICT_WINDOW_FIELDS = {
    "window_start": DATE, "window_end": DATE, "district": KW,
    "total_kwh": DBL, "avg_kwh": DBL, "max_reading_kwh": DBL, "avg_voltage": DBL,
    "active_meters": LONG, "reading_count": LONG, "indexed_at": DATE,
}
ALERT_FIELDS = {
    "meter_id": KW, "district": KW, "customer_type": KW, "anomaly_type": KW, "severity": KW,
    "baseline_source": KW, "reason": {"type": "text"},
    "event_time": DATE, "detected_at": DATE, "kafka_timestamp": DATE, "indexed_at": DATE,
    "kwh": DBL, "voltage": DBL, "expected_kwh": DBL, "expected_std": DBL, "z_score": DBL,
}

# template name -> (index patterns, explicit fields)
TEMPLATES = {
    "meter-readings": (["meter-readings-enriched*", "meter-readings-sampled*"], READING_FIELDS),
    "meter-readings-invalid": (["meter-readings-invalid*"], INVALID_FIELDS),
    "meter-window-aggregates": (["meter-window-aggregates*"], METER_WINDOW_FIELDS),
    "district-window-aggregates": (["district-window-aggregates*"], DISTRICT_WINDOW_FIELDS),
    # also covers meter-anomaly-alerts-missing (missing_readings alerts)
    "meter-anomaly-alerts": (["meter-anomaly-alerts*"], ALERT_FIELDS),
}

PROJECT_INDICES = (
    "meter-readings-enriched", "meter-readings-sampled", "meter-readings-invalid",
    "meter-window-aggregates", "district-window-aggregates",
    "meter-anomaly-alerts", "meter-anomaly-alerts-missing",
)


def template_body(patterns: list[str], fields: dict, replicas: int) -> dict:
    return {
        "index_patterns": patterns,
        "priority": 200,
        "template": {
            "settings": {
                "number_of_shards": 1,
                "number_of_replicas": replicas,
                "refresh_interval": "1s",
                "index.default_pipeline": PIPELINE_ID,
            },
            "mappings": {
                "dynamic_templates": [
                    {"strings_as_keyword": {"match_mapping_type": "string", "mapping": {"type": "keyword"}}}
                ],
                "properties": fields,
            },
        },
        "_meta": {"owner": "member-a", "source": "scripts/setup_es.py"},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--es-url", default=os.environ.get("ES_URL") or os.environ.get("ELASTICSEARCH_URL")
                        or "http://localhost:9200")
    parser.add_argument("--replicas", type=int, default=int(os.environ.get("ES_REPLICAS", "0")),
                        help="Replicas per index: 0 in single mode, 1 in cluster mode")
    parser.add_argument("--recreate", action="store_true", help="Delete the project indices first")
    args = parser.parse_args()
    es = args.es_url.rstrip("/")

    def put(path: str, body: dict) -> None:
        r = requests.put(f"{es}/{path}", json=body, timeout=30)
        if r.status_code >= 300:
            sys.exit(f"FAIL: PUT {path}: {r.status_code} {r.text[:300]}")

    put(f"_ingest/pipeline/{PIPELINE_ID}", {
        "description": "Stamp the time Elasticsearch received the document (end-to-end latency, C2)",
        "processors": [{"set": {"field": "indexed_at", "value": "{{{_ingest.timestamp}}}"}}],
    })
    for name, (patterns, fields) in TEMPLATES.items():
        put(f"_index_template/{name}", template_body(patterns, fields, args.replicas))

    if args.recreate:
        for index in PROJECT_INDICES:
            requests.delete(f"{es}/{index}", params={"ignore_unavailable": "true"}, timeout=30)

    print(f"OK: ingest pipeline '{PIPELINE_ID}' + {len(TEMPLATES)} index templates on {es}"
          + (" (project indices deleted)" if args.recreate else ""))


if __name__ == "__main__":
    main()
