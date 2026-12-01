"""Check that every service in the stack is up and talking.

Run:  docker compose run --rm tools python scripts/check_stack.py
"""
import os
import sys

import requests
from confluent_kafka.admin import AdminClient

ES = os.environ.get("ES_URL", "http://localhost:9200")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "meter-readings")
# Interface 2 outputs written by the analytics pipeline (src/common/schemas.py)
PIPELINE_INDICES = (
    "meter-readings-enriched",
    "meter-readings-sampled",
    "meter-window-aggregates",
    "district-window-aggregates",
    "meter-anomaly-alerts",
    "meter-readings-invalid",
)
failures = 0


def report(name: str, ok: bool, detail: str) -> None:
    global failures
    failures += 0 if ok else 1
    print(f"[{'PASS' if ok else 'FAIL'}] {name:<14} {detail}")


# Kafka
try:
    topics = AdminClient({"bootstrap.servers": KAFKA}).list_topics(timeout=10).topics
    user_topics = sorted(t for t in topics if not t.startswith("__"))
    report("Kafka", True, f"{len(user_topics)} topic(s): {', '.join(user_topics) or '-'}")
    if TOPIC in topics:
        report("Project topic", True, f"'{TOPIC}' has {len(topics[TOPIC].partitions)} partition(s)")
    else:
        report("Project topic", False, f"'{TOPIC}' missing (kafka-init creates it on `docker compose up -d`)")
except Exception as e:  # noqa: BLE001
    report("Kafka", False, str(e))

# Spark
try:
    info = requests.get("http://spark-master:8080/json/", timeout=10).json()
    alive = [w for w in info.get("workers", []) if w.get("state") == "ALIVE"]
    report("Spark", len(alive) > 0, f"master {info.get('status')}, {len(alive)} worker(s) alive")
except Exception as e:  # noqa: BLE001
    report("Spark", False, str(e))

# Elasticsearch
try:
    health = requests.get(f"{ES}/_cluster/health", timeout=10).json()
    report("Elasticsearch", health["status"] in ("green", "yellow"),
           f"cluster '{health['cluster_name']}' is {health['status']}, {health['number_of_nodes']} node(s)")
    nodes = requests.get(f"{ES}/_cat/nodes?h=name,node.role,master&format=json", timeout=10).json()
    for n in sorted(nodes, key=lambda x: x["name"]):
        print(f"        node {n['name']:<5} roles={n['node.role']} {'(elected master)' if n['master'] == '*' else ''}")
    r = requests.get(f"{ES}/smoke-readings/_count", timeout=10)
    if r.status_code == 200:
        report("Smoke index", r.json()["count"] > 0, f"{r.json()['count']} document(s) in smoke-readings")
    else:
        print("[ -- ] Smoke index    not created yet (run the smoke test steps)")
    for index in PIPELINE_INDICES:
        r = requests.get(f"{ES}/{index}/_count", timeout=10)
        count = r.json()["count"] if r.status_code == 200 else None
        print(f"[ -- ] {index:<27} {count if count is not None else 'not created yet'}")
except Exception as e:  # noqa: BLE001
    report("Elasticsearch", False, str(e))

# Kibana
try:
    st = requests.get("http://kibana:5601/api/status", timeout=10).json()
    level = st["status"]["overall"]["level"]
    report("Kibana", level == "available", f"status {level}")
except Exception as e:  # noqa: BLE001
    report("Kibana", False, str(e))

sys.exit(1 if failures else 0)
