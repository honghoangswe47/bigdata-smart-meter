"""Precision / recall of anomaly alerts against the mock generator's ground truth.

Ground truth comes from `python -m src.harness.mock_stream_generator --ground-truth <csv>`
(columns meter_id, event_time, kind). Alerts come from the pipeline's Parquet output
(`meter-anomaly-alerts` and, if present, `meter-anomaly-alerts-missing`).

Matching rules:
- Point alerts match a label of an explaining kind with the same meter_id and event_time.
- `missing_readings` alerts (event_time = window start) match a `missing`, `outage`, `late`
  or `invalid` label of the same meter whose slot falls inside the window. Recall counts
  `missing` labels (single dropped readings) and `outage` labels (one per silent interval)
  separately; the `outage (events)` row counts an outage as found when any of its intervals is.
- The simulator's labels are accepted too: `missing_reading` counts as `missing` and
  `invalid:<kind>` as `invalid`.

Run (inside the Spark image):
  python3 -m src.analysis.anomaly_accuracy --output-dir output --ground-truth data/sample/ground_truth.csv
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

# Which injected kinds explain an alert of a given type (for precision).
EXPLAINED_BY: dict[str, set[str]] = {
    "consumption_spike": {"spike"},
    "sudden_zero_drop": {"zero_drop"},
    "consumption_drop": {"zero_drop"},
    "voltage_sag": {"voltage_sag"},
    "voltage_swell": {"voltage_swell"},
    "capacity_exceeded": {"spike"},
    "missing_readings": {"missing", "outage", "late", "invalid"},
}
# Which alert type is expected to detect each injected kind (for recall).
DETECTED_BY: dict[str, set[str]] = {
    "spike": {"consumption_spike"},
    "zero_drop": {"sudden_zero_drop", "consumption_drop"},
    "voltage_sag": {"voltage_sag"},
    "voltage_swell": {"voltage_swell"},
    "missing": {"missing_readings"},
    "outage": {"missing_readings"},
}
WINDOW_ALERT_TYPES = {"missing_readings"}


def _to_utc(value: Any) -> datetime:
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).replace(microsecond=0)


def normalize_kind(kind: str) -> str:
    """Map the simulator's label names onto the mock generator's."""
    if kind == "missing_reading":
        return "missing"
    if kind.startswith("invalid:"):
        return "invalid"
    return kind


def _outage_events(labels: list[dict[str, Any]]) -> list[list[tuple[str, datetime]]]:
    """Group outage labels into outages: consecutive intervals of one meter."""
    by_meter: dict[str, list[datetime]] = defaultdict(list)
    for l in labels:
        if l["kind"] == "outage":
            by_meter[l["meter_id"]].append(l["event_time"])
    steps = [b - a for ts in by_meter.values() for a, b in zip(sorted(ts), sorted(ts)[1:]) if b > a]
    if not by_meter:
        return []
    step = min(steps) if steps else timedelta(0)
    events: list[list[tuple[str, datetime]]] = []
    for meter, ts in by_meter.items():
        ts = sorted(ts)
        current = [(meter, ts[0])]
        for prev, t in zip(ts, ts[1:]):
            if t - prev > step * 1.5:
                events.append(current)
                current = []
            current.append((meter, t))
        events.append(current)
    return events


def load_ground_truth(path: Path) -> list[dict[str, Any]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        return [
            {"meter_id": r["meter_id"], "event_time": _to_utc(r["event_time"]), "kind": r["kind"]}
            for r in csv.DictReader(fh)
        ]


def evaluate(
    alerts: Iterable[dict[str, Any]],
    labels: Iterable[dict[str, Any]],
    window_minutes: float = 5.0,
    until: Any = None,
) -> list[dict[str, Any]]:
    """Return one row per anomaly type / kind with precision and recall.

    `until` (optional) keeps only labels and alerts with event_time < until, e.g. the end
    of the last window the stream closed, so a run-once test is not penalised for windows
    that never reached the watermark.
    """
    window = timedelta(minutes=window_minutes)
    cutoff = _to_utc(until) if until is not None else None
    label_list = [
        {"meter_id": l["meter_id"], "event_time": _to_utc(l["event_time"]), "kind": normalize_kind(l["kind"])}
        for l in labels
    ]
    if cutoff is not None:
        label_list = [l for l in label_list if l["event_time"] < cutoff]
        alerts = [a for a in alerts if _to_utc(a["event_time"]) < cutoff]
    point_index: dict[tuple[str, datetime], set[str]] = defaultdict(set)
    by_meter: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for l in label_list:
        point_index[(l["meter_id"], l["event_time"])].add(l["kind"])
        by_meter[l["meter_id"]].append(l)

    alert_counts: dict[str, int] = defaultdict(int)
    alert_tp: dict[str, int] = defaultdict(int)
    detected_labels: set[tuple[str, datetime, str]] = set()

    for a in alerts:
        atype = a["anomaly_type"]
        meter = a["meter_id"]
        ts = _to_utc(a["event_time"])
        alert_counts[atype] += 1
        explaining = EXPLAINED_BY.get(atype, set())
        if atype in WINDOW_ALERT_TYPES:
            hits = [
                l for l in by_meter.get(meter, [])
                if ts <= l["event_time"] < ts + window and l["kind"] in explaining
            ]
        else:
            hits = [
                {"meter_id": meter, "event_time": ts, "kind": k}
                for k in point_index.get((meter, ts), set())
                if k in explaining
            ]
        if hits:
            alert_tp[atype] += 1
        for h in hits:
            if atype in DETECTED_BY.get(h["kind"], set()):
                detected_labels.add((h["meter_id"], h["event_time"], h["kind"]))

    label_counts: dict[str, int] = defaultdict(int)
    for l in label_list:
        label_counts[l["kind"]] += 1

    rows: list[dict[str, Any]] = []
    for kind, alert_types in DETECTED_BY.items():
        n_labels = label_counts.get(kind, 0)
        n_detected = sum(1 for d in detected_labels if d[2] == kind)
        primary = sorted(alert_types)[0] if len(alert_types) == 1 else "/".join(sorted(alert_types))
        n_alerts = sum(alert_counts.get(t, 0) for t in alert_types)
        n_tp = sum(alert_tp.get(t, 0) for t in alert_types)
        rows.append(
            {
                "kind": kind,
                "alert_type": primary,
                "injected": n_labels,
                "detected": n_detected,
                "recall": round(n_detected / n_labels, 4) if n_labels else None,
                "alerts": n_alerts,
                "true_alerts": n_tp,
                "precision": round(n_tp / n_alerts, 4) if n_alerts else None,
            }
        )
    events = _outage_events(label_list)
    if events:
        found = sum(1 for e in events if any((m, t, "outage") in detected_labels for m, t in e))
        rows.append(
            {
                "kind": "outage (events)",
                "alert_type": "missing_readings",
                "injected": len(events),
                "detected": found,
                "recall": round(found / len(events), 4),
                "alerts": None,
                "true_alerts": None,
                "precision": None,
            }
        )
    for atype in sorted(alert_counts):
        if not any(atype in ts for ts in DETECTED_BY.values()):
            rows.append(
                {
                    "kind": "-",
                    "alert_type": atype,
                    "injected": 0,
                    "detected": 0,
                    "recall": None,
                    "alerts": alert_counts[atype],
                    "true_alerts": alert_tp.get(atype, 0),
                    "precision": round(alert_tp.get(atype, 0) / alert_counts[atype], 4),
                }
            )
    total_alerts = sum(alert_counts.values())
    total_tp = sum(alert_tp.values())
    rows.append(
        {
            "kind": "ALL",
            "alert_type": "all",
            "injected": sum(label_counts.get(k, 0) for k in DETECTED_BY),
            "detected": len(detected_labels),
            "recall": round(len(detected_labels) / max(1, sum(label_counts.get(k, 0) for k in DETECTED_BY)), 4),
            "alerts": total_alerts,
            "true_alerts": total_tp,
            "precision": round(total_tp / total_alerts, 4) if total_alerts else None,
        }
    )
    return rows


def render_markdown(rows: list[dict[str, Any]]) -> str:
    out = [
        "| Injected kind | Alert type | Injected | Detected | Recall | Alerts | True alerts | Precision |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        fmt = lambda v: "-" if v is None else (f"{v:.1%}" if isinstance(v, float) else str(v))  # noqa: E731
        out.append(
            f"| {r['kind']} | {r['alert_type']} | {r['injected']} | {r['detected']} | {fmt(r['recall'])} | "
            f"{r['alerts']} | {r['true_alerts']} | {fmt(r['precision'])} |"
        )
    return "\n".join(out)


def load_alerts_parquet(output_dir: Path) -> list[dict[str, Any]]:
    """Read alert Parquet datasets with Spark (run inside the Spark image)."""
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("anomaly-accuracy")
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    rows: list[dict[str, Any]] = []
    for name in ("meter-anomaly-alerts", "meter-anomaly-alerts-missing"):
        path = output_dir / name
        if path.exists():
            df = spark.read.parquet(str(path)).select("meter_id", "event_time", "anomaly_type")
            rows.extend(r.asDict() for r in df.collect())
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Precision/recall of anomaly alerts vs ground truth.")
    parser.add_argument("--output-dir", type=Path, default=Path("output"))
    parser.add_argument("--ground-truth", type=Path, required=True)
    parser.add_argument("--window-minutes", type=float, default=5.0)
    parser.add_argument("--json-out", type=Path, default=None)
    parser.add_argument("--until", default=None, help="Only score event_time < this ISO time (closed windows).")
    args = parser.parse_args()

    rows = evaluate(
        load_alerts_parquet(args.output_dir),
        load_ground_truth(args.ground_truth),
        args.window_minutes,
        until=args.until,
    )
    print(render_markdown(rows))
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(rows, indent=2, default=str), encoding="utf-8")


if __name__ == "__main__":
    main()
