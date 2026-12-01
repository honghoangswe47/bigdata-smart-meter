"""Create the Kibana data views and the 4 project dashboards (WBS 2.5.1), as code.

The objects are generated here, created in Kibana, and exported (with Kibana's migration versions)
to kibana/saved_objects.ndjson, which is committed and re-importable, so dashboards survive `down -v`.

Dashboards (docs/requirements.md):
  1. Live load                       district load over time, readings/s, active meters, invalid readings
  2. Top consumers                   top meters by kWh, kWh by customer type, top-20 table
  3. Anomalies                       alerts over time by type, by severity, by district, latest alerts
  4. Load by district & daily profile  average kWh by UTC hour per customer type, district totals, voltage

Run:  docker compose run --rm tools python scripts/setup_kibana.py --from-file  # fresh stack: import committed file
      docker compose run --rm tools python scripts/setup_kibana.py              # after editing this script: rebuild + export
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import requests

NDJSON = Path("kibana/saved_objects.ndjson")

# data view id -> (index pattern, time field, display name)
DATA_VIEWS = {
    "dv-meter-readings": ("meter-readings-enriched", "event_time", "Meter readings (enriched)"),
    "dv-meter-sampled": ("meter-readings-sampled", "event_time", "Meter readings (10% sample)"),
    "dv-meter-invalid": ("meter-readings-invalid", "ingested_at", "Invalid readings"),
    "dv-meter-windows": ("meter-window-aggregates", "window_start", "Meter window aggregates"),
    "dv-district-windows": ("district-window-aggregates", "window_start", "District window aggregates"),
    "dv-anomaly-alerts": ("meter-anomaly-alerts*", "event_time", "Anomaly alerts (incl. missing readings)"),
}

LAYER = "layer1"


# ── Lens column helpers ─────────────────────────────────────────────────────


def date_hist(field: str, label: str | None = None) -> dict:
    return {"label": label or field, "dataType": "date", "operationType": "date_histogram", "sourceField": field,
            "isBucketed": True, "scale": "interval",
            "params": {"interval": "auto", "includeEmptyRows": True, "dropPartials": False}}


def terms(field: str, label: str, size: int = 10, order_by: str | None = None, alphabetical: bool = False,
          data_type: str = "string") -> dict:
    order = {"type": "alphabetical", "fallback": True} if alphabetical else {"type": "column", "columnId": order_by}
    return {"label": label, "dataType": data_type, "operationType": "terms", "sourceField": field, "isBucketed": True,
            "scale": "ordinal", "params": {"size": size, "orderBy": order,
                                           "orderDirection": "asc" if alphabetical else "desc",
                                           "otherBucket": False, "missingBucket": False,
                                           "parentFormat": {"id": "terms"}}}


def metric(op: str, field: str | None, label: str) -> dict:
    return {"label": label, "dataType": "number", "operationType": op,
            "sourceField": field or "___records___", "isBucketed": False, "scale": "ratio",
            "params": {"emptyAsNull": True} if op != "unique_count" else {}, "customLabel": True}


def lens(obj_id: str, title: str, dv: str, vis_type: str, columns: dict, visualization: dict) -> dict:
    return {
        "type": "lens", "id": obj_id,
        "attributes": {
            "title": title, "description": "", "visualizationType": vis_type,
            "state": {
                "datasourceStates": {"formBased": {"layers": {LAYER: {
                    "columns": columns, "columnOrder": list(columns), "incompleteColumns": {}}}}},
                "visualization": visualization,
                "query": {"query": "", "language": "kuery"}, "filters": [],
                "internalReferences": [], "adHocDataViews": {},
            },
        },
        "references": [{"type": "index-pattern", "id": dv, "name": f"indexpattern-datasource-layer-{LAYER}"}],
    }


def xy(obj_id: str, title: str, dv: str, x: dict, y: dict, split: dict | None = None,
       series: str = "line") -> dict:
    # Lens needs bucket columns before metric columns in columnOrder.
    columns = {"x": x, "s": split, "y": y} if split else {"x": x, "y": y}
    layer = {"layerId": LAYER, "seriesType": series, "xAccessor": "x", "accessors": ["y"], "layerType": "data"}
    if split:
        layer["splitAccessors"] = ["s"]  # Kibana 9.x XY state (older versions used splitAccessor)
    vis = {"legend": {"isVisible": True, "position": "right"}, "valueLabels": "hide",
           "preferredSeriesType": series, "layers": [layer]}
    return lens(obj_id, title, dv, "lnsXY", columns, vis)


def metric_tile(obj_id: str, title: str, dv: str, m: dict) -> dict:
    return lens(obj_id, title, dv, "lnsMetric", {"m": m},
                {"layerId": LAYER, "layerType": "data", "metricAccessor": "m"})


def table(obj_id: str, title: str, dv: str, columns: dict) -> dict:
    return lens(obj_id, title, dv, "lnsDatatable", columns,
                {"layerId": LAYER, "layerType": "data", "columns": [{"columnId": c} for c in columns]})


def saved_search(obj_id: str, title: str, dv: str, columns: list[str], sort_field: str) -> dict:
    source = {"query": {"query": "", "language": "kuery"}, "filter": [],
              "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"}
    return {
        "type": "search", "id": obj_id,
        "attributes": {"title": title, "description": "", "columns": columns, "sort": [[sort_field, "desc"]],
                       "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(source)}},
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": dv}],
    }


def dashboard(obj_id: str, title: str, description: str, panels: list[tuple[dict, int, int, int, int]],
              time_from: str = "now-30m") -> dict:
    panels_json, refs = [], []
    for n, (obj, x, y, w, h) in enumerate(panels, start=1):
        pid = f"p{n}"
        panels_json.append({"type": obj["type"], "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                            "panelIndex": pid, "embeddableConfig": {}, "panelRefName": f"panel_{pid}"})
        refs.append({"name": f"{pid}:panel_{pid}", "type": obj["type"], "id": obj["id"]})
    return {
        "type": "dashboard", "id": obj_id,
        "attributes": {
            "title": title, "description": description, "panelsJSON": json.dumps(panels_json),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                       "syncTooltips": False, "hidePanelTitles": False}),
            "timeRestore": True, "timeFrom": time_from, "timeTo": "now",
            "refreshInterval": {"pause": False, "value": 10000},
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                       "filter": []})},
        },
        "references": refs,
    }


# ── Objects ─────────────────────────────────────────────────────────────────


def build_objects() -> list[dict]:
    objs: list[dict] = []
    for dv_id, (pattern, time_field, name) in DATA_VIEWS.items():
        objs.append({"type": "index-pattern", "id": dv_id,
                     "attributes": {"title": pattern, "name": name, "timeFieldName": time_field}, "references": []})

    R, S, I, MW, DW, A = ("dv-meter-readings", "dv-meter-sampled", "dv-meter-invalid", "dv-meter-windows",
                          "dv-district-windows", "dv-anomaly-alerts")

    # 1. Live load
    l1 = metric_tile("viz-live-total-kwh", "Total energy (kWh)", DW, metric("sum", "total_kwh", "Total kWh"))
    l2 = metric_tile("viz-live-active-meters", "Active meters", R, metric("unique_count", "meter_id", "Active meters"))
    l3 = metric_tile("viz-live-readings", "Valid readings", R, metric("count", None, "Readings"))
    l4 = metric_tile("viz-live-invalid", "Invalid readings", I, metric("count", None, "Invalid readings"))
    l5 = xy("viz-live-district-load", "Load by district (kWh per window)", DW, date_hist("window_start", "Window"),
            metric("sum", "total_kwh", "kWh"), terms("district", "District", 10, "y"), "bar_stacked")
    l6 = xy("viz-live-readings-rate", "Readings over time", R, date_hist("event_time", "Event time"),
            metric("count", None, "Readings"), terms("district", "District", 10, "y"), "line")
    l7 = xy("viz-live-invalid-reasons", "Invalid readings by reason", I, terms("invalid_reason", "Reason", 10, "y"),
            metric("count", None, "Readings"), series="bar_horizontal")
    d1 = dashboard("dash-live-load", "1. Live load", "Near-real-time load per district (WBS 2.5.1, Q1).",
                   [(l1, 0, 0, 12, 7), (l2, 12, 0, 12, 7), (l3, 24, 0, 12, 7), (l4, 36, 0, 12, 7),
                    (l5, 0, 7, 32, 15), (l7, 32, 7, 16, 15), (l6, 0, 22, 48, 13)], "now-15m")

    # 2. Top consumers
    t1 = xy("viz-top-meters", "Top 10 meters by energy", MW, terms("meter_id", "Meter", 10, "y"),
            metric("sum", "total_kwh", "kWh"), series="bar_horizontal")
    t2 = xy("viz-kwh-by-customer-type", "Energy by customer type over time", MW, date_hist("window_start", "Window"),
            metric("sum", "total_kwh", "kWh"), terms("customer_type", "Customer type", 5, "y"), "area_stacked")
    t3 = table("viz-top-meters-table", "Top 20 meters", MW, {
        "a": terms("meter_id", "Meter", 20, "c"), "b": terms("district", "District", 1, "c"),
        "c": metric("sum", "total_kwh", "Total kWh"), "d": metric("max", "max_kwh", "Max reading kWh"),
        "e": metric("average", "avg_voltage", "Avg voltage")})
    t4 = xy("viz-top-meters-by-type", "Top meters per customer type", MW, terms("customer_type", "Customer type", 3, "y"),
            metric("sum", "total_kwh", "kWh"), terms("meter_id", "Meter", 3, "y"), "bar")
    d2 = dashboard("dash-top-consumers", "2. Top consumers", "Meters using the most energy (Q2).",
                   [(t1, 0, 0, 24, 16), (t4, 24, 0, 24, 16), (t2, 0, 16, 24, 15), (t3, 24, 16, 24, 15)], "now-1h")

    # 3. Anomalies
    a1 = metric_tile("viz-alerts-count", "Alerts", A, metric("count", None, "Alerts"))
    a2 = metric_tile("viz-alerts-meters", "Meters with alerts", A, metric("unique_count", "meter_id", "Meters"))
    a3 = xy("viz-alerts-over-time", "Alerts over time by type", A, date_hist("event_time", "Event time"),
            metric("count", None, "Alerts"), terms("anomaly_type", "Type", 10, "y"), "bar_stacked")
    a4 = xy("viz-alerts-by-severity", "Alerts by severity and type", A, terms("severity", "Severity", 3, "y"),
            metric("count", None, "Alerts"), terms("anomaly_type", "Type", 10, "y"), "bar_horizontal_stacked")
    a5 = xy("viz-alerts-by-district", "Alerts by district", A, terms("district", "District", 10, "y"),
            metric("count", None, "Alerts"), terms("anomaly_type", "Type", 10, "y"), "bar_stacked")
    a6 = saved_search("search-latest-alerts", "Latest alerts", A,
                      ["meter_id", "district", "anomaly_type", "severity", "kwh", "voltage", "z_score", "reason"],
                      "event_time")
    d3 = dashboard("dash-anomalies", "3. Anomalies",
                   "Spikes, drops, voltage sag/swell, capacity breaches and missing readings (Q3).",
                   [(a1, 0, 0, 12, 7), (a2, 12, 0, 12, 7), (a4, 24, 0, 24, 14), (a3, 0, 7, 24, 14),
                    (a5, 0, 21, 24, 14), (a6, 24, 14, 24, 21)], "now-30m")

    # 4. Load by district & daily profile
    p1 = xy("viz-daily-profile", "Daily profile: average kWh per reading by UTC hour", R,
            terms("hour_of_day", "Hour of day (UTC)", 24, alphabetical=True, data_type="number"),
            metric("average", "kwh", "Avg kWh"), terms("customer_type", "Customer type", 5, "y"), "line")
    p2 = xy("viz-district-total", "Total energy by district", DW, terms("district", "District", 10, "y"),
            metric("sum", "total_kwh", "kWh"), series="bar")
    p3 = xy("viz-district-voltage", "Average voltage by district", DW, date_hist("window_start", "Window"),
            metric("average", "avg_voltage", "Avg V"), terms("district", "District", 10, "y"), "line")
    p4 = table("viz-district-table", "Districts", DW, {
        "a": terms("district", "District", 10, "b"), "b": metric("sum", "total_kwh", "Total kWh"),
        "c": metric("max", "active_meters", "Peak active meters"), "d": metric("max", "max_reading_kwh", "Max reading kWh")})
    p5 = xy("viz-sample-vs-full", "10% sample: readings by district", S, terms("district", "District", 10, "y"),
            metric("sum", "kwh", "Sampled kWh"), series="bar")
    d4 = dashboard("dash-district-profile", "4. Load by district & daily profile",
                   "District comparison and 24-hour profile per customer type (Q1, Q4).",
                   [(p1, 0, 0, 48, 15), (p2, 0, 15, 16, 15), (p5, 16, 15, 16, 15), (p4, 32, 15, 16, 15),
                    (p3, 0, 30, 48, 13)], "now-24h")

    objs += [l1, l2, l3, l4, l5, l6, l7, d1, t1, t2, t3, t4, d2, a1, a2, a3, a4, a5, a6, d3, p1, p2, p3, p4, p5, d4]
    return objs


def kibana_ready(kibana: str) -> None:
    for _ in range(60):
        try:
            if requests.get(f"{kibana}/api/status", timeout=5).json()["status"]["overall"]["level"] == "available":
                return
        except Exception:  # noqa: BLE001
            pass
        time.sleep(5)
    sys.exit(f"FAIL: Kibana at {kibana} is not available")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--kibana-url", default=os.environ.get("KIBANA_URL", "http://kibana:5601"))
    parser.add_argument("--from-file", action="store_true",
                        help="Import the committed kibana/saved_objects.ndjson instead of regenerating it")
    args = parser.parse_args()
    kibana = args.kibana_url.rstrip("/")
    headers = {"kbn-xsrf": "setup"}
    kibana_ready(kibana)

    if args.from_file:
        # The committed file carries Kibana's migration versions, so import needs no migrations.
        with NDJSON.open("rb") as fh:
            r = requests.post(f"{kibana}/api/saved_objects/_import", params={"overwrite": "true"}, headers=headers,
                              files={"file": ("saved_objects.ndjson", fh)}, timeout=60)
        body = r.json()
        if r.status_code != 200 or not body.get("success"):
            sys.exit(f"FAIL: import {r.status_code}: {json.dumps(body.get('errors', body))[:1500]}")
        print(f"OK: imported {body.get('successCount')} objects from {NDJSON}")
        return

    # Objects built here have no migration version. _bulk_create stores them as the current version
    # (an import would run every Lens migration since 7.x on them and fail).
    objs = build_objects()
    r = requests.post(f"{kibana}/api/saved_objects/_bulk_create", params={"overwrite": "true"},
                      headers=headers, json=objs, timeout=60)
    errors = [o for o in r.json().get("saved_objects", []) if "error" in o] if r.status_code == 200 else [r.text]
    if errors:
        sys.exit(f"FAIL: bulk create: {json.dumps(errors)[:1500]}")

    # Export what Kibana stored (with migration versions) as the committed, re-importable file.
    dashboards = [{"type": "dashboard", "id": o["id"]} for o in objs if o["type"] == "dashboard"]
    r = requests.post(f"{kibana}/api/saved_objects/_export", headers=headers, timeout=60,
                      json={"objects": dashboards, "includeReferencesDeep": True, "excludeExportDetails": True})
    if r.status_code != 200:
        sys.exit(f"FAIL: export {r.status_code}: {r.text[:500]}")
    lines = sorted(r.text.strip().splitlines(), key=lambda line: (json.loads(line)["type"], json.loads(line)["id"]))
    NDJSON.parent.mkdir(parents=True, exist_ok=True)
    NDJSON.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"OK: created {len(objs)} objects in {kibana}; exported {len(lines)} to {NDJSON} "
          "(dashboards: 1. Live load, 2. Top consumers, 3. Anomalies, 4. Load by district & daily profile)")


if __name__ == "__main__":
    main()
