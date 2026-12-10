/**
 * Slide deck (WBS 2.7.2): Real-Time Big Data Analytics for IoT Smart Electricity Meters.
 * Build:  NODE_PATH=<dir with node_modules/pptxgenjs> node slides/build_deck.js
 * Output: slides/smart-meter-slides.pptx
 * All numbers come from report/ and docs/performance_results.md.
 */
const path = require("path");
const pptxgen = require("pptxgenjs");

const BRAND = {
  primary: "003153",   // deep navy (report: bdnavy)
  secondary: "005F73", // teal (report: bdteal)
  dark: "13202B",
  light: "FFFFFF",
  lightBg: "F0F4F8",
  accent: "EE9B00",    // amber
  green: "2E7D32",
  red: "B3261E",
  muted: "5F6B7A",
  line: "D9E0E8",
  font: "Calibri",
};
const FONT = BRAND.font;
const ROOT = path.resolve(__dirname, "..");
const FIG = (p) => path.join(ROOT, "report", "figures", p);
const FOOT = "Big Data – Topic 6  |  Group 05  |  HCMUT";

const pres = new pptxgen();
pres.layout = "LAYOUT_16x9"; // 10 x 5.625 in
pres.author = "Hoang Dinh Huy, Hoang Phi Hong";
pres.title = "Real-Time Big Data Analytics for IoT Smart Electricity Meters";

let page = 1; // the title slide is page 1 and has no footer

// ── helpers ──────────────────────────────────────────────────────────────────
function header(s, title, subtitle) {
  s.addShape(pres.shapes.RECTANGLE, { x: 0, y: 0, w: 10, h: 0.85, fill: { color: BRAND.primary }, line: { color: BRAND.primary } });
  s.addShape(pres.shapes.RECTANGLE, { x: 0, y: 0.85, w: 10, h: 0.04, fill: { color: BRAND.accent }, line: { color: BRAND.accent } });
  s.addText(title, { x: 0.35, y: 0.08, w: 9.3, h: 0.48, fontSize: 21, fontFace: FONT, bold: true, color: BRAND.light, valign: "middle", margin: 0 });
  if (subtitle) {
    s.addText(subtitle, { x: 0.35, y: 0.55, w: 9.3, h: 0.24, fontSize: 11, fontFace: FONT, color: "C9D6E3", valign: "middle", margin: 0 });
  }
}
function footer(s) {
  page += 1;
  s.addText(FOOT, { x: 0.35, y: 5.3, w: 7, h: 0.22, fontSize: 8, fontFace: FONT, color: "8A96A3", valign: "middle", margin: 0 });
  s.addText(String(page), { x: 9.2, y: 5.3, w: 0.45, h: 0.22, fontSize: 8, fontFace: FONT, color: "8A96A3", align: "right", valign: "middle", margin: 0 });
}
function contentSlide(title, subtitle) {
  const s = pres.addSlide();
  s.background = { color: BRAND.light };
  header(s, title, subtitle);
  footer(s);
  return s;
}
function card(s, x, y, w, h, title, body, color, bodySize) {
  const c = color || BRAND.primary;
  s.addShape(pres.shapes.RECTANGLE, {
    x, y, w, h, fill: { color: BRAND.light }, line: { color: BRAND.line, width: 0.75 },
    shadow: { type: "outer", color: "000000", blur: 4, offset: 2, angle: 135, opacity: 0.08 },
  });
  s.addShape(pres.shapes.RECTANGLE, { x, y, w: 0.07, h, fill: { color: c }, line: { color: c } });
  s.addText(title, { x: x + 0.18, y: y + 0.1, w: w - 0.28, h: 0.3, fontSize: 12.5, fontFace: FONT, bold: true, color: BRAND.dark, margin: 0 });
  s.addText(body, { x: x + 0.18, y: y + 0.44, w: w - 0.28, h: h - 0.52, fontSize: bodySize || 10.5, fontFace: FONT, color: "3C4753", valign: "top", margin: 0 });
}
function bullets(items, opts) {
  return items.map((t, i) => {
    const o = { bullet: { indent: 14 }, breakLine: i < items.length - 1, paraSpaceAfter: 5 };
    if (Array.isArray(t)) return t.map((r, j) => ({ text: r.text, options: Object.assign({}, r.options || {}, j === 0 ? o : {}, j === t.length - 1 ? { breakLine: i < items.length - 1 } : { breakLine: false }) }));
    return { text: t, options: o };
  }).flat();
}
function box(s, x, y, w, h, title, sub, kind) {
  const fill = kind === "store" ? "E3F1F3" : kind === "spark" ? "EAF0F7" : BRAND.light;
  const ln = kind === "store" ? BRAND.secondary : BRAND.primary;
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, rectRadius: 0.08, fill: { color: fill }, line: { color: ln, width: 1.25 } });
  s.addText([
    { text: title, options: { bold: true, fontSize: 11.5, color: BRAND.dark, breakLine: true } },
    { text: sub, options: { fontSize: 9, color: BRAND.muted } },
  ], { x, y, w, h, fontFace: FONT, align: "center", valign: "middle", margin: 2 });
}
function arrow(s, x1, y1, x2, y2, dashed) {
  s.addShape(pres.shapes.LINE, {
    x: Math.min(x1, x2), y: Math.min(y1, y2), w: Math.abs(x2 - x1), h: Math.abs(y2 - y1),
    flipH: x2 < x1, flipV: y2 < y1,
    line: { color: "7A8796", width: 1.5, endArrowType: "triangle", dashType: dashed ? "dash" : "solid" },
  });
}
function label(s, x, y, w, text) {
  s.addText(text, { x, y, w, h: 0.22, fontSize: 8.5, fontFace: FONT, color: BRAND.muted, align: "center", margin: 0 });
}
function table(s, rows, opts) {
  const head = rows[0].map((t) => ({ text: t, options: { bold: true, color: BRAND.light, fill: { color: BRAND.primary } } }));
  const body = rows.slice(1).map((r, i) => r.map((t) => {
    const fill = { color: i % 2 ? "F6F8FB" : BRAND.light };
    if (typeof t === "object") return { text: t.text, options: Object.assign({ fill, valign: "middle" }, t.options) };
    return { text: String(t), options: { fill } };
  }));
  s.addTable([head].concat(body), Object.assign({
    fontFace: FONT, fontSize: 10, color: BRAND.dark, border: { type: "solid", color: BRAND.line, pt: 0.5 },
    valign: "middle", margin: [2, 5, 2, 5],
  }, opts));
}
function metric(s, x, y, w, value, labelText, color) {
  s.addShape(pres.shapes.RECTANGLE, { x, y, w, h: 1.15, fill: { color: BRAND.lightBg }, line: { color: BRAND.lightBg } });
  s.addShape(pres.shapes.RECTANGLE, { x, y, w, h: 0.06, fill: { color: color || BRAND.secondary }, line: { color: color || BRAND.secondary } });
  s.addText(value, { x, y: y + 0.14, w, h: 0.55, fontSize: 26, fontFace: FONT, bold: true, color: color || BRAND.secondary, align: "center", margin: 0 });
  s.addText(labelText, { x: x + 0.1, y: y + 0.68, w: w - 0.2, h: 0.42, fontSize: 9.5, fontFace: FONT, color: BRAND.muted, align: "center", valign: "top", margin: 0 });
}
function image(s, file, x, y, w, h, caption) {
  s.addShape(pres.shapes.RECTANGLE, { x: x - 0.02, y: y - 0.02, w: w + 0.04, h: h + 0.04, fill: { color: BRAND.light }, line: { color: BRAND.line, width: 0.75 } });
  s.addImage({ path: FIG(file), x, y, w, h });
  if (caption) s.addText(caption, { x, y: y + h + 0.05, w, h: 0.24, fontSize: 9.5, fontFace: FONT, color: BRAND.muted, align: "center", margin: 0 });
}

// ── 1. Title ─────────────────────────────────────────────────────────────────
{
  const s = pres.addSlide();
  s.background = { color: BRAND.primary };
  s.addShape(pres.shapes.RECTANGLE, { x: 0, y: 0, w: 0.22, h: 5.625, fill: { color: BRAND.accent }, line: { color: BRAND.accent } });
  s.addShape(pres.shapes.RECTANGLE, { x: 7.75, y: 0.45, w: 1.75, h: 1.75, fill: { color: BRAND.light }, line: { color: BRAND.light } });
  s.addImage({ path: FIG("hcmut-logo.png"), x: 7.87, y: 0.57, w: 1.51, h: 1.525 });
  s.addText("HO CHI MINH UNIVERSITY OF TECHNOLOGY\nFaculty of Computer Science and Engineering", {
    x: 0.7, y: 0.5, w: 6.8, h: 0.6, fontSize: 11, fontFace: FONT, color: "C9D6E3", margin: 0,
  });
  s.addText("Real-Time Big Data Analytics for IoT Smart Electricity Meters", {
    x: 0.7, y: 1.45, w: 6.9, h: 1.3, fontSize: 32, fontFace: FONT, bold: true, color: BRAND.light, valign: "top", margin: 0,
  });
  s.addText("Kafka · Spark Structured Streaming · Elasticsearch · Kibana", {
    x: 0.7, y: 2.85, w: 8, h: 0.4, fontSize: 16, fontFace: FONT, color: BRAND.accent, margin: 0,
  });
  s.addText([
    { text: "Big Data – Mini-project, Topic 6  ·  Group 05", options: { bold: true, breakLine: true } },
    { text: "Hoang Dinh Huy (2570768)  ·  Hoang Phi Hong (2570753)", options: { breakLine: true } },
    { text: "Instructor: Assoc. Prof. Dr. Thoai Nam  ·  December 2026" },
  ], { x: 0.7, y: 3.9, w: 8.5, h: 1.0, fontSize: 12, fontFace: FONT, color: "DCE5EE", valign: "top", margin: 0, paraSpaceAfter: 3 });
}

// ── 2. Problem and questions ─────────────────────────────────────────────────
{
  const s = contentSlide("Problem and Analytics Questions", "What a distribution operator needs to see, live");
  s.addText("The problem", { x: 0.35, y: 1.1, w: 3.9, h: 0.32, fontSize: 14, fontFace: FONT, bold: true, color: BRAND.primary, margin: 0 });
  s.addText(bullets([
    "Thousands of smart meters each send a reading every few seconds",
    "The operator needs live load, top consumers and fault alerts, not a nightly batch report",
    "Data arrives late, out of order, and sometimes malformed",
    "Goal: 1,000–10,000 meters (msg/s) on one laptop, results visible within seconds",
  ]), { x: 0.35, y: 1.5, w: 3.9, h: 3.5, fontSize: 12, fontFace: FONT, color: BRAND.dark, valign: "top", margin: 0 });
  const qs = [
    ["Q1", "Peak load by district", "Total and average energy per district and 5-minute window; active meters"],
    ["Q2", "Top consumers", "Meters with the highest energy per window, by customer type"],
    ["Q3", "Anomalies", "Spikes, drops to zero, voltage outside 207–253 V, capacity breaches, missing readings"],
    ["Q4", "Daily profile and sampling", "Consumption over the day per customer type; accuracy of a 10 % sample"],
  ];
  qs.forEach((q, i) => {
    const y = 1.1 + i * 1.02;
    s.addShape(pres.shapes.RECTANGLE, { x: 4.6, y, w: 0.62, h: 0.86, fill: { color: i % 2 ? BRAND.secondary : BRAND.primary }, line: { color: BRAND.primary, width: 0 } });
    s.addText(q[0], { x: 4.6, y, w: 0.62, h: 0.86, fontSize: 15, fontFace: FONT, bold: true, color: BRAND.light, align: "center", valign: "middle", margin: 0 });
    s.addShape(pres.shapes.RECTANGLE, { x: 5.22, y, w: 4.43, h: 0.86, fill: { color: BRAND.lightBg }, line: { color: BRAND.lightBg } });
    s.addText([
      { text: q[1], options: { bold: true, fontSize: 12, color: BRAND.dark, breakLine: true } },
      { text: q[2], options: { fontSize: 10, color: "3C4753" } },
    ], { x: 5.35, y, w: 4.2, h: 0.86, fontFace: FONT, valign: "middle", margin: 0 });
  });
}

// ── 3. Architecture ──────────────────────────────────────────────────────────
{
  const s = contentSlide("System Architecture", "One Docker Compose stack: Kafka 4.3 (KRaft) · Spark 3.5.9 · Elasticsearch / Kibana 9.5.6");
  box(s, 0.3, 1.15, 1.75, 0.8, "Static data", "meter metadata, load profiles", "store");
  box(s, 0.3, 2.7, 1.75, 0.95, "Meter simulator", "1k–10k meters\nfaults + ground truth");
  box(s, 2.6, 2.7, 1.75, 0.95, "Kafka", "meter-readings\nkey = meter_id, 3–6 partitions", "store");
  // Spark block with 7 queries
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 4.85, y: 1.05, w: 2.75, h: 4.05, rectRadius: 0.08, fill: { color: "EAF0F7" }, line: { color: BRAND.primary, width: 1.25 } });
  s.addText("Spark Structured Streaming", { x: 4.85, y: 1.1, w: 2.75, h: 0.3, fontSize: 11.5, fontFace: FONT, bold: true, color: BRAND.dark, align: "center", margin: 0 });
  const qn = ["meter-readings-enriched", "meter-readings-sampled", "meter-readings-invalid", "meter-window-aggregates",
    "district-window-aggregates", "meter-anomaly-alerts", "meter-anomaly-alerts-missing"];
  qn.forEach((q, i) => {
    s.addShape(pres.shapes.RECTANGLE, { x: 5.0, y: 1.47 + i * 0.44, w: 2.45, h: 0.36, fill: { color: BRAND.light }, line: { color: BRAND.line, width: 0.75 } });
    s.addText(q, { x: 5.0, y: 1.47 + i * 0.44, w: 2.45, h: 0.36, fontSize: 9, fontFace: "Consolas", color: BRAND.dark, align: "center", valign: "middle", margin: 0 });
  });
  s.addText("7 queries · 5 s trigger · foreachBatch", { x: 4.85, y: 4.55, w: 2.75, h: 0.3, fontSize: 9.5, fontFace: FONT, color: BRAND.muted, align: "center", margin: 0 });
  box(s, 8.1, 1.15, 1.6, 0.8, "Kibana", "4 dashboards");
  box(s, 8.1, 2.45, 1.6, 0.9, "Elasticsearch", "live indices\n+ indexed_at", "store");
  box(s, 8.1, 3.85, 1.6, 0.8, "Parquet", "history", "store");
  arrow(s, 1.175, 1.95, 1.175, 2.7, true);
  arrow(s, 2.05, 1.55, 4.85, 1.55, true); label(s, 2.2, 1.3, 2.5, "broadcast join, baselines");
  arrow(s, 2.05, 3.17, 2.6, 3.17); label(s, 1.93, 2.9, 0.8, "JSON");
  arrow(s, 4.35, 3.17, 4.85, 3.17);
  arrow(s, 7.6, 2.9, 8.1, 2.9); label(s, 7.45, 2.6, 0.8, "bulk");
  arrow(s, 7.6, 4.25, 8.1, 4.25);
  arrow(s, 8.9, 2.45, 8.9, 1.95);
}

// ── 4. Data and simulator ────────────────────────────────────────────────────
{
  const s = contentSlide("Data Generation and Ingestion", "Realistic load from the UCI household dataset, faults with ground truth");
  card(s, 0.3, 1.1, 4.5, 1.45, "Load profiles",
    "24-hour mean and std per hour from the UCI Individual Household Electric Power Consumption dataset (2,075,259 one-minute rows). Commercial and industrial shapes scaled from it. Voltage N(240.8, 3.2) V.", BRAND.primary, 11);
  card(s, 0.3, 2.7, 4.5, 1.15, "Meter population",
    "10,000 meters in 6 districts: 74.7 % residential, 18.1 % commercial, 7.2 % industrial.", BRAND.secondary, 11);
  card(s, 0.3, 4.0, 4.5, 1.15, "Kafka producer",
    "Key = meter_id, murmur2 partitioner: each meter always in one partition, in order. LZ4, linger 20 ms. ~9,930 msg/s with 2 processes.", BRAND.accent, 11);
  table(s, [
    ["Injected fault", "Default rate"],
    ["Spike (5–7 σ above the mean)", { text: "2 % of readings (these four together)", options: { rowspan: 3 } }],
    ["Zero drop"],
    ["Voltage sag / swell"],
    ["Missing reading", "0.5 % of readings"],
    ["Outage (silent 60–240 s)", "0.2 per meter-hour"],
    ["Invalid (bad JSON, values, time)", "1 % of readings"],
    ["Late (sent 5–10 min later)", "1 % of readings"],
  ], { x: 5.1, y: 1.1, w: 4.6, colW: [2.85, 1.75], rowH: 0.36, fontSize: 10 });
  s.addText("Every injected fault is written to a ground-truth file, so precision and recall can be measured.", {
    x: 5.1, y: 4.15, w: 4.6, h: 0.6, fontSize: 10, fontFace: FONT, italic: true, color: BRAND.muted, margin: 0,
  });
}

// ── 5. Stream processing stages ──────────────────────────────────────────────
{
  const s = contentSlide("Stream Processing in Spark", "Each output is its own streaming query and checkpoint, 5-second processing-time trigger");
  const steps = [
    ["Ingest & filter", "Explicit schema; invalid rows kept with a reason", BRAND.primary],
    ["Enrich", "Broadcast left-outer join with 10,000-meter metadata", BRAND.secondary],
    ["Sample", "10 % hash-by-meter, same meters every batch", "3D6B8C"],
    ["Window", "5-min tumbling, 2-min watermark, update mode", BRAND.accent],
    ["Detect", "Threshold rules, rolling z-score, missing readings", BRAND.red],
  ];
  steps.forEach((st, i) => {
    const x = 0.3 + i * 1.9;
    s.addShape(pres.shapes.RECTANGLE, { x, y: 1.15, w: 1.68, h: 1.55, fill: { color: BRAND.lightBg }, line: { color: st[2], width: 1.5 } });
    s.addShape(pres.shapes.RECTANGLE, { x, y: 1.15, w: 1.68, h: 0.42, fill: { color: st[2] }, line: { color: st[2] } });
    s.addText(st[0], { x, y: 1.15, w: 1.68, h: 0.42, fontSize: 12, fontFace: FONT, bold: true, color: BRAND.light, align: "center", valign: "middle", margin: 0 });
    s.addText(st[1], { x: x + 0.08, y: 1.62, w: 1.52, h: 1.02, fontSize: 10, fontFace: FONT, color: BRAND.dark, align: "center", valign: "middle", margin: 0 });
    if (i < steps.length - 1) arrow(s, x + 1.68, 1.92, x + 1.9, 1.92);
  });
  s.addText("Design choices", { x: 0.35, y: 2.95, w: 9.3, h: 0.3, fontSize: 13, fontFace: FONT, bold: true, color: BRAND.primary, margin: 0 });
  s.addText(bullets([
    [{ text: "Sampling rule: ", options: { bold: true } }, { text: "pmod(xxhash64(meter_id), 1000) < 100 — deterministic on every executor and after restarts; keeps whole meter histories." }],
    [{ text: "Left-outer join: ", options: { bold: true } }, { text: "readings from unknown meters are kept and flagged (customer_type = unknown), not lost." }],
    [{ text: "Update mode + deterministic ids: ", options: { bold: true } }, { text: "the current window fills up live on the dashboards; the last version of each window is final." }],
    [{ text: "Writes inside foreachBatch: ", options: { bold: true } }, { text: "the ES-Hadoop streaming sink fails on Spark 3.5, its batch writer works and retries rejected items." }],
  ]), { x: 0.35, y: 3.3, w: 9.3, h: 1.9, fontSize: 12, fontFace: FONT, color: BRAND.dark, valign: "top", margin: 0 });
}

// ── 6. Anomaly detection ─────────────────────────────────────────────────────
{
  const s = contentSlide("Anomaly Detection", "Three mechanisms, one alert schema (value, expected, z-score, type, severity, reason)");
  table(s, [
    ["Alert type", "Rule", "High severity"],
    ["voltage_sag / _swell", "< 207 V / > 253 V (IEC 60038)", "< 195 / > 265 V"],
    ["consumption_spike / _drop", "Rolling z-score ≥ 3.5 / ≤ −3.5", "|z| ≥ 5"],
    ["sudden_zero_drop", "Energy ≈ 0 while expected ≥ 0.25 kWh/h", "always"],
    ["capacity_exceeded", "Energy > contract kW × h × 1.25", "always"],
    ["missing_readings", "Too few readings in a closed 5-min window", "≤ half arrived"],
  ], { x: 0.3, y: 1.1, w: 5.6, colW: [1.75, 2.55, 1.3], rowH: 0.42, fontSize: 9.5 });
  card(s, 6.15, 1.1, 3.55, 2.25, "Rolling z-score per meter",
    "Last 30 readings of the meter (profile baseline until 12 exist). Std floored at 0.8 σ of the profile. Alerted readings are stored clipped to mean ± 3.5 s, so a spike barely moves the baseline but a real level change re-baselines in ~5 readings.", BRAND.secondary, 11);
  card(s, 6.15, 3.5, 3.55, 1.65, "Missing readings",
    "Counts each meter's readings per closed window against 300 s / interval, with 10 % tolerance. A late-starting window is skipped only as the meter's first window.", BRAND.accent, 11);
  s.addText("Spark has no built-in per-key rolling history across micro-batches, so the detector keeps it between batches inside foreachBatch.", {
    x: 0.3, y: 4.25, w: 5.6, h: 0.75, fontSize: 10, fontFace: FONT, italic: true, color: BRAND.muted, margin: 0,
  });
}

// ── 7–8. Dashboards ──────────────────────────────────────────────────────────
{
  const s = contentSlide("Kibana Dashboards (1/2)", "Demo run: 1,000 meters, one simulated day in 24 minutes");
  image(s, "screenshots/kibana-live-load.png", 0.45, 1.1, 4.3, 3.225, "Q1 · Live load per district and 5-minute window");
  image(s, "screenshots/kibana-top-consumers.png", 5.25, 1.1, 4.3, 3.225, "Q2 · Top consumers by customer type");
}
{
  const s = contentSlide("Kibana Dashboards (2/2)", "Dashboards are code: kibana/saved_objects.ndjson re-imports into an empty Kibana");
  image(s, "screenshots/kibana-anomalies.png", 0.45, 1.1, 4.3, 3.225, "Q3 · Anomalies by type, severity and district");
  image(s, "screenshots/kibana-daily-profile.png", 5.25, 1.1, 4.3, 3.225, "Q4 · Daily profile by customer type and district");
}

// ── 9. Testing and accuracy ──────────────────────────────────────────────────
{
  const s = contentSlide("Testing and Detection Accuracy", "53 automated tests pass: unit, simulator and PySpark functional (FT-01 … FT-07)");
  metric(s, 0.3, 1.1, 2.2, "53 / 53", "tests passing", BRAND.green);
  metric(s, 2.68, 1.1, 2.2, "19 → 92 %", "alert precision on the mock stream after the fixes", BRAND.secondary);
  metric(s, 5.06, 1.1, 2.2, "200 / 200", "injected spikes found live (false: 171 → 36)", BRAND.primary);
  metric(s, 7.44, 1.1, 2.26, "98 / 107", "outages found live, no false alerts", BRAND.accent);
  card(s, 0.3, 2.5, 4.6, 2.6, "What the evaluation changed",
    "Baselines are scaled to the reading interval (they were hourly). The rolling window grew from 12 to 30 readings with z 3.5 and a std floor, because the std of so few samples was noisy. Alerted readings are clipped into the history instead of dropped, which had frozen the baseline (8,128 spike alerts in one run). Missing-readings windows that start inside an outage are now judged.", BRAND.secondary, 12);
  card(s, 5.1, 2.5, 4.6, 2.6, "Sampling accuracy (Q4)",
    "10 % hash-by-meter sample of 1,000 meters: fleet total within +0.06 %. Per district it is poor (median error 32 %), because 7 % industrial meters carry most of the energy; whether a district's sample contains one decides its error. Fleet-level: reliable; district-level: needs stratified sampling.", BRAND.accent, 12);
}

// ── 10. Performance setup ────────────────────────────────────────────────────
{
  const s = contentSlide("Performance Evaluation Setup", "5 scenarios × 3 repeats, 60 s warm-up + 300 s measured, median reported");
  table(s, [
    ["Scenario", "Meters (msg/s)", "Kafka partitions", "Spark workers", "Question"],
    ["S1 baseline", "1,000", "3", "1", "Reference point"],
    ["S2 medium load", "5,000", "3", "1", "Effect of 5× load"],
    ["S3 scale partitions", "5,000", "6", "1", "More partitions (vs S2)"],
    ["S4 scale workers", "5,000", "6", "2", "Second worker (vs S3)"],
    ["S5 high load", "10,000", "6", "2", "2× load on scaled setup"],
  ], { x: 0.3, y: 1.1, w: 9.4, colW: [2.0, 1.5, 1.6, 1.5, 2.8], rowH: 0.38, fontSize: 10.5 });
  card(s, 0.3, 3.55, 3.0, 1.55, "Environment",
    "MacBook Pro M4 Pro, 14 cores, 24 GB. Docker VM 12 CPUs / 16 GB. Workers 2 cores / 2 GB each. Kibana off.", BRAND.primary, 10);
  card(s, 3.5, 3.55, 3.0, 1.55, "Latency",
    "Kafka record time → Elasticsearch ingest time (indexed_at) of every enriched reading. p50 and p95.", BRAND.secondary, 10);
  card(s, 6.7, 3.55, 3.0, 1.55, "Lag and resources",
    "Log-end offset minus the query's finished offsets every 5 s. docker stats for CPU and memory.", BRAND.accent, 10);
}

// ── 11. Results ──────────────────────────────────────────────────────────────
{
  const s = contentSlide("Performance Results", "Median of 3 repeats per scenario");
  metric(s, 0.3, 1.05, 2.2, "9,800 msg/s", "highest load tested, fully kept up", BRAND.green);
  metric(s, 2.68, 1.05, 2.2, "3.2–4.9 s", "median end-to-end latency", BRAND.secondary);
  metric(s, 5.06, 1.05, 2.2, "5.5–7.2 s", "p95 latency", BRAND.primary);
  metric(s, 7.44, 1.05, 2.26, "≈ 5 s", "lag = one trigger of data, no backlog", BRAND.accent);
  table(s, [
    ["", "Processed msg/s", "p50", "p95", "Lag (msgs)", "Worker CPU", "Anomaly batch"],
    ["S1", "983", "3.24 s", "5.49 s", "4,219", "76 %", "1.7 s"],
    ["S2", "4,902", "4.06 s", "6.22 s", "25,080", "213 %", "3.5 s"],
    ["S3", "4,902", "4.15 s", "6.39 s", "22,095", "217 %", "3.3 s"],
    ["S4", "4,901", "4.02 s", "6.23 s", "27,775", "333 %", "3.1 s"],
    ["S5", "9,799", "4.86 s", "7.16 s", "49,078", "458 %", "4.6 s"],
  ], { x: 0.3, y: 2.4, w: 9.4, colW: [0.7, 1.6, 1.1, 1.1, 1.5, 1.5, 1.9], rowH: 0.37, fontSize: 10.5, align: "center" });
  s.addText("Worker CPU summed over workers (100 % = one core). Anomaly batch = median batch time of meter-anomaly-alerts against the 5 s trigger.", {
    x: 0.3, y: 4.75, w: 9.4, h: 0.4, fontSize: 9, fontFace: FONT, italic: true, color: BRAND.muted, margin: 0,
  });
}

// ── 12. Charts ───────────────────────────────────────────────────────────────
{
  const s = contentSlide("Throughput, Latency and Lag", "Processed equals offered within 0.1 % in every scenario");
  image(s, "charts/throughput_by_scenario.png", 0.3, 1.2, 3.95, 2.222, "Offered vs processed throughput");
  image(s, "charts/latency_and_lag.png", 4.45, 1.2, 5.25, 2.148, "Latency p50/p95 and consumer lag");
  s.addText(bullets([
    "Latency ≈ 2.5 s average wait for the next trigger + batch processing + Elasticsearch write (0.7 → 2.2 s)",
    "Lag stays at about one trigger (4.3–5.7 s of data) and does not grow: the stream keeps up",
  ]), { x: 0.35, y: 3.9, w: 9.3, h: 1.2, fontSize: 11.5, fontFace: FONT, color: BRAND.dark, valign: "top", margin: 0 });
}

// ── 13. Bottleneck analysis ──────────────────────────────────────────────────
{
  const s = contentSlide("Bottleneck Analysis", "Where the time goes, and what scaling helped");
  card(s, 0.3, 1.1, 4.6, 1.9, "1 · Worker CPU is the limit",
    "One 2-core worker used 213 % CPU at 5k msg/s. Memory was never a limit (≈ 2 GB per worker, steady).", BRAND.red, 12.5);
  card(s, 5.1, 1.1, 4.6, 1.9, "2 · The rolling z-score query is the slowest",
    "4.6 s of the 5 s trigger at 9,800 msg/s: each batch re-joins the last 30 readings of every meter (up to 300,000 rows). Estimated limit ≈ 11,000 msg/s on 2 workers (extrapolated, not measured).", BRAND.accent, 12.5);
  card(s, 0.3, 3.2, 4.6, 1.9, "3 · More partitions alone did not help (S2 → S3)",
    "3 → 6 partitions changed latency by +2 %: one worker runs only 2 tasks at a time, and 3 partitions already fill them.", BRAND.secondary, 12.5);
  card(s, 5.1, 3.2, 4.6, 1.9, "4 · A second worker made 10k fit (S4 → S5)",
    "At 5k it helped little (−3 % latency, driver and single ES node do not scale). At 10k: double the load for only +0.8 s latency.", BRAND.green, 12.5);
}

// ── 14. Limitations and future work ─────────────────────────────────────────
{
  const s = contentSlide("Limitations and Future Work");
  s.addText("Limitations", { x: 0.35, y: 1.05, w: 4.4, h: 0.32, fontSize: 14, fontFace: FONT, bold: true, color: BRAND.red, margin: 0 });
  s.addText(bullets([
    "Simulated data from one household profile, Gaussian noise",
    "Single laptop, one broker and one search node: no failure tests",
    "Baseline counted in readings: at a 15-min interval it spans 7.5 h, giving 825 spike alerts vs 52 injected in the morning ramp",
    "Detector state lives in the driver, not in checkpointed state",
    "10 % uniform sample is poor per district",
  ]), { x: 0.35, y: 1.45, w: 4.4, h: 3.7, fontSize: 11, fontFace: FONT, color: BRAND.dark, valign: "top", margin: 0 });
  s.addShape(pres.shapes.RECTANGLE, { x: 5.05, y: 1.05, w: 4.65, h: 4.1, fill: { color: BRAND.lightBg }, line: { color: BRAND.lightBg } });
  s.addText("Future work", { x: 5.25, y: 1.15, w: 4.3, h: 0.32, fontSize: 14, fontFace: FONT, bold: true, color: BRAND.green, margin: 0 });
  s.addText(bullets([
    "Time-based baseline (e.g. last 30 min, or same hour of previous days)",
    "Read Kafka once and fan out in one foreachBatch",
    "Incremental per-meter statistics (Welford) in Spark's state store",
    "Detect dead meters against the metadata",
    "Stratified sampling by customer type",
    "Multi-machine runs to find the real limit; tune the trigger",
  ]), { x: 5.25, y: 1.55, w: 4.3, h: 3.5, fontSize: 11, fontFace: FONT, color: BRAND.dark, valign: "top", margin: 0 });
}

// ── 15. Conclusion ───────────────────────────────────────────────────────────
{
  const s = pres.addSlide();
  s.background = { color: BRAND.primary };
  s.addShape(pres.shapes.RECTANGLE, { x: 9.78, y: 0, w: 0.22, h: 5.625, fill: { color: BRAND.accent }, line: { color: BRAND.accent } });
  s.addText("Conclusion", { x: 0.6, y: 0.5, w: 8.5, h: 0.6, fontSize: 30, fontFace: FONT, bold: true, color: BRAND.light, margin: 0 });
  s.addText(bullets([
    "An end-to-end streaming pipeline answers all four questions live, from 1,000 to 10,000 meters",
    "Kept up at 9,800 msg/s on one laptop with 3–5 s median latency and no duplicates",
    "Evaluation-driven fixes raised detection precision from 19 % to 92 %",
    "Worker CPU and the rolling detector set the limit; a second worker, not more partitions, scales it",
  ]), { x: 0.6, y: 1.35, w: 8.7, h: 2.5, fontSize: 15, fontFace: FONT, color: "E6EDF4", valign: "top", margin: 0 });
  s.addText("Thank you — questions?", { x: 0.6, y: 4.05, w: 8.5, h: 0.5, fontSize: 22, fontFace: FONT, bold: true, color: BRAND.accent, margin: 0 });
  s.addText("github.com/honghoangswe47/bigdata-smart-meter  ·  Group 05", { x: 0.6, y: 4.85, w: 8.5, h: 0.3, fontSize: 11, fontFace: FONT, color: "AFC0D1", margin: 0 });
}

// ── Speaker notes and the presentation script ──────────────────────────────
const SCRIPT = require("./presentation_script.js");
const fs = require("fs");
if (pres._slides.length !== SCRIPT.length) throw new Error(`script has ${SCRIPT.length} entries for ${pres._slides.length} slides`);
pres._slides.forEach((sl, i) => sl.addNotes(`[${SCRIPT[i].time}]  ${SCRIPT[i].say.replace(/\n/g, "\n\n")}`));
{
  const secs = SCRIPT.reduce((a, e) => { const [m, s] = e.time.split(":").map(Number); return a + m * 60 + s; }, 0);
  const words = SCRIPT.reduce((a, e) => a + e.say.split(/\s+/).length, 0);
  const md = ["# Presentation script (WBS 2.7.2)", "",
    `What to say on each slide of [slides/smart-meter-slides.pptx](../slides/smart-meter-slides.pptx). The same text is in the`,
    `deck's speaker notes (PowerPoint: View → Notes; in Slide Show, Presenter View shows them). Total about`,
    `${Math.floor(secs / 60)} min ${secs % 60} s (${words} words, about ${Math.round(words / (secs / 60))} words per minute; each slide's time is in brackets at the start of its notes).`, "",
    "Edit the text in `slides/presentation_script.js` and run `slides/build_deck.js`; it regenerates this file and the notes.", ""];
  SCRIPT.forEach((e, i) => { md.push(`## ${i + 1}. ${e.slide} (${e.time})`, "", e.say.replace(/\n/g, "\n\n"), ""); });
  fs.writeFileSync(path.join(__dirname, "..", "docs", "presentation_script.md"), md.join("\n"));
}

const out = path.join(__dirname, "smart-meter-slides.pptx");
pres.writeFile({ fileName: out }).then(() => console.log("wrote " + out)).catch((e) => { console.error(e); process.exit(1); });
