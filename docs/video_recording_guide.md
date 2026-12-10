# Project video (WBS 2.7.4): recording guide

Target length: about 10 minutes. Check the course's limit first and cut scenes 6–7 if it is shorter.
All commands run from the repository root.

## 1. Before recording (about 30 minutes, the day before is best)

**Machine**

- Plug in the laptop, close other apps, and turn on Do Not Disturb so no notifications appear.
- Docker Desktop: give Docker at least 10 GB of memory.
- Use a large terminal font (about 18 pt) and a clean prompt. Browser zoom: 110–125 %.

**Recording tools**

- macOS: press `Cmd+Shift+5`, choose *Record Selected Portion* or *Record Entire Screen*, and pick
  the microphone under *Options*. QuickTime → *New Screen Recording* works the same way.
- OBS Studio (free) is better if you want your webcam in a corner or several scenes.
- Use a headset or external microphone if you have one, in a quiet room. Record a 10-second test
  and listen back before the real take.

**Start the stack and check it**

```bash
docker compose up -d
docker compose run --rm tools python scripts/check_stack.py                 # all PASS
docker compose run --rm tools python scripts/setup_es.py --es-url http://es01:9200 --recreate   # empty indices
docker compose run --rm tools python scripts/setup_kibana.py --from-file    # 4 dashboards
rm -rf checkpoints/cluster                                                  # pipeline starts fresh
```

Open these tabs in the browser and keep them ready:

1. Kibana → Dashboards (`http://localhost:5601`). Set the time picker to **Last 15 minutes**, with
   auto-refresh every **5 seconds**.
2. Spark master UI (`http://localhost:8080`), which shows the workers and the running application.
3. `report/main.pdf`, opened at the performance chapter (charts and tables).
4. The slides, if a scene uses them.

**Rehearse once** without recording, using the order below. Then reset the indices and checkpoints
again (the last two commands above) so the take starts from empty dashboards.

## 2. Scenes

| # | Time | Show on screen | What to say |
|---|---|---|---|
| 1 | 0:00–0:45 | Title slide | Group 05, both names, topic: real-time analytics for smart electricity meters. The problem: thousands of meters send a reading every few seconds, and the utility needs live load, top consumers and anomaly alerts. |
| 2 | 0:45–2:00 | Architecture slide (or `report/figures` diagram) | Simulator → Kafka (key = meter_id) → Spark Structured Streaming with 7 queries → Elasticsearch and Parquet → Kibana. All in one Docker Compose stack. |
| 3 | 2:00–3:00 | Terminal: `docker compose ps`, then the Spark UI tab | The services that are running. One Kafka broker, a Spark master and a worker, Elasticsearch, Kibana. |
| 4 | 3:00–4:30 | Terminal 1: start the pipeline. Terminal 2: start the simulator (commands below) | The pipeline reads the topic, validates, enriches with metadata, samples, windows and detects anomalies, with a 5 s trigger. The simulator sends 1,000 meters and injects faults (spikes, zero drops, voltage faults, outages), and logs them as ground truth. |
| 5 | 4:30–6:30 | Kibana: dashboard 1 (Live load), then 2 (Top consumers), then 3 (Anomalies) | Data appears within about 5 seconds. The current 5-minute window fills up. Top meters by customer type. Alerts by type and severity; open one alert and read its reason. |
| 6 | 6:30–7:15 | Dashboard 4, or the daily-profile screenshot in the report | Daily load profile per customer type (a full day needs the fast simulated clock, so show the screenshot from the demonstration run). |
| 7 | 7:15–7:45 | Terminal: `docker compose run --rm spark-test` (start it before the scene; it takes a few minutes) | 53 automated tests: unit, simulator and PySpark functional tests, all passing. |
| 8 | 7:45–9:15 | Report: performance table and the two charts | 5 scenarios × 3 repeats. The pipeline kept up to 9,800 msg/s, median latency 3.2–4.9 s, lag is one trigger interval. Bottleneck: worker CPU, and the rolling z-score query (4.6 s of the 5 s trigger). More partitions alone did not help; a second worker made 10,000 meters fit. |
| 9 | 9:15–10:00 | Conclusion slide | Limitations (single laptop, simulated data, baseline counted in readings) and future work (time-based baseline, read Kafka once, incremental statistics). Thank you. |

Scene 4 commands:

```bash
# Terminal 1: the pipeline (keep it running; Ctrl+C at the end)
docker compose exec spark-master bash scripts/run_pipeline.sh

# Terminal 2: 1,000 meters, one reading every 10 s, 10 minutes, extra outages so alerts show up
docker compose run --rm tools python -m src.ingestion.simulator --num-meters 1000 --duration 600 --outage-rate 1.0
```

Wait about 75 seconds after starting the pipeline before you start the simulator. Fill that gap by
talking over the architecture, or cut it out when editing. Missing-reading alerts appear only after a
5-minute window has closed (about 7 minutes after the simulator starts), so show dashboard 3 last.

## 3. Tips while recording

- Record in parts, one per scene or two. A mistake then costs one scene, not the whole video.
- Both members should speak, for example one for scenes 1–5 and the other for 6–9.
- Move the mouse slowly and point at what you are talking about. Pause one second before
  each click.
- Speak to the numbers on screen and do not read the slides word for word.

## 4. Editing and export

- Join the parts and trim the waiting time. iMovie (free on macOS), CapCut, DaVinci Resolve, or
  Shotcut all work.
- Add a short title card and the names, if not already shown by the title slide.
- Export as **MP4 (H.264), 1080p**. Ten minutes is usually 150–400 MB.
- Watch the whole export once before uploading: sound in every part, text readable, no
  notifications or personal information on screen.

## 5. After recording

- Upload it where the course expects it (LMS, YouTube *unlisted*, or Google Drive with
  *anyone with the link* access).
- If you upload it to a link, add the link to appendix B of the report
  (`report/appendices/B-materials.tex`, the *Links* paragraph) and rebuild:
  `cd report && latexmk -pdf main.tex`.
- Stop the stack: `docker compose down` (add `-v` only if you no longer need the data).
