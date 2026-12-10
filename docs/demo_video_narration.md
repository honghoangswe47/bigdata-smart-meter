# Demo video: narration script

The demo video was recorded on 6 December 2026 from a real run on the M4 Pro: the stack, the pipeline, the
simulator (1,000 meters, one reading every 10 s, for 10 minutes), the Spark UIs, the four Kibana
dashboards and the test suite. The live dashboards are shown as a time-lapse (10 minutes in about
2 minutes). Dashboard 4 comes from the earlier one-day demonstration run, because a daily profile
needs a full simulated day.

There are two versions, both 5:01, 1080p and without sound:

- [`video/demo-video-subtitled.mp4`](../video/demo-video-subtitled.mp4) has the narration below
  burned in as subtitles. It works as a backup on its own, for example if the live demo fails during the
  presentation.
- [`video/demo-video-silent.mp4`](../video/demo-video-silent.mp4) has no subtitles. Use it if you
  record a voiceover. [`video/demo-video.srt`](../video/demo-video.srt) holds the same subtitles as
  a separate file, so you can load them in a player such as VLC or add them in iMovie or YouTube.

Read the text below while the scene is on screen. Each block takes a calm speaking pace (about
150 words per minute) and fits its scene. Both members can share it, for example scenes 1–5 and 6–11.

## How to add your voice

- **iMovie (free on macOS):** create a new movie and import the MP4. Open *Window → Record
  Voiceover*, place the playhead at the start of a scene, click the microphone, and read the block.
  Do one recording per scene; you can redo any one. Then *File → Share → File*, 1080p.
- **QuickTime Player:** record each block as audio (*File → New Audio Recording*), then add it in
  iMovie as above. QuickTime alone cannot put audio on a video.
- Use a headset or external microphone in a quiet room, and listen to a 10-second test first.

## Scenes

| # | Time | On screen | Read |
|---|---|---|---|
| 1 | 0:00–0:15 | Title card | Hello, we are Group 05. This is the live demo of our Big Data mini-project: real-time analytics for smart electricity meters, built with Kafka, Spark Structured Streaming, Elasticsearch and Kibana. |
| 2 | 0:15–0:32 | `docker compose ps`, then the health check | Everything runs in one Docker Compose stack on a single laptop: a Kafka broker, a Spark master and worker, Elasticsearch and Kibana. Our check script confirms that every service and the meter-readings topic are up. |
| 3 | 0:32–0:52 | Starting the pipeline | Now we start the Spark pipeline. It first creates the Elasticsearch index templates and the ingest pipeline that records when each document arrives, then it connects to the Spark cluster and starts seven streaming queries that read the Kafka topic. |
| 4 | 0:52–1:16 | Spark master UI, then the Structured Streaming page | The Spark master shows our worker and the running application. In the driver UI we see the seven queries: enriched readings, the ten percent sample, invalid readings, meter and district windows, and the two anomaly detectors. Each has its own checkpoint and a five-second trigger. |
| 5 | 1:16–1:39 | Starting the simulator | Next we start the meter simulator: one thousand meters, each sending a reading every ten seconds, keyed by meter id. It injects spikes, zero drops, voltage faults, invalid messages, late readings and outages, and logs each one as ground truth so we can measure accuracy. |
| 6 | 1:39–2:34 | Dashboard 1, Live load (time-lapse) | This is the live load dashboard, as a time-lapse of the ten-minute run. Readings appear within seconds of the simulator starting, and all one thousand meters become active. The bars show the energy per district in each five-minute window; the current window keeps growing until it closes. On the right, invalid readings are counted by reason instead of being dropped silently. |
| 7 | 2:34–3:04 | Dashboard 2, Top consumers | The top-consumers dashboard ranks the meters with the highest energy per window and splits the load by customer type. Industrial meters are few, but they use the most energy. |
| 8 | 3:04–3:54 | Dashboard 3, Anomalies | The anomaly dashboard shows alerts by type and severity, and per district. Voltage sags and swells and zero drops are threshold rules. Spikes and drops come from a rolling z-score over each meter's last thirty readings. The table lists the latest alerts with a readable reason. Missing-reading alerts need a closed five-minute window and are judged from a meter's second window, so this short run shows none yet; in our longer live check the detector found 98 of 107 outages. |
| 9 | 3:54–4:14 | Dashboard 4, Daily profile | For the daily profile we show an earlier run in which the simulated clock ran one day in twenty-four minutes. You can see the daytime peak of industrial and commercial meters, the total energy per district, and the ten percent sample by district. |
| 10 | 4:14–4:29 | `docker compose run --rm spark-test` | Finally, our automated tests: unit tests, simulator tests and PySpark functional tests for filtering, sampling, the join, windows with watermarks and anomaly detection. All fifty-three pass. |
| 11 | 4:29–5:01 | Performance results, then the end card | In our performance campaign of five scenarios with three repeats each, the pipeline kept up at every load up to about ten thousand messages per second, with a median latency of three to five seconds. The limit is worker CPU, especially the rolling anomaly query, and a second worker, not more partitions, is what scaled it. Thank you for watching. |

## What the run produced

- Simulator: 58,741 readings sent in 614 s, 0 undelivered. Injected: 289 spikes, 300 zero drops,
  313 voltage sags, 286 swells, 1,974 outages, 606 invalid and 590 late readings
  (`perf/ground_truth/sim-20261206T082132Z.csv`).
- Alerts written for this run: 323 consumption spikes, 313 voltage sags, 300 zero drops, 291 voltage
  swells, 8 consumption drops.
- Tests: 53 passed, 17 subtests passed, in 28 s.

To record it again, the scripts used are in the session scratchpad and not in the repository; the
commands themselves are the ones shown in the video and in `docs/video_recording_guide.md`.
