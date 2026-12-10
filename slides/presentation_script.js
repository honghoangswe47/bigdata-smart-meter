/**
 * Presentation script, one entry per slide, in slide order.
 * build_deck.js puts each `say` text into the slide's speaker notes and writes
 * docs/presentation_script.md from this file, so edit the script here only.
 */
module.exports = [
  {
    slide: "Title", time: "0:30",
    say: `Good morning. We are Group 05, and our mini-project is real-time big data analytics for IoT smart electricity meters.
We built a complete streaming pipeline with Kafka, Spark Structured Streaming, Elasticsearch and Kibana, ran it at up to ten thousand meters on one laptop, and measured how it behaves. Next, we go through the problem, the design, the results and what we learned.`,
  },
  {
    slide: "Problem and Analytics Questions", time: "1:00",
    say: `A distribution operator has thousands of smart meters, and each one sends a reading every few seconds. A nightly batch report is too late: the operator wants to see the load, the biggest consumers and faults while they happen. The data is also messy: readings arrive late, out of order, and sometimes malformed.
We turned this into four questions. Q1, peak load per district in each five-minute window. Q2, the top consumers per window by customer type. Q3, anomalies: spikes, drops to zero, voltage outside 207 to 253 volts, capacity breaches and missing readings. Q4, the daily load profile, and how well a ten percent sample represents the fleet.
Our target was one to ten thousand meters reporting every second, on a single laptop, with results visible within seconds.`,
  },
  {
    slide: "System Architecture", time: "1:00",
    say: `This is the architecture. Everything runs in one Docker Compose stack.
On the left, a meter simulator produces JSON readings. It uses static data: the meter metadata and load profiles. Readings go to the Kafka topic meter-readings, keyed by meter id, so all readings of one meter stay in one partition and in order.
Spark Structured Streaming runs seven queries, shown in the middle. Each query reads the topic, has its own checkpoint, and runs on a five-second trigger. The metadata is broadcast to every executor for the join.
Results are bulk-written to Elasticsearch for the live view, and appended to Parquet as history for offline analysis. Kibana shows four dashboards on top of Elasticsearch. Elasticsearch also stamps each document with its arrival time, which is how we measure end-to-end latency.`,
  },
  {
    slide: "Data Generation and Ingestion", time: "0:55",
    say: `Real utility data was not available, so we simulate it, but calibrated on real data. The UCI household power dataset has two million one-minute measurements; from it we derived an hourly mean and standard deviation for a full day. Commercial and industrial profiles are scaled from that shape. The population is ten thousand meters in six districts: three quarters residential, seven percent industrial.
The simulator injects faults on purpose: spikes, zero drops, voltage sags and swells, missing readings, outages, invalid messages and late readings. Every injected fault is written to a ground-truth file, so later we can measure precision and recall exactly.
The producer keys by meter id with the same hash as the Java client, and two processes reach about ten thousand messages per second.`,
  },
  {
    slide: "Stream Processing in Spark", time: "1:05",
    say: `Inside Spark the data goes through five stages.
First, each message is parsed against a fixed schema and validated. Invalid readings are not dropped: they go to their own index with the reason, so data-quality problems stay visible.
Second, enrichment: a broadcast left-outer join with the metadata. Left-outer means a reading from an unknown meter is kept and flagged, not lost.
Third, sampling. We hash the meter id and keep ten percent of meters. Because the decision depends only on the meter id, it is the same on every executor and after a restart, and it keeps complete histories of the sampled meters.
Fourth, five-minute tumbling windows on event time with a two-minute watermark, per meter and per district. They run in update mode, and because document ids are deterministic, each update overwrites the same document. That is how the dashboards show a window filling up without duplicates.
Fifth, anomaly detection, on the next slide.`,
  },
  {
    slide: "Anomaly Detection", time: "1:00",
    say: `We use three mechanisms. Threshold rules: voltage outside the IEC 60038 band of 207 to 253 volts, energy near zero when the meter should be consuming, and energy above the contract capacity.
Second, a rolling z-score per meter. We compare each reading with that meter's last thirty readings. Spark has no built-in operator for a per-key history across micro-batches, so we keep it between batches inside foreachBatch. Two details came from our evaluation: the standard deviation has a floor, so a very steady meter does not alert on tiny changes; and an alerted reading enters the history clipped. A single spike barely moves the baseline, but a meter whose usage really changes re-baselines in about five readings.
Third, missing readings: a meter that goes silent produces no rows, so we count each meter's readings per closed window and alert when too many are missing.`,
  },
  {
    slide: "Kibana Dashboards (1/2)", time: "0:40",
    say: `These are two of the four dashboards, from a demonstration run with one thousand meters where the simulated clock ran one day in twenty-four minutes.
On the left, the live load: energy per district in each five-minute window, the number of active meters, and readings over time. On the right, the top consumers: the ten meters with the highest energy per window and the split by customer type. Industrial meters are few, but they dominate the energy.`,
  },
  {
    slide: "Kibana Dashboards (2/2)", time: "0:40",
    say: `On the left, the anomaly dashboard: alerts over time by type, by severity and by district, and a table of the latest alerts with a readable reason.
On the right, the daily profile per customer type, with the daytime peak of commercial and industrial meters, and the load per district. All dashboards are stored as code in the repository, so they can be re-created on an empty Kibana with one command.`,
  },
  {
    slide: "Testing and Detection Accuracy", time: "1:05",
    say: `We have fifty-three automated tests, all passing: unit tests, simulator tests, and PySpark functional tests for each stage, including late events behind the watermark.
Measuring accuracy against the ground truth changed our detector a lot. On the mock stream, precision went from nineteen to ninety-two percent. The causes were concrete: baselines were hourly but readings were per interval; a history of twelve readings was too noisy; and dropping alerted readings from the history froze the baseline, which once produced over eight thousand false spike alerts in one run.
After the fixes, in a live run, all two hundred injected spikes were found and false spikes fell from 171 to 36. The missing-readings detector found 98 of 107 outages with no false alerts.
For sampling: a ten percent sample estimates the fleet total within 0.06 percent, but per district it is poor, because a few industrial meters carry most of the energy.`,
  },
  {
    slide: "Performance Evaluation Setup", time: "0:45",
    say: `For performance, we ran five scenarios, three times each, and report the median. S1 is the baseline with one thousand meters. S2 multiplies the load by five. S3 doubles the Kafka partitions, S4 adds a second Spark worker, and S5 doubles the load again to ten thousand meters per second.
Each run starts fresh, warms up for sixty seconds and measures for five minutes. Latency is from the Kafka record time to the time Elasticsearch received the document. Lag is the Kafka log-end offset minus what the query has processed, and we sample CPU and memory with docker stats.`,
  },
  {
    slide: "Performance Results", time: "0:50",
    say: `The main result: the pipeline kept up in every scenario. At nearly ten thousand messages per second it processed everything that was sent, so we did not reach its limit.
Median end-to-end latency was 3.2 to 4.9 seconds, and the 95th percentile 5.5 to 7.2 seconds.
The lag looks large in messages, up to forty-nine thousand, but in time it is always about five seconds of data. That is one trigger interval: each batch fixes its offsets when it starts. It did not grow over time, so there was no backlog.
The last column is the key one: the batch time of the anomaly query, which reaches 4.6 of the 5 seconds at the highest load.`,
  },
  {
    slide: "Throughput, Latency and Lag", time: "0:40",
    say: `The charts show the same story. On the left, processed throughput matches offered load in every scenario.
On the right, latency rises slowly with load. It is roughly two and a half seconds of average waiting for the next trigger, plus the batch processing, plus the Elasticsearch write, which grows from 0.7 to 2.2 seconds and explains most of the increase. The lag stays at one trigger in every scenario.`,
  },
  {
    slide: "Bottleneck Analysis", time: "1:05",
    say: `So where is the bottleneck? First, worker CPU. One worker with two cores used 213 percent CPU at five thousand messages per second. Memory was never a problem.
Second, the rolling z-score query is always the slowest, because every batch is joined with the last thirty readings of every meter, up to three hundred thousand rows. Its cost grows with the number of meters, not just the batch size. Extrapolating, it would exceed the trigger at about eleven thousand messages per second on two workers. That is an estimate, not a measurement.
Third, more partitions alone did not help: one worker runs only two tasks at a time, and three partitions already fill them.
Fourth, a second worker helped little at five thousand, because the driver and the single Elasticsearch node do not scale with it. But at ten thousand it made the load fit, with only 0.8 seconds more latency.`,
  },
  {
    slide: "Limitations and Future Work", time: "0:55",
    say: `Our main limitations. The data is simulated from one household profile. Everything ran on one laptop, so we did not test broker or node failures. The rolling baseline is counted in readings, not time: in the one-day demonstration, with one reading every fifteen minutes, thirty readings span seven and a half hours, and the detector raised 825 spike alerts during the morning ramp, against 52 injected. The detector state also lives in the driver, not in checkpointed state.
For future work: a time-based baseline, for example the same hour on previous days; reading Kafka once and fanning out to all outputs; incremental statistics in Spark's state store, which would also survive restarts; detecting dead meters against the metadata; and stratified sampling by customer type.`,
  },
  {
    slide: "Conclusion", time: "0:40",
    say: `To conclude: we built an end-to-end streaming pipeline that answers all four questions live, from one to ten thousand meters. It kept up at nearly ten thousand messages per second on one laptop, with three to five seconds of median latency and no duplicate documents. Measuring against ground truth raised detection precision from nineteen to ninety-two percent. And the limit is worker CPU and the rolling detector: adding a worker, not adding partitions, is what scales it.
All code, data and results are in our repository. Thank you, and we are happy to take questions.`,
  },
];
