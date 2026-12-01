# Big Data Mini-project & Seminar — 30-day WBS

Oct 26, 2026 · @Hoang Dinh Huy

## Topic choice

**Mini-project (30%): Real-time big data analytics for IoT smart electricity meters** — topic #6 on the course list. A simulator streams readings from thousands of virtual meters into Kafka; Spark Structured Streaming filters, samples, integrates and analyses them; Elasticsearch and Kibana show the results live. The project ends with a function and performance evaluation, as the topic requires.

**Seminar (20%): Distributed search and analytics engines for big data — Elasticsearch internals.** None of the 10 lectures on slide 14 covers it (Introduction, MapReduce/Spark, Finding similar items, Dimensionality reduction, Data streaming, PageRank, Recommender systems, Clustering, Graph computing, Visualization). It replaces the earlier Kafka/Kappa topic, which overlapped Lecture 5 (Data streaming). Elasticsearch is the project's live store, so the seminar demo runs on the project's own meter index.

Why it fits two people:

- The work splits cleanly into two halves of similar size: ingestion and infrastructure (simulator, Kafka, Elasticsearch, Kibana, performance runs) and stream analytics (Spark jobs, algorithms, results analysis).
- Both halves meet at two clear interfaces — the Kafka message schema and the Elasticsearch index — so each person can work without blocking the other.
- It reuses course content (sampling, windowed streaming, filtering) and runs fully on laptops with Docker.

Open question: confirm the new seminar topic with the lecturer when submitting the 8/11 intro slides. Fallback seminar topic: Trino/Presto distributed SQL (topic #5), also outside the 10 lectures.

## Scope and architecture

The system is one Docker Compose stack that runs end to end on a laptop and scales across both laptops for performance tests.

&#91;embedded content: pipeline architecture · 7 components, 2 owners\]

Member B owns the Spark box; Member A owns everything around it, so the two halves meet only at the Kafka topic and the Elasticsearch index.

In scope:

1. **Data generation** — a configurable simulator of N meters (target 1,000 to 10,000) with realistic daily load profiles and injected anomalies (spikes, drops, missing readings).
2. **Collection** — Kafka topic `meter-readings`, partitioned by meter ID.
3. **Analytics with Spark** — (a) filtering invalid readings, (b) sampling, (c) integration with static meter metadata (district, customer type), (d) windowed consumption per meter and district, (e) anomaly detection.
4. **Visualization** — Kibana dashboards: live load, top consumers, anomalies, load by district.
5. **Evaluation** — functional tests plus throughput, end-to-end latency and consumer lag under different loads.

Out of scope: real hardware meters, cloud deployment, ML model training.

| Layer | Tool | Notes |
| --- | --- | --- |
| Generator | Python + kafka-python / confluent-kafka | Load profiles calibrated on a public smart-meter dataset |
| Messaging | Apache Kafka (KRaft mode, no ZooKeeper) | 3 to 6 partitions for scaling tests |
| Processing | Spark Structured Streaming (PySpark) | 1 master, 1 to 2 workers |
| Storage | Elasticsearch (live index) + Parquet files (history) | Parquet allows batch queries for the report |
| Visualization | Kibana | Topic allows Tableau or Kibana; Kibana is free and fits Docker |
| Monitoring | Kafka consumer-lag script + Spark UI | Source of performance numbers |

Candidate reference datasets for calibrating load profiles (confirm availability during task 2.1.3): Smart Meters in London (Kaggle) or UCI Individual Household Electric Power Consumption.

## Roles

Each member owns one half of the project and one half of the seminar; both share design, evaluation and the final videos. Assign names to A and B at kickoff — the roles are interchangeable.

| Area | Member A — Platform & Ingestion | Member B — Stream Analytics |
| --- | --- | --- |
| Mini-project build | Docker Compose stack, meter simulator, Kafka producer, Elasticsearch/Parquet sinks, Kibana dashboards | Spark jobs: filtering, sampling, integration, windowed aggregates, anomaly detection |
| Evaluation | Performance runs and charts | Functional tests and results analysis |
| Report | Architecture, implementation, performance chapters | Introduction, analytics design, results, conclusion |
| Seminar | Elasticsearch internals + live demo | Distributed queries and aggregations, comparison with OpenSearch and Solr, slides |
| Shared | Requirements, schema, test plan, presentation videos, final review | same |

Working agreement: one Git repo, a task board mirroring the WBS IDs below, and a 30-minute sync every Sunday.

## Before the window: project introduction (due 8/11)

The 3-slide introduction is due 8/11, four days before the 30-day window starts, so it is done separately in light evening work.

| ID | Task | Owner | Dates | Output |
| --- | --- | --- | --- | --- |
| 0.1 | Agree topic, roles, seminar topic | Both | 27/10–29/10 | Decision note |
| 0.2 | Slide 1 — Topic: smart-meter streaming analytics, goals | A | 30/10–2/11 | Slide |
| 0.3 | Slide 2 — Data source: simulator + reference dataset | B | 30/10–2/11 | Slide |
| 0.4 | Slide 3 — Problems: filtering, sampling, integration, anomalies, performance | B | 30/10–2/11 | Slide |
| 0.5 | Review, submit, ask lecturer to confirm seminar topic | Both | 3/11–7/11 | Submission on LMS |

## WBS (12/11 – 11/12)

The 30 days run Thursday 12/11 to Friday 11/12 in five phases; everything is submitted on 11/12, leaving 12/12 as a buffer day. Dates are dd/mm, 2026.

| ID | Work package / task | Owner | Start | End | Deliverable |
| --- | --- | --- | --- | --- | --- |
| **1** | **Project management** |  |  |  |  |
| 1.1 | Kickoff: repo, task board, branch and naming conventions | Both | 12/11 | 12/11 | Repo + board |
| 1.2 | Weekly sync (Sundays) | Both | 15/11 | 6/12 | Notes on board |
| **2** | **Mini-project** |  |  |  |  |
| 2.1.1 | Requirements: 3–4 analytics questions (peak load by district, top consumers, anomalies, daily profile) | Both | 12/11 | 13/11 | Requirements page |
| 2.1.2 | Architecture and message schema (meter\_id, timestamp, kWh, voltage, district) | A | 13/11 | 14/11 | Schema + diagram |
| 2.1.3 | Choose reference dataset, derive load profiles | B | 13/11 | 15/11 | Profile parameters |
| 2.2.1 | Docker Compose: Kafka (KRaft), Spark master + 2 workers, Elasticsearch, Kibana | A | 14/11 | 17/11 | Stack runs with one command |
| 2.2.2 | Resource check on both laptops, low-memory profile | A | 17/11 | 17/11 | Tuned compose file |
| 2.3.1 | Meter simulator: N meters, rate, anomaly injection | A | 16/11 | 19/11 | Simulator CLI |
| 2.3.2 | Kafka producer, partition by meter\_id | A | 19/11 | 20/11 | Data flowing into topic |
| 2.4.1 | Spark ingest, parse, validate and filter bad readings | B | 18/11 | 20/11 | Filter job |
| 2.4.2 | Sampling (reservoir or hash-by-meter) | B | 21/11 | 22/11 | Sampled stream |
| 2.4.3 | Windowed aggregates per meter and district, with watermark | B | 22/11 | 24/11 | Aggregates job |
| 2.4.4 | Integration: stream-static join with meter metadata | B | 24/11 | 25/11 | Enriched stream |
| 2.4.5 | Anomaly detection (rolling z-score / thresholds) | B | 25/11 | 27/11 | Anomaly alerts |
| 2.4.6 | Sinks to Elasticsearch and Parquet | A | 23/11 | 25/11 | Indexed data |
| 2.5.1 | Kibana index mappings and 4 dashboards | A | 26/11 | 29/11 | Dashboards |
| 2.6.1 | Test plan: metrics and scenarios (meters, partitions, workers) | Both | 27/11 | 27/11 | Test plan |
| 2.6.2 | Functional tests of each analytics step | B | 28/11 | 30/11 | Test results |
| 2.6.3 | Performance runs, 3 repeats each, charts | A | 30/11 | 3/12 | Perf charts |
| 2.6.4 | Analyse results, bottlenecks | B | 3/12 | 4/12 | Results section |
| 2.7.1 | Final report | Both | 3/12 | 8/12 | Report PDF |
| 2.7.2 | Project slides | B | 7/12 | 8/12 | Slides |
| 2.7.3 | Code cleanup, README, one-command run | A | 6/12 | 8/12 | Source code |
| 2.7.4 | Record and edit project video | Both | 9/12 | 10/12 | Video link |
| **3** | **Seminar: Distributed search and analytics with Elasticsearch** |  |  |  |  |
| 3.1a | Research Elasticsearch internals: inverted index, Lucene segments, shards, replicas, near-real-time refresh | A | 12/11 | 21/11 | Notes |
| 3.1b | Research distributed query execution and aggregations; compare Elasticsearch, OpenSearch, Solr | B | 12/11 | 21/11 | Notes |
| 3.2 | Outline and storyline | Both | 22/11 | 22/11 | Outline |
| 3.3 | Seminar document (A: sections 1–3, B: sections 4–6) | Both | 23/11 | 2/12 | Document |
| 3.4 | Live demo on the project's meter index: sharding, replica failover, aggregations | A | 1/12 | 3/12 | Demo script |
| 3.5 | Seminar slides | B | 2/12 | 5/12 | Slides |
| 3.6 | Rehearse and record seminar video | Both | 6/12 | 7/12 | Video link |
| **4** | **Submission** |  |  |  |  |
| 4.1 | Cross-review all files, check links and formats | Both | 10/12 | 10/12 | Checklist done |
| 4.2 | Submit project and seminar to LMS | Both | 11/12 | 11/12 | Submitted |

Seminar research runs in parallel with the build at about one hour a day each, so neither member is idle while waiting on the other.

## Milestones

Each Sunday sync checks the gate due that week; a missed gate cuts scope in the next phase, never the evaluation.

&#91;embedded content: milestones · 5 phases, 5 gates\]

Gate checks: 17/11 the full stack starts on both laptops; 25/11 a reading travels from simulator to Elasticsearch; 30/11 no new analytics after this date; 6/12 performance results analysed and seminar video recorded; 11/12 everything on the LMS.

## Risks

The biggest risk is laptop memory: Kafka, Spark and Elasticsearch together are heavy, so it is checked on day 6 (task 2.2.2).

| Risk | Effect | Mitigation |
| --- | --- | --- |
| Laptop RAM too low for the full stack | Crashes, unreliable perf numbers | Cap JVM heaps; split stack across the two laptops (Kafka + Spark on one, Elasticsearch + Kibana on the other) |
| Lecturer rejects seminar topic as overlapping a lecture | Seminar research wasted | Confirm by 8/11; fallback topic Trino/Presto |
| Analytics scope keeps growing | Evaluation squeezed | Feature freeze on 30/11; extras go to "future work" |
| Noisy performance numbers on laptops | Weak evaluation | 3 runs per scenario, report median, close other apps |
| Report, slides and two videos land in the same week | Last-minute rush | Seminar video recorded 7/12, before the project video |
| One member unavailable for some days | Their half stalls | Each half documented in the repo; pair on integration days (20/11, 25/11) |

## Final deliverables checklist

Everything below must be on the LMS by 12/12; the plan targets 11/12.

Mini-project (30%):

- [ ] Introduction slides, 3 slides (8/11)
- [ ] Final slides
- [ ] Final report
- [ ] Source code with README
- [ ] Link to presentation video

Seminar (20%):

- [ ] Slides
- [ ] Seminar document
- [ ] Link to presentation video
