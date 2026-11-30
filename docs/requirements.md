# WBS 2.1.1 — Analytics Requirements

## Business & Analytical Questions
This streaming analytics pipeline answers four core real-time operational questions for smart electricity meters (Topic #6):

1. **Q1 — Peak Load by District**
   - *Question:* Which city districts (`D1`–`D6`) have the highest total and average electricity consumption in each rolling/tumbling time window, and how many meters are active?
   - *Pipeline output:* `district-window-aggregates` (`window_start`, `window_end`, `district`, `total_kwh`, `avg_kwh`, `max_reading_kwh`, `active_meters`, `reading_count`).

2. **Q2 — Top Consumers**
   - *Question:* Which individual meters consume the most electricity per window, segmented by `district` and `customer_type` (`residential`, `commercial`, `industrial`)?
   - *Pipeline output:* `meter-window-aggregates` (`window_start`, `window_end`, `meter_id`, `district`, `customer_type`, `total_kwh`, `avg_kwh`, `max_kwh`, `reading_count`).

3. **Q3 — Real-Time Anomaly Detection**
   - *Question:* Which meters exhibit abnormal consumption spikes, sudden drops to near-zero, voltage sags/swells (outside IEC 60038 `207V–253V`), contract capacity breaches, or missing readings?
   - *Pipeline output:* `meter-anomaly-alerts` and `meter-anomaly-alerts-missing` (`meter_id`, `district`, `customer_type`, `event_time`, `kwh`, `voltage`, `anomaly_type`, `severity`, `z_score`, `expected_kwh`, `baseline_source`, `reason`).

4. **Q4 — Daily Load Profile & Sampling Efficiency**
   - *Question:* How does consumption vary across the 24-hour cycle by customer segment, and how accurately does a 10% deterministic `hash-by-meter` sample represent full-fleet load?
   - *Pipeline output:* `meter-readings-enriched`, `meter-readings-sampled`, and `data/profiles/load_profiles.json` (calibrated from UCI Individual Household Electric Power Consumption).
   - *Sampling accuracy:* `python -m src.analysis.sampling_accuracy` compares the scaled-up sample with the full total per window and district (results in `docs/test_results.md`).

## Data Quality & Streaming Guarantees
- **Filtering (WBS 2.4.1):** Malformed JSON, missing IDs/districts, invalid timestamps (year < 2020), negative/corrupt `kWh` (`< 0` or `> 500`), and physically impossible voltage (`< 100V` or `> 300V`) are isolated into `meter-readings-invalid` with an explicit `invalid_reason`.
- **Late Data (WBS 2.4.3):** Event-time watermarking (default `2 minutes`) drops events arriving beyond the watermark while tolerating minor network jitter.
- **Metadata Enrichment (WBS 2.4.4):** Unmatched meters are preserved via left-outer broadcast join (`customer_type = "unknown"`, `metadata_matched = false`) rather than silently dropped.
