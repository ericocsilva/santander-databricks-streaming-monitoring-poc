# Demo Guide — Santander Streaming Monitoring PoC

**Audience:** Databricks SA presenting to Santander Brazil
**Duration:** 15–20 minutes
**Pre-requisites:** Deployed bundle (`databricks bundle deploy --target dev`)

---

## Pre-Demo Checklist (30 min before)

- [ ] `databricks bundle validate` passes
- [ ] `databricks bundle deploy --target dev` completed
- [ ] Both streaming jobs running in the Jobs UI:
  - `[dev erico_silva] santander_stream_job_a` — status: Running
  - `[dev erico_silva] santander_stream_job_b` — status: Running
- [ ] Dashboard open in a browser tab (search "Santander Streaming Monitoring" in Dashboards)
- [ ] Spark UI open in a second tab: cluster → Structured Streaming tab
- [ ] ServiceNow browser tab open at `https://dev249744.service-now.com`, Incidents list visible
- [ ] SQL Editor tab open in Databricks, ready for the injection query

---

## Demo Script (~15 min)

### 1. Context (2 min)

> "Santander has hundreds of streaming pipelines running on Databricks — transaction
> processing, fraud detection, customer event flows. The question is: **how do you
> know they're healthy right now?** Today I'll show you how Databricks gives you
> full observability out of the box, plus how to integrate with the tools you
> already use — ServiceNow and Dynatrace."

---

### 2. Show the Running Pipelines (3 min)

Open the **Databricks Jobs UI** and point to:
- `santander_stream_job_a` — continuous, green
- `santander_stream_job_b` — continuous, green

Open the **Cluster → Spark UI → Structured Streaming** tab. Show:
- Active queries: `santander_job_a_rate_ingest`, `santander_job_b_raw_transactions`, `santander_job_b_customer_agg`
- Input rate, processing rate, batch duration columns
- Click one query → show the detailed timeline of batches

> "This is Spark's native UI. It's great for debugging, but you can't alert on it
> and it disappears when the cluster stops. We need something durable."

---

### 3. Show the StreamingQueryListener (2 min)

Open notebook `01_job_a_rate_source.py` in the workspace (or `03_check_alerts.py` for the alert logic). Walk through:
- `SantanderStreamingListener` registered at startup
- `onQueryProgress` captures `batch_duration_ms`, `input_rows_per_second`, etc.
- Writes one row per micro-batch to `santander_stream_metrics` in Unity Catalog
- Also pushes metrics to Dynatrace MINT API (4 metrics per batch)

Run in a SQL Editor:
```sql
SELECT * FROM catalog_mm4lj8_71eig1.santander_streaming_monitoring.santander_stream_metrics
ORDER BY recorded_at DESC LIMIT 10
```

> "Every micro-batch, every query, every metric — persisted in Delta, queryable
> forever, shareable with any BI tool."

---

### 4. Show the Monitoring Dashboard (3 min)

Open the **Santander Streaming Monitoring** dashboard. Walk through each panel:

- **Avg Batch Latency / Throughput counters** — "SLA at a glance"
- **Throughput over time chart** — "trend, not just current value"
- **Recent Batch Health table** — all rows should show `OK`

> "This runs on Databricks SQL — same engine, same data, no ETL hop."

---

### 5. Simulate a Degradation and Fire a Real ServiceNow Incident (5 min)

This is the centrepiece of the demo. Follow each step exactly.

#### 5a. Inject synthetic bad metrics

Open a **SQL Editor** in the workspace and run:

```sql
INSERT INTO catalog_mm4lj8_71eig1.santander_streaming_monitoring.santander_stream_metrics
  (query_name, batch_id, batch_duration_ms, input_rows_per_second,
   processed_rows_per_second, num_input_rows, recorded_at)
VALUES
  ('santander_job_a_rate_ingest', 9999, 95000.0, 0.1, 0.1, 5, now()),
  ('santander_job_b_raw_transactions', 9999, 5000.0, 0.05, 0.05, 2, now())
```

> **Talking point while the insert runs:**
> "In production this degradation would be caused by an upstream Kafka lag spike,
> a cluster autoscaling event, or a sudden data volume surge. We're injecting it
> directly so we don't have to wait."

#### 5b. Show the dashboard reacting

Refresh the dashboard. Point out:
- **Avg Batch Latency counter** — jumps from ~3 s to higher (injected 95 s batch)
- **Recent Batch Health table** — rows now show `SLOW` and `STALLED`

> "The dashboard caught it immediately. Now let's see the automated alert fire."

#### 5c. Trigger the alert job

In the **Databricks Jobs UI**, open `[dev erico_silva] santander_alert_job` and click **Run now**.

Alternatively, from a terminal:
```bash
databricks bundle run santander_alert_job --target dev
```

> "This job runs every 5 minutes on a schedule — currently paused for the demo.
> In production it fires automatically."

The job runs on **serverless compute** and completes in ~40–60 seconds (no cluster cold-start).

#### 5d. Show the alert job output

Once the run completes, the job will show **FAILED** (expected — violations were detected).
Click into the run → open the `check_alerts` task output. You will see:

```
[CheckAlerts] 2 violation(s) written to santander_alert_violations.
  • HIGH_BATCH_DURATION — santander_job_a_rate_ingest
  • LOW_THROUGHPUT — santander_job_b_raw_transactions

Exception: 2 threshold violation(s) detected — see santander_alert_violations table.
```

> "The job intentionally fails — that's the signal. The failure triggers the
> webhook_notifications.on_failure configured at the job level, which POSTs
> to our ServiceNow Scripted REST API automatically."

Show the violations table:
```sql
SELECT id, query_name, alert_type, urgency, detected_at
FROM catalog_mm4lj8_71eig1.santander_streaming_monitoring.santander_alert_violations
ORDER BY detected_at DESC LIMIT 5
```

#### 5e. Show the incident in ServiceNow

Switch to the ServiceNow browser tab. Navigate to **All → Incidents** and sort by
**Created** descending. You will see a new incident at the top:

| Field | Value |
|---|---|
| Number | INC001XXXX |
| Short description | [Databricks] Alert job failed: santander_alert_job |
| Urgency | 2 - Medium |
| State | New |
| Caller | System Administrator |

Click into the incident and show the **Description** field (switch to Default view if needed):
- Job name
- Run URL (links directly to the Databricks run)
- Failure message with violation count

> "The on-call engineer gets this ticket in their queue. They click the run URL and
> land directly in Databricks to investigate. No manual triage."

Also show **System Log → All** in ServiceNow, filtered by Source = `databricks_webhook`:
- The log entry confirms the webhook was received and the incident number

#### 5f. Clean up the injected rows

After the demo, remove the fake rows so they don't skew historical metrics:

```sql
DELETE FROM catalog_mm4lj8_71eig1.santander_streaming_monitoring.santander_stream_metrics
WHERE batch_id = 9999
  AND recorded_at > current_timestamp() - INTERVAL 1 HOUR
```

---

### 6. Show the Architecture (1 min)

Open `resources/jobs.yml` and `notebooks/03_check_alerts.py`. Walk through the `santander_alert_job` definition:

- **`check_alerts` task** — queries `santander_stream_metrics`, writes to `santander_alert_violations`, raises exception
- **`webhook_notifications.on_failure`** — fires when the job fails, POSTs to the notification destination
- **Serverless compute** — no cluster key, starts in seconds
- **Schedule** — every 5 minutes via cron `0 */5 * * * ?`

> "Four lines of DAB config trigger the entire flow. The webhook destination is
> managed separately so credentials never touch the codebase."

---

### 7. Dynatrace (1 min)

Open `docs/dynatrace-integration.md`. Point to Option 2b (MINT API push).
Show the `send_dynatrace_metrics()` function in notebook `01_job_a_rate_source.py` or `02_job_b_transactions.py`.

> "One function call per micro-batch ships four metrics to Dynatrace.
> Query them in Dynatrace Notebooks with DQL:
> `timeseries avg(santander.streaming.batch_duration_ms), by:{query_name}`"

---

## Q&A Talking Points

**"Can this work with Kafka instead of rate source?"**
Yes — replace `.format("rate")` with `.format("kafka")` and add broker/topic options.
The listener and metrics table are source-agnostic.

**"How do we handle multiple environments?"**
The bundle has `dev` and `prod` targets. Same code, different catalogs.
Deploy with `databricks bundle deploy --target prod`.

**"What about cost monitoring?"**
Add a panel to the dashboard using `system.billing.usage` joined on `cluster_id`.
The Dynatrace extension also pulls this automatically.

**"Is this production-ready?"**
The architecture is. For production, add: Databricks Secrets for ServiceNow credentials,
native SQL Alerts on the metrics table, and a Lakehouse Monitoring profile on
`santander_stream_metrics` for statistical anomaly detection.

**"Can the alert job de-duplicate? We don't want 100 incidents for a 5-minute outage."**
Yes — query `santander_alert_violations` for unresolved rows before raising the exception.
Or use ServiceNow's native deduplication by setting `correlation_id` in the incident payload.

**"Why does the job fail instead of succeed?"**
Intentional design: a job failure triggers `webhook_notifications.on_failure` reliably.
`SUCCESS_WITH_FAILURES` (which occurs when a dependent task succeeds after a task failure)
does NOT trigger `on_failure`. The failure is a signal, not an error.
