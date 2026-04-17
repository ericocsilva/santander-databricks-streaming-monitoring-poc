# Demo Guide — Santander Streaming Monitoring PoC

**Audience:** Databricks SA presenting to Santander Brazil  
**Duration:** 15–20 minutes  
**Pre-requisites:** Deployed bundle (`databricks bundle deploy --target dev`)

---

## Pre-Demo Checklist (30 min before)

- [ ] `databricks bundle validate` passes
- [ ] `databricks bundle deploy --target dev` completed
- [ ] Both streaming jobs running: `santander_stream_job_a` and `santander_stream_job_b`
- [ ] Dashboard open in a browser tab: `https://adb-7405619221628673.13.azuredatabricks.net/sql/dashboardsv3/01f13a5cecef1a758988e37cb076f8fd`
- [ ] Spark UI open in a second tab (cluster → Structured Streaming tab)
- [ ] ServiceNow credentials already configured in `notebooks/04_servicenow_alert.py`
- [ ] ServiceNow browser tab open, logged in, ready to show the Incidents list

---

## Demo Script (~15 min)

### 1. Context (2 min)

> "Santander has hundreds of streaming pipelines running on Databricks — transaction
> processing, fraud detection, customer event flows. The question is: **how do you
> know they're healthy right now?** Today I'll show you how Databricks gives you
> full observability out of the box, plus how to integrate with the tools you
> already use — ServiceNow and Dynatrace."

### 2. Show the Running Pipelines (3 min)

Open the Databricks Jobs UI and point to:
- `santander_stream_job_a` — continuous, green
- `santander_stream_job_b` — continuous, green

Then open the **Cluster → Spark UI → Structured Streaming** tab. Show:
- Active queries: `santander_job_a_rate_ingest`, `santander_job_b_raw_transactions`,
  `santander_job_b_customer_agg`
- Input rate, processing rate, batch duration columns
- Click one query → show the detailed timeline of batches

> "This is Spark's native UI. It's great for debugging, but you can't alert on it
> and it disappears when the cluster stops. We need something durable."

### 3. Show the StreamingQueryListener (2 min)

Open notebook `03_streaming_listener.py` in the workspace. Walk through:
- `onQueryProgress` captures `batch_duration_ms`, `input_rows_per_second`, etc.
- Writes a row per micro-batch to `santander_stream_metrics` in Unity Catalog

Run in a SQL editor or notebook:
```sql
SELECT * FROM catalog_4yani7_ijteai.santander_streaming_monitoring.santander_stream_metrics
ORDER BY recorded_at DESC LIMIT 10
```

> "Every micro-batch, every query, every metric — persisted in Delta, queryable
> forever, shareable with any BI tool."

### 4. Show the Monitoring Dashboard (3 min)

Open the `Santander Streaming Monitoring` dashboard. Walk through each panel:

- **Avg Batch Latency / Throughput counters** — "SLA at a glance"
- **Throughput over time chart** — "trend, not just current value"
- **Recent Batch Health table** — all rows should show `OK`
- **Job B → Transaction failure rate** — steady ~10% (by design, shows business KPI)

> "This runs on Databricks SQL — same engine, same data, no ETL hop."

### 5. Simulate a Degradation and Fire a Real ServiceNow Incident (5 min)

This is the centrepiece of the demo. Follow each step exactly.

#### 5a. Inject synthetic bad metrics (30 seconds before you present this section)

Open a **SQL Editor** in the workspace and run the following. This inserts four rows
that breach both alert thresholds — one `HIGH_BATCH_DURATION` (45 s batch for Job A)
and one `LOW_THROUGHPUT` (near-zero rows/sec for Job B raw transactions):

```sql
INSERT INTO catalog_4yani7_ijteai.santander_streaming_monitoring.santander_stream_metrics
  (query_name, query_id, run_id, batch_id, timestamp,
   input_rows_per_second, processed_rows_per_second,
   batch_duration_ms, num_input_rows,
   sources_json, sink_description, state_operators_json, recorded_at)
VALUES
  -- Job A: batch taking 45 s  (threshold: 30 s)
  ('santander_job_a_rate_ingest', 'demo-id-001', 'demo-run-001', 99999,
   '2026-04-17T13:30:00.000Z', 2.1, 2.1, 45000, 10,
   '[]', 'DeltaSink', '[]', current_timestamp()),
  ('santander_job_a_rate_ingest', 'demo-id-001', 'demo-run-001', 100000,
   '2026-04-17T13:30:05.000Z', 1.8, 1.8, 52000, 9,
   '[]', 'DeltaSink', '[]', current_timestamp()),
  -- Job B raw: stalled (threshold: > 0.5 rows/sec)
  ('santander_job_b_raw_transactions', 'demo-id-002', 'demo-run-002', 99999,
   '2026-04-17T13:30:00.000Z', 0.1, 0.1, 5000, 0,
   '[]', 'DeltaSink', '[]', current_timestamp()),
  ('santander_job_b_raw_transactions', 'demo-id-002', 'demo-run-002', 100000,
   '2026-04-17T13:30:05.000Z', 0.0, 0.0, 5000, 0,
   '[]', 'DeltaSink', '[]', current_timestamp());
```

> **Talking point while the insert runs:**  
> "In production this degradation would be caused by an upstream Kafka lag spike,
> a cluster autoscaling event, or a sudden data volume surge. We're injecting it
> directly so we don't have to wait."

#### 5b. Show the dashboard reacting

Refresh the dashboard (or wait for the 30 s auto-refresh). Point out:

- **Avg Batch Latency counter** — jumps from ~3 s to ~15–20 s (the fake rows
  pull the 5-minute average up)
- **Throughput Over Time chart** — a visible dip for `santander_job_b_raw_transactions`
- **Recent Batch Health table** — two rows now show **SLOW** and **STALLED** in red

> "The dashboard caught it immediately. Now let's see the automated alert fire."

#### 5c. Trigger the alert job

In the **Databricks Jobs UI**, open `santander_alert_job` and click **Run now**.

Alternatively, from a terminal:
```bash
databricks bundle run santander_alert_job --target dev
```

The job takes ~3–4 minutes to start the cluster and run. While it's starting:

> "This job runs every 5 minutes on a schedule. In production it would have fired
> automatically. We're running it manually now to see it live."

#### 5d. Show the notebook output (the alert firing)

Once the run completes, click into the run and open the **check_alerts task** output.
You will see:

```
[ServiceNow] Creating incident: [Databricks Alert] HIGH_BATCH_DURATION — santander_job_a_rate_ingest
[ServiceNow] Incident created: INC0001234

[ServiceNow] Creating incident: [Databricks Alert] LOW_THROUGHPUT — santander_job_b_raw_transactions
[ServiceNow] Incident created: INC0001235
```

> "Two incidents — one per threshold breach, one per pipeline. The incident number
> comes back from ServiceNow in real time. Let's go look at them."

#### 5e. Show the incidents in ServiceNow

Switch to the ServiceNow browser tab. Navigate to:  
**All → Incident → All** (or search `INC` in the search bar)

Sort by **Created** descending. You will see two new incidents at the top:

| Number | Short Description | Urgency | Assignment Group |
|---|---|---|---|
| INC000XXXX | [Databricks Alert] HIGH_BATCH_DURATION — santander_job_a_rate_ingest | High (2) | DataPlatform_Ops |
| INC000XXXX | [Databricks Alert] LOW_THROUGHPUT — santander_job_b_raw_transactions | Critical (1) | DataPlatform_Ops |

Click into one incident and show the **Description** field — it contains:
- Exact query name and alert type
- Metric values vs threshold
- Workspace URL
- Step-by-step runbook (open Spark UI → query the metrics table → check cluster logs)

> "The on-call engineer gets this ticket in their queue. They know exactly which
> pipeline, exactly what the metric was, and exactly where to look. No manual
> triage, no Slack ping at 2 AM to find the right person."

#### 5f. Clean up the injected rows

After the demo, remove the fake rows so they don't skew historical metrics:

```sql
DELETE FROM catalog_4yani7_ijteai.santander_streaming_monitoring.santander_stream_metrics
WHERE run_id LIKE 'demo-%';
```

### 6. Show the Alert Notebook Code (1 min)

Open `notebooks/04_servicenow_alert.py`. Walk through the key sections:

- **Threshold query** — standard SQL against `santander_stream_metrics`, last 5 minutes
- **`create_incident()` function** — builds the full ServiceNow payload, one call per violation
- **Urgency mapping** — `HIGH_BATCH_DURATION` → urgency 2 (High), `LOW_THROUGHPUT` → urgency 1 (Critical)
- **Scheduled** — every 5 minutes via `santander_alert_job` (shown in Jobs UI)

> "Four lines of configuration — URL, username, password, assignment group.
> Everything else is production-ready as-is."

### 7. Dynatrace (1 min)

Open `docs/dynatrace-integration.md`. Point to the two options.
Show the commented-out `send_dynatrace_metrics(row)` line in notebook 03.

> "One uncommented line and every micro-batch ships metrics to Dynatrace.
> Or use the official extension to pull from system tables — no code change at all."

---

## Q&A Talking Points

**"Can this work with Kafka instead of rate source?"**  
Yes — replace `.format("rate")` with `.format("kafka")` and add broker/topic options.
The listener and metrics table are source-agnostic.

**"How do we handle multiple environments?"**  
The bundle has `dev` and `prod` targets. Same code, different catalogs.
Deploy with `databricks bundle deploy --target prod`.

**"What about cost monitoring?"**  
Add a panel to the dashboard using `system.billing.usage` joined on
`cluster_id`. The Dynatrace extension also pulls this automatically.

**"Is this production-ready?"**  
The architecture is. For production, add: secret-backed ServiceNow credentials,
Databricks native SQL alerts on the metrics table, and a Lakehouse Monitoring
profile on `santander_stream_metrics` for statistical anomaly detection.

**"Can the alert job de-duplicate? We don't want 100 incidents for a 5-minute outage."**  
Yes — add a `SELECT COUNT(*) FROM incidents_log WHERE query_name = ? AND resolved_at IS NULL`
check before calling `create_incident()`. Or use ServiceNow's native deduplication
by setting `correlation_id` to `f"{query_name}_{alert_type}"` in the payload.
