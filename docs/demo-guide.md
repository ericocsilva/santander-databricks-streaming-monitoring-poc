# Demo Guide — Santander Streaming Monitoring PoC

**Audience:** Databricks SA presenting to Santander Brazil  
**Duration:** 15–20 minutes  
**Pre-requisites:** Deployed bundle (`databricks bundle deploy --target dev`)

---

## Pre-Demo Checklist (30 min before)

- [ ] `databricks bundle validate` passes
- [ ] `databricks bundle deploy --target dev` completed
- [ ] Ran `notebooks/00_setup.py` (catalog/schema/volume exist)
- [ ] Both streaming jobs started and running for at least 5 minutes
- [ ] Dashboard open in a browser tab, auto-refresh on
- [ ] Spark UI open in a second tab (cluster → Structured Streaming tab)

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

Run:
```sql
SELECT * FROM santander_poc.streaming_monitoring.santander_stream_metrics
ORDER BY recorded_at DESC LIMIT 10
```

> "Every micro-batch, every query, every metric — persisted in Delta, queryable
> forever, shareable with any BI tool."

### 4. Show the Monitoring Dashboard (3 min)

Open the `Santander Streaming Monitoring` dashboard. Walk through each panel:

- **Avg Batch Latency / Throughput counters** — "SLA at a glance"
- **Throughput over time chart** — "trend, not just current value"
- **Recent Batch Health table** — highlight any `SLOW` or `STALLED` rows
- **Transaction failure rate** (Job B tab) — "business KPI, not just infrastructure"

> "This runs on Databricks SQL — same engine, same data, no ETL hop."

### 5. Simulate a Degradation (3 min)

To make the demo dynamic, stop Job A from the Jobs UI (or reduce its cluster to
0 workers). Wait one refresh cycle (~30 s). Show:
- Dashboard throughput chart drops to zero for `santander_job_a_rate_ingest`
- Health table shows `STALLED`
- `avg_input_rows_per_second` near 0

> "In production, this is where the alert fires."

Restart the job and show recovery.

### 6. ServiceNow Integration (2 min)

Open notebook `04_servicenow_alert.py`. Walk through:
- Threshold query against `santander_stream_metrics`
- `create_incident()` function with all ServiceNow fields pre-mapped
- Show the STUB MODE output (safe to run live)

> "Replace four lines — URL, username, password, assignment group — and this
> creates real incidents. The UC HTTP Connection we deployed handles secure
> credential storage."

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
The bundle has `dev` and `prod` targets. Same code, different catalogs
(`santander_poc` vs `santander_poc_prod`). Deploy with
`databricks bundle deploy --target prod`.

**"What about cost monitoring?"**  
Add a panel to the dashboard using `system.billing.usage` joined on
`cluster_id`. The Dynatrace extension also pulls this automatically.

**"Is this production-ready?"**  
The architecture is. For production, add: secret-backed ServiceNow credentials,
Databricks alerting on the SQL queries (native alerts), and a Lakehouse Monitoring
profile on the metrics table for statistical anomaly detection.
