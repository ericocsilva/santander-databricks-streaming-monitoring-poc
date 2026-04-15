# Santander Brazil — Databricks Streaming Monitoring PoC

End-to-end proof of concept demonstrating Structured Streaming observability on Databricks,
with integration hooks for **ServiceNow** (incident creation) and **Dynatrace** (APM/metrics).

**Target workspace (FEVM):** `https://adb-7405619221628673.13.azuredatabricks.net`

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│              Databricks (FEVM workspace)             │
│                                                     │
│  ┌──────────────┐    ┌──────────────────────────┐   │
│  │   Job A      │    │         Job B            │   │
│  │  rate source │    │  mock transactions +     │   │
│  │  → Delta UC  │    │  customer aggregations   │   │
│  └──────┬───────┘    └────────────┬─────────────┘   │
│         │                         │                  │
│         └──────────┬──────────────┘                  │
│                    ▼                                  │
│       SantanderStreamingListener                      │
│       (per-micro-batch metrics)                       │
│                    │                                  │
│                    ▼                                  │
│       santander_stream_metrics (Delta / UC)           │
│                    │                                  │
│          ┌─────────┴──────────┐                       │
│          ▼                    ▼                       │
│   SQL Dashboard         Alert Job (5 min)            │
│   (latency, throughput  │                            │
│    batch health)        ▼                            │
│                   ServiceNow API ──► Incident         │
│                   (placeholder)                       │
│                                                     │
│  Dynatrace ◄── Option 1: Extension (system tables)  │
│            ◄── Option 2: Listener push (MINT API)   │
└─────────────────────────────────────────────────────┘
```

---

## Repository Structure

```
bundles/
  databricks.yml            DAB root — targets dev + prod
  resources/
    clusters.yml            Shared interactive cluster
    jobs.yml                Jobs A, B, and alert job
    unity_catalog.yml       Schema + checkpoint volume
    connections.yml         ServiceNow HTTP connection placeholder
notebooks/
  00_setup.py               One-time setup (catalog, schema, tables, volume)
  01_job_a_rate_source.py   Job A: rate source → Delta
  02_job_b_transactions.py  Job B: mock transactions → raw + aggregations
  03_streaming_listener.py  StreamingQueryListener → santander_stream_metrics
  04_servicenow_alert.py    Threshold checks → ServiceNow incident API
  05_dashboard_queries.sql  SQL queries powering the dashboard
dashboards/
  santander_monitoring_dashboard.yml   Lakeview dashboard definition
docs/
  dynatrace-integration.md  Option 1 (extension) + Option 2 (push API)
  demo-guide.md             15-min demo script for the customer meeting
inputs/
  user-context.md           Original requirements (Portuguese)
```

---

## Prerequisites

- Databricks CLI ≥ 0.278.0 (`databricks --version`)
- Unity Catalog enabled on the FEVM workspace
- `CREATE SCHEMA` privilege on the `santander_poc` catalog
- `Demo` profile configured in `~/.databrickscfg` pointing to the FEVM workspace

---

## Deploy

```bash
# 1. Validate bundle
databricks bundle validate

# 2. Deploy to dev (default target)
databricks bundle deploy --target dev

# 3. Run one-time setup
databricks bundle run santander_setup --target dev   # or open 00_setup.py interactively

# 4. Start streaming jobs
databricks bundle run santander_stream_job_a --target dev
databricks bundle run santander_stream_job_b --target dev
```

---

## Demo

See [docs/demo-guide.md](docs/demo-guide.md) for the full 15-minute demo script.

---

## ServiceNow Configuration

Edit `notebooks/04_servicenow_alert.py` and replace the four `# ← Replace` lines:

```python
SERVICENOW_URL      = "https://YOUR_INSTANCE.service-now.com"
SERVICENOW_USERNAME = "YOUR_USERNAME"
SERVICENOW_PASSWORD = "YOUR_PASSWORD"
FIELD_MAPPING = { "assignment_group": "DataPlatform_Ops", ... }
```

Or use Databricks Secrets (recommended):
```bash
databricks secrets create-scope --scope santander_poc
databricks secrets put --scope santander_poc --key servicenow_url
```

Then in the notebook: `SERVICENOW_URL = dbutils.secrets.get("santander_poc", "servicenow_url")`

After configuring, set `pause_status: UNPAUSED` for `santander_alert_job` in
`bundles/resources/jobs.yml` and redeploy.

---

## Dynatrace Configuration

See [docs/dynatrace-integration.md](docs/dynatrace-integration.md) for both options:
- **Option 1** — Databricks Workspace Extension (no code changes)
- **Option 2** — Push metrics from the Listener (one uncommented line)
