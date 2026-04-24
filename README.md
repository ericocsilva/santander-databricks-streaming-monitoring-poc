# Santander Brazil — Databricks Streaming Monitoring PoC

> ⚠️ **Disclaimer — Proof of Concept Only**
>
> This repository is a **demonstration prototype** created for a Santander Brazil
> evaluation. All code, configurations, architecture patterns, credentials
> placeholders, and integration designs are provided **for illustrative purposes
> only** and are **not intended for production use**.
>
> Specifically:
> - **No production-hardening** has been applied (no retry logic, no dead-letter
>   queues, no SLA guarantees, no HA/DR design).
> - **Credentials and secrets** visible in code are placeholders; the workspace
>   versions use real credentials that must be rotated and managed via a secrets
>   manager before any production deployment.
> - **Thresholds and field mappings** (ServiceNow urgency, assignment group, alert
>   windows) are illustrative — they must be reviewed and adjusted to match
>   Santander's operational requirements.
> - **ServiceNow and Dynatrace integrations** demonstrate the connection pattern
>   only; they do not implement deduplication, escalation policies, or ITSM
>   workflow automation.
> - **Databricks Asset Bundle targets** (`dev`/`prod`) point to the same workspace
>   for convenience; a real deployment would use separate workspaces with proper
>   RBAC and CI/CD gates.
>
> Use this as a **starting point and reference architecture**, not as
> production-ready code.

End-to-end proof of concept demonstrating Structured Streaming observability on Databricks,
with integration to **ServiceNow** (incident creation via webhook) and **Dynatrace** (MINT API push).

**Workspace:** `https://adb-7405605813170776.16.azuredatabricks.net`
**Catalog:** `catalog_mm4lj8_71eig1`
**Schema:** `santander_streaming_monitoring`

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                  Databricks Workspace                        │
│                                                              │
│  ┌──────────────┐    ┌──────────────────────────┐            │
│  │   Job A      │    │         Job B            │            │
│  │  rate source │    │  mock transactions +     │            │
│  │  → Delta UC  │    │  customer aggregations   │            │
│  └──────┬───────┘    └────────────┬─────────────┘            │
│         │  StreamingQueryListener │  (embedded in notebooks) │
│         └──────────┬──────────────┘                          │
│                    ▼                                         │
│       santander_stream_metrics (Delta / UC)                  │
│                    │                                         │
│          ┌─────────┴──────────┐                              │
│          ▼                    ▼                              │
│   SQL Dashboard        santander_alert_job (every 5 min)    │
│   (Lakeview)                  │                              │
│                               ▼                              │
│                        check_alerts notebook                 │
│                        writes → santander_alert_violations   │
│                        raises exception if violations found  │
│                               │ job FAILS                    │
│                               ▼                              │
│                  webhook_notifications.on_failure            │
│                               │                              │
└───────────────────────────────┼──────────────────────────────┘
                                │ HTTP POST (Basic auth)
                                ▼
              ServiceNow Scripted REST API
              /api/2005702/databricks_webhook/event
                                │
                                ▼
                     Incident created in ServiceNow

Dynatrace ◄── MINT API push from StreamingQueryListener
               (4 metrics per micro-batch, per query)
```

---

## Repository Structure

```
databricks.yml                  DAB root — variables, dev + prod targets
resources/
  jobs.yml                      Jobs A, B, and alert job definitions
  dashboards.yml                Lakeview dashboard reference
notebooks/
  00_setup.py                   One-time setup (catalog, schema, tables, volume)
  01_job_a_rate_source.py       Job A: rate source → Delta + listener + Dynatrace push
  02_job_b_transactions.py      Job B: mock transactions → Delta + listener + Dynatrace push
  03_check_alerts.py            Threshold detector — writes violations, raises exception
  04_dashboard_queries.sql      SQL queries powering the Lakeview dashboard
docs/
  dynatrace-integration.md      Option 1 (extension) + Option 2b (MINT API push)
  demo-guide.md                 Step-by-step demo script
inputs/
  user-context.md               Original requirements (Portuguese)
```

---

## Prerequisites

- Databricks CLI ≥ 0.297.0 (`databricks --version`)
- `Demo` profile configured in `~/.databrickscfg` pointing to the workspace
- Unity Catalog enabled — catalog `catalog_mm4lj8_71eig1` with schema `santander_streaming_monitoring`
- Databricks notification destination `f94521f3-802b-4c7f-90f5-7aa08613062a` configured (ServiceNow webhook)
- ServiceNow Scripted REST API deployed at `https://dev249744.service-now.com/api/2005702/databricks_webhook/event`

---

## Deploy

```bash
# 1. Validate bundle
databricks bundle validate

# 2. Deploy to dev (default target)
databricks bundle deploy --target dev

# 3. Start streaming jobs (continuous — run once, stay running)
databricks bundle run santander_stream_job_a --target dev
databricks bundle run santander_stream_job_b --target dev

# 4. Run the alert job manually (or unpause the schedule — see below)
databricks bundle run santander_alert_job --target dev
```

---

## Alert Job Schedule

The alert job (`santander_alert_job`) is scheduled every 5 minutes but **starts paused**.

To enable automatic scheduling, change `pause_status: PAUSED` → `pause_status: UNPAUSED`
in `resources/jobs.yml` and redeploy:

```bash
databricks bundle deploy --target dev
```

---

## ServiceNow Integration

The alert job uses **`webhook_notifications.on_failure`** — when `check_alerts` detects
violations and raises an exception, the job fails and Databricks automatically POSTs
to the configured notification destination.

### Notification Destination

The destination (`f94521f3-802b-4c7f-90f5-7aa08613062a`) points to the ServiceNow
Scripted REST API. To recreate it (e.g. after a workspace migration):

```bash
databricks api post /api/2.0/notification-destinations --profile Demo --json '{
  "display_name": "ServiceNow Webhook",
  "config": {
    "generic_webhook": {
      "url": "https://YOUR_INSTANCE.service-now.com/api/2005702/databricks_webhook/event",
      "username": "YOUR_USERNAME",
      "password": "YOUR_PASSWORD"
    }
  }
}'
```

Then update `servicenow_webhook_destination_id` in `databricks.yml` and redeploy.

### ServiceNow Scripted REST API

The endpoint lives at:
```
POST https://dev249744.service-now.com/api/2005702/databricks_webhook/event
```

Script (in ServiceNow Studio → Databricks Webhook Receiver → receive resource):
```javascript
(function process(request, response) {
    var body = JSON.parse(request.body.dataString || "{}");
    var inc = new GlideRecord("incident");
    inc.initialize();
    inc.short_description = "[Databricks] Alert job failed: " + (body.job_name || "santander_alert_job");
    inc.description = "Databricks streaming alert detected threshold violations.\n\n" +
        "Job: " + (body.job_name || "") + "\n" +
        "Run URL: " + (body.run_page_url || "") + "\n" +
        "Message: " + (body.state_message || "") + "\n" +
        "Run ID: " + (body.run_id || "");
    inc.urgency = 2;
    inc.assignment_group.setDisplayValue("Service Desk");
    inc.caller_id.setDisplayValue("admin");
    inc.insert();
    gs.log("Databricks Webhook: incident created " + inc.number, "databricks_webhook");
    response.setStatus(200);
    response.setBody({ status: "received", incident: inc.number });
})(request, response);
```

Verify in ServiceNow: **System Log → All** filtered by Source = `databricks_webhook`.

---

## Dynatrace Integration

See [docs/dynatrace-integration.md](docs/dynatrace-integration.md).

The listener pushes 4 metrics per micro-batch to the Dynatrace MINT API:
- `santander.streaming.batch_duration_ms`
- `santander.streaming.input_rows_per_second`
- `santander.streaming.processed_rows_per_second`
- `santander.streaming.num_input_rows`

Configure `DT_METRICS_INGEST_URL` and `DT_API_TOKEN` in notebooks 01 and 02
(or use Databricks Secrets).

---

## Key Tables (Unity Catalog)

| Table | Description |
|---|---|
| `santander_stream_metrics` | Per-micro-batch metrics from all streaming queries |
| `santander_alert_violations` | Detected threshold violations with notification status |

```sql
-- Latest metrics
SELECT * FROM catalog_mm4lj8_71eig1.santander_streaming_monitoring.santander_stream_metrics
ORDER BY recorded_at DESC LIMIT 20;

-- Recent violations
SELECT * FROM catalog_mm4lj8_71eig1.santander_streaming_monitoring.santander_alert_violations
ORDER BY detected_at DESC LIMIT 10;
```
