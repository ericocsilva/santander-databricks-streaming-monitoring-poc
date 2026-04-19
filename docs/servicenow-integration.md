# ServiceNow Integration Guide

This document describes the end-to-end setup for sending Databricks streaming alerts
to ServiceNow as incidents via the `webhook_notifications.on_failure` mechanism.

---

## Architecture Overview

```
santander_alert_job (Databricks)
  └── check_alerts task
        ├── Queries santander_stream_metrics for threshold violations
        ├── Writes violations to santander_alert_violations Delta table
        └── Raises exception → job state becomes FAILED
              │
              └── webhook_notifications.on_failure fires
                    │
                    └── HTTP POST → Databricks Notification Destination
                                    (id: f94521f3-802b-4c7f-90f5-7aa08613062a)
                                    │
                                    └── ServiceNow Scripted REST API
                                        POST /api/2005702/databricks_webhook/event
                                              │
                                              └── GlideRecord insert → Incident created
```

**Key design decision:** The alert job intentionally fails (raises exception) rather than
succeeds, because `webhook_notifications.on_failure` only fires on `FAILED` result state —
not on `SUCCESS_WITH_FAILURES`. This is the correct and reliable trigger.

---

## Databricks Side

### 1. Notification Destination

A **generic webhook** notification destination is configured in the workspace:

```bash
# Create (run once — or after a workspace migration)
databricks api post /api/2.0/notification-destinations --profile Demo --json '{
  "display_name": "ServiceNow Webhook",
  "config": {
    "generic_webhook": {
      "url": "https://dev249744.service-now.com/api/2005702/databricks_webhook/event",
      "username": "admin",
      "password": "YOUR_PASSWORD"
    }
  }
}'

# List existing destinations
databricks notification-destinations list --profile Demo

# Delete a destination
databricks api delete /api/2.0/notification-destinations/{id} --profile Demo
```

Current destination ID: `f94521f3-802b-4c7f-90f5-7aa08613062a`

### 2. Job Configuration (`resources/jobs.yml`)

```yaml
santander_alert_job:
  tasks:
    - task_key: check_alerts
      notebook_task:
        notebook_path: ../notebooks/03_check_alerts.py
        base_parameters:
          catalog: ${var.catalog_name}
          schema: ${var.schema_name}

  webhook_notifications:
    on_failure:
      - id: ${var.servicenow_webhook_destination_id}

  schedule:
    quartz_cron_expression: "0 */5 * * * ?"
    timezone_id: America/Sao_Paulo
    pause_status: PAUSED   # Change to UNPAUSED to enable automatic scheduling
```

### 3. Bundle Variable (`databricks.yml`)

```yaml
variables:
  servicenow_webhook_destination_id:
    description: Databricks notification destination ID for the ServiceNow webhook
    default: f94521f3-802b-4c7f-90f5-7aa08613062a
```

### 4. Webhook Payload

Databricks sends the following JSON payload on job failure:

```json
{
  "job_name": "[dev erico_silva] santander_alert_job",
  "job_id": 50994015962143,
  "run_id": 822159447653330,
  "run_page_url": "https://adb-7405605813170776.16.azuredatabricks.net/?o=...#job/.../run/...",
  "state_message": "Task check_alerts failed with message: Workload failed, see run output for details.",
  "result_state": "FAILED"
}
```

### 5. Alert Detection Notebook (`notebooks/03_check_alerts.py`)

Key thresholds:

```python
THRESHOLDS = {
    "max_batch_duration_ms":    30_000,  # 30 s → urgency 2 (Medium)
    "min_input_rows_per_second": 0.5,    # near-zero → urgency 1 (Critical)
    "lookback_minutes":          15,     # lookback window
}
```

Violations table schema:

```sql
CREATE TABLE IF NOT EXISTS santander_alert_violations (
    id              BIGINT GENERATED ALWAYS AS IDENTITY,
    query_name      STRING        NOT NULL,
    alert_type      STRING        NOT NULL,  -- HIGH_BATCH_DURATION | LOW_THROUGHPUT
    details_json    STRING,                  -- JSON with metric values and thresholds
    urgency         INT,                     -- 1 = Critical, 2 = Medium
    detected_at     TIMESTAMP     NOT NULL,
    notified_at     TIMESTAMP,               -- stamped after notification (if used)
    incident_number STRING                   -- stamped after notification (if used)
)
USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
```

---

## ServiceNow Side

### 1. Scripted REST API

Created via **ServiceNow Studio** (System Applications → ServiceNow Studio).

| Field | Value |
|---|---|
| Name | Databricks Webhook Receiver |
| API ID | databricks_webhook |
| API namespace | 2005702 |
| Application | Global |

**Resource:**

| Field | Value |
|---|---|
| Name | receive |
| HTTP Method | POST |
| Relative path | /event |
| Full resource path | `/api/2005702/databricks_webhook/event` |
| Requires authentication | ✅ (Basic auth) |
| Requires ACL authorization | ☐ (unchecked) |

**Script:**

```javascript
(function process(request, response) {
    var body = JSON.parse(request.body.dataString || "{}");

    var inc = new GlideRecord("incident");
    inc.initialize();
    inc.short_description = "[Databricks] Alert job failed: " + (body.job_name || "santander_alert_job");
    inc.description =
        "Databricks streaming alert detected threshold violations.\n\n" +
        "Job: "     + (body.job_name     || "") + "\n" +
        "Run URL: " + (body.run_page_url || "") + "\n" +
        "Message: " + (body.state_message|| "") + "\n" +
        "Run ID: "  + (body.run_id       || "");
    inc.urgency = 2;
    inc.assignment_group.setDisplayValue("Service Desk");
    inc.caller_id.setDisplayValue("admin");
    inc.insert();

    gs.log("Databricks Webhook: incident created " + inc.number, "databricks_webhook");
    response.setStatus(200);
    response.setBody({ status: "received", incident: inc.number });
})(request, response);
```

### 2. Viewing Webhook Logs in ServiceNow

Navigate to **System Log → All** and filter:
- **Source** = `databricks_webhook`

Or directly: `https://dev249744.service-now.com/syslog_list.do?sysparm_query=source%3Ddatabricks_webhook`

Each successful webhook hit logs:
```
Databricks Webhook: incident created INC001XXXX
```

### 3. Viewing Incidents in ServiceNow

Navigate to **All → Incidents** (or **Incident → All**), sort by **Created** descending.

Incidents created by the webhook have:
- **Short description:** `[Databricks] Alert job failed: santander_alert_job`
- **Caller:** System Administrator
- **Urgency:** 2 - Medium
- **State:** New

To see the full description including the Databricks Run URL, switch from the
"Self Service" view to the **Default** or **IT** view via the hamburger menu (≡ → View).

---

## Testing the Integration

### Manual endpoint test

```bash
curl -s -X POST \
  "https://dev249744.service-now.com/api/2005702/databricks_webhook/event" \
  -u "admin:YOUR_PASSWORD" \
  -H "Content-Type: application/json" \
  -d '{
    "job_name": "santander_alert_job",
    "run_id": 123456,
    "run_page_url": "https://adb-7405605813170776.16.azuredatabricks.net/...",
    "state_message": "Test alert",
    "result_state": "FAILED"
  }'
# Expected: {"result":{"status":"received","incident":"INC001XXXX"}}
```

### Full end-to-end test

```sql
-- 1. Inject a violation into the metrics table
INSERT INTO catalog_mm4lj8_71eig1.santander_streaming_monitoring.santander_stream_metrics
  (query_name, batch_id, batch_duration_ms, input_rows_per_second,
   processed_rows_per_second, num_input_rows, recorded_at)
VALUES
  ('santander_job_a_rate_ingest', 9999, 95000.0, 0.1, 0.1, 5, now()),
  ('santander_job_b_raw_transactions', 9999, 5000.0, 0.05, 0.05, 2, now())
```

```bash
# 2. Trigger the alert job
databricks bundle run santander_alert_job --target dev
```

```sql
-- 3. Verify violation was recorded
SELECT * FROM catalog_mm4lj8_71eig1.santander_streaming_monitoring.santander_alert_violations
ORDER BY detected_at DESC LIMIT 5

-- 4. Clean up injected rows
DELETE FROM catalog_mm4lj8_71eai1.santander_streaming_monitoring.santander_stream_metrics
WHERE batch_id = 9999
  AND recorded_at > current_timestamp() - INTERVAL 1 HOUR
```

Then check ServiceNow for the new incident and the System Log for the webhook entry.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| No incident created, no log entry | Webhook not firing | Check job result state — must be `FAILED` not `SUCCESS_WITH_FAILURES` |
| HTTP 401 from ServiceNow | Wrong credentials in notification destination | Recreate destination with correct username/password |
| HTTP 403 from ServiceNow | ACL blocking the request | Uncheck "Requires ACL authorization" on the resource in Studio |
| Incident created but description is empty | `body.run_page_url` field name mismatch | Log `request.body.dataString` in the script and check actual field names |
| No log in System Log | Script uses `gs.info` not `gs.log` | Change to `gs.log(message, "databricks_webhook")` |
| Log shows but no incident | `inc.insert()` failing silently | Add `gs.log(inc.getLastErrorMessage(), "databricks_webhook")` after insert |
