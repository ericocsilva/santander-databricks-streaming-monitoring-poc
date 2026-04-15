# Dynatrace Integration Guide

This document describes two options for integrating Databricks streaming monitoring
with Dynatrace. Neither option requires changes to the streaming job logic — both
hook into well-defined integration points already present in the codebase.

---

## Option 1 — Databricks Workspace Extension (ActiveGate + System Tables)

### Overview

Dynatrace provides an official **Databricks Workspace Extension** that connects to
Databricks via the REST API and ingests metrics from System Tables into Dynatrace
without any code changes to your pipelines.

### What it collects automatically

| System Table | Dynatrace metric |
|---|---|
| `system.lakeflow.job_run_timeline` | Job run duration, failure rate |
| `system.billing.usage` | DBU consumption |
| `system.compute.clusters` | Cluster utilization |
| `system.access.audit` | Access events (security) |

### Steps

1. **Deploy an ActiveGate** in the same Azure region as the FEVM workspace
   (`East US 2` or the region of `adb-7405619221628673.13.azuredatabricks.net`).
   [ActiveGate install docs](https://www.dynatrace.com/support/help/setup-and-configuration/dynatrace-activegate)

2. **Install the Databricks extension** in your Dynatrace tenant:
   - Dynatrace UI → Hub → Search "Databricks" → Install

3. **Configure the extension** with:
   ```
   Workspace URL : https://adb-7405619221628673.13.azuredatabricks.net
   Token         : <Databricks PAT with SELECT on system.* tables>
   Poll interval : 60s (recommended)
   ```

4. **Map custom metrics** — add a custom metric query for our PoC metrics table:
   ```sql
   SELECT query_name, AVG(batch_duration_ms) AS avg_latency_ms
   FROM santander_poc.streaming_monitoring.santander_stream_metrics
   WHERE recorded_at >= CURRENT_TIMESTAMP() - INTERVAL 5 MINUTES
   GROUP BY query_name
   ```

5. **Create Dynatrace dashboards and alerts** using the ingested metrics. Set an
   anomaly detection rule on `avg_latency_ms > 30000` to fire a problem notification.

### Pros / Cons

| | |
|---|---|
| ✅ No code changes to pipelines | ❌ Requires ActiveGate deployment |
| ✅ Covers all system tables (cost, access, compute) | ❌ Polling latency (~60 s) |
| ✅ Official Dynatrace support | |

---

## Option 2 — Dynatrace OneAgent on Databricks Clusters (Push via API)

### Overview

Deploy Dynatrace OneAgent on the Databricks cluster init script, or send metrics
directly from the `StreamingQueryListener` to the Dynatrace Metrics Ingest API.

### Sub-option 2a: OneAgent via cluster init script

Add the following to the cluster's **Init Script** (stored in a UC Volume):

```bash
#!/bin/bash
# Dynatrace OneAgent install — add to cluster init script
DT_TENANT="https://YOUR_TENANT.live.dynatrace.com"   # ← Replace
DT_API_TOKEN="YOUR_PAAS_TOKEN"                        # ← Replace

wget -q "$DT_TENANT/api/v1/deployment/installer/agent/unix/default/latest" \
     --header="Authorization: Api-Token $DT_API_TOKEN" \
     -O /tmp/Dynatrace-OneAgent.sh

sh /tmp/Dynatrace-OneAgent.sh \
   --set-infra-only=false \
   --set-app-log-content-access=true \
   APP_LOG_CONTENT_ACCESS=1
```

Once running, OneAgent automatically collects:
- JVM metrics (GC, heap, threads) from the Spark JVM
- Host-level CPU/memory/disk
- Network I/O

### Sub-option 2b: Push streaming metrics from the Listener (HTTP API)

The `SantanderStreamingListener` in [notebooks/03_streaming_listener.py](../notebooks/03_streaming_listener.py)
already has a clearly marked integration point. Add the function below and uncomment
the call in `onQueryProgress`:

```python
import requests

DT_METRICS_INGEST_URL = "https://YOUR_TENANT.live.dynatrace.com/api/v2/metrics/ingest"
DT_API_TOKEN          = "YOUR_API_TOKEN"   # needs metrics.ingest scope

def send_dynatrace_metrics(row: dict):
    """
    Send a micro-batch metrics row to Dynatrace Metrics Ingest API (MINT format).
    Called from SantanderStreamingListener.onQueryProgress — see notebook 03.
    """
    # Dynatrace MINT line format:
    #   metric.key,dim1=val1,dim2=val2 gauge,<value> <timestamp_ms>
    query_name = row["query_name"].replace(" ", "_")
    ts_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

    lines = [
        f"santander.streaming.batch_duration_ms,"
        f"query_name={query_name} "
        f"gauge,{row['batch_duration_ms']} {ts_ms}",

        f"santander.streaming.input_rows_per_second,"
        f"query_name={query_name} "
        f"gauge,{row['input_rows_per_second']} {ts_ms}",

        f"santander.streaming.processed_rows_per_second,"
        f"query_name={query_name} "
        f"gauge,{row['processed_rows_per_second']} {ts_ms}",

        f"santander.streaming.num_input_rows,"
        f"query_name={query_name} "
        f"gauge,{row['num_input_rows']} {ts_ms}",
    ]

    resp = requests.post(
        DT_METRICS_INGEST_URL,
        headers={
            "Authorization": f"Api-Token {DT_API_TOKEN}",
            "Content-Type":  "text/plain; charset=utf-8",
        },
        data="\n".join(lines),
        timeout=5,
    )
    if resp.status_code not in (202, 204):
        print(f"[Dynatrace] Unexpected response: {resp.status_code} {resp.text}")
```

Then in `onQueryProgress`, uncomment:
```python
# ── Dynatrace integration point ───────────────────────────────────────────────
send_dynatrace_metrics(row)
```

### Where to configure DT_API_TOKEN securely

```bash
# Store as Databricks Secret (never hardcode tokens)
databricks secrets create-scope --scope santander_poc
databricks secrets put --scope santander_poc --key dynatrace_api_token
```

Then in the notebook:
```python
DT_API_TOKEN = dbutils.secrets.get("santander_poc", "dynatrace_api_token")
```

### Pros / Cons

| | |
|---|---|
| ✅ Sub-second latency (push on every micro-batch) | ❌ Requires minor code change in listener |
| ✅ Custom metric names and dimensions | ❌ Each cluster needs the token configured |
| ✅ No ActiveGate needed for MINT API | |

---

## Recommended approach for the Santander PoC

For the **demo**, use **Option 2b** (push from listener) — it shows the tightest
integration and the most impressive latency. For a **production deployment**, combine
both: OneAgent for infrastructure metrics + Option 1 extension for system tables.

---

## References

- [Dynatrace Databricks Extension](https://www.dynatrace.com/hub/detail/databricks/)
- [Dynatrace Metrics Ingest API](https://www.dynatrace.com/support/help/dynatrace-api/environment-api/metric-v2/post-ingest-metrics)
- [Databricks Init Scripts](https://docs.databricks.com/clusters/init-scripts.html)
