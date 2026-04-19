# Databricks notebook source
# MAGIC %md
# MAGIC # ServiceNow Integration — Alert-Driven Incident Creation
# MAGIC
# MAGIC This notebook demonstrates the full alert-to-incident flow:
# MAGIC 1. Query `santander_stream_metrics` for threshold violations.
# MAGIC 2. For each violation, call the ServiceNow Incident API.
# MAGIC
# MAGIC **Before demo:** substitute all `# ← Replace` placeholders with real values
# MAGIC (or store them as Databricks Secrets and use `dbutils.secrets.get()`).
# MAGIC
# MAGIC Scheduled via `santander_alert_job` (every 5 min). Set `pause_status: UNPAUSED`
# MAGIC in `bundles/resources/jobs.yml` once credentials are configured.

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "catalog_mm4lj8_71eig1",       "Catalog")
dbutils.widgets.text("schema",  "santander_streaming_monitoring", "Schema")

catalog = dbutils.widgets.get("catalog")
schema  = dbutils.widgets.get("schema")

# COMMAND ----------

# MAGIC %md ## Configuration
# MAGIC Replace the placeholder values below, or — better — read them from Databricks Secrets:
# MAGIC ```python
# MAGIC SERVICENOW_URL = dbutils.secrets.get("santander_poc", "servicenow_url")
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,ServiceNow connection config  ← Replace before demo
import requests, json
from datetime import datetime, timedelta, timezone

# ── REPLACE THESE ─────────────────────────────────────────────────────────────
SERVICENOW_URL      = "https://YOUR_INSTANCE.service-now.com"   # ← Replace
SERVICENOW_USERNAME = "YOUR_USERNAME"                            # ← Replace
SERVICENOW_PASSWORD = "YOUR_PASSWORD"                            # ← Replace

# Field mappings — adjust to your ServiceNow instance
FIELD_MAPPING = {
    "assignment_group": "DataPlatform_Ops",   # ← Replace
    "category":         "Data Platform",
    "subcategory":      "Streaming Pipeline",
    "caller_id":        "databricks_monitoring",
}
# ──────────────────────────────────────────────────────────────────────────────

# Alert thresholds (tune for the demo)
THRESHOLDS = {
    "max_batch_duration_ms":    30_000,   # 30 s → HIGH urgency
    "min_input_rows_per_second": 0.5,     # near-zero → stream likely stalled
    "lookback_minutes":          15,  # 15 min gives cluster-start headroom for demos
}

# COMMAND ----------

# DBTITLE 1,Helper — create ServiceNow incident
def create_incident(query_name: str, alert_type: str, details: dict, urgency: int = 2) -> str:
    """
    POST a new incident to ServiceNow.

    Args:
        query_name: Streaming query that triggered the alert.
        alert_type: Short tag, e.g. "HIGH_BATCH_DURATION".
        details:    Dict with metric values included in the description.
        urgency:    1=Critical, 2=High, 3=Medium, 4=Low.

    Returns:
        Incident number string (e.g. "INC0001234"), or a placeholder when
        credentials are not yet configured.
    """
    short_desc = f"[Databricks Alert] {alert_type} — {query_name}"
    description = (
        f"Databricks Structured Streaming Alert\n"
        f"{'=' * 45}\n"
        f"Query   : {query_name}\n"
        f"Alert   : {alert_type}\n"
        f"Time    : {datetime.now(timezone.utc).isoformat()}\n"
        f"Workspace: https://adb-7405605813170776.16.azuredatabricks.net\n\n"
        f"Metric details:\n{json.dumps(details, indent=2)}\n\n"
        f"Recommended actions:\n"
        f"  1. Open Spark UI → Structured Streaming tab\n"
        f"  2. SELECT * FROM `{catalog}`.`{schema}`.`santander_stream_metrics`\n"
        f"     WHERE query_name = '{query_name}' ORDER BY recorded_at DESC LIMIT 20\n"
        f"  3. Check cluster event log for exceptions\n"
    )

    payload = {
        "short_description": short_desc,
        "description":       description,
        "urgency":           str(urgency),
        "impact":            str(urgency),
        "category":          FIELD_MAPPING["category"],
        "subcategory":       FIELD_MAPPING["subcategory"],
        "assignment_group":  FIELD_MAPPING["assignment_group"],
        "caller_id":         FIELD_MAPPING["caller_id"],
        # Optional extra fields:
        # "cmdb_ci":           "Databricks Cluster — santander-poc",
        # "u_environment":     "Production",
    }

    print(f"[ServiceNow] Creating incident: {short_desc}")

    # Guard: skip real API call when credentials are still placeholders
    if "YOUR_INSTANCE" in SERVICENOW_URL:
        print("[ServiceNow] STUB MODE — real call skipped (credentials not configured)")
        print(f"[ServiceNow] Would POST to {SERVICENOW_URL}/api/now/table/incident")
        print(f"[ServiceNow] Payload:\n{json.dumps(payload, indent=2)}")
        return "INC_STUB_001"

    # ── Real API call ──────────────────────────────────────────────────────────
    resp = requests.post(
        f"{SERVICENOW_URL}/api/now/table/incident",
        auth=(SERVICENOW_USERNAME, SERVICENOW_PASSWORD),
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        json=payload,
        timeout=15,
    )
    print(f"[ServiceNow] HTTP {resp.status_code} — body: {resp.text[:300]!r}")
    resp.raise_for_status()
    try:
        incident_number = resp.json()["result"]["number"]
    except (ValueError, KeyError):
        # 2xx response but empty or unexpected body — incident was still created
        incident_number = f"INC_CREATED_{resp.status_code}"
    print(f"[ServiceNow] Incident created: {incident_number}")
    return incident_number

# COMMAND ----------

# DBTITLE 1,Query metrics table for threshold violations
cutoff = (datetime.now(timezone.utc) - timedelta(minutes=THRESHOLDS["lookback_minutes"])).strftime('%Y-%m-%d %H:%M:%S')

recent = spark.sql(f"""
    SELECT
        query_name,
        MAX(batch_duration_ms)           AS avg_batch_duration_ms,
        MIN(input_rows_per_second)       AS avg_input_rows_per_second,
        MAX(batch_id)                    AS latest_batch_id,
        COUNT(*)                         AS batch_count,
        MAX(recorded_at)                 AS last_recorded_at
    FROM `{catalog}`.`{schema}`.`santander_stream_metrics`
    WHERE recorded_at >= '{cutoff}'
    GROUP BY query_name
    ORDER BY query_name
""")

display(recent)

# COMMAND ----------

# DBTITLE 1,Evaluate thresholds and fire incidents
incidents_created = []

for row in recent.collect():
    qname = row["query_name"]

    # ── Alert: high batch duration ─────────────────────────────────────────────
    if row["avg_batch_duration_ms"] and row["avg_batch_duration_ms"] > THRESHOLDS["max_batch_duration_ms"]:
        inc = create_incident(
            query_name=qname,
            alert_type="HIGH_BATCH_DURATION",
            details={
                "avg_batch_duration_ms": round(row["avg_batch_duration_ms"], 1),
                "threshold_ms":          THRESHOLDS["max_batch_duration_ms"],
                "latest_batch_id":       row["latest_batch_id"],
            },
            urgency=2,
        )
        incidents_created.append(inc)

    # ── Alert: stalled / near-zero throughput ──────────────────────────────────
    if row["avg_input_rows_per_second"] is not None \
            and row["avg_input_rows_per_second"] < THRESHOLDS["min_input_rows_per_second"]:
        inc = create_incident(
            query_name=qname,
            alert_type="LOW_THROUGHPUT",
            details={
                "avg_input_rows_per_second": round(row["avg_input_rows_per_second"], 3),
                "threshold":                 THRESHOLDS["min_input_rows_per_second"],
                "last_recorded_at":          str(row["last_recorded_at"]),
            },
            urgency=1,
        )
        incidents_created.append(inc)

if incidents_created:
    print(f"\nIncidents created: {incidents_created}")
else:
    print("\nAll streams healthy — no incidents created.")
