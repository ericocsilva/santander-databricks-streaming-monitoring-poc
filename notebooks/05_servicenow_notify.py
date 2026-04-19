# Databricks notebook source
# MAGIC %md
# MAGIC # ServiceNow Notify — Webhook-Triggered Incident Creator
# MAGIC
# MAGIC This task runs **only when `check_alerts` fails** (`run_if: AT_LEAST_ONE_FAILED`),
# MAGIC acting as the webhook handler within the DAB job graph.
# MAGIC
# MAGIC Flow:
# MAGIC 1. Reads unnotified rows from `santander_alert_violations` (notified_at IS NULL)
# MAGIC 2. POSTs one incident per violation to the ServiceNow REST API
# MAGIC 3. Stamps `notified_at` and `incident_number` on each row
# MAGIC
# MAGIC Credentials should be stored in Databricks Secrets:
# MAGIC   dbutils.secrets.get("santander_poc", "servicenow_password")

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "catalog_mm4lj8_71eig1",        "Catalog")
dbutils.widgets.text("schema",  "santander_streaming_monitoring", "Schema")

catalog = dbutils.widgets.get("catalog")
schema  = dbutils.widgets.get("schema")

# COMMAND ----------

# DBTITLE 1,ServiceNow connection config
import requests, json
from datetime import datetime, timezone

# ── REPLACE THESE or use dbutils.secrets.get() ────────────────────────────────
SERVICENOW_URL      = "https://YOUR_INSTANCE.service-now.com"   # ← Replace
SERVICENOW_USERNAME = "YOUR_USERNAME"                            # ← Replace
SERVICENOW_PASSWORD = "YOUR_PASSWORD"                            # ← Replace

FIELD_MAPPING = {
    "assignment_group": "Service Desk",
    "category":         "Data Platform",
    "subcategory":      "Streaming Pipeline",
    "caller_id":        "databricks_monitoring",
}
# ──────────────────────────────────────────────────────────────────────────────

# COMMAND ----------

# DBTITLE 1,Helper — create ServiceNow incident
def create_incident(query_name: str, alert_type: str, details: dict, urgency: int = 2) -> str:
    """
    POST a new incident to ServiceNow REST API.
    Called once per unnotified violation row.
    Returns the incident number (e.g. INC0001234).
    """
    short_desc  = f"[Databricks Alert] {alert_type} — {query_name}"
    description = (
        f"Databricks Structured Streaming Alert\n"
        f"{'=' * 45}\n"
        f"Query    : {query_name}\n"
        f"Alert    : {alert_type}\n"
        f"Time     : {datetime.now(timezone.utc).isoformat()}\n"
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
    }

    print(f"[ServiceNow] Creating incident: {short_desc}")

    if "YOUR_INSTANCE" in SERVICENOW_URL:
        print("[ServiceNow] STUB MODE — credentials not configured")
        print(f"[ServiceNow] Payload:\n{json.dumps(payload, indent=2)}")
        return "INC_STUB_001"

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
        incident_number = f"INC_CREATED_{resp.status_code}"
    print(f"[ServiceNow] Incident created: {incident_number}")
    return incident_number

# COMMAND ----------

# DBTITLE 1,Load unnotified violations and create incidents
from pyspark.sql import functions as F

violations_table = f"`{catalog}`.`{schema}`.`santander_alert_violations`"

pending = spark.sql(f"""
    SELECT id, query_name, alert_type, details_json, urgency
    FROM {violations_table}
    WHERE notified_at IS NULL
    ORDER BY id
""")

rows = pending.collect()
print(f"[ServiceNow] {len(rows)} unnotified violation(s) to process.")

results = []
for row in rows:
    details = json.loads(row["details_json"] or "{}")
    inc_number = create_incident(
        query_name=row["query_name"],
        alert_type=row["alert_type"],
        details=details,
        urgency=row["urgency"],
    )
    results.append({"id": row["id"], "incident_number": inc_number})

# COMMAND ----------

# DBTITLE 1,Stamp notified_at and incident_number on processed rows
if results:
    now_ts = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    ids_and_incidents = ", ".join(
        f"({r['id']}, '{r['incident_number']}')" for r in results
    )
    spark.sql(f"""
        MERGE INTO {violations_table} AS t
        USING (
            SELECT col1 AS id, col2 AS incident_number
            FROM VALUES {ids_and_incidents}
        ) AS s ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET
            t.notified_at      = TIMESTAMP '{now_ts}',
            t.incident_number  = s.incident_number
    """)
    print(f"\n[ServiceNow] Stamped {len(results)} row(s) with notified_at + incident_number.")
    print(f"Incidents created: {[r['incident_number'] for r in results]}")
