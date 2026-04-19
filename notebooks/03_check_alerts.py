# Databricks notebook source
# MAGIC %md
# MAGIC # Check Alerts — Threshold Violation Detector
# MAGIC
# MAGIC Queries `santander_stream_metrics` for threshold violations and writes any
# MAGIC violations to `santander_alert_violations`. If at least one violation is found
# MAGIC the notebook raises an exception so the DAB job transitions to FAILED, which:
# MAGIC   1. Triggers the `notify_servicenow` downstream task (`run_if: AT_LEAST_ONE_FAILED`)
# MAGIC   2. Fires the job-level `webhook_notifications.on_failure` to the configured destination
# MAGIC
# MAGIC Scheduled via `santander_alert_job` (every 5 min).

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "catalog_mm4lj8_71eig1",        "Catalog")
dbutils.widgets.text("schema",  "santander_streaming_monitoring", "Schema")

catalog = dbutils.widgets.get("catalog")
schema  = dbutils.widgets.get("schema")

# COMMAND ----------

# DBTITLE 1,Alert thresholds
from datetime import datetime, timedelta, timezone

THRESHOLDS = {
    "max_batch_duration_ms":     30_000,  # 30 s → HIGH urgency
    "min_input_rows_per_second":  0.5,    # near-zero → stream likely stalled
    "lookback_minutes":           15,     # 15 min gives cluster-start headroom
}

# COMMAND ----------

# DBTITLE 1,Create violations table (idempotent)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.`santander_alert_violations` (
        id            BIGINT GENERATED ALWAYS AS IDENTITY,
        query_name    STRING        NOT NULL,
        alert_type    STRING        NOT NULL,
        details_json  STRING,
        urgency       INT,
        detected_at   TIMESTAMP     NOT NULL,
        notified_at   TIMESTAMP,
        incident_number STRING
    )
    USING DELTA
    TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

# COMMAND ----------

# DBTITLE 1,Query metrics for threshold violations
import json
from datetime import datetime, timedelta, timezone

cutoff = (datetime.now(timezone.utc) - timedelta(minutes=THRESHOLDS["lookback_minutes"])).strftime('%Y-%m-%d %H:%M:%S')

recent = spark.sql(f"""
    SELECT
        query_name,
        MAX(batch_duration_ms)      AS max_batch_duration_ms,
        MIN(input_rows_per_second)  AS min_input_rows_per_second,
        MAX(batch_id)               AS latest_batch_id,
        COUNT(*)                    AS batch_count,
        MAX(recorded_at)            AS last_recorded_at
    FROM `{catalog}`.`{schema}`.`santander_stream_metrics`
    WHERE recorded_at >= '{cutoff}'
    GROUP BY query_name
    ORDER BY query_name
""")

display(recent)

# COMMAND ----------

# DBTITLE 1,Detect violations and write to violations table
violations = []
now = datetime.now(timezone.utc)

for row in recent.collect():
    qname = row["query_name"]

    # ── Alert: high batch duration ─────────────────────────────────────────────
    if row["max_batch_duration_ms"] and row["max_batch_duration_ms"] > THRESHOLDS["max_batch_duration_ms"]:
        violations.append({
            "query_name":   qname,
            "alert_type":   "HIGH_BATCH_DURATION",
            "details_json": json.dumps({
                "max_batch_duration_ms": round(row["max_batch_duration_ms"], 1),
                "threshold_ms":          THRESHOLDS["max_batch_duration_ms"],
                "latest_batch_id":       row["latest_batch_id"],
            }),
            "urgency":      2,
            "detected_at":  now,
            "notified_at":  None,
            "incident_number": None,
        })

    # ── Alert: stalled / near-zero throughput ──────────────────────────────────
    if row["min_input_rows_per_second"] is not None \
            and row["min_input_rows_per_second"] < THRESHOLDS["min_input_rows_per_second"]:
        violations.append({
            "query_name":   qname,
            "alert_type":   "LOW_THROUGHPUT",
            "details_json": json.dumps({
                "min_input_rows_per_second": round(row["min_input_rows_per_second"], 3),
                "threshold":                 THRESHOLDS["min_input_rows_per_second"],
                "last_recorded_at":          str(row["last_recorded_at"]),
            }),
            "urgency":      1,
            "detected_at":  now,
            "notified_at":  None,
            "incident_number": None,
        })

if violations:
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
    schema_viol = StructType([
        StructField("query_name",      StringType(),    False),
        StructField("alert_type",      StringType(),    False),
        StructField("details_json",    StringType(),    True),
        StructField("urgency",         IntegerType(),   True),
        StructField("detected_at",     TimestampType(), False),
        StructField("notified_at",     TimestampType(), True),
        StructField("incident_number", StringType(),    True),
    ])
    vdf = spark.createDataFrame(violations, schema=schema_viol)
    (vdf.write
        .format("delta")
        .mode("append")
        .saveAsTable(f"`{catalog}`.`{schema}`.`santander_alert_violations`"))
    print(f"\n[CheckAlerts] {len(violations)} violation(s) written to santander_alert_violations.")
    for v in violations:
        print(f"  • {v['alert_type']} — {v['query_name']}")
    # Raise so the job transitions to FAILED:
    #   → triggers notify_servicenow task (run_if: AT_LEAST_ONE_FAILED)
    #   → fires webhook_notifications.on_failure
    raise Exception(f"{len(violations)} threshold violation(s) detected — see santander_alert_violations table.")
else:
    print("\n[CheckAlerts] All streams healthy — no violations found.")
