# Databricks notebook source
# MAGIC %md
# MAGIC # Job A — Rate Source Ingest
# MAGIC Simple Structured Streaming pipeline: `rate` source → transformation → Delta (UC).
# MAGIC Registers the `SantanderStreamingListener` before starting so all micro-batch
# MAGIC metrics flow to `santander_stream_metrics`.
# MAGIC
# MAGIC **queryName:** `santander_job_a_rate_ingest`

# COMMAND ----------

# DBTITLE 1,Parameters (passed by DAB job or set manually for interactive use)
dbutils.widgets.text("catalog",         "catalog_mm4lj8_71eig1",                                             "Catalog")
dbutils.widgets.text("schema",          "santander_streaming_monitoring",                                      "Schema")
dbutils.widgets.text("checkpoint_base", "/Volumes/catalog_mm4lj8_71eig1/santander_streaming_monitoring/checkpoints",   "Checkpoint base")
dbutils.widgets.text("rows_per_second", "100",                                                       "Rate rows/sec")

catalog         = dbutils.widgets.get("catalog")
schema          = dbutils.widgets.get("schema")
checkpoint_base = dbutils.widgets.get("checkpoint_base")
rows_per_second = int(dbutils.widgets.get("rows_per_second"))

checkpoint_path = f"{checkpoint_base}/job_a"
target_table    = f"`{catalog}`.`{schema}`.`santander_stream_events_a`"

print(f"Target table    : {target_table}")
print(f"Checkpoint path : {checkpoint_path}")
print(f"Rows/sec        : {rows_per_second}")

# COMMAND ----------

import json
import requests
from datetime import datetime, timezone
from pyspark.sql.streaming import StreamingQueryListener

# ── Dynatrace Metrics Ingest (Option 2b) ──────────────────────────────────────
DT_METRICS_INGEST_URL = "https://iuo13365.live.dynatrace.com/api/v2/metrics/ingest"
DT_API_TOKEN          = "YOUR_DT_TOKEN"   # ← Replace or use dbutils.secrets.get()

def send_dynatrace_metrics(row: dict):
    """Push one micro-batch row to Dynatrace MINT API."""
    query_name = row["query_name"].replace(" ", "_")
    ts_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    lines = [
        f"santander.streaming.batch_duration_ms,query_name={query_name} gauge,{row['batch_duration_ms']} {ts_ms}",
        f"santander.streaming.input_rows_per_second,query_name={query_name} gauge,{row['input_rows_per_second']} {ts_ms}",
        f"santander.streaming.processed_rows_per_second,query_name={query_name} gauge,{row['processed_rows_per_second']} {ts_ms}",
        f"santander.streaming.num_input_rows,query_name={query_name} gauge,{row['num_input_rows']} {ts_ms}",
    ]
    try:
        resp = requests.post(
            DT_METRICS_INGEST_URL,
            headers={"Authorization": f"Api-Token {DT_API_TOKEN}", "Content-Type": "text/plain; charset=utf-8"},
            data="\n".join(lines),
            timeout=5,
        )
        if resp.status_code not in (202, 204):
            print(f"[Dynatrace] Unexpected response: {resp.status_code} {resp.text}")
    except Exception as exc:
        print(f"[Dynatrace] WARNING: failed to send metrics: {exc}")
# ──────────────────────────────────────────────────────────────────────────────

# DBTITLE 1,SantanderStreamingListener — registers before any stream starts
class SantanderStreamingListener(StreamingQueryListener):
    """
    Captures StreamingQueryProgress events and persists one row per micro-batch
    to the santander_stream_metrics Delta table (Unity Catalog).
    Embedded here so a single-task continuous job handles both listener and stream.
    See notebooks/03_streaming_listener.py for the standalone / interactive version.
    """

    def __init__(self, catalog: str, schema: str):
        self._table = f"`{catalog}`.`{schema}`.`santander_stream_metrics`"

    def onQueryStarted(self, event):
        print(f"[Listener] STARTED  name={event.name}  id={event.id}")

    def onQueryProgress(self, event):
        p = event.progress
        row = {
            "query_name":                 p.name or "unnamed",
            "query_id":                   str(p.id),
            "run_id":                     str(p.runId),
            "batch_id":                   int(p.batchId),
            "timestamp":                  p.timestamp,
            "input_rows_per_second":      float(p.inputRowsPerSecond or 0.0),
            "processed_rows_per_second":  float(p.processedRowsPerSecond or 0.0),
            "batch_duration_ms":          int(p.batchDuration or 0),
            "num_input_rows":             int(p.numInputRows or 0),
            "sources_json": json.dumps([{
                "description":               s.description,
                "start_offset":              str(s.startOffset),
                "end_offset":                str(s.endOffset),
                "num_input_rows":            s.numInputRows,
                "input_rows_per_second":     float(s.inputRowsPerSecond or 0.0),
                "processed_rows_per_second": float(s.processedRowsPerSecond or 0.0),
            } for s in (p.sources or [])]),
            "sink_description":           p.sink.description if p.sink else None,
            "state_operators_json": json.dumps([{
                "num_rows_total":    op.numRowsTotal,
                "num_rows_updated":  op.numRowsUpdated,
                "memory_used_bytes": op.memoryUsedBytes,
            } for op in (p.stateOperators or [])]),
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        }
        try:
            (spark.createDataFrame([row])
                  .write.format("delta").mode("append")
                  .saveAsTable(self._table))
            # ── Dynatrace integration point ─────────────────────────────────────
            send_dynatrace_metrics(row)
            # ───────────────────────────────────────────────────────────────────
        except Exception as exc:
            print(f"[Listener] WARNING: failed to write metrics row: {exc}")

    def onQueryTerminated(self, event):
        print(f"[Listener] TERMINATED  id={event.id}  exception={event.exception}")


_LISTENER_ATTR = "_santander_listener_registered"
if not getattr(spark, _LISTENER_ATTR, False):
    spark.streams.addListener(SantanderStreamingListener(catalog, schema))
    setattr(spark, _LISTENER_ATTR, True)
    print(f"[Listener] Registered — metrics → `{catalog}`.`{schema}`.`santander_stream_metrics`")
else:
    print("[Listener] Already registered, skipping.")

# COMMAND ----------

# DBTITLE 1,Create target table (idempotent)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {target_table} (
        event_time      TIMESTAMP,
        value           BIGINT,
        value_doubled   BIGINT,
        partition_key   INT,
        processed_at    TIMESTAMP
    )
    USING DELTA
    COMMENT 'Job A: events ingested from rate source'
    TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
""")

# COMMAND ----------

from pyspark.sql import functions as F

# DBTITLE 1,Read from rate source
raw_stream = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", rows_per_second)
    .load()
)

# COMMAND ----------

# DBTITLE 1,Apply transformation
transformed = (
    raw_stream
    .withColumn("event_time",    F.col("timestamp"))
    .withColumn("value_doubled", F.col("value") * 2)
    .withColumn("partition_key", (F.col("value") % 10).cast("int"))
    .withColumn("processed_at",  F.current_timestamp())
    .select("event_time", "value", "value_doubled", "partition_key", "processed_at")
)

# COMMAND ----------

# DBTITLE 1,Write to Delta — explicit queryName for Spark UI visibility
query = (
    transformed
    .writeStream
    .queryName("santander_job_a_rate_ingest")   # visible in Spark UI › Structured Streaming
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(processingTime="5 seconds")
    .toTable(target_table)
)

print(f"Streaming query started: {query.name}  (id={query.id})")
query.awaitTermination()
