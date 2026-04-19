# Databricks notebook source
# MAGIC %md
# MAGIC # Streaming Query Listener — Metrics Collector
# MAGIC
# MAGIC Registers a `StreamingQueryListener` on this Spark session that captures
# MAGIC per-micro-batch metrics for **every** active streaming query on the same cluster.
# MAGIC Metrics are written to `santander_stream_metrics` in Unity Catalog.
# MAGIC
# MAGIC **Run this task first** (it is the `start_listener` task in the DAB job definition).
# MAGIC The listener stays alive for the job duration and the streaming notebook runs in parallel.

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("catalog",         "catalog_mm4lj8_71eig1",                                            "Catalog")
dbutils.widgets.text("schema",          "santander_streaming_monitoring",                                     "Schema")
dbutils.widgets.text("checkpoint_base", "/Volumes/catalog_mm4lj8_71eig1/santander_streaming_monitoring/checkpoints",  "Checkpoint base")

catalog         = dbutils.widgets.get("catalog")
schema          = dbutils.widgets.get("schema")
metrics_table   = f"`{catalog}`.`{schema}`.`santander_stream_metrics`"

print(f"Metrics sink: {metrics_table}")

# COMMAND ----------

import json
import time
from datetime import datetime, timezone
from pyspark.sql.streaming import StreamingQueryListener

# COMMAND ----------

# DBTITLE 1,SantanderStreamingListener definition
class SantanderStreamingListener(StreamingQueryListener):
    """
    Captures StreamingQueryProgress events and writes them as rows to the
    santander_stream_metrics Delta table via a small foreachBatch-style append.

    Each onQueryProgress call writes exactly one row, giving a full audit trail
    of every micro-batch across all active streaming queries on this cluster.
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
                "description":              s.description,
                "start_offset":             str(s.startOffset),
                "end_offset":               str(s.endOffset),
                "num_input_rows":           s.numInputRows,
                "input_rows_per_second":    float(s.inputRowsPerSecond or 0.0),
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
            metrics_df = spark.createDataFrame([row])
            (metrics_df.write
                .format("delta")
                .mode("append")
                .saveAsTable(self._table))

            # ── Dynatrace integration point ───────────────────────────────────
            # To send these metrics to Dynatrace, call your telemetry function here.
            # Example:
            #   send_dynatrace_metrics(row)
            # See /docs/dynatrace-integration.md → Option 2, Step 4.
            # ─────────────────────────────────────────────────────────────────

        except Exception as exc:
            # Never let a listener failure crash the streaming job
            print(f"[Listener] WARNING: failed to write metrics row: {exc}")

    def onQueryTerminated(self, event):
        print(f"[Listener] TERMINATED  id={event.id}  exception={event.exception}")

# COMMAND ----------

# DBTITLE 1,Register listener (idempotent — avoids duplicate registration)
_LISTENER_ATTR = "_santander_listener_registered"

if not getattr(spark, _LISTENER_ATTR, False):
    _listener = SantanderStreamingListener(catalog, schema)
    spark.streams.addListener(_listener)
    setattr(spark, _LISTENER_ATTR, True)
    print(f"[Listener] Registered on spark session — monitoring all queries → {metrics_table}")
else:
    print("[Listener] Already registered on this session, skipping.")

# COMMAND ----------

# DBTITLE 1,Keep listener task alive for job duration
# This cell blocks so the task stays running alongside the streaming query tasks.
# In interactive (notebook) use, interrupt this cell to stop.
print("[Listener] Running. Interrupt this cell (or stop the job) to deregister.")
while True:
    active = [q.name for q in spark.streams.active]
    print(f"[Listener] Active queries: {active or 'none yet'}")
    time.sleep(30)
