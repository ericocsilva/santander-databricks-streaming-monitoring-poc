# Databricks notebook source
# MAGIC %md
# MAGIC # Job B — Transaction Event Simulation
# MAGIC Structured Streaming pipeline that simulates a realistic banking transaction feed.
# MAGIC Uses `rate` source to generate mock events, enriched with customer/account fields,
# MAGIC then writes both raw events and windowed customer aggregations to Delta (UC).
# MAGIC Registers the `SantanderStreamingListener` before starting streams.
# MAGIC
# MAGIC **queryNames:**
# MAGIC - `santander_job_b_raw_transactions`
# MAGIC - `santander_job_b_customer_agg`

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("catalog",         "catalog_mm4lj8_71eig1",                                             "Catalog")
dbutils.widgets.text("schema",          "santander_streaming_monitoring",                                      "Schema")
dbutils.widgets.text("checkpoint_base", "/Volumes/catalog_mm4lj8_71eig1/santander_streaming_monitoring/checkpoints",   "Checkpoint base")
dbutils.widgets.text("rows_per_second", "50",                                                        "Rate rows/sec")

catalog         = dbutils.widgets.get("catalog")
schema          = dbutils.widgets.get("schema")
checkpoint_base = dbutils.widgets.get("checkpoint_base")
rows_per_second = int(dbutils.widgets.get("rows_per_second"))

print(f"Target catalog.schema : {catalog}.{schema}")
print(f"Checkpoint base       : {checkpoint_base}")

# COMMAND ----------

import json
import requests
from datetime import datetime, timezone
from pyspark.sql import functions as F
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

# DBTITLE 1,Create target tables (idempotent)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.`santander_stream_transactions_raw` (
        transaction_id   STRING,
        customer_id      STRING,
        account_id       STRING,
        amount           DOUBLE,
        currency         STRING,
        transaction_type STRING,
        status           STRING,
        event_time       TIMESTAMP,
        processed_at     TIMESTAMP
    )
    USING DELTA
    COMMENT 'Job B: raw transaction events (mock data)'
    TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.`santander_stream_customer_agg` (
        window_start  TIMESTAMP,
        window_end    TIMESTAMP,
        customer_id   STRING,
        currency      STRING,
        tx_count      BIGINT,
        total_amount  DOUBLE,
        avg_amount    DOUBLE,
        failed_count  BIGINT
    )
    USING DELTA
    COMMENT 'Job B: windowed customer-level aggregations (1-min window, 30-sec slide)'
    TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true')
""")

# COMMAND ----------

# DBTITLE 1,Read rate source and simulate transaction fields
raw_rate = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", rows_per_second)
    .load()
)

# Derive realistic transaction columns from the monotonic `value` counter.
# In a real pipeline, this would be a Kafka/EventHub source with Avro/JSON payloads.
transactions = (
    raw_rate
    .withColumn("transaction_id",   F.concat(F.lit("TXN-"), F.col("value").cast("string")))
    .withColumn("customer_id",      F.concat(F.lit("CUST-"), (F.col("value") % 100).cast("string")))
    .withColumn("account_id",       F.concat(F.lit("ACC-"),  (F.col("value") % 500).cast("string")))
    .withColumn("amount",           (F.rand() * 10000).cast("double"))
    .withColumn("currency",
        F.when(F.col("value") % 3 == 0, "USD")
         .when(F.col("value") % 3 == 1, "BRL")
         .otherwise("EUR"))
    .withColumn("transaction_type",
        F.when(F.col("value") % 4 == 0, "DEBIT")
         .when(F.col("value") % 4 == 1, "CREDIT")
         .when(F.col("value") % 4 == 2, "TRANSFER")
         .otherwise("PAYMENT"))
    # 10% failure rate to make alerts interesting during demo
    .withColumn("status",
        F.when(F.col("value") % 10 == 0, "FAILED").otherwise("SUCCESS"))
    .withColumn("event_time",   F.col("timestamp"))
    .withColumn("processed_at", F.current_timestamp())
    .select(
        "transaction_id", "customer_id", "account_id",
        "amount", "currency", "transaction_type", "status",
        "event_time", "processed_at"
    )
)

# COMMAND ----------

# DBTITLE 1,Stream 1 — raw transaction events
raw_query = (
    transactions
    .writeStream
    .queryName("santander_job_b_raw_transactions")
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_base}/job_b_raw")
    .trigger(processingTime="5 seconds")
    .toTable(f"`{catalog}`.`{schema}`.`santander_stream_transactions_raw`")
)

print(f"Raw stream started: {raw_query.name}")

# COMMAND ----------

# DBTITLE 1,Stream 2 — windowed customer aggregations
customer_agg = (
    transactions
    .withWatermark("event_time", "1 minute")
    .groupBy(
        F.window("event_time", "1 minute", "30 seconds"),
        F.col("customer_id"),
        F.col("currency")
    )
    .agg(
        F.count("transaction_id").alias("tx_count"),
        F.sum("amount").alias("total_amount"),
        F.avg("amount").alias("avg_amount"),
        F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_count")
    )
    .withColumn("window_start", F.col("window.start"))
    .withColumn("window_end",   F.col("window.end"))
    .drop("window")
)

agg_query = (
    customer_agg
    .writeStream
    .queryName("santander_job_b_customer_agg")
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_base}/job_b_agg")
    .trigger(processingTime="30 seconds")
    .toTable(f"`{catalog}`.`{schema}`.`santander_stream_customer_agg`")
)

print(f"Aggregation stream started: {agg_query.name}")

# COMMAND ----------

# DBTITLE 1,Await both streams
from pyspark.sql.streaming import StreamingQuery

# Wait for any stream to terminate (which would indicate failure in continuous mode)
spark.streams.awaitAnyTermination()
