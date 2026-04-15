# Databricks notebook source
# MAGIC %md
# MAGIC # Job A — Rate Source Ingest
# MAGIC Simple Structured Streaming pipeline: `rate` source → transformation → Delta (UC).
# MAGIC
# MAGIC **queryName:** `santander_job_a_rate_ingest`

# COMMAND ----------

# DBTITLE 1,Parameters (passed by DAB job or set manually for interactive use)
dbutils.widgets.text("catalog",         "santander_poc",                                             "Catalog")
dbutils.widgets.text("schema",          "streaming_monitoring",                                      "Schema")
dbutils.widgets.text("checkpoint_base", "/Volumes/santander_poc/streaming_monitoring/checkpoints",   "Checkpoint base")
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
