# Databricks notebook source
# MAGIC %md
# MAGIC # Santander PoC — Setup
# MAGIC Run this notebook **once** before starting the streaming jobs.
# MAGIC It creates the Unity Catalog schema, tables, and checkpoint volume.

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "catalog_mm4lj8_71eig1", "Catalog")
dbutils.widgets.text("schema",  "santander_streaming_monitoring", "Schema")

catalog = dbutils.widgets.get("catalog")
schema  = dbutils.widgets.get("schema")

print(f"Setting up: {catalog}.{schema}")

# COMMAND ----------

# DBTITLE 1,Create catalog (skip if it already exists)
# The catalog must already exist or the user must have CREATE CATALOG privilege.
# Uncomment the line below if you need to create it:
# spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")

spark.sql(f"USE CATALOG `{catalog}`")

# COMMAND ----------

# DBTITLE 1,Create schema and volume
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`
    COMMENT 'Santander streaming monitoring PoC'
""")

spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`checkpoints`
    COMMENT 'Checkpoint locations for Structured Streaming jobs'
""")

print(f"Schema and volume ready: {catalog}.{schema}")

# COMMAND ----------

# DBTITLE 1,Create metrics table (pre-create for schema control)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.`santander_stream_metrics` (
        query_name              STRING  COMMENT 'writeStream queryName',
        query_id                STRING  COMMENT 'Unique streaming query UUID',
        run_id                  STRING  COMMENT 'Current run UUID (resets on restart)',
        batch_id                BIGINT  COMMENT 'Monotonically increasing batch number',
        timestamp               STRING  COMMENT 'ISO-8601 batch start timestamp',
        input_rows_per_second   DOUBLE  COMMENT 'Input rows/sec for this micro-batch',
        processed_rows_per_second DOUBLE COMMENT 'Processed rows/sec for this micro-batch',
        batch_duration_ms       BIGINT  COMMENT 'Wall-clock duration of the micro-batch',
        num_input_rows          BIGINT  COMMENT 'Total input rows in this micro-batch',
        sources_json            STRING  COMMENT 'JSON array of per-source offset/backlog info',
        sink_description        STRING  COMMENT 'Sink description string',
        state_operators_json    STRING  COMMENT 'JSON array of stateful operator metrics',
        recorded_at             STRING  COMMENT 'UTC timestamp when this row was written'
    )
    USING DELTA
    COMMENT 'Per-micro-batch metrics captured by SantanderStreamingListener'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
""")

print("santander_stream_metrics table ready")

# COMMAND ----------

# DBTITLE 1,Verify setup
display(spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}`"))
print(f"\nCheckpoint volume path: /Volumes/{catalog}/{schema}/checkpoints")
print("\nSetup complete. You can now deploy and run the streaming jobs.")
