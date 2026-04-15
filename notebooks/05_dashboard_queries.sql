-- Databricks SQL queries for the Santander Streaming Monitoring Dashboard
-- Use these in Databricks SQL Editor or import into a Lakeview dashboard.
-- Replace catalog/schema variables ({{ catalog }} / {{ schema }}) with your values,
-- or use Databricks SQL query parameters.

-- ─────────────────────────────────────────────────────────────────────────────
-- Q1: Average batch latency per query (last 30 minutes)
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
    query_name,
    ROUND(AVG(batch_duration_ms), 0)          AS avg_batch_duration_ms,
    ROUND(MAX(batch_duration_ms), 0)          AS max_batch_duration_ms,
    ROUND(MIN(batch_duration_ms), 0)          AS min_batch_duration_ms,
    COUNT(*)                                  AS batch_count
FROM catalog_4yani7_ijteai.santander_streaming_monitoring.santander_stream_metrics
WHERE recorded_at >= CURRENT_TIMESTAMP() - INTERVAL 30 MINUTES
GROUP BY query_name
ORDER BY query_name;

-- ─────────────────────────────────────────────────────────────────────────────
-- Q2: Throughput over time — input rows/sec per query (1-min buckets)
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
    DATE_TRUNC('minute', CAST(recorded_at AS TIMESTAMP)) AS minute_bucket,
    query_name,
    ROUND(AVG(input_rows_per_second), 2)       AS avg_input_rows_per_second,
    ROUND(AVG(processed_rows_per_second), 2)   AS avg_processed_rows_per_second
FROM catalog_4yani7_ijteai.santander_streaming_monitoring.santander_stream_metrics
WHERE recorded_at >= CURRENT_TIMESTAMP() - INTERVAL 1 HOUR
GROUP BY 1, 2
ORDER BY 1 DESC, 2;

-- ─────────────────────────────────────────────────────────────────────────────
-- Q3: Recent batch status — last 20 batches per query
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
    query_name,
    batch_id,
    batch_duration_ms,
    num_input_rows,
    input_rows_per_second,
    processed_rows_per_second,
    recorded_at,
    CASE
        WHEN batch_duration_ms > 30000 THEN 'SLOW'
        WHEN input_rows_per_second < 0.5 THEN 'STALLED'
        ELSE 'OK'
    END AS batch_health
FROM catalog_4yani7_ijteai.santander_streaming_monitoring.santander_stream_metrics
QUALIFY ROW_NUMBER() OVER (PARTITION BY query_name ORDER BY batch_id DESC) <= 20
ORDER BY query_name, batch_id DESC;

-- ─────────────────────────────────────────────────────────────────────────────
-- Q4: Backlog / lag indicator — latest offset gaps from sources_json
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
    query_name,
    MAX(batch_id)    AS latest_batch_id,
    MAX(recorded_at) AS last_seen,
    -- Simple lag proxy: low throughput relative to recent average signals backlog
    ROUND(AVG(input_rows_per_second), 2)      AS avg_rows_per_sec_5m,
    ROUND(AVG(batch_duration_ms) / 1000, 1)  AS avg_batch_sec_5m
FROM catalog_4yani7_ijteai.santander_streaming_monitoring.santander_stream_metrics
WHERE recorded_at >= CURRENT_TIMESTAMP() - INTERVAL 5 MINUTES
GROUP BY query_name;

-- ─────────────────────────────────────────────────────────────────────────────
-- Q5: Job execution history from system tables (pipeline health)
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
    job_id,
    run_id,
    job_name,
    run_state.result_state                      AS result_state,
    run_state.state_message                     AS state_message,
    start_time,
    end_time,
    TIMESTAMPDIFF(SECOND, start_time, end_time) AS duration_sec
FROM system.lakeflow.job_run_timeline
WHERE job_name LIKE 'santander_%'
  AND start_time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS
ORDER BY start_time DESC
LIMIT 100;

-- ─────────────────────────────────────────────────────────────────────────────
-- Q6: Transaction pipeline health — failed transactions per window (Job B)
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
    window_start,
    window_end,
    SUM(tx_count)      AS total_transactions,
    SUM(failed_count)  AS total_failures,
    ROUND(100.0 * SUM(failed_count) / NULLIF(SUM(tx_count), 0), 2) AS failure_pct,
    COUNT(DISTINCT customer_id) AS distinct_customers
FROM catalog_4yani7_ijteai.santander_streaming_monitoring.santander_stream_customer_agg
WHERE window_start >= CURRENT_TIMESTAMP() - INTERVAL 1 HOUR
GROUP BY window_start, window_end
ORDER BY window_start DESC;
