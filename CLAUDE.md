# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a **Proof of Concept for Santander Brazil** demonstrating Databricks streaming job monitoring with ServiceNow and Dynatrace integration. The full requirements (in Portuguese) are in [inputs/user-context.md](inputs/user-context.md).

- **Target workspace (FEVM):** `https://adb-7405619221628673.13.azuredatabricks.net`
- **Owner role:** Delivery Solutions Architect at Databricks
- **Goal:** Live demo showing Structured Streaming health monitoring, alerting to ServiceNow, and documented Dynatrace integration hooks

## Expected Repository Structure

The deliverables defined in the requirements:

```
/.github/workflows/       # Optional CI/CD for DAB validation/deployment
/bundles/
  databricks.yml          # DAB root config with dev and prod targets
  resources/              # Clusters, jobs, UC objects, HTTP connections
/notebooks/               # Python/SQL: streaming jobs, listener, integrations
/dashboards/              # Dashboard JSON/YAML definitions
/docs/                    # Dynatrace integration guide, troubleshooting
/outputs/                 # Generated artifacts (currently empty)
inputs/user-context.md    # Original requirements document
README.md
```

## Databricks Asset Bundles (DAB) Commands

```bash
# Validate bundle configuration
databricks bundle validate

# Deploy to dev target
databricks bundle deploy --target dev

# Deploy to prod target
databricks bundle deploy --target prod

# Run a specific job
databricks bundle run santander_stream_job_a --target dev
databricks bundle run santander_stream_job_b --target dev

# Destroy deployed resources
databricks bundle destroy --target dev
```

## Architecture

### Streaming Pipelines
- **Job A** (`santander_stream_job_a`): `rate` source → simple transformation → Delta table in UC
- **Job B** (`santander_stream_job_b`): mock transaction event ingest → customer/account aggregations → Delta
- Both jobs use explicit `queryName` on `writeStream` and well-defined checkpoint locations
- All Delta tables governed by Unity Catalog under a dedicated catalog/schema for the PoC

### Monitoring Layer
- **`StreamingQueryListener`** (Python) captures per-micro-batch metrics: `inputRowsPerSecond`, `processedRowsPerSecond`, `batchDuration`, backlog/offset metrics
- Metrics serialized as JSON and written to a Delta table (`santander_stream_metrics`) via `foreachBatch`
- **Databricks SQL dashboard** (`santander_monitoring_dashboard`) queries the metrics table + `system.lakeflow.jobs` for latency, throughput, recent batch status, and lag indicators

### Integrations
- **ServiceNow**: UC HTTP Connection placeholder (`servicenow-incident-connection`) defined via DAB; a notebook demonstrates the alert-triggered incident creation flow with pluggable URL/credentials/field mapping
- **Dynatrace**: No live connection assumed; `/docs/dynatrace-integration.md` documents Option 1 (Workspace Extension + ActiveGate) and Option 2 (OneAgent on clusters); code includes `foreachBatch` hooks showing where telemetry would be emitted

### Unity Catalog Layout
- Dedicated catalog and schema for all PoC objects (tables, connections)
- Resource names follow `santander_` prefix convention (e.g., `santander_stream_job_a`, `santander_stream_metrics`)

## Key Implementation Notes

- **No external dependencies**: streaming sources use `rate` source or file volumes to run in any standard Databricks workspace
- **DAB targets**: both `dev` and `prod` targets defined in `databricks.yml` — even if pointing to same workspace, the structure follows best practices
- **ServiceNow notebook**: mark clearly with comments where to substitute real URL, client_id/secret, and field mappings (short_description, description, urgency, assignment_group)
- **Dynatrace hooks**: use `foreachBatch` callbacks as the natural injection point for telemetry; comment these clearly as "Dynatrace integration point"
- Code comments should explain monitoring/integration decisions, not obvious logic
