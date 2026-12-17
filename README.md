# Project Callisto: Local End-to-End Retail CDC Data Pipeline

An end-to-end, locally orchestrated retail data engineering pipeline simulating **initial full loads (T0)** and **incremental Change Data Capture (CDC)** merges using **Apache Kafka**, **SeaweedFS (S3-compatible object storage)**, **DuckDB**, and **dbt Core**.

---

## Architecture Overview

```text
DummyJSON / Seed CSVs
        │
        ├──► T0 Initial Load ──────────────────────────► SeaweedFS S3 (csv_uploads/*.csv)
        │                                                       │
        └──► Python Kafka Producer (INSERT/UPDATE/DELETE)       │
                    │                                           ▼
                    ▼                                    dbt-duckdb (httpfs)
              Apache Kafka                              ┌───────────────────────┐
                    │                                   │ RAW Layer             │
                    ▼                                   │ - delete+insert CDC   │
            Kafka Consumer / Sink                       │ - dt partition prune  │
                    │                                   │ - filename watermark  │
                    ▼                                   └───────────┬───────────┘
         SeaweedFS S3 (Parquet)                                     ▼
     kafka_/<entity>/dt=YYYY-MM-DD/batch_*.parquet         SILVER Layer (Cleaned)
                                                                    │
                                                                    ▼
                                                            GOLD Layer (Marts)
