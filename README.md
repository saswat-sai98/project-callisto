# Project Callisto — Modern Data Stack (MDS) Playground

A one-stop, locally runnable **Modern Data Stack (MDS) sandbox** built for learning, tinkering, and experimenting with end-to-end data engineering—covering **source data control, incremental source simulation, cloud-style S3 object storage, batch database ingestion, SQL modeling, audit logging, and orchestration** using open-source tools.

---

## Objective

Modern data platforms combine many moving parts across storage, streaming, ingestion, transformation, governance, and serving. **Project Callisto** brings these layers together on your local machine with zero cloud spend so you can:

- Experiment with **Single Source of Truth (SSOT) & incremental source simulation** (`INSERT`, `UPDATE`, `DELETE`, soft deletes, referential integrity).
- Test **S3-compatible object storage** patterns (CSV snapshots vs. Hive-partitioned Parquet micro-batches).
- Practice **full vs. incremental database loading**, deduplication, watermarking, and audit tables.
- Build and iterate on **dbt Core** transformations, Jinja macros, model hooks, and documentation.
- Incrementally onboard new open-source MDS tools over time.

---

## Current Tech Stack

| Layer | Tool / Technology | Role in Playground |
| :--- | :--- | :--- |
| **Infrastructure** | **Docker Compose** | Runs local SeaweedFS S3 & Apache Kafka containers |
| **Object Storage (S3)** | **SeaweedFS** | S3-compatible storage (`files/source_csv/` & `retail-raw/kafka_/`) |
| **Source Data Control / Incremental Source Simulation** | **Apache Kafka** + **Python** | Write-first SSOT updates & relational incremental source simulation via event streaming |
| **Batch Ingestion** | **Python** + **DuckDB (`httpfs`)** | Parameterized `full` & `incremental` S3-to-DuckDB loader with audit logs |
| **Analytical Warehouse** | **DuckDB** (`COLLECTION.duckdb`) | Embedded OLAP database (`RAW`, `SILVER`, `logs` schemas) |
| **Transformation & Docs** | **dbt Core** (`dbt-duckdb`) | Incremental `merge` models, Jinja macros, audit hooks, lineage docs |

---

## Architecture

```mermaid
flowchart LR
    CSV["Seed CSVs<br/>(files/*.csv)"] -->|"seed_s3_dump.py"| SSOT["SeaweedFS S3<br/>s3://files/source_csv/"]
    SSOT -->|"entity_producer.py<br/>(SSOT write + incremental source simulation)"| Kafka["Apache Kafka<br/>(6 Entity Topics)"]
    Kafka -->|"entity_consumer.py<br/>(Parquet micro-batches)"| RawS3["SeaweedFS S3<br/>s3://retail-raw/kafka_/"]
    SSOT -->|"load_s3_to_duckdb.py<br/>(--load-type full)"| DuckRaw["DuckDB<br/>COLLECTION.RAW.*"]
    RawS3 -->|"load_s3_to_duckdb.py<br/>(--load-type incremental)"| DuckRaw
    DuckRaw -->|"dbt Core<br/>(merge + macros + audit)"| DuckSilver["DuckDB<br/>COLLECTION.SILVER.*"]
    DuckSilver -.->|"Planned"| Gold["Gold Marts &<br/>Data Products"]
    Gold -.->|"Planned"| BI["Open-Source BI<br/>Dashboards"]
```

### Entities Modeled
Relational retail dataset across 6 entities:
- `users` (`user_id`)
- `product_categories` (`category_id`)
- `products` (`id`)
- `orders` (`cart_id`)
- `order_items` (`cart_item_id`)
- `product_reviews` (`review_id`)

---

## Repository Structure

```text
project-callisto/
├── docker-compose.yml.example                 # Docker services template (SeaweedFS + Kafka)
├── s3_config.json.example                     # SeaweedFS S3 credentials template
├── files/                                     # Local seed CSVs (6 retail entities)
└── script/
    ├── config/
    │   ├── config_loader.py                   # Dynamic settings loader & DuckDB/S3 connector
    │   └── settings.yaml.example              # S3, DuckDB, and Kafka config template
    ├── data_dump_s3/
    │   ├── seed_s3_dump.py                    # Seeds files/*.csv -> s3://files/source_csv/
    │   ├── entity_producer.py                 # Mutates S3 SSOT & emits incremental source simulation events to Kafka
    │   └── entity_consumer.py                 # Consumes Kafka -> Parquet batches in SeaweedFS
    ├── data_ingestion/
    │   └── load_s3_to_duckdb.py               # Full & incremental S3 -> DuckDB loader + audit log
    └── data_transformation/
        ├── query.py                           # CLI / interactive SQL runner for COLLECTION.duckdb
        ├── duckdb_ui.txt                      # Snippet to launch local DuckDB Web UI
        └── dbt_project/
            ├── dbt_project.yml
            ├── profiles.yml.example           # dbt DuckDB + S3 httpfs profile template
            ├── docs/problem_statement.md      # Target Medallion + Data Product design spec
            ├── macros/                        # audit_model_run, qualify_on_grain, generate_schema_name
            ├── models/silver/                 # Incremental merge models (stg_*)
            └── analyses/                      # Ad-hoc analytical SQL queries
```

---

## Quickstart

### 1. Create Local Config Files from Templates
Real credential files are gitignored; copy the templates and fill in your own local values:

```bash
cp docker-compose.yml.example docker-compose.yml
cp s3_config.json.example s3_config.json
cp script/config/settings.yaml.example script/config/settings.yaml
cp script/data_transformation/dbt_project/profiles.yml.example script/data_transformation/dbt_project/profiles.yml
```

Update the `<user input>`, `<put your access key>`, and `<put your password>` placeholders in those copied files so they match across `docker-compose.yml`, `s3_config.json`, `settings.yaml`, and `profiles.yml`.

### 2. Start SeaweedFS & Kafka
```bash
docker compose up -d
```

- SeaweedFS S3 API: `http://localhost:9000`
- SeaweedFS Web Filer UI: `http://localhost:8888`
- Kafka Broker: `127.0.0.1:9092`

*(Ensure the `files`, `retail-raw`, and `raw-landing` buckets exist in SeaweedFS.)*

### 3. Seed SSOT Data & Stream Incremental Source Simulation Events
Using your Python virtual environment (`script/venv/bin/python`):

```bash
# 1. Seed initial CSVs with incremental source simulation metadata (is_deleted, _op, updated_at) to s3://files/source_csv/
script/venv/bin/python script/data_dump_s3/seed_s3_dump.py

# 2. Start the Kafka -> S3 Parquet consumer (in terminal 1)
script/venv/bin/python script/data_dump_s3/entity_consumer.py

# 3. Emit relational INSERT / UPDATE / DELETE incremental source simulation events (in terminal 2)
script/venv/bin/python script/data_dump_s3/entity_producer.py
```

### 4. Load Data from S3 into DuckDB (`RAW`)
```bash
# Initial full load (all 6 entities from s3://files/source_csv/)
script/venv/bin/python script/data_ingestion/load_s3_to_duckdb.py --load-type full

# Incremental load (new Kafka Parquet batches from s3://retail-raw/kafka_/)
script/venv/bin/python script/data_ingestion/load_s3_to_duckdb.py

# Target specific entities
script/venv/bin/python script/data_ingestion/load_s3_to_duckdb.py --load-type incremental --entity users orders
```

Execution telemetry (`status`, `row_count`, `execution_time_sec`, `error_message`) is logged automatically to `logs.audit_raw_dtload`.

### 5. Run dbt Transformations (`SILVER`) & Inspect Data
```bash
cd script/data_transformation/dbt_project

# Build SILVER incremental models (first time: include --full-refresh)
../../venv/bin/dbt run -s silver

# Generate and serve dbt lineage documentation
../../venv/bin/dbt docs generate && ../../venv/bin/dbt docs serve
```

Query `warehouse/COLLECTION.duckdb` anytime via `query.py`:
```bash
script/venv/bin/python script/data_transformation/query.py "SELECT * FROM logs.audit_raw_dtload ORDER BY ingested_at DESC LIMIT 10"
```

---

## Roadmap & Planned Additions

- [ ] **Workflow Orchestration**: Onboard **Apache Airflow** to orchestrate S3 ingestion, DuckDB loads, dbt runs, and data quality checks on a schedule.
- [ ] **Data Product Development**: Build `GOLD` star-schema marts (`dim_*`, `fct_*`), SCD Type 2 snapshots, and contract-enforced `PLATINUM` data products (see [problem_statement.md](script/data_transformation/dbt_project/docs/problem_statement.md)).
- [ ] **Data Quality & Reconciliation Framework**: Automated cross-layer row/metric reconciliation and DQ scorecards.
- [ ] **Open-Source Dashboard Integration**: Connect an open-source BI / visualization layer (e.g., Superset, Metabase, Evidence, or Streamlit) directly to DuckDB marts.
- [ ] **Additional MDS Tools**: Iteratively plug in new open-source engines, table formats (e.g., Iceberg/Delta), and metadata/governance tools.