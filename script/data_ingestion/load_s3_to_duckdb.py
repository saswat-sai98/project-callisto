import argparse
import sys
import time
from pathlib import Path
from typing import Sequence

import boto3
import duckdb
from botocore.client import Config

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import get_duckdb_connection, load_settings

SSOT_PREFIX = "source_csv"
KAFKA_PREFIX = "kafka_"

# Entity metadata: primary keys and corresponding settings.yaml kafka topic key
ENTITY_CONFIG: dict[str, dict] = {
    "users": {"pks": ["user_id"], "topic_key": "topic_users"},
    "products": {"pks": ["id"], "topic_key": "topic_products"},
    "product_categories": {"pks": ["category_id"], "topic_key": "topic_product_categories"},
    "orders": {"pks": ["cart_id"], "topic_key": "topic_orders"},
    "order_items": {"pks": ["cart_item_id"], "topic_key": "topic_order_items"},
    "product_reviews": {"pks": ["review_id"], "topic_key": "topic_product_reviews"},
}


def get_s3_client(s3_cfg: dict):
    """Create a SeaweedFS-compatible boto3 S3 client from settings.yaml."""
    endpoint = s3_cfg["endpoint_url"]
    if not endpoint.startswith("http"):
        scheme = "https" if s3_cfg.get("use_ssl", False) else "http"
        endpoint = f"{scheme}://{endpoint}"

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=s3_cfg["access_key"],
        aws_secret_access_key=s3_cfg["secret_key"],
        region_name=s3_cfg.get("region", "us-east-1"),
        use_ssl=s3_cfg.get("use_ssl", False),
        config=Config(s3={"addressing_style": s3_cfg.get("url_style", "path")}),
    )


def list_parquet_uris(s3_client, bucket: str, topic: str) -> list[str]:
    """List all Parquet batch URIs for a Kafka topic under s3://<bucket>/kafka_/<topic>/."""
    prefix = f"{KAFKA_PREFIX}/{topic}/"
    paginator = s3_client.get_paginator("list_objects_v2")
    uris: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                uris.append(f"s3://{bucket}/{key}")
    return sorted(uris)


def _table_exists(con: duckdb.DuckDBPyConnection, catalog: str, schema: str, table: str) -> bool:
    row = con.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_catalog = ? AND table_schema = ? AND table_name = ?
        """,
        [catalog, schema, table],
    ).fetchone()
    return bool(row and row[0] > 0)


def _get_table_columns(con: duckdb.DuckDBPyConnection, target_table: str) -> set[str]:
    rows = con.execute(f"DESCRIBE {target_table}").fetchall()
    return {row[0] for row in rows}


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _ensure_audit_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS logs;")
    con.execute("CREATE SEQUENCE IF NOT EXISTS logs.seq_load_audit_id START 1;")
    con.execute("""
        CREATE TABLE IF NOT EXISTS logs.audit_raw_dtload (
            audit_id            BIGINT PRIMARY KEY DEFAULT nextval('logs.seq_load_audit_id'),
            entity VARCHAR,
            target_table_name VARCHAR,
            load_type VARCHAR,
            row_count BIGINT,
            source_file VARCHAR,
            status VARCHAR,
            error_message VARCHAR,
            execution_time_sec DOUBLE,
            ingested_at TIMESTAMPTZ
        );
    """)


def _log_audit(
    con: duckdb.DuckDBPyConnection,
    entity: str,
    target_table: str,
    load_type: str,
    row_count: int,
    source_file: str,
    status: str,
    error_message: str | None,
    execution_time_sec: float,
) -> None:
    """Persist an execution record into logs.audit_raw_dtload."""
    try:
        _ensure_audit_table(con)
        con.execute(
            """
            INSERT INTO logs.audit_raw_dtload (
                entity,
                target_table_name,
                load_type,
                row_count,
                source_file,
                status,
                error_message,
                execution_time_sec,
                ingested_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, current_timestamp);
            """,
            [
                entity,
                target_table,
                load_type,
                row_count,
                source_file,
                status,
                error_message,
                round(execution_time_sec, 3),
            ],
        )
    except duckdb.Error as audit_exc:
        print(f"[WARN] Failed to write audit log for {entity}: {audit_exc}", file=sys.stderr)


def load_full(con: duckdb.DuckDBPyConnection, cfg: dict, entity: str) -> int:
    """Full-refresh a DuckDB RAW table from s3://<ssot>/source_csv/<entity>.csv."""
    start_ts = time.perf_counter()
    ssot_bucket = cfg["s3"]["buckets"]["ssot"]
    catalog = cfg["duckdb"]["catalog_name"]
    raw_schema = cfg["duckdb"]["schemas"]["raw"]

    s3_uri = f"s3://{ssot_bucket}/{SSOT_PREFIX}/{entity}.csv"
    target_table = f"{catalog}.{raw_schema}.{entity}"

    try:
        con.execute(f"""
            CREATE OR REPLACE TABLE {target_table} AS
            SELECT
                * EXCLUDE (is_deleted, updated_at),
                CAST(is_deleted AS BOOLEAN) AS is_deleted,
                TRY_CAST(updated_at AS TIMESTAMPTZ) AS updated_at,
                CAST(NULL AS BIGINT) AS _kafka_partition,
                CAST(NULL AS BIGINT) AS _kafka_offset,
                strftime(current_timestamp, '%Y-%m-%d') AS dt,
                {_sql_quote(s3_uri)} AS _source_file,
                current_timestamp AS _ingested_at
            FROM read_csv_auto({_sql_quote(s3_uri)}, header=true);
        """)

        row_count = con.execute(f"SELECT COUNT(*) FROM {target_table}").fetchone()[0]
        elapsed = time.perf_counter() - start_ts
        print(f"[OK] FULL load {entity}: {row_count} rows -> {target_table} (from {s3_uri}) in {elapsed:.3f}s")
        _log_audit(
            con=con,
            entity=entity,
            target_table=target_table,
            load_type="FULL",
            row_count=row_count,
            source_file=s3_uri,
            status="SUCCESS",
            error_message=None,
            execution_time_sec=elapsed,
        )
        return row_count
    except Exception as exc:
        elapsed = time.perf_counter() - start_ts
        _log_audit(
            con=con,
            entity=entity,
            target_table=target_table,
            load_type="FULL",
            row_count=0,
            source_file=s3_uri,
            status="FAILED",
            error_message=str(exc),
            execution_time_sec=elapsed,
        )
        raise


def load_incremental(
    con: duckdb.DuckDBPyConnection,
    s3_client,
    cfg: dict,
    entity: str,
) -> int:
    """Incrementally upsert new Kafka Parquet batches from s3://<retail_raw>/kafka_/<topic>/."""
    meta = ENTITY_CONFIG[entity]
    pks: list[str] = meta["pks"]
    topic: str = cfg["kafka"][meta["topic_key"]]

    retail_bucket = cfg["s3"]["buckets"]["retail_raw"]
    catalog = cfg["duckdb"]["catalog_name"]
    raw_schema = cfg["duckdb"]["schemas"]["raw"]
    target_table = f"{catalog}.{raw_schema}.{entity}"
    source_label = f"s3://{retail_bucket}/{KAFKA_PREFIX}/{topic}/"

    if not _table_exists(con, catalog, raw_schema, entity):
        print(f"[INFO] {target_table} does not exist yet; bootstrapping with FULL load...")
        load_full(con, cfg, entity)

    start_ts = time.perf_counter()
    try:
        existing_cols = _get_table_columns(con, target_table)
        required_cols = {"is_deleted", "_op", "updated_at", "_source_file"}
        missing_cols = required_cols - existing_cols
        if missing_cols:
            raise RuntimeError(
                f"{target_table} is missing CDC columns {sorted(missing_cols)}. "
                f"Run with '--load-type full --entity {entity}' first to initialize the schema."
            )

        all_uris = list_parquet_uris(s3_client, retail_bucket, topic)
        if not all_uris:
            elapsed = time.perf_counter() - start_ts
            print(f"[SKIP] INCREMENTAL {entity}: no Parquet batches found at {source_label}")
            _log_audit(
                con=con,
                entity=entity,
                target_table=target_table,
                load_type="INCREMENTAL",
                row_count=0,
                source_file=source_label,
                status="SKIPPED",
                error_message=None,
                execution_time_sec=elapsed,
            )
            return 0

        ingested_rows = con.execute(
            f"SELECT DISTINCT _source_file FROM {target_table} WHERE _source_file LIKE '%/{KAFKA_PREFIX}/%'"
        ).fetchall()
        ingested_uris = {row[0] for row in ingested_rows}

        new_uris = [uri for uri in all_uris if uri not in ingested_uris]
        if not new_uris:
            elapsed = time.perf_counter() - start_ts
            print(f"[SKIP] INCREMENTAL {entity}: all {len(all_uris)} Parquet batch(es) already ingested.")
            _log_audit(
                con=con,
                entity=entity,
                target_table=target_table,
                load_type="INCREMENTAL",
                row_count=0,
                source_file=source_label,
                status="SKIPPED",
                error_message=None,
                execution_time_sec=elapsed,
            )
            return 0

        source_label = ", ".join(new_uris)
        uri_list_sql = "[" + ", ".join(_sql_quote(uri) for uri in new_uris) + "]"
        pk_partition = ", ".join(pks)
        pk_join = " AND ".join(f"target.{pk} = src.{pk}" for pk in pks)
        stg_table = f"_stg_{entity}"

        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE {stg_table} AS
            SELECT
                * EXCLUDE (filename, dt, is_deleted, updated_at),
                CAST(is_deleted AS BOOLEAN) AS is_deleted,
                TRY_CAST(updated_at AS TIMESTAMPTZ) AS updated_at,
                CAST(dt AS VARCHAR) AS dt,
                filename AS _source_file,
                current_timestamp AS _ingested_at
            FROM read_parquet(
                {uri_list_sql},
                hive_partitioning = true,
                filename = true,
                union_by_name = true
            )
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY {pk_partition}
                ORDER BY
                    TRY_CAST(updated_at AS TIMESTAMPTZ) DESC NULLS LAST,
                    _kafka_partition DESC NULLS LAST,
                    _kafka_offset DESC NULLS LAST
            ) = 1;
        """)

        upserted_count = con.execute(f"SELECT COUNT(*) FROM {stg_table}").fetchone()[0]

        con.execute("BEGIN TRANSACTION;")
        try:
            con.execute(f"DELETE FROM {target_table} AS target USING {stg_table} AS src WHERE {pk_join};")
            con.execute(f"INSERT INTO {target_table} BY NAME SELECT * FROM {stg_table};")
            con.execute("COMMIT;")
        except Exception:
            con.execute("ROLLBACK;")
            raise
        finally:
            con.execute(f"DROP TABLE IF EXISTS {stg_table};")

        elapsed = time.perf_counter() - start_ts
        print(
            f"[OK] INCREMENTAL {entity}: upserted {upserted_count} row(s) "
            f"from {len(new_uris)} new Parquet file(s) -> {target_table} in {elapsed:.3f}s"
        )
        _log_audit(
            con=con,
            entity=entity,
            target_table=target_table,
            load_type="INCREMENTAL",
            row_count=upserted_count,
            source_file=source_label,
            status="SUCCESS",
            error_message=None,
            execution_time_sec=elapsed,
        )
        return upserted_count
    except Exception as exc:
        elapsed = time.perf_counter() - start_ts
        _log_audit(
            con=con,
            entity=entity,
            target_table=target_table,
            load_type="INCREMENTAL",
            row_count=0,
            source_file=source_label,
            status="FAILED",
            error_message=str(exc),
            execution_time_sec=elapsed,
        )
        raise


def run_ingestion(load_type: str, entities: Sequence[str], con: duckdb.DuckDBPyConnection | None = None) -> None:
    cfg = load_settings()
    s3_client = get_s3_client(cfg["s3"])

    selected_entities = list(ENTITY_CONFIG.keys()) if "all" in entities else list(dict.fromkeys(entities))

    owns_conn = con is None
    if owns_conn:
        con = get_duckdb_connection(read_only=False)

    try:
        for entity in selected_entities:
            if load_type == "full":
                load_full(con, cfg, entity)
            else:
                load_incremental(con, s3_client, cfg, entity)
    finally:
        if owns_conn:
            con.close()


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load SeaweedFS S3 SSOT CSVs (full) or Kafka Parquet batches (incremental) into DuckDB RAW tables."
    )
    parser.add_argument(
        "--load-type",
        choices=["full", "incremental"],
        default="incremental",
        help="full: replace table from s3://files/source_csv/; incremental: upsert new batches from s3://retail-raw/kafka_/ (default: incremental).",
    )
    parser.add_argument(
        "--entity",
        nargs="+",
        choices=[*ENTITY_CONFIG.keys(), "all"],
        default=["all"],
        help="Entity or list of entities to load (default: all).",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    run_ingestion(load_type=args.load_type, entities=args.entity)


# # Default: incremental load for all 6 entities
# script/venv/bin/python script/data_ingestion/load_s3_to_duckdb.py

# # Full load for all 6 entities (run this once first if COLLECTION.RAW still has the older schema without _op/updated_at)
# script/venv/bin/python script/data_ingestion/load_s3_to_duckdb.py --load-type full

# # Parameterized entity + load type
# script/venv/bin/python script/data_ingestion/load_s3_to_duckdb.py --load-type full --entity users orders
# script/venv/bin/python script/data_ingestion/load_s3_to_duckdb.py --load-type incremental --entity product_categories
