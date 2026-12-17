import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import get_duckdb_connection, load_settings

def ingest_orders_from_s3() -> None:
    cfg = load_settings()
    bucket = cfg["s3"]["buckets"]["raw_landing"]
    catalog = cfg["duckdb"]["catalog_name"]
    raw_schema = cfg["duckdb"]["schemas"]["raw"]

    s3_uri = f"s3://{bucket}/csv_uploads/orders_sample.csv"
    target_table = f"{catalog}.{raw_schema}.orders"

    con = get_duckdb_connection(read_only=False)

    con.execute(f"""
        CREATE OR REPLACE TABLE {target_table} AS
        SELECT 
            *,
            '{s3_uri}' AS _source_file,
            current_timestamp AS _ingested_at
        FROM read_csv_auto('{s3_uri}');
    """)

    print(f"[OK] Loaded {s3_uri} into {target_table}")
    con.sql(f"SELECT * FROM {target_table}").show()
    con.close()

if __name__ == "__main__":
    ingest_orders_from_s3()