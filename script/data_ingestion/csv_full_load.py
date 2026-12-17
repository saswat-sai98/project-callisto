import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import get_duckdb_connection, load_settings


cfg = load_settings()
bucket = cfg["s3"]["buckets"]["retail_raw"]
catalog = cfg["duckdb"]["catalog_name"]
raw_schema = cfg["duckdb"]["schemas"]["raw"]
table_list = ['orders','order_items','product_categories','product_reviews','products','users']

def full_load_csv() -> None:
    for i in table_list:
        s3_uri = f"s3://{bucket}/csv_uploads/{i}.csv"
        target_table = f"{catalog}.{raw_schema}.{i}"
        
        try:
            conn = get_duckdb_connection(read_only=False)
            conn.execute(f""" CREATE or REPLACE TABLE {target_table} as
                     select *, '{s3_uri}' as _source_file, current_timestamp as _ingested_at
                     from read_csv_auto('{s3_uri}')
                     """)
            print(f"✅ FULL Load {i}.csv into table {target_table} completed successfully!")
        except Exception as e:
            print(f"❌ Load failed with message: {e}")
        finally:
            conn.close()


if __name__ == "__main__":
    full_load_csv()
