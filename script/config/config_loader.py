from pathlib import Path
from typing import Any, Dict
import duckdb
import yaml

# Dynamically anchor all project paths relative to this file
CONFIG_DIR = Path(__file__).resolve().parent           # ~/project-callisto/script/config
SCRIPT_DIR = CONFIG_DIR.parent                         # ~/project-callisto/script
PROJECT_ROOT = SCRIPT_DIR.parent                       # ~/project-callisto
FILES_DIR = PROJECT_ROOT / "files"                     # ~/project-callisto/files
WAREHOUSE_DIR = PROJECT_ROOT / "warehouse"             # ~/project-callisto/warehouse
S3_JSON_PATH = PROJECT_ROOT / "s3_config.json"

def load_settings() -> Dict[str, Any]:
    """Loads settings.yaml dynamically."""
    settings_path = CONFIG_DIR / "settings.yaml"
    with open(settings_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def get_duckdb_connection(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """
    Returns a DuckDB connection to warehouse/COLLECTION.duckdb
    with SeaweedFS S3 (httpfs) and schemas pre-configured.
    """
    cfg = load_settings()
    WAREHOUSE_DIR.mkdir(exist_ok=True)
    db_path = WAREHOUSE_DIR / cfg["duckdb"]["db_filename"]

    con = duckdb.connect(str(db_path), read_only=read_only)

    s3_cfg = cfg["s3"]
    con.execute(f"""
        INSTALL httpfs;
        LOAD httpfs;
        SET s3_endpoint='{s3_cfg["endpoint_host"]}';
        SET s3_access_key_id='{s3_cfg["access_key"]}';
        SET s3_secret_access_key='{s3_cfg["secret_key"]}';
        SET s3_use_ssl={str(s3_cfg["use_ssl"]).lower()};
        SET s3_url_style='{s3_cfg["url_style"]}';
    """)

    if not read_only:
        for schema_name in cfg["duckdb"]["schemas"].values():
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name};")

    return con