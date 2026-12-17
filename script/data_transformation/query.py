import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import get_duckdb_connection, load_settings


def inspect_duckdb_objects() -> None:
    cfg = load_settings()
    con = get_duckdb_connection(read_only=False)

    try:
        con.execute("""
            DROP SCHEMA IF EXISTS GOLD CASCADE;
        """)
        print("[OK] Schema dropped.")
    finally:
        con.close()


if __name__ == "__main__":
    inspect_duckdb_objects()