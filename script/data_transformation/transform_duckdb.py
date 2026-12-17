import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import get_duckdb_connection, load_settings


def inspect_duckdb_objects() -> None:
    cfg = load_settings()
    con = get_duckdb_connection(read_only=True)

    # 1. List all catalogs & schemas
    print("=== SCHEMAS ===")
    con.sql("""
        SELECT database_name, schema_name
        FROM duckdb_schemas()
        WHERE internal = false
        ORDER BY database_name, schema_name
    """).show()

    # 2. List all tables & views across every catalog and schema
    print("=== TABLES & VIEWS ===")
    con.sql("""
        SELECT
            database_name AS catalog,
            schema_name AS schema,
            table_name AS object_name,
            'TABLE' AS object_type,
            estimated_size AS approx_rows,
            column_count
        FROM duckdb_tables()
        WHERE internal = false
        UNION ALL
        SELECT
            database_name AS catalog,
            schema_name AS schema,
            view_name AS object_name,
            'VIEW' AS object_type,
            NULL AS approx_rows,
            column_count
        FROM duckdb_views()
        WHERE internal = false
        ORDER BY catalog, schema, object_type, object_name
    """).show()

    # 3. Optional: List user-defined macros / functions
    print("=== MACROS / FUNCTIONS ===")
    con.sql("""
        SELECT database_name, schema_name, function_name, function_type
        FROM duckdb_functions()
        WHERE internal = false
        ORDER BY database_name, schema_name, function_name
    """).show()

    con.close()


if __name__ == "__main__":
    inspect_duckdb_objects()