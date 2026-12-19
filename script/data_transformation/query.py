import argparse
import sys
from pathlib import Path
from typing import Sequence

import duckdb

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import get_duckdb_connection


def execute_query(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    max_rows: int = 50,
    output_format: str = "table",
) -> None:
    """Execute a SQL query or statement against DuckDB and print the result."""
    rel = con.sql(sql)
    if rel is None:
        print("[OK] Statement executed.")
        return

    if output_format == "json":
        print(rel.df().to_json(orient="records", indent=2, default_handler=str))
    elif output_format == "csv":
        print(rel.df().to_csv(index=False), end="")
    else:
        rel.show(max_rows=max_rows)


def run_interactive(
    con: duckdb.DuckDBPyConnection,
    max_rows: int = 50,
    output_format: str = "table",
) -> None:
    """Interactive SQL prompt for ad-hoc testing."""
    print("Connected to COLLECTION.duckdb. Enter SQL (or 'exit' / 'quit' to stop).")
    while True:
        try:
            sql = input("SQL> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            break

        if not sql:
            continue
        if sql.lower() in {"exit", "quit", "\\q"}:
            break

        try:
            execute_query(con, sql, max_rows=max_rows, output_format=output_format)
        except duckdb.Error as exc:
            print(f"[ERROR] {exc}")


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run SQL queries against warehouse/COLLECTION.duckdb to inspect and test database objects."
    )
    parser.add_argument(
        "query",
        nargs="?",
        help="SQL query string to execute. If omitted, reads from --file, stdin, or interactive prompt.",
    )
    parser.add_argument(
        "-f",
        "--file",
        type=Path,
        help="Path to a .sql file to execute.",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="Open DuckDB in read-write mode (default is read-only).",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=50,
        help="Maximum rows to display in table mode (default: 50).",
    )
    parser.add_argument(
        "--format",
        choices=["table", "csv", "json"],
        default="table",
        help="Output format (default: table).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    sql: str | None = args.query
    if args.file is not None:
        sql = args.file.read_text(encoding="utf-8")
    elif sql is None and not sys.stdin.isatty():
        piped = sys.stdin.read().strip()
        if piped:
            sql = piped

    con = get_duckdb_connection(read_only=not args.write)
    try:
        if sql is not None:
            execute_query(con, sql, max_rows=args.max_rows, output_format=args.format)
        else:
            run_interactive(con, max_rows=args.max_rows, output_format=args.format)
    except duckdb.Error as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1
    finally:
        con.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
