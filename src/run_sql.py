"""
Lightweight DuckDB SQL Runner for Standalone Analytical Queries.

Why keep SQL in standalone `.sql` files and run them via this helper:
- Keeps complex analytical SQL clean, version-controllable, and easy to review
  during code reviews or technical interviews (no giant SQL strings buried in
  notebook cells).
- Connects to `streaming.duckdb` in `read_only=True` mode by default so multiple
  scripts or Jupyter notebooks can query the Parquet-backed views concurrently
  without file-lock conflicts.
- Supports both single-statement queries (Cases 1 & 2) and multi-statement audit
  scripts annotated with `-- @section: <Title>` comments.
"""

from __future__ import annotations

import argparse
import re
import time
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "processed" / "streaming.duckdb"
SECTION_PATTERN = re.compile(r"^\s*--\s*@section:\s*(.+?)\s*$", re.IGNORECASE | re.MULTILINE)


@dataclass(frozen=True)
class SQLStatement:
    """One executable SQL statement and its optional human-readable section label."""

    title: str
    sql: str


def split_sql_statements(raw_sql: str) -> list[SQLStatement]:
    """
    Split a SQL script on top-level semicolons while ignoring string literals
    and comments (`-- ...` and `/* ... */`).

    Preserves `-- @section: <Title>` headers attached to each statement so
    multi-query audit files print structured, readable tables.
    """
    chunks: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(raw_sql)
    in_single_quote = False
    in_double_quote = False
    in_line_comment = False
    in_block_comment = False

    while i < n:
        ch = raw_sql[i]
        nxt = raw_sql[i + 1] if i + 1 < n else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue

        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                in_block_comment = False
                i += 2
            else:
                i += 1
            continue

        if in_single_quote:
            buf.append(ch)
            if ch == "'" and nxt == "'":
                # Escaped single quote inside SQL string literal
                buf.append(nxt)
                i += 2
            elif ch == "'":
                in_single_quote = False
                i += 1
            else:
                i += 1
            continue

        if in_double_quote:
            buf.append(ch)
            if ch == '"' and nxt == '"':
                buf.append(nxt)
                i += 2
            elif ch == '"':
                in_double_quote = False
                i += 1
            else:
                i += 1
            continue

        # Detect entry into comments or quoted tokens
        if ch == "-" and nxt == "-":
            buf.append(ch)
            buf.append(nxt)
            in_line_comment = True
            i += 2
        elif ch == "/" and nxt == "*":
            buf.append(ch)
            buf.append(nxt)
            in_block_comment = True
            i += 2
        elif ch == "'":
            buf.append(ch)
            in_single_quote = True
            i += 1
        elif ch == '"':
            buf.append(ch)
            in_double_quote = True
            i += 1
        elif ch == ";":
            chunks.append("".join(buf))
            buf = []
            i += 1
        else:
            buf.append(ch)
            i += 1

    if buf:
        chunks.append("".join(buf))

    statements: list[SQLStatement] = []
    for idx, chunk in enumerate(chunks, start=1):
        # Skip trailing chunks that contain only whitespace or comments
        non_comment_lines = [
            line
            for line in chunk.splitlines()
            if line.strip() and not line.strip().startswith("--")
        ]
        if not non_comment_lines:
            continue

        matches = SECTION_PATTERN.findall(chunk)
        title = matches[-1] if matches else f"Query {idx}"
        statements.append(SQLStatement(title=title, sql=chunk.strip()))

    return statements


def execute_sql_file(
    sql_path: Path | str,
    db_path: Path | str = DEFAULT_DB_PATH,
    read_only: bool = True,
) -> list[tuple[str, pd.DataFrame, float]]:
    """
    Execute all statements in `sql_path` against DuckDB and return compact
    `(section_title, DataFrame, elapsed_seconds)` tuples.

    Note: Downstream SQL files are expected to aggregate heavy tables inside
    DuckDB so returned DataFrames stay small and memory-safe.
    """
    sql_file = Path(sql_path)
    if not sql_file.is_file():
        raise FileNotFoundError(f"SQL file not found: {sql_file}")

    db_file = Path(db_path)
    if not db_file.is_file():
        raise FileNotFoundError(
            f"DuckDB database not found at {db_file}. Run `python src/ingest.py` first."
        )

    statements = split_sql_statements(sql_file.read_text(encoding="utf-8"))
    if not statements:
        raise ValueError(f"No executable SQL statements found in {sql_file}")

    con = duckdb.connect(str(db_file), read_only=read_only)
    results: list[tuple[str, pd.DataFrame, float]] = []

    try:
        for stmt in statements:
            t0 = time.perf_counter()
            rel = con.execute(stmt.sql)
            # Only fetch results when the statement produces a result set (e.g., SELECT)
            df = rel.df() if rel.description is not None else pd.DataFrame()
            elapsed = time.perf_counter() - t0
            results.append((stmt.title, df, elapsed))
    finally:
        con.close()

    return results


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for executing a `.sql` file from the terminal."""
    parser = argparse.ArgumentParser(
        description="Execute a standalone SQL file against DuckDB and print results."
    )
    parser.add_argument(
        "sql_file",
        type=Path,
        help="Path to the .sql file to run (e.g., sql/00_data_quality_audit.sql).",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB_PATH,
        help="Path to the DuckDB database (default: data/processed/streaming.duckdb).",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=50,
        help="Maximum rows to display per query result in stdout (default: 50).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    total_start = time.perf_counter()
    results = execute_sql_file(sql_path=args.sql_file, db_path=args.db, read_only=True)
    total_elapsed = time.perf_counter() - total_start

    # Ensure Pandas prints full columns cleanly without wrapping mid-table
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 140)
    pd.set_option("display.max_colwidth", 80)

    print(f"Executed: {args.sql_file} against {args.db}")
    for title, df, elapsed in results:
        print("\n" + "=" * 96)
        print(f"{title}  ({len(df):,} rows | {elapsed:.2f}s)")
        print("=" * 96)
        if df.empty:
            print("(No rows returned)")
        else:
            display_df = df.head(args.max_rows)
            print(display_df.to_string(index=False))
            if len(df) > args.max_rows:
                print(f"... truncated to first {args.max_rows} of {len(df):,} rows")

    print("\n" + "-" * 96)
    print(f"Total queries: {len(results)} | Total elapsed: {total_elapsed:.2f}s")


if __name__ == "__main__":
    main()
