"""
Out-of-Core Data Ingestion Pipeline (CSV -> Compressed Parquet -> DuckDB Views).

Why this architecture instead of loading raw CSVs into Pandas:
- MovieLens 25M `ratings.csv` is ~647 MB (~25M rows). Loading it directly into
  Pandas inflates RAM usage to several gigabytes and makes iterative EDA slow.
- DuckDB streams raw CSVs directly into ZSTD-compressed columnar Parquet files
  using bounded memory, enabling predicate/projection pushdown for all downstream
  SQL queries in Phase 0 through Phase 3.
- Virtual SQL views (`v_*`) inside `streaming.duckdb` decouple downstream SQL
  files from physical file paths while keeping storage single-sourced in Parquet.
"""

from __future__ import annotations

import argparse
import time
from dataclasses import dataclass
from pathlib import Path

import duckdb

# Resolve paths relative to repository root so the script is CWD-independent
PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PARQUET_DIR = PROJECT_ROOT / "data" / "processed" / "parquet"
DUCKDB_PATH = PROJECT_ROOT / "data" / "processed" / "streaming.duckdb"


@dataclass(frozen=True)
class DatasetSpec:
    """Metadata describing a raw CSV source, its Parquet target, and DuckDB view."""

    name: str
    csv_rel_path: str
    parquet_filename: str
    view_name: str
    columns: dict[str, str]


# Explicit schemas prevent DuckDB's type sniffer from mis-typing edge-case rows
# (e.g., numeric-looking user tags like '1984' or '007', or inconsistent date strings
# in Netflix `date_added` that are intentionally audited and parsed in SQL later).
DATASETS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        name="Netflix Titles",
        csv_rel_path="netflix_titles.csv",
        parquet_filename="netflix_titles.parquet",
        view_name="v_netflix",
        columns={
            "show_id": "VARCHAR",
            "type": "VARCHAR",
            "title": "VARCHAR",
            "director": "VARCHAR",
            "cast": "VARCHAR",
            "country": "VARCHAR",
            "date_added": "VARCHAR",
            "release_year": "INTEGER",
            "rating": "VARCHAR",
            "duration": "VARCHAR",
            "listed_in": "VARCHAR",
            "description": "VARCHAR",
        },
    ),
    DatasetSpec(
        name="MovieLens 25M Ratings",
        csv_rel_path="ml-25m/ratings.csv",
        parquet_filename="ml_ratings.parquet",
        view_name="v_ml_ratings",
        columns={
            "userId": "INTEGER",
            "movieId": "INTEGER",
            # Ratings use 0.5 increments (0.5..5.0), which are exact in IEEE-754 DOUBLE
            "rating": "DOUBLE",
            # UNIX epoch seconds stored as BIGINT to prevent 32-bit overflow
            "timestamp": "BIGINT",
        },
    ),
    DatasetSpec(
        name="MovieLens 25M Movies",
        csv_rel_path="ml-25m/movies.csv",
        parquet_filename="ml_movies.parquet",
        view_name="v_ml_movies",
        columns={
            "movieId": "INTEGER",
            "title": "VARCHAR",
            "genres": "VARCHAR",
        },
    ),
    DatasetSpec(
        name="MovieLens 25M Tags",
        csv_rel_path="ml-25m/tags.csv",
        parquet_filename="ml_tags.parquet",
        view_name="v_ml_tags",
        columns={
            "userId": "INTEGER",
            "movieId": "INTEGER",
            "tag": "VARCHAR",
            "timestamp": "BIGINT",
        },
    ),
)


def validate_raw_files(raw_dir: Path, specs: tuple[DatasetSpec, ...]) -> None:
    """Fail fast if any required Kaggle/GroupLens raw CSV is missing."""
    missing = [
        str(raw_dir / spec.csv_rel_path)
        for spec in specs
        if not (raw_dir / spec.csv_rel_path).is_file()
    ]
    if missing:
        missing_list = "\n  - ".join(missing)
        raise FileNotFoundError(
            "Missing required raw dataset files in data/raw/:\n"
            f"  - {missing_list}\n"
            "Download Netflix Titles (Kaggle) and MovieLens 25M (GroupLens) "
            "before running ingestion."
        )


def _format_duckdb_columns_map(columns: dict[str, str]) -> str:
    """Serialize a Python column-type mapping into a DuckDB SQL struct literal."""
    entries = ", ".join(f"'{col}': '{dtype}'" for col, dtype in columns.items())
    return "{" + entries + "}"


def _sql_escape_path(path: Path) -> str:
    """Return a POSIX path safe for single-quoted DuckDB SQL string literals."""
    return path.resolve().as_posix().replace("'", "''")


def convert_csv_to_parquet(
    con: duckdb.DuckDBPyConnection,
    spec: DatasetSpec,
    raw_dir: Path,
    parquet_dir: Path,
    force: bool = False,
) -> dict[str, float | int | str]:
    """Stream one raw CSV directly into a ZSTD-compressed Parquet file via DuckDB."""
    csv_path = raw_dir / spec.csv_rel_path
    parquet_path = parquet_dir / spec.parquet_filename

    start = time.perf_counter()

    if parquet_path.exists() and not force:
        status = "reused"
    else:
        columns_sql = _format_duckdb_columns_map(spec.columns)
        csv_sql_path = _sql_escape_path(csv_path)
        parquet_sql_path = _sql_escape_path(parquet_path)

        # ZSTD provides substantially better compression than Snappy on repetitive
        # text/ID columns while keeping analytical scan speeds fast in DuckDB.
        query = f"""
        COPY (
            SELECT *
            FROM read_csv(
                '{csv_sql_path}',
                header = true,
                delim = ',',
                quote = '"',
                escape = '"',
                columns = {columns_sql}
            )
        )
        TO '{parquet_sql_path}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
        """
        con.execute(query)
        status = "converted"

    elapsed = time.perf_counter() - start
    row_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{_sql_escape_path(parquet_path)}')"
    ).fetchone()[0]

    csv_mb = csv_path.stat().st_size / (1024 * 1024)
    parquet_mb = parquet_path.stat().st_size / (1024 * 1024)
    savings_pct = (1.0 - (parquet_mb / csv_mb)) * 100.0 if csv_mb > 0 else 0.0

    return {
        "dataset": spec.name,
        "view": spec.view_name,
        "status": status,
        "rows": int(row_count),
        "csv_mb": csv_mb,
        "parquet_mb": parquet_mb,
        "savings_pct": savings_pct,
        "elapsed_s": elapsed,
    }


def register_duckdb_views(
    con: duckdb.DuckDBPyConnection,
    specs: tuple[DatasetSpec, ...],
    parquet_dir: Path,
) -> None:
    """
    Create virtual SQL views over the Parquet layer inside streaming.duckdb.

    Using views instead of materialized DuckDB tables avoids duplicating ~200 MB
    of data on disk while keeping Parquet as the portable single source of truth.
    Absolute POSIX paths are embedded because `streaming.duckdb` is a local,
    gitignored artifact that may be queried from either repo root or `notebooks/`.
    """
    for spec in specs:
        parquet_path = parquet_dir / spec.parquet_filename
        parquet_sql_path = _sql_escape_path(parquet_path)
        con.execute(
            f"""
            CREATE OR REPLACE VIEW {spec.view_name} AS
            SELECT * FROM read_parquet('{parquet_sql_path}');
            """
        )


def run_ingestion(force: bool = False) -> None:
    """Execute end-to-end validation, Parquet conversion, and DuckDB view setup."""
    validate_raw_files(RAW_DIR, DATASETS)
    PARQUET_DIR.mkdir(parents=True, exist_ok=True)
    DUCKDB_PATH.parent.mkdir(parents=True, exist_ok=True)

    print(f"Initializing DuckDB database at: {DUCKDB_PATH}")
    con = duckdb.connect(str(DUCKDB_PATH))

    try:
        # Cap threads/memory automatically via DuckDB defaults; print summary per file
        results: list[dict[str, float | int | str]] = []
        total_start = time.perf_counter()

        for spec in DATASETS:
            print(f"Processing {spec.name} ({spec.csv_rel_path})...")
            metrics = convert_csv_to_parquet(
                con=con,
                spec=spec,
                raw_dir=RAW_DIR,
                parquet_dir=PARQUET_DIR,
                force=force,
            )
            results.append(metrics)

        register_duckdb_views(con=con, specs=DATASETS, parquet_dir=PARQUET_DIR)

        # Verify views are queryable directly from DuckDB catalog
        views = [
            row[0]
            for row in con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_type = 'VIEW' ORDER BY table_name"
            ).fetchall()
        ]
        total_elapsed = time.perf_counter() - total_start

        print("\nIngestion Summary")
        print("-" * 92)
        print(
            f"{'Dataset':<24} {'View':<14} {'Status':<10} {'Rows':>12} "
            f"{'CSV MB':>9} {'Parq MB':>9} {'Saved':>7} {'Time':>6}"
        )
        print("-" * 92)
        for r in results:
            print(
                f"{r['dataset']:<24} {r['view']:<14} {r['status']:<10} "
                f"{r['rows']:>12,} {r['csv_mb']:>9.2f} {r['parquet_mb']:>9.2f} "
                f"{r['savings_pct']:>6.1f}% {r['elapsed_s']:>5.1f}s"
            )
        print("-" * 92)
        print(f"Registered DuckDB views: {', '.join(views)}")
        print(f"Total elapsed time: {total_elapsed:.2f}s")
    finally:
        con.close()


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for optional forced Parquet regeneration."""
    parser = argparse.ArgumentParser(
        description="Convert raw Netflix & MovieLens 25M CSVs to Parquet and register DuckDB views."
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Rebuild Parquet files even if they already exist in data/processed/parquet/.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_ingestion(force=args.force)
