"""The archive's own catalog, under `crypto/_catalog/`, and `crypto/views.sql`.

    exports    one row per run: when, full or not, days ingested, partitions written and removed, format
    ingested   each manifest day the last completed run exported, with its fingerprint
    coverage   one row per dataset, venue, key and day the manifest records, with its status
    datasets   one row per table: its primary key, partitioning, sort and each column's unit

**Written after every data file of a run, `exports` last.** A run that stops
before them leaves `ingested` as it was, so the next run sees the same days as
changed and rewrites the same partitions: the repair is the next run.
"""

import os
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from ..reference import _manifest
from . import _tables

# What says a manifest day changed: a refetch, a new status, other rows.
FINGERPRINT = ["status", "sha256", "rows", "fetched_at_recv"]
INGESTED = {c: _manifest.SCHEMA[c] for c in [*_manifest.KEY, *FINGERPRINT]}
EXPORTS = {
    "at": pl.Datetime("us", "UTC"),
    "full": pl.Boolean,
    "days_ingested": pl.Int64,
    "partitions_written": pl.Int64,
    "partitions_removed": pl.Int64,
    "format": pl.Int64,
}
COVERAGE = {"dataset": pl.String, "venue": pl.String, "key": pl.String, "date": pl.Date, "status": pl.String}


def folder(root: Path) -> Path:
    return root / "crypto" / "_catalog"


def _read(path: Path, schema: dict) -> pl.DataFrame:
    if not path.is_file():
        return pl.DataFrame(schema=schema)
    return pl.read_parquet(path).select(list(schema)).cast(schema)


def read_ingested(root: Path) -> pl.DataFrame:
    return _read(folder(root) / "ingested.parquet", INGESTED)


def read_exports(root: Path) -> pl.DataFrame:
    return _read(folder(root) / "exports.parquet", EXPORTS)


def read_coverage(root: Path) -> pl.DataFrame:
    return _read(folder(root) / "coverage.parquet", COVERAGE)


def temp(path: Path) -> Path:
    """The temporary name a file is written under: in its own folder, so the rename stays local."""
    return path.with_name(f"{path.name}.tmp-{os.getpid()}")


def write_parquet(frame: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp(path)
    frame.write_parquet(tmp, compression="zstd", row_group_size=1_000_000, statistics=True)
    os.replace(tmp, path)


def write_text(text: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp(path)
    tmp.write_text(text)
    os.replace(tmp, path)


def coverage(manifest: pl.DataFrame) -> pl.DataFrame:
    """Every day the manifest records, under its table's name, with its status; a day never fetched has no row."""
    names = {t.kind: t.name for t in _tables.TABLES}
    return (
        manifest.select(
            pl.col("kind").replace_strict(names, return_dtype=pl.String).alias("dataset"),
            "venue",
            pl.col("ticker").alias("key"),
            "date",
            "status",
        )
        .cast(COVERAGE)
        .sort("dataset", "venue", "key", "date")
    )


def datasets() -> pl.DataFrame:
    """One row per table, from its declaration: what a reader needs to query it."""
    return pl.DataFrame(
        [
            {
                "table": t.name,
                "primary_key": list(t.key),
                "partitioning": t.pattern,
                "grain": t.grain,
                "sort": list(t.sort),
                "columns": [{"name": c, "dtype": str(d), "unit": t.unit(c)} for c, d in t.columns.items()],
                "format": _tables.FORMAT,
            }
            for t in _tables.TABLES
        ]
    )


def views(present: list[_tables.Table]) -> str:
    """One view per table that holds files, over them with hive partitioning; paths relative to the root."""
    lines = [
        "-- The crypto archive, one view per table. Run from the archive root:",
        "--   duckdb -c \".read crypto/views.sql\"",
        f"-- Written by galata-history export, format {_tables.FORMAT}. Units: crypto/_catalog/datasets.parquet.",
    ]
    for t in present:
        lines.append(
            f"CREATE OR REPLACE VIEW {t.name} AS SELECT * FROM "
            f"read_parquet('crypto/{t.name}/{t.glob}', hive_partitioning = true);"
        )
    return "\n".join(lines) + "\n"


def write(
    root: Path,
    manifest: pl.DataFrame,
    present: list[_tables.Table],
    *,
    full: bool,
    days: int,
    written: int,
    removed: int,
) -> None:
    """The catalog, after every data file: coverage, datasets, views, then ingested, then the run's row."""
    write_parquet(coverage(manifest), folder(root) / "coverage.parquet")
    write_parquet(datasets(), folder(root) / "datasets.parquet")
    write_text(views(present), root / "crypto" / "views.sql")
    write_parquet(manifest.select(list(INGESTED)).cast(INGESTED), folder(root) / "ingested.parquet")
    run = pl.DataFrame(
        [
            {
                "at": datetime.now(UTC),
                "full": full,
                "days_ingested": days,
                "partitions_written": written,
                "partitions_removed": removed,
                "format": _tables.FORMAT,
            }
        ],
        schema=EXPORTS,
    )
    write_parquet(pl.concat([read_exports(root), run]), folder(root) / "exports.parquet")
