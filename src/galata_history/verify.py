"""`galata-history verify`: the archive against the store it was exported from.

For each table it compares

- the days the store holds (`ok` or `partial`) with the days `coverage` lists;
- the rows DuckDB reads through `crypto/views.sql` with the rows the store's manifest records;
- each row's `year` and `month` partition columns with its `ts`, read in UTC;

then prints the last export runs. It reads and never writes. Exit code 1 is a
mismatch; where only `covered` differs from `days`, the store changed after
the last export, and an export is due.
"""

import argparse
import os
import sys
from pathlib import Path

import duckdb
import polars as pl

from ._errors import Refused
from .archive import _catalog, _root, _tables
from .reference import _manifest
from .reference import _root as store_root


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="galata-history verify", description="Check the crypto archive against the reference store's manifest.")
    p.add_argument("--to", help="the archive root, when it was written to another folder than the data folder")
    return p


def check(root: Path, store: Path, say=print) -> bool:
    """True when every table agrees with the store; each table's line is said either way."""
    crypto = root / "crypto"
    views = crypto / "views.sql"
    for need in (views, store / _manifest.NAME, _catalog.folder(root) / "coverage.parquet"):
        if not need.is_file():
            raise Refused(f"{need} is missing: fetch, then run galata-history export, before verifying")

    manifest = _manifest.read(store).filter(pl.col("status").is_in(_manifest.HELD))
    coverage = _catalog.read_coverage(root).filter(pl.col("status").is_in(_manifest.HELD))
    store_days = dict(manifest.group_by("kind").len().iter_rows())
    # A day whose manifest row states no row count (none today) leaves the count unknown, not zero.
    store_rows = {
        kind: (None if unknown else rows)
        for kind, rows, unknown in manifest.group_by("kind").agg(pl.col("rows").sum(), pl.col("rows").is_null().any().alias("unknown")).iter_rows()
    }
    covered = dict(coverage.group_by("dataset").len().iter_rows())

    here = Path.cwd()
    os.chdir(root)  # the views' paths are relative to the archive root
    ok = True
    try:
        con = duckdb.connect()
        # The partitions are UTC months: year(ts) and month(ts) must not be read on the machine's clock.
        con.execute("SET TimeZone = 'UTC'")
        con.execute(views.read_text())
        names = {r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()}
        say(f"{'table':<14} {'days':>7} {'covered':>8} {'rows':>14} {'store rows':>14} {'year/month':>11}  result")
        for table in _tables.TABLES:
            if table is _tables.GAPS:
                continue
            days, want, cov = store_days.get(table.kind, 0), store_rows.get(table.kind), covered.get(table.name, 0)
            if table.name not in names:
                if days or cov:
                    say(f"{table.name:<14} {days:>7} {cov:>8} {'no view':>14} {('?' if want is None else f'{want:,}'):>14} {'':>11}  MISSING")
                    ok = False
                continue
            rows = con.execute(f"SELECT count(*) FROM {table.name}").fetchone()[0]
            columns = {r[0] for r in con.execute(f"DESCRIBE {table.name}").fetchall()}
            off = 0
            stamp = next((c for c in table.stamps if c in columns), None)
            if stamp and "year" in columns:
                differs = f"year != year({stamp})" + (f" OR month != month({stamp})" if "month" in columns else "")
                off = con.execute(f"SELECT count(*) FROM {table.name} WHERE {differs}").fetchone()[0]
            good = (want is None or rows == want) and cov == days and off == 0
            ok &= good
            say(
                f"{table.name:<14} {days:>7} {cov:>8} {rows:>14,} {('?' if want is None else f'{want:,}'):>14} "
                f"{('ok' if off == 0 else f'{off} off'):>11}  {'ok' if good else 'MISMATCH'}"
            )
        if _tables.GAPS.name in names:
            rows = con.execute(f"SELECT count(*) FROM {_tables.GAPS.name}").fetchone()[0]
            say(f"{_tables.GAPS.name:<14} {'':>7} {'':>8} {rows:>14,} {'':>14} {'':>11}  reads")
    finally:
        os.chdir(here)
    exports = _catalog.read_exports(root)
    if exports.height:
        say("\nlast exports:")
        for run in exports.tail(3).iter_rows(named=True):
            say(
                f"  {run['at']:%Y-%m-%d %H:%M:%S}Z  {'full' if run['full'] else 'incremental'}  {run['days_ingested']} day(s) changed, "
                f"{run['partitions_written']} written, {run['partitions_removed']} removed, format {run['format']}"
            )
    if not ok:
        say("\nMISMATCH. Where 'covered' differs from 'days', the store changed after the last export: an export is due (galata-history export), then verify again.")
    return ok


def run(argv: list[str] | None = None, say=print) -> int:
    args = _parser().parse_args(sys.argv[1:] if argv is None else argv)
    return 0 if check(_root.root(args.to), store_root.root(), say) else 1
