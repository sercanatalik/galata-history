"""`galata-history export`: the reference store's history into the crypto archive.

    galata-history export [--to <root>] [--full] [--dry-run]

Reads the store's manifest and day files, and nothing else; writes only under
`<root>/crypto/`. **A pure function from (manifest, day files) to partitions**,
so a `--full` run and an incremental one share one path:

    1. the days whose manifest fingerprint changed since the last run, and the
       days gone from the manifest, give the partitions touched (`--full`: all);
    2. each touched partition is built from **every** held day in it, checked
       for one row per primary key, written under a temporary name and renamed
       into place; a partition left with no held day is removed;
    3. the catalog last (`_catalog.write`), so a run that stops is repaired by
       the next.
"""

import argparse
import sys
from dataclasses import dataclass, field
from pathlib import Path

import polars as pl

from .._errors import Refused
from ..reference import _instruments, _manifest
from ..reference import _root as store_root
from . import _catalog, _root, _tables

HELD = _manifest.HELD


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="galata-history export",
        description="Export the reference store's history into the crypto archive under a research share.",
    )
    p.add_argument("--to", help="write the archive under another folder than the data folder")
    p.add_argument("--full", action="store_true", help="rebuild every partition, as if nothing had been exported")
    p.add_argument("--dry-run", action="store_true", help="list the partitions to write and remove, and write nothing")
    return p


@dataclass
class Plan:
    """What a run would do: each partition to write with its sources, and each to remove."""

    # The manifest as read once: what was planned from is what the catalog records.
    manifest: pl.DataFrame
    write: dict[tuple[str, str], list[tuple]] = field(default_factory=dict)
    remove: set[tuple[str, str]] = field(default_factory=set)
    days: int = 0


def _fingerprinted(frame: pl.DataFrame) -> pl.DataFrame:
    # One string per row, nulls spelled out, so an anti-join matches a null as a null.
    return frame.with_columns(
        pl.concat_str([pl.col(c).cast(pl.String).fill_null("∅") for c in _catalog.FINGERPRINT], separator="|").alias(
            "_fp"
        )
    )


def _touched(rows: pl.DataFrame) -> set[tuple[str, str]]:
    """The partitions these manifest days fall in: their table's, and Hyperliquid's candle days also the gaps'."""
    out = set()
    for kind, venue, day in rows.select("kind", "venue", "date").unique().iter_rows():
        table = _tables.BY_KIND[kind]
        out.add((table.name, table.partition(day)))
        if venue == _instruments.HYPERLIQUID and kind == "candles":
            out.add((_tables.GAPS.name, _tables.GAPS.partition(day)))
    return out


def _sources(manifest: pl.DataFrame, table: _tables.Table, partition: str) -> list[tuple]:
    """Every held day in one partition: (venue, ticker, date), or (venue, date) for the gaps."""
    if table is _tables.GAPS:
        held = manifest.filter(
            (pl.col("kind") == "candles")
            & (pl.col("venue") == _instruments.HYPERLIQUID)
            & pl.col("status").is_in(HELD)
        )
        days = sorted(set(held.select("venue", "date").iter_rows()))
        return [(v, d) for v, d in days if table.partition(d) == partition]
    held = manifest.filter((pl.col("kind") == table.kind) & pl.col("status").is_in(HELD))
    return sorted((v, t, d) for v, t, d in held.select("venue", "ticker", "date").iter_rows() if table.partition(d) == partition)


def _existing(crypto: Path) -> set[tuple[str, str]]:
    out = set()
    for table in _tables.TABLES:
        base = crypto / table.name
        out |= {(table.name, str(p.relative_to(base))) for p in base.glob(table.glob)}
    return out


def plan(store: Path, root: Path, *, full: bool) -> Plan:
    manifest = _manifest.read(store)
    unknown = sorted(set(manifest["kind"].unique()) - set(_tables.BY_KIND))
    if unknown:
        raise Refused(f"the store holds {', '.join(unknown)}, which the archive has no table for")
    ingested = pl.DataFrame(schema=_catalog.INGESTED) if full else _catalog.read_ingested(root)
    changed = _fingerprinted(manifest).join(_fingerprinted(ingested), on=[*_manifest.KEY, "_fp"], how="anti")
    gone = ingested.join(manifest, on=_manifest.KEY, how="anti")
    touched = _touched(pl.concat([changed.select(gone.columns), gone]))
    out = Plan(manifest=manifest, days=changed.height)
    for name, partition in sorted(touched):
        sources = _sources(manifest, _tables.BY_NAME[name], partition)
        if sources:
            out.write[(name, partition)] = sources
        elif (root / "crypto" / name / partition).is_file():
            out.remove.add((name, partition))
    if full:
        out.remove |= _existing(root / "crypto") - set(out.write)
    return out


def _conform(frame: pl.DataFrame, table: _tables.Table, venue: str) -> pl.DataFrame:
    """A store frame as the table's: renamed, with ccy, every column in its type and order, absent ones null."""
    frame = frame.rename({c: n for c, n in (("ticker", "key"), ("symbol", "venue_symbol")) if c in frame.columns})
    frame = frame.with_columns(pl.lit(_tables.CCY[venue]).alias("ccy"), pl.lit(venue).alias("venue"))
    if table is _tables.GAPS and "venue_symbol" not in frame.columns:
        # A gap names a ticker, or none for every ticker; its symbol is the venue's listing of it.
        symbols = {t: i.symbol for (v, t), i in _instruments.INSTRUMENTS.items() if v == venue}
        frame = frame.with_columns(pl.col("key").replace_strict(symbols, default=None, return_dtype=pl.String).alias("venue_symbol"))
    return frame.select(
        [pl.col(c).cast(t) if c in frame.columns else pl.lit(None, dtype=t).alias(c) for c, t in table.columns.items()]
    )


def build(store: Path, table: _tables.Table, sources: list[tuple]) -> pl.DataFrame:
    """One partition, from every held day in it: the store's rows and nothing else, sorted."""
    frames = []
    for source in sources:
        if table is _tables.GAPS:
            venue, day = source
            path = _manifest.gaps_path(store, venue, day)
            if not path.is_file():
                continue  # a day with no gap file states no gaps
        else:
            venue, ticker, day = source
            path = _manifest.day_path(store, table.kind, venue, ticker, day)
            if not path.is_file():
                raise Refused(f"the store's manifest holds {table.kind} {venue} {ticker} {day}, and {path} is missing")
        frames.append(_conform(pl.read_parquet(path), table, venue))
    if not frames:
        return pl.DataFrame(schema=table.columns)
    return pl.concat(frames, how="vertical").sort(list(table.sort), nulls_last=False)


def check_unique(frame: pl.DataFrame, table: _tables.Table, partition: str) -> None:
    """One row per primary key, or the run stops before this partition is replaced. A null key is a value."""
    twice = frame.group_by(list(table.key)).len().filter(pl.col("len") > 1)
    if twice.height:
        first = twice.sort(list(table.key)).head(3).drop("len").to_dicts()
        raise Refused(
            f"crypto/{table.name}/{partition}: {twice.height} primary key(s) {list(table.key)} appear more than once, "
            f"first {first}; this partition was not replaced and no catalog was written"
        )


def _remove(crypto: Path, name: str, partition: str) -> None:
    path = crypto / name / partition
    path.unlink(missing_ok=True)
    # Its folders too, once empty, up to and including the table's: no held day, no folder.
    folder = path.parent
    while folder != crypto and folder.is_dir() and not any(folder.iterdir()):
        folder.rmdir()
        folder = folder.parent


def _clear_temps(crypto: Path) -> None:
    for stray in crypto.rglob("*.tmp-*"):
        stray.unlink(missing_ok=True)


def _rows(store: Path, manifest: pl.DataFrame, table: _tables.Table, sources: list[tuple]) -> int:
    if table is _tables.GAPS:
        return sum(
            pl.read_parquet(p).height for v, d in sources if (p := _manifest.gaps_path(store, v, d)).is_file()
        )
    rows = {(v, t, d): r for v, t, d, r in manifest.filter(pl.col("kind") == table.kind).select("venue", "ticker", "date", "rows").iter_rows()}
    return sum(rows.get(s) or 0 for s in sources)


def run(argv: list[str] | None = None, say=print) -> int:
    args = _parser().parse_args(sys.argv[1:] if argv is None else argv)
    root = _root.root(args.to)
    store, source = store_root.resolve()
    if not store.is_dir():
        raise Refused(f"the reference store {store} does not exist (from {source}); nothing was written")
    if (root / "crypto").resolve().is_relative_to(store.resolve()):
        raise Refused(f"the archive root {root} is inside the reference store {store}; the export never writes to the store")
    crypto = root / "crypto"

    if not args.full:
        exports = _catalog.read_exports(root)
        if exports.height and exports["format"][-1] != _tables.FORMAT:
            raise Refused(
                f"the archive under {root} is format {exports['format'][-1]} and this export writes format "
                f"{_tables.FORMAT}: rebuild it with --full"
            )

    work = plan(store, root, full=args.full)
    if args.dry_run:
        manifest = work.manifest
        for (name, partition), sources in sorted(work.write.items()):
            table = _tables.BY_NAME[name]
            days = {s[-1] for s in sources}
            say(f"write  crypto/{name}/{partition}  {len(days)} day(s)  {_rows(store, manifest, table, sources):,} rows")
        for name, partition in sorted(work.remove):
            say(f"remove crypto/{name}/{partition}")
        say(f"{len(work.write)} partition(s) to write, {len(work.remove)} to remove, {work.days} day(s) changed; nothing written")
        return 0

    _clear_temps(crypto)
    written = 0
    for (name, partition), sources in sorted(work.write.items()):
        table = _tables.BY_NAME[name]
        frame = build(store, table, sources)
        check_unique(frame, table, partition)
        _catalog.write_parquet(frame, crypto / name / partition)
        written += 1
    for name, partition in sorted(work.remove):
        _remove(crypto, name, partition)

    present = [t for t in _tables.TABLES if any((crypto / t.name).glob(t.glob))]
    _catalog.write(
        root, work.manifest, present, full=args.full, days=work.days, written=written, removed=len(work.remove)
    )
    say(
        f"exported into {crypto}: {work.days} day(s) changed, {written} partition(s) written, "
        f"{len(work.remove)} removed{' (full)' if args.full else ''}"
    )
    return 0


def main() -> None:
    try:
        sys.exit(run())
    except Refused as e:
        print(f"galata-history export: {e}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
