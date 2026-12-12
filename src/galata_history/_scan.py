"""What every reader shares: the day a time falls in, and the engine a frame is returned in."""

from datetime import UTC, date, datetime, timedelta

import duckdb
import polars as pl

from ._errors import Refused

ENGINES = ("polars", "duckdb")
UTC_US = pl.Datetime("us", "UTC")


def _day(micros: int) -> date:
    return (datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=micros)).date()


def finish(lf: pl.LazyFrame, engine: str):
    """The same rows, as a polars LazyFrame or a DuckDB relation."""
    if engine == "polars":
        return lf
    if engine == "duckdb":
        con = duckdb.connect()
        # TIMESTAMPTZ renders in the session's zone; the store's clock is UTC.
        con.execute("SET TimeZone = 'UTC'")
        return con.from_arrow(lf.collect().to_arrow())
    raise Refused(f"engine={engine!r} is not one of {', '.join(ENGINES)}")
