"""Hyperliquid's settled hourly funding, read into the store's columns. No network here: a parsed JSON body in, a frame out.

MEASURED 2026-12-20 on `POST https://api.hyperliquid.xyz/info {"type": "fundingHistory", "coin", "startTime", "endTime"}`,
unauthenticated, from the production host:

- Every answer was HTTP 200, a JSON list of `{coin, fundingRate, premium, time}`, oldest first, the
  rate and premium decimal strings, `time` in **milliseconds**.
- At most **500 rows** an answer (BTC from 2025-11-01 with no `endTime`: 500 rows, 2025-11-01 00:00
  to 2025-11-21 19:00).
- One row an hour, every hour: `time` is the settlement, **0 to 185 ms after the hour** over those
  500 rows, and the hours step by exactly one.
- `startTime` and `endTime` are both inclusive: the day 2025-12-01 asked as 00:00:00.000 to
  23:59:59.999 answers its 24 settlements, 00:00 to 23:00.
- The xyz markets are asked as the venue's coin, `xyz:GOLD`: 24 rows for 2026-12-01. A day before a
  market's listing answers `[]` (`xyz:GOLD` on 2025-12-01, listed 2025-12-22).
- The rate is per hour, the interval the venue settles at.

A row is the hour ending at `ts`: the settlement's hour, its milliseconds after the hour dropped, the
convention Derive's funding is stored by. The premium is not kept: the store's funding columns have
none.
"""

from datetime import UTC, date, datetime, timedelta

import polars as pl

from . import _instruments, _sources

VENUE = _instruments.HYPERLIQUID_API
FUNDING = _sources.FUNDING
HOUR = timedelta(hours=1)


class Unparsed(Exception):
    """An answer that is not the list of settlements the method returns."""


def ms(value) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=int(value))


def month_bounds(month: date) -> tuple[datetime, datetime]:
    """`[lo, hi)`: the month's first instant and the next month's."""
    lo = datetime(month.year, month.month, 1, tzinfo=UTC)
    nxt = (lo + timedelta(days=32)).replace(day=1)
    return lo, nxt


def hour_of(value) -> datetime:
    """A settlement's hour: its `time` with the milliseconds after the hour dropped."""
    at = ms(value)
    return at.replace(minute=0, second=0, microsecond=0)


def funding(rows: list, ticker: str, symbol: str, month: date) -> pl.DataFrame:
    """The settlements whose hour falls in one UTC month, one row per hour, oldest first.

    A row for another coin, or two settlements in one hour, is refused: the method answers one coin,
    one row an hour (MEASURED above), and anything else is not that answer.
    """
    if not isinstance(rows, list):
        raise Unparsed(f"fundingHistory answered {type(rows).__name__}, not a list")
    lo, hi = month_bounds(month)
    out: dict[datetime, float] = {}
    for row in rows:
        try:
            coin, rate, at = row["coin"], float(row["fundingRate"]), hour_of(row["time"])
        except (KeyError, TypeError, ValueError) as e:
            raise Unparsed(f"fundingHistory row {row!r}: {e}") from None
        if coin != symbol:
            raise Unparsed(f"fundingHistory for {symbol} answered a row of {coin}")
        if not lo <= at < hi:
            continue
        if at in out:
            raise Unparsed(f"fundingHistory for {symbol} answered two settlements in the hour {at:%Y-%m-%d %H:%M}")
        out[at] = rate
    return pl.DataFrame(
        [{"venue": VENUE, "ticker": ticker, "symbol": symbol, "ts": at, "rate": rate, "interval_hours": 1} for at, rate in sorted(out.items())],
        schema=FUNDING,
    )
