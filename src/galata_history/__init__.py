"""galata-history: venues' published history, held on this machine and read as polars or DuckDB.

    import galata_history as gh

    gh.candles(["BTC"], start, end, venues=["binance-um"])   # 1m bars, known at close_ts
    gh.trades(["BTC"], start, end)                           # signed trades
    gh.coverage()                                            # which days each series holds

Importing this package never opens a socket and never writes: the readers
read the reference store under the data folder (`GALATA_HISTORY_DATA`, else
`~/marketdata`). Fetching, exporting, verifying and backing up are the
`galata-history` command's, each started by a person.
"""

from . import reference
from ._errors import Refused
from .reference import (
    INSTRUMENTS,
    KINDS,
    VENUES,
    book,
    candles,
    coverage,
    daily,
    depth,
    events,
    funding,
    funding_hours,
    gaps,
    index,
    instruments,
    liquidations,
    option_trades,
    premium,
    settlements,
    trades,
)

__all__ = [
    "INSTRUMENTS",
    "KINDS",
    "VENUES",
    "Refused",
    "book",
    "candles",
    "coverage",
    "daily",
    "depth",
    "events",
    "funding",
    "funding_hours",
    "gaps",
    "index",
    "instruments",
    "liquidations",
    "option_trades",
    "premium",
    "reference",
    "settlements",
    "trades",
]
