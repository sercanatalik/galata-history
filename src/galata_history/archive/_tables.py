"""One declaration per table: where its rows come from, its columns and their units, its key and its files.

The one place a table is described. The writer, the duplicate check, the
catalog's `datasets` and `views.sql` all read it, so they cannot drift apart.
Any change here that alters what is written bumps `FORMAT`, and an incremental
run then refuses until a `--full` one rebuilds the archive.
"""

from dataclasses import dataclass, field
from datetime import date

import polars as pl

from ..reference import _derive, _hyperliquid, _instruments, _sources

# The archive's format. Bumped by any change to a table's columns, key, grain
# or the mapping from the store; an archive of another format needs `--full`.
# 2: Derive's tables (option_trades, index, settlements, liquidations, instruments); `trades` gained
#    mark_price and index_price, null on a venue that does not state them.
FORMAT = 2

# The quote currency of each venue's instruments: what its prices and notionals are in.
CCY = {"binance-um": "USDT", "bybit-linear": "USDT", "okx-swap": "USDT", _instruments.HYPERLIQUID: "USDC", _instruments.DERIVE: "USDC", _instruments.HYPERLIQUID_API: "USDC"}

TIME = "UTC microseconds, venue clock"
LEAD = {"key": pl.String, "venue": pl.String, "venue_symbol": pl.String, "ccy": pl.String}

# Each column's unit, by name; a table may say otherwise for its own.
UNITS = {
    "key": "text: galata's ticker",
    "venue": "text",
    "venue_symbol": "text: the venue's own symbol",
    "ccy": "text: the quote currency",
    "ts": TIME,
    "close_ts": TIME,
    "from_ts": TIME,
    "to_ts": TIME,
    "price": "ccy",
    "open": "ccy",
    "high": "ccy",
    "low": "ccy",
    "close": "ccy",
    "high_all": "ccy",
    "low_all": "ccy",
    "bid_px": "ccy",
    "ask_px": "ccy",
    "notional": "ccy",
    "size": "base asset",
    "volume": "base asset",
    "taker_buy_volume": "base asset",
    "bid_sz": "base asset",
    "ask_sz": "base asset",
    "depth": "base asset",
    "bid_depth_2bps": "base asset",
    "ask_depth_2bps": "base asset",
    "bid_depth_10bps": "base asset",
    "ask_depth_10bps": "base asset",
    "bid_reach_bps": "basis points",
    "ask_reach_bps": "basis points",
    "band_pct": "percent from the mid",
    "rate": "decimal, per funding interval",
    "interval_hours": "hours",
    "trade_count": "count",
    "liquidations": "count",
    "aggressor": "text: the side that crossed",
    "trade_id": "text: the venue's id",
    "rpi": "flag",
    "series": "text: the series the gap is in",
    "cause": "text: why it is missing",
    "mark_price": "ccy: the venue's mark at the trade",
    "index_price": "ccy: the underlying's index at the trade",
    "expiry": "date: the option's expiry day, at 08:00 UTC",
    "strike": "ccy",
    "option_type": "text: call or put",
    "block": "flag: negotiated off the book (RFQ or block trade)",
    "interval": "text: the bar's width, 1m or 15m",
    "end_ts": TIME,
    "bid_ts": TIME,
    "auction_id": "text: sha256 of the venue's id, first 16 hex",
    "auction_type": "text: solvent or insolvent",
    "fee": "ccy: the auction's fee",
    "bid_n": "count: the bid's place in its auction, from 0",
    "amount": "base asset, signed; ccy for a cash balance",
    "percent_liquidated": "fraction of the portfolio",
    "cash_received": "ccy",
    "discount_pnl": "ccy",
    "unit_price": "ccy: paid per whole portfolio",
    "as_of": "date: the UTC day the listing was read",
    "instrument_type": "text: perp, option or erc20",
    "index": "text: the index it settles against",
    "listed_ts": TIME,
    "delisted_ts": TIME,
    "is_active": "flag",
    "settlement_price": "ccy",
    "tick_size": "ccy",
    "minimum_amount": "base asset",
    "maximum_amount": "base asset",
    "amount_step": "base asset",
    "maker_fee_rate": "decimal of notional",
    "taker_fee_rate": "decimal of notional",
}


@dataclass(frozen=True)
class Table:
    name: str
    kind: str  # the store's kind; `gaps` for the stated gaps beside Hyperliquid's bars
    grain: str  # day, month or year: one file per
    columns: dict[str, pl.DataType]
    key: tuple[str, ...]
    sort: tuple[str, ...]
    units: dict[str, str] = field(default_factory=dict)
    # The column a row's partition is read from: its own time. `verify` holds year= and month= to it.
    stamps: tuple[str, ...] = ("ts",)

    def unit(self, column: str) -> str:
        return self.units.get(column) or UNITS.get(column, "")

    def partition(self, day: date) -> str:
        """The file a day's rows land in, relative to the table's folder."""
        if self.grain == "day":
            return f"year={day.year}/month={day.month:02d}/{day.isoformat()}.parquet"
        if self.grain == "month":
            return f"year={day.year}/month={day.month:02d}/data.parquet"
        return f"year={day.year}/data.parquet"

    @property
    def pattern(self) -> str:
        return {"day": "year=/month=/<date>.parquet", "month": "year=/month=/data.parquet"}.get(
            self.grain, "year=/data.parquet"
        )

    @property
    def glob(self) -> str:
        # A name starting with a dot is skipped: macOS leaves `._<name>` sidecars beside files on a network share.
        return "*/*/[!.]*.parquet" if self.grain in ("day", "month") else "*/[!.]*.parquet"


def _from(schema: dict[str, pl.DataType], keep: tuple[str, ...] = ()) -> dict[str, pl.DataType]:
    """A store schema as the archive's: led by key, venue, venue_symbol and ccy; `interval` gone unless kept."""
    rest = {c: t for c, t in schema.items() if c not in ("venue", "ticker", "symbol", "interval") or c in keep}
    return {**LEAD, **rest}


# Candles take the union: Binance's rows hold null where only Hyperliquid states a column.
_CANDLES = _from({**_sources.CANDLES, **_hyperliquid.CANDLES})
_TRADE = ("key", "venue", "ts", "trade_id")
_LIQUIDATION = ("venue", "auction_id", "bid_n", "venue_symbol")
_BAR = ("key", "venue", "ts")

TABLES: tuple[Table, ...] = (
    Table("trades", "trades", "day", _from(_derive.TRADES), _TRADE, _TRADE),
    Table("book_1s", "book", "day", _from(_sources.BOOK), _BAR, _BAR),
    Table("candles_1m", "candles", "month", _CANDLES, _BAR, _BAR),
    Table("depth", "depth", "month", _from(_sources.DEPTH), ("key", "venue", "ts", "band_pct"), ("key", "venue", "ts", "band_pct")),
    Table(
        "premium_1m", "premium", "month", _from(_sources.PREMIUM), _BAR, _BAR,
        units={c: "decimal: the premium index" for c in ("open", "high", "low", "close")},
    ),
    Table("funding", "funding", "year", _from(_sources.FUNDING), _BAR, _BAR),
    Table("perp_daily", "daily", "year", _from(_sources.CANDLES), _BAR, _BAR),
    Table(
        "gaps", _instruments.GAPS, "year",
        {**LEAD, **{c: t for c, t in _hyperliquid.GAPS.items() if c not in ("venue", "ticker")}},
        ("venue", "key", "series", "from_ts"), ("key", "venue", "from_ts", "series"),
    ),
    # Derive's own. An option trade's `venue_symbol` is its contract, so its key needs no more than a trade's.
    Table("option_trades", "option_trades", "month", _from(_derive.OPTION_TRADES), _TRADE, _TRADE),
    # The index is 1m bars, and 15m bars on the days the venue observed it only that often: `interval` says which.
    Table("index", "index", "month", _from(_derive.INDEX, keep=("interval",)), _BAR, _BAR),
    Table("settlements", "settlements", "year", _from(_derive.SETTLEMENTS), _BAR, _BAR),
    # One row per auction, bid and instrument; `key` is that instrument's underlying, null for an auction no one bid on.
    Table("liquidations", "liquidations", "month", _from(_derive.LIQUIDATIONS), _LIQUIDATION, ("ts", "auction_id", "bid_n", "venue_symbol")),
    # One listing per day it was read: partitioned by that day, since an instrument has no time of its own.
    Table(
        "instruments", "instruments", "year", _from(_derive.INSTRUMENTS), ("venue", "venue_symbol", "as_of"), ("as_of", "venue", "venue_symbol"),
        stamps=("as_of",),
    ),
)  # fmt: skip

BY_NAME = {t.name: t for t in TABLES}
BY_KIND = {t.kind: t for t in TABLES}
GAPS = BY_NAME["gaps"]
