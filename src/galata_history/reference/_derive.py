"""Derive's answers, read into the store's columns. No network here: a parsed JSON body in, a frame out.

MEASURED 2026-12-12 on `https://api.derive.xyz/v3/public/*`, unauthenticated:

- Every answer is HTTP 200. A good one is `{"id", "result"}`; a refused one is
  `{"error": {"code", "message", "data"}}`, also 200 (`-32602` invalid
  params, `12001` instrument not found). The documented rate-limit code is
  `-32000`; it was never met in probing, so its fixture is written by hand.
- `get_trade_history` lists **each trade twice**, a `maker` row and a `taker`
  row under one `trade_id`, same price, amount and millisecond (3 BTC-PERP
  trades and 88 BTC option trades of 2026-12-10: every id exactly twice).
  Rows are newest first, `page_size` at most 1000, and `pagination.count`
  counts rows, not trades. Without `instrument_name` the window is cut to the
  30 days ending at `to_timestamp`.
- Trade rows carry `wallet` and `subaccount_id`, and a liquidation auction's
  id is `<subaccount_id>-<start second>`. None of these is kept: the trade's
  columns are chosen by name, and the auction's id is stored hashed.
- Times are **milliseconds** on trades, funding and liquidations and
  **seconds** on the two chart methods. Everything is stored as UTC
  microseconds.
- `get_tradingview_chart_data` omits a bucket with no trade (2 bars for ten
  minutes of BTC-PERP), and its `timestamp` is the bucket's open.
- `get_index_chart_data` at `period=60` gives 1,440 rows a day from
  2025-09-10 on, and before 2025-09-02 one observation every 15 minutes (96
  a day), each landing in whichever minute it fell (first at 00:01 on
  2025-09-01). Asked at `period=900` those days are 96 bars on the quarter
  hour. So a day of 100 rows or fewer at 1m is read again at 15m and stored
  with `interval = "15m"`; no 15m bar is ever split into minutes.
- `get_funding_rate_history` at `period=3600`: one row per hour, `timestamp`
  the hour's open, `funding_rate` the rate at its close, an hourly rate.
  Nothing before 2026-10-06 18:00 UTC, the v3 cutover.
- Option names are `<CCY>-<YYYYMMDD>-<strike>-<C|P>`, the strike a decimal
  with `_` for its point in some older names; expiry is 08:00 UTC.
- Derive is quoted and settled in USDC.
"""

import hashlib
import re
from datetime import UTC, date, datetime, timedelta

import polars as pl

from .._errors import Refused
from . import _sources

VENUE = "derive-xyz"
UTC_US = _sources.UTC_US
EXPIRY_HOUR = 8  # options expire at 08:00 UTC

TRADES = {**{c: t for c, t in _sources.TRADES.items()}, "mark_price": pl.Float64, "index_price": pl.Float64}
OPTION_TRADES = {
    "venue": pl.String, "ticker": pl.String, "symbol": pl.String, "ts": UTC_US,
    "expiry": pl.Date, "strike": pl.Float64, "option_type": pl.String,
    "price": pl.Float64, "size": pl.Float64, "aggressor": pl.String, "trade_id": pl.String,
    "mark_price": pl.Float64, "index_price": pl.Float64, "block": pl.Boolean,
}  # fmt: skip
CANDLES = {**_sources.CANDLES, "notional": pl.Float64}
INDEX = {
    "venue": pl.String, "ticker": pl.String, "symbol": pl.String, "interval": pl.String, "ts": UTC_US, "close_ts": UTC_US,
    **{c: pl.Float64 for c in ["open", "high", "low", "close"]},
}  # fmt: skip
FUNDING = _sources.FUNDING
SETTLEMENTS = {"venue": pl.String, "ticker": pl.String, "symbol": pl.String, "ts": UTC_US, "expiry": pl.Date, "price": pl.Float64}
LIQUIDATIONS = {
    "venue": pl.String, "ticker": pl.String, "symbol": pl.String, "ts": UTC_US, "end_ts": UTC_US,
    "auction_id": pl.String, "auction_type": pl.String, "fee": pl.Float64,
    "bid_n": pl.Int32, "bid_ts": UTC_US, "amount": pl.Float64, "percent_liquidated": pl.Float64,
    "cash_received": pl.Float64, "discount_pnl": pl.Float64, "unit_price": pl.Float64,
}  # fmt: skip
INSTRUMENTS = {
    "venue": pl.String, "ticker": pl.String, "symbol": pl.String, "as_of": pl.Date, "instrument_type": pl.String, "index": pl.String,
    "listed_ts": UTC_US, "delisted_ts": UTC_US, "is_active": pl.Boolean,
    "expiry": pl.Date, "strike": pl.Float64, "option_type": pl.String, "settlement_price": pl.Float64,
    "tick_size": pl.Float64, "minimum_amount": pl.Float64, "maximum_amount": pl.Float64, "amount_step": pl.Float64,
    "maker_fee_rate": pl.Float64, "taker_fee_rate": pl.Float64,
}  # fmt: skip
SCHEMAS = {
    "trades": TRADES, "option_trades": OPTION_TRADES, "candles": CANDLES, "index": INDEX, "funding": FUNDING,
    "settlements": SETTLEMENTS, "liquidations": LIQUIDATIONS, "instruments": INSTRUMENTS,
}  # fmt: skip

# The fields of a trade row that are read. Anything else the venue sends, an account's identifiers among it, is dropped.
_TRADE_FIELDS = ("trade_id", "instrument_name", "timestamp", "trade_price", "trade_amount", "mark_price", "index_price",
                 "direction", "liquidity_role", "rfq_id", "quote_id", "block_trade_id")  # fmt: skip
_OPTION = re.compile(r"(?P<ccy>[A-Z0-9]+)-(?P<day>\d{8})-(?P<strike>\d+(?:[._]\d+)?)-(?P<type>[CP])")
_SIDES = {"buy": "sell", "sell": "buy"}
# A day with this many index rows or fewer at 1m was observed every 15 minutes (96 a day), not every minute.
SAMPLED_AT_MOST = 100


class Unparsed(ValueError):
    """An answer that is not in the shape measured above: the day is a mismatch, never a guess."""


def ms(value) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=int(value))


def seconds(value) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=int(value))


def bounds(day: date) -> tuple[datetime, datetime]:
    """A UTC day as `[lo, hi)`."""
    lo = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return lo, lo + timedelta(days=1)


def month_bounds(month: date) -> tuple[datetime, datetime]:
    """A UTC month as `[lo, hi)`."""
    lo = datetime(month.year, month.month, 1, tzinfo=UTC)
    return lo, (lo + timedelta(days=32)).replace(day=1)


def option(name: str) -> tuple[str, date, float, str]:
    """An option's underlying, expiry day, strike and type, from the venue's name for it."""
    found = _OPTION.fullmatch(name)
    if not found:
        raise Unparsed(f"{name!r} is not an option name as Derive writes them, <CCY>-<YYYYMMDD>-<strike>-<C|P>")
    try:
        expiry = datetime.strptime(found["day"], "%Y%m%d").date()
    except ValueError:
        raise Unparsed(f"{name!r} names no calendar day as its expiry") from None
    return found["ccy"], expiry, float(found["strike"].replace("_", ".")), {"C": "call", "P": "put"}[found["type"]]


def underlying(name: str) -> str:
    """The base asset an instrument's name starts with: `BTC` of `BTC-PERP` and of `BTC-20261212-55000-P`; `USDC` of `USDC`."""
    return name.split("-", 1)[0]


def one_row_per_trade(rows: list[dict]) -> list[dict]:
    """The maker's and the taker's rows of each trade as one, with the taker's direction as the aggressor.

    - One taker row: its direction.
    - Only a maker's row: the other direction, the taker's.
    - Two takers, or none of either role: no aggressor is stated, and none is made up.

    Rows of one id that disagree on price, amount, time or instrument are refused.
    """
    by_id: dict[str, list[dict]] = {}
    for row in rows:
        missing = [f for f in ("trade_id", "instrument_name", "timestamp", "trade_price", "trade_amount", "direction") if row.get(f) is None]
        if missing:
            raise Unparsed(f"a trade row lacks {', '.join(missing)}")
        by_id.setdefault(row["trade_id"], []).append({f: row.get(f) for f in _TRADE_FIELDS})
    out = []
    for trade_id, sides in by_id.items():
        first = sides[0]
        for other in sides[1:]:
            if any(other[f] != first[f] for f in ("instrument_name", "timestamp", "trade_price", "trade_amount")):
                raise Unparsed(f"trade {trade_id}'s rows disagree on its instrument, time, price or amount")
        takers = [s for s in sides if s["liquidity_role"] == "taker"]
        makers = [s for s in sides if s["liquidity_role"] == "maker"]
        if len(takers) == 1:
            aggressor = takers[0]["direction"]
        elif not takers and len(makers) == 1:
            aggressor = _SIDES.get(makers[0]["direction"])
        else:
            aggressor = None
        if aggressor is not None and aggressor not in _SIDES:
            raise Unparsed(f"trade {trade_id} has direction {aggressor!r}, neither buy nor sell")
        out.append({
            "symbol": first["instrument_name"], "ts": ms(first["timestamp"]), "price": float(first["trade_price"]),
            "size": float(first["trade_amount"]), "aggressor": aggressor, "trade_id": trade_id,
            "mark_price": _number(first["mark_price"]), "index_price": _number(first["index_price"]),
            "block": any(first[f] is not None for f in ("rfq_id", "quote_id", "block_trade_id")),
        })  # fmt: skip
    return out


def _number(value) -> float | None:
    return None if value is None or value == "" else float(value)


def _within(frame: pl.DataFrame, day: date, column: str = "ts") -> pl.DataFrame:
    lo, hi = bounds(day)
    return frame.filter((pl.col(column) >= lo) & (pl.col(column) < hi))


def trades(rows: list[dict], ticker: str, symbol: str, day: date) -> pl.DataFrame:
    """A perpetual's trades of one UTC day, one row each, oldest first."""
    kept = [t for t in one_row_per_trade(rows) if t["symbol"] == symbol]
    frame = pl.DataFrame(
        [{"venue": VENUE, "ticker": ticker, **{c: t[c] for c in t if c != "block"}, "rpi": None} for t in kept], schema=TRADES
    )
    return _within(frame, day).sort("ts", "trade_id")


def option_trades(rows: list[dict], ticker: str, day: date) -> pl.DataFrame:
    """An underlying's option trades of one UTC day, each with its contract read from its name."""
    out = []
    for t in one_row_per_trade(rows):
        ccy, expiry, strike, kind = option(t["symbol"])
        if ccy != ticker:
            raise Unparsed(f"{t['symbol']} was returned for {ticker}'s options")
        out.append({"venue": VENUE, "ticker": ticker, **t, "expiry": expiry, "strike": strike, "option_type": kind})
    return _within(pl.DataFrame(out, schema=OPTION_TRADES), day).sort("ts", "trade_id")


def candles(rows: list[dict], ticker: str, symbol: str, day: date) -> pl.DataFrame:
    """The venue's 1m bars of a perpetual: only the minutes that traded. It states no trade count."""
    minute = timedelta(minutes=1)
    frame = pl.DataFrame(
        [
            {
                "venue": VENUE, "ticker": ticker, "symbol": symbol, "interval": "1m",
                "ts": seconds(r["timestamp"]), "close_ts": seconds(r["timestamp"]) + minute,
                "open": float(r["open_price"]), "high": float(r["high_price"]), "low": float(r["low_price"]),
                "close": float(r["close_price"]), "volume": float(r["volume_contracts"]), "trade_count": None,
                "notional": float(r["volume_usd"]),
            }
            for r in rows
        ],
        schema=CANDLES,
    )  # fmt: skip
    return _within(frame, day).unique("ts", keep="last").sort("ts")


def index(rows: list[dict], ticker: str, day: date, interval: str) -> pl.DataFrame:
    """The index's bars of one UTC day at the interval they were asked at, `1m` or `15m`."""
    width = {"1m": timedelta(minutes=1), "15m": timedelta(minutes=15)}[interval]
    frame = pl.DataFrame(
        [
            {
                "venue": VENUE, "ticker": ticker, "symbol": f"{ticker}-USD", "interval": interval,
                "ts": seconds(r["timestamp"]), "close_ts": seconds(r["timestamp"]) + width,
                "open": float(r["open_price"]), "high": float(r["high_price"]), "low": float(r["low_price"]), "close": float(r["close_price"]),
            }
            for r in rows
        ],
        schema=INDEX,
    )  # fmt: skip
    return _within(frame, day).unique("ts", keep="last").sort("ts")


def funding(rows: list[dict], ticker: str, symbol: str, month: date) -> pl.DataFrame:
    """The hourly funding whose hour ends in one UTC month. Each row is the hour ending at `ts`, with the hourly rate at its close.

    Derive's funding accrues continuously; the venue publishes the rate as
    hourly bars stamped at the hour's open. A row here is stamped at the
    hour's end, as a settlement is, so it is known at `ts` like every other
    venue's.
    """
    hour = timedelta(hours=1)
    frame = pl.DataFrame(
        [{"venue": VENUE, "ticker": ticker, "symbol": symbol, "ts": ms(r["timestamp"]) + hour, "rate": float(r["funding_rate"]), "interval_hours": 1} for r in rows],
        schema=FUNDING,
    )
    lo, hi = month_bounds(month)
    return frame.filter((pl.col("ts") >= lo) & (pl.col("ts") < hi)).unique("ts", keep="last").sort("ts")


def settlements(expiries: list[dict], ticker: str) -> pl.DataFrame:
    """Every option expiry the venue states a settlement price for, one row each."""
    out = []
    for e in expiries:
        at = seconds(e["utc_expiry_sec"])
        out.append({"venue": VENUE, "ticker": ticker, "symbol": f"{ticker}-USD", "ts": at, "expiry": at.date(), "price": float(e["price"])})
    return pl.DataFrame(out, schema=SETTLEMENTS).sort("ts")


def auction_id(raw: str) -> str:
    """The venue's auction id, hashed: it is `<subaccount>-<second>`, and an account is not market data."""
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def liquidations(auctions: list[dict], day: date) -> pl.DataFrame:
    """A day's liquidation auctions: one row per auction, bid and instrument liquidated.

    An auction no one bid on is one row with its bid columns null. Bidders,
    the liquidated subaccount and transaction hashes are not kept.
    """
    out = []
    for a in auctions:
        base = {
            "venue": VENUE, "ts": ms(a["start_timestamp"]), "end_ts": None if a.get("end_timestamp") is None else ms(a["end_timestamp"]),
            "auction_id": auction_id(str(a["auction_id"])), "auction_type": a.get("auction_type"), "fee": _number(a.get("fee")),
        }  # fmt: skip
        bids = a.get("bids") or []
        if not bids:
            out.append({**base, "ticker": None, "symbol": None, "bid_n": None})
        for n, bid in enumerate(bids):
            shared = {
                "bid_n": n, "bid_ts": ms(bid["timestamp"]), "percent_liquidated": _number(bid.get("percent_liquidated")),
                "cash_received": _number(bid.get("cash_received")), "discount_pnl": _number(bid.get("discount_pnl")),
                "unit_price": _number(bid.get("unit_price")),
            }  # fmt: skip
            amounts = bid.get("amounts_liquidated") or {}
            if not amounts:
                out.append({**base, **shared, "ticker": None, "symbol": None})
            for name, amount in sorted(amounts.items()):
                out.append({**base, **shared, "ticker": underlying(name), "symbol": name, "amount": float(amount)})
    return _within(pl.DataFrame(out, schema=LIQUIDATIONS), day).sort("ts", "auction_id", "bid_n", "symbol", nulls_last=False)


def instruments(listed: list[dict], as_of: date) -> pl.DataFrame:
    """The venue's instrument definitions as listed on `as_of`, live and expired, one row per instrument name."""
    forever = 2**62
    out = []
    for i in listed:
        details = i.get("option_details") or {}
        index_name = (details or i.get("perp_details") or {}).get("index")
        closes = i.get("scheduled_deactivation")
        out.append({
            "venue": VENUE, "ticker": i.get("base_currency") or underlying(i["instrument_name"]), "symbol": i["instrument_name"],
            "as_of": as_of, "instrument_type": i["instrument_type"], "index": index_name,
            "listed_ts": seconds(i["scheduled_activation"]) if i.get("scheduled_activation") else None,
            "delisted_ts": seconds(closes) if closes and closes < forever else None,
            "is_active": i.get("is_active"),
            "expiry": seconds(details["expiry"]).date() if details.get("expiry") else None,
            "strike": _number(details.get("strike")),
            "option_type": {"C": "call", "P": "put"}.get(details.get("option_type")),
            "settlement_price": _number(details.get("settlement_price")),
            **{f: _number(i.get(f)) for f in ("tick_size", "minimum_amount", "maximum_amount", "amount_step", "maker_fee_rate", "taker_fee_rate")},
        })  # fmt: skip
    frame = pl.DataFrame(out, schema=INSTRUMENTS)
    twice = frame.group_by("symbol").len().filter(pl.col("len") > 1)
    if twice.height:
        # An instrument can be in the live listing and the expired one for a moment at its expiry: the expired row is the later truth.
        frame = frame.sort("is_active", descending=True, nulls_last=True).unique("symbol", keep="last")
    return frame.sort("instrument_type", "symbol")


def refuse_kind(kind: str) -> None:
    if kind in ("depth", "book"):
        raise Refused(f"{VENUE} serves no order book history: no {kind} can be fetched. Its book is live only; galata-datawatch captures it")
    if kind not in SCHEMAS:
        raise Refused(f"{VENUE} serves no {kind} history; it serves {', '.join(SCHEMAS)}")
