"""Other venues' published history, fetched by `galata-history fetch` into the reference store and read here.

    galata_history.depth(["BTC"], start, end, venues=["binance-um"])  # ±0.2..5% depth, every 30 s
    galata_history.trades(["HYPE"], start, end, rpi=False)            # signed trades, no RPI fills
    galata_history.book(["BTC"], start, end)                          # Bybit's top and near depth, per second
    galata_history.candles(["ETH"], start, end, as_of=t)              # Binance 1m, known at close_ts
    galata_history.candles(["CL"], start, end, venues=["hyperliquid-s3"])  # Hyperliquid's own 1m, built from its fills
    galata_history.gaps(["CL"], start, end, venues=["hyperliquid-s3"])     # the hours its archive did not give
    galata_history.funding(["BTC"], start, end)                       # Binance's settled funding, each with its interval
    galata_history.premium(["BTC"], start, end)                       # Binance's 1m premium index: the perp over its index
    galata_history.daily(None, start, end)                            # every Binance USDT perpetual held, daily bars
    galata_history.coverage()                                         # which days each series holds

The rules are the record's where the meaning is the same: `ts` is the
venue's time on UTC to the microsecond, a candle is known at `close_ts`, an
unknown ticker is refused with what is held, and a day the archive lacked is
stated, never filled. Archives carry no receipt clock, so no frame here has
`recv_ts`, and none is ever derived.

Loading never opens a socket: the fetch command is not imported by this
module (`galata_history.reference.fetch`, run as `galata-history fetch`).
"""

from collections.abc import Sequence
from datetime import date, datetime, timedelta

import polars as pl

from .. import _scan, utils
from .._errors import Refused
from . import _derive, _hyperliquid, _manifest, _sources
from ._instruments import DAY_ENDS_EARLY, DERIVE, HYPERLIQUID, INSTRUMENTS, KINDS, MONTHLY, VENUES
from ._root import root

__all__ = [
    "INSTRUMENTS",
    "KINDS",
    "VENUES",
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
    "settlements",
    "root",
    "trades",
]

_OUT = {kind: {c: t for c, t in schema.items() if c != "rpi"} for kind, schema in _sources.SCHEMAS.items()}
_OUT |= {kind: _derive.SCHEMAS[kind] for kind in ("option_trades", "index", "settlements", "liquidations")}
# The kinds whose row is a bar, known at its close.
_BARS = ("candles", "premium", "daily", "index")


def trades(
    tickers: Sequence[str] | str | None,
    start: datetime | str,
    end: datetime | str,
    *,
    venues: Sequence[str] | str | None = None,
    as_of: datetime | str | None = None,
    rpi: bool | None = None,
    engine: str = "polars",
):
    """Executions with `ts` in `[start, end)`, in each venue's order.

    - **Binance** rows are aggTrades: one taker order's fills at one price,
      under its `agg_trade_id`. A row is not one execution; its `size` is.
    - **Bybit** rows are single executions under `trdMatchID`, with `ts` to
      the 100 µs the archive states. `rpi=False` drops Bybit's
      retail-price-improvement fills, which the public book never offered;
      `rpi=True` keeps only them. Binance has none.
    - **OKX** rows are single executions under `trade_id`, to the
      millisecond; `size` is in BTC or ETH, not OKX's contracts. Its
      Enhanced Liquidity Program fills count as `rpi`: like Bybit's, they
      took liquidity only retail takers could reach.
    - **derive-xyz** rows are a perpetual's single trades under the venue's
      `trade_id`, to the millisecond, with the taker's side as `aggressor`.
      Asking for this venue gives every row `mark_price` and `index_price`,
      the venue's mark and the index at the trade, null on the others.
    """
    lf = _load("trades", tickers, start, end, venues, as_of)
    if isinstance(lf, pl.LazyFrame) and rpi is not None:
        lf = lf.filter(pl.col("rpi").fill_null(False) == rpi)
    schema = {c: t for c, t in _derive.TRADES.items() if c != "rpi"} if _asks(venues, DERIVE) else None
    return _finish(lf, "trades", engine, schema)


def option_trades(tickers, start, end, *, expiry=None, venues=None, as_of=None, engine: str = "polars"):
    """Derive's option trades with `ts` in `[start, end)`, by underlying: one row per trade.

    Each row has its contract (`symbol`) and that contract read apart:
    `expiry` (the day; expiry is at 08:00 UTC), `strike` and `option_type`
    (`call` or `put`). `price` is the premium in USDC per unit of the
    underlying, `size` is in the underlying, `aggressor` is the taker's
    side, and `block` marks a trade negotiated off the book. `mark_price`
    and `index_price` are the venue's, at the trade. `expiry=` keeps one
    expiry day, or several.

    The venue serves no implied volatility, greeks or open interest
    history: none is here, and none is derived.
    """
    lf = _load("option_trades", tickers, start, end, venues, as_of)
    if isinstance(lf, pl.LazyFrame) and expiry is not None:
        days = [expiry] if isinstance(expiry, (str, date)) else list(expiry)
        lf = lf.filter(pl.col("expiry").is_in([date.fromisoformat(d) if isinstance(d, str) else d for d in days]))
    return _finish(lf, "option_trades", engine)


def index(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """Derive's index price in bars with `ts` in `[start, end)`, known at `close_ts`.

    `interval` is each bar's width. It is `1m` from 2025-09-10; before
    2025-09-02 the venue observed its index every 15 minutes, and those days
    are `15m` bars, never spread across minutes. The index is what the
    venue's perpetuals fund against and its options settle to.
    """
    return _finish(_load("index", tickers, start, end, venues, as_of), "index", engine)


def settlements(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """Derive's option settlement prices: one row per expiry with `ts`, the expiry instant, in `[start, end)`.

    The venue states them from 2026-10-07 on; an earlier expiry has none.
    """
    return _finish(_load("settlements", tickers, start, end, venues, as_of), "settlements", engine)


def liquidations(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """Derive's liquidation auctions that began in `[start, end)`: one row per auction, bid and instrument liquidated.

    `ts` and `end_ts` bound the auction; `bid_n` and `bid_ts` are one bid in
    it, with the share of the portfolio it took (`percent_liquidated`) and
    what was paid. `symbol` and `amount` are one instrument that bid took,
    signed, and `ticker` its underlying; a cash balance is a row too
    (`USDC`). `tickers` keeps the rows of those underlyings, `None` all.
    `auction_id` is a hash: the venue's id names an account, and no account
    is kept.
    """
    lf = _load("liquidations", None, start, end, venues, as_of)
    if isinstance(lf, pl.LazyFrame) and tickers is not None:
        lf = lf.filter(pl.col("ticker").is_in([tickers] if isinstance(tickers, str) else list(tickers)))
    return _finish(lf, "liquidations", engine)


def instruments(tickers=None, *, instrument_type=None, as_of=None, venues=None) -> pl.DataFrame:
    """Derive's instrument definitions, from the latest listing held, or the latest read on or before the day `as_of`.

    One row per instrument: perpetuals, options live and expired (`expiry`,
    `strike`, `option_type`, and `settlement_price` once settled) and spot
    assets. `instrument_type` keeps `perp`, `option` or `erc20`. A listing
    is a snapshot: `as_of` on each row is the UTC day it was read, and an
    option that expired before 2026-10-07 is in none.
    """
    store = root()
    m = _manifest.read(store).filter((pl.col("kind") == "instruments") & pl.col("status").is_in(_manifest.HELD))
    if m.is_empty():
        raise Refused(f"the reference store {store} holds no instruments; fetch them with galata-history fetch instruments {DERIVE}")
    m = m.filter(pl.col("venue").is_in(_names(venues, sorted(m["venue"].unique()), "instruments venue")))
    if as_of is not None:
        m = m.filter(pl.col("date") <= _scan._day(utils.instant("as_of", as_of)))
    frames = []
    for (venue,), held in m.group_by("venue"):
        latest = held.sort("date").row(-1, named=True)
        frames.append(pl.read_parquet(_manifest.day_path(store, "instruments", venue, latest["ticker"], latest["date"])))
    out = pl.concat(frames) if frames else pl.DataFrame(schema=_derive.INSTRUMENTS)
    if tickers is not None:
        out = out.filter(pl.col("ticker").is_in([tickers] if isinstance(tickers, str) else list(tickers)))
    if instrument_type is not None:
        out = out.filter(pl.col("instrument_type") == instrument_type)
    return out.sort("venue", "instrument_type", "symbol")


def depth(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """Binance's cumulative book depth at ±0.2, 1, 2, 3, 4 and 5%, one snapshot every 30 s.

    `band_pct` is signed, negative on the bid; `depth` is base quantity and
    `notional` USDT within the band. Binance does not document whether a band
    is measured from the mid or the touch.
    """
    return _finish(_load("depth", tickers, start, end, venues, as_of), "depth", engine)


def book(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """Bybit's book replayed to one row per second: the top, and the depth within 2 and 10 bps.

    A band past the deepest level the archive holds is null: ob200 reaches
    about 4 bps on BTC (2026-09-26), so there 10 bps is always null.
    `*_reach_bps` says how far each side's archive reached. Before
    2025-08-21 the archive is ob500, which reaches further.
    """
    return _finish(_load("book", tickers, start, end, venues, as_of), "book", engine)


def candles(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """1m bars with `ts` in `[start, end)`, known at `close_ts = ts + 1m`: `as_of` filters on it.

    - **binance-um**: Binance's klines.
    - **hyperliquid-s3**: Hyperliquid's own, built from its published fills,
      one bar per minute that traded. They add `notional`,
      `taker_buy_volume` and `liquidations`, and two highs and lows: `high`
      and `low` leave out liquidation prices, as the venue's candles do;
      `high_all` and `low_all` keep them. A minute in one of its gaps
      (`gaps`) has no bar. Asking for this venue gives every row those
      columns, null on Binance's.
    - **derive-xyz**: the venue's own bars of a perpetual, one per minute
      that traded, so a quiet minute has none. They add `notional` and
      state no `trade_count`.
    """
    schema = _hyperliquid.CANDLES if _asks(venues, HYPERLIQUID) else _derive.CANDLES if _asks(venues, DERIVE) else None
    return _finish(_load("candles", tickers, start, end, venues, as_of), "candles", engine, schema)


def gaps(tickers, start, end, *, venues=None) -> pl.DataFrame:
    """The spans a venue's archive did not give, overlapping `[start, end)`: `venue, ticker, series, cause, from_ts, to_ts`.

    Only a venue built from many files states them (hyperliquid-s3): an hour
    `archive-missing`, `unreadable` or `unparsed`, or `archive-silent`, 10 s
    or more in which no coin traded, the archiving node stopped. A null
    `ticker` is every ticker's, and is kept whatever `tickers` names. The
    bounds are the venue's clock: an archive has no receipt clock.
    """
    lo, hi = utils.window(start, end)
    store = root()
    held = sorted(p.name.removeprefix("venue=") for p in (store / "kind=gaps").glob("venue=*"))
    wanted_venues = _names(venues, held, "gaps venue")
    first, last = _scan._day(lo), _scan._day(hi - 1)
    files = [
        f
        for v in wanted_venues
        for d in range((last - first).days + 1)
        if (f := _manifest.gaps_path(store, v, first + timedelta(days=d))).is_file()
    ]
    if not files:
        return pl.DataFrame(schema=_hyperliquid.GAPS)
    at = lambda micros: pl.lit(micros).cast(pl.Datetime("us")).dt.replace_time_zone("UTC")
    frame = pl.read_parquet(files).filter((pl.col("from_ts") < at(hi)) & (pl.col("to_ts") > at(lo)))
    if tickers is not None:
        asked = [tickers] if isinstance(tickers, str) else list(tickers)
        frame = frame.filter(pl.col("ticker").is_null() | pl.col("ticker").is_in(asked))
    return frame.select(list(_hyperliquid.GAPS)).sort("venue", "from_ts")


def _asks(venues, venue: str) -> bool:
    return venues is not None and venue in ([venues] if isinstance(venues, str) else list(venues))


def events(start, end, *, sources: Sequence[str] | str | None = None) -> pl.DataFrame:
    """Scheduled US releases and FOMC decisions dated in `[start, end)`: `source, event, date, ts, scheduled, detail, url`.

    Fetched by `galata-history fetch events` from federalreserve.gov and bls.gov.
    `ts` is the release instant in UTC (08:30 New York for CPI and jobs,
    14:00 for a scheduled FOMC statement), null for an unscheduled action,
    whose time the page does not state.
    """
    lo, hi = utils.window(start, end)
    path = root() / "events" / "events.parquet"
    if not path.is_file():
        raise Refused(f"the reference store holds no event calendar ({path}); fetch it with galata-history fetch events")
    frame = pl.read_parquet(path)
    held = sorted(frame["source"].unique())
    wanted = _names(sources, held, "events source")
    midnight = pl.col("date").cast(pl.Datetime("us")).dt.epoch("us")
    return frame.filter(pl.col("source").is_in(wanted) & (midnight >= lo) & (midnight < hi)).sort("date", "source", "event")


def coverage() -> pl.DataFrame:
    """One row per (kind, venue, ticker): `first, last, days_ok, days_partial, days_absent, days_mismatch, days_missing`.

    `first` and `last` are the first and last days with bars (`ok`, or
    `partial`: some hours a gap, see `gaps`); `days_missing` counts
    days between them with no manifest row at all, fetched never. A sampled
    fetch (`--sample weekly:wed`) shows six missing days in seven, as it should.
    """
    m = _manifest.read(root())
    key = ["kind", "venue", "ticker"]
    ok = pl.col("status") == "ok"
    held = pl.col("status").is_in(_manifest.HELD)
    series = m.group_by(key).agg(
        pl.col("date").filter(held).min().alias("first"),
        pl.col("date").filter(held).max().alias("last"),
        ok.sum().cast(pl.UInt32).alias("days_ok"),
        (pl.col("status") == "partial").sum().cast(pl.UInt32).alias("days_partial"),
        (pl.col("status") == "absent").sum().cast(pl.UInt32).alias("days_absent"),
        (pl.col("status") == "mismatch").sum().cast(pl.UInt32).alias("days_mismatch"),
    )
    # Days between the first and last ok day that have any manifest row.
    rowed = (
        m.join(series.select(*key, "first", "last"), on=key)
        .filter(pl.col("date").is_between(pl.col("first"), pl.col("last")))
        .group_by(key)
        .agg(pl.col("date").n_unique().alias("rowed"))
    )
    span = (pl.col("last") - pl.col("first")).dt.total_days() + 1
    return (
        series.join(rowed, on=key, how="left")
        .with_columns((span - pl.col("rowed")).fill_null(0).cast(pl.UInt32).alias("days_missing"))
        .drop("rowed")
        .sort(key)
    )


def funding(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """Binance's settled funding with `ts` in `[start, end)`: `rate` per settlement and its `interval_hours`.

    A long pays `rate` × notional at `ts` when it is positive, a short
    receives it. Known at `ts`: the settlement is the rate that was charged.
    The archive publishes a month only once it has ended, so the current
    month is absent until then.

    **derive-xyz** funding accrues continuously. Its rows are the venue's
    hourly rate, each stamped at the end of its hour with
    `interval_hours = 1`, from 2026-10-06 18:00 UTC; the venue serves none
    earlier.
    """
    return _finish(_load("funding", tickers, start, end, venues, as_of), "funding", engine)


def daily(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """Binance's daily bars of USDT perpetuals, known at `close_ts`: `tickers=None` is every one held.

    Fetched with `galata-history fetch daily binance-um --all`, which lists the
    archive, so a coin delisted since is held up to its last month, and a
    universe built from these is the one a reader had at each day.
    """
    return _finish(_load("daily", tickers, start, end, venues, as_of), "daily", engine)


def premium(tickers, start, end, *, venues=None, as_of=None, engine: str = "polars"):
    """Binance's premium index in 1m bars, known at `close_ts`: (the perp's impact price − its index) / its index.

    It is what Binance's funding rate is computed from, and the basis a
    position long the perp and short the index bears.
    """
    return _finish(_load("premium", tickers, start, end, venues, as_of), "premium", engine)


def funding_hours(settled: pl.LazyFrame | pl.DataFrame) -> pl.DataFrame:
    """Settlements as one row per hour, `ticker, ts, rate`, for a backtest's per-hour funding.

    Each settlement covers the `interval_hours` up to it: its hour carries
    the rate, and the hours before it within the interval carry 0, since
    nothing settles then. A bar is charged by `backtest.returns` only when
    every hour it spans is present, so a missing settlement still leaves the
    bars over its interval uncharged, never charged a partial sum. A
    settlement stamped a few milliseconds past its hour is that hour's.
    """
    utils.require(settled, ("ticker", "ts", "rate", "interval_hours"), "load funding with galata_history.funding")
    hour = pl.col("ts").dt.truncate("1h")
    return (
        utils.lazy(settled)
        .select(
            "ticker",
            pl.datetime_ranges(
                hour - pl.duration(hours=pl.col("interval_hours") - 1), hour, interval="1h", closed="both"
            ).alias("ts"),
            pl.col("rate"),
            hour.alias("_settles"),
        )
        .explode("ts", empty_as_null=True)
        # When the interval changes, a window can reach back over an earlier settlement: its hour keeps its rate.
        .group_by("ticker", "ts")
        .agg(pl.col("rate").filter(pl.col("ts") == pl.col("_settles")).first().fill_null(0.0))
        .sort("ticker", "ts")
        .collect()
    )


def _names(asked, held: list[str], what: str) -> list[str]:
    if asked is None:
        return held
    asked = [asked] if isinstance(asked, str) else list(asked)
    unknown = [a for a in asked if a not in held]
    if unknown:
        raise Refused(
            f"the reference store holds no {what} for {', '.join(unknown)}; it holds {', '.join(held) or 'none'}"
        )
    return asked


def _load(kind, tickers, start, end, venues, as_of) -> pl.LazyFrame | None:
    lo, hi = utils.window(start, end)
    bound = None if as_of is None else utils.instant("as_of", as_of)
    store = root()
    m = _manifest.read(store).filter((pl.col("kind") == kind) & pl.col("status").is_in(_manifest.HELD))
    if m.is_empty():
        raise Refused(f"the reference store {store} holds no {kind}; fetch it with galata-history fetch {kind} ...")
    wanted_venues = _names(venues, sorted(m["venue"].unique()), f"{kind} venue")
    m = m.filter(pl.col("venue").is_in(wanted_venues))
    wanted = _names(tickers, sorted(m["ticker"].unique()), kind)

    first, last = _scan._day(lo), _scan._day(hi - 1)
    if kind in MONTHLY:
        # A month's file is held under its first day.
        first = first.replace(day=1)
    # A venue whose archive day ends early (OKX's, at 16:00 UTC) holds the end of `last` in the next file.
    early = pl.col("venue").is_in(list(DAY_ENDS_EARLY))
    until = pl.when(early).then(pl.lit(last + timedelta(days=1))).otherwise(pl.lit(last))
    days = m.filter(pl.col("ticker").is_in(wanted) & (pl.col("date") >= first) & (pl.col("date") <= until))
    files = [
        p
        for r in days.iter_rows(named=True)
        if (p := _manifest.day_path(store, kind, r["venue"], r["ticker"], r["date"])).is_file()
    ]
    if not files:
        return None

    at = lambda micros: pl.lit(micros).cast(pl.Datetime("us")).dt.replace_time_zone("UTC")
    # One scan per venue, since venues' files can carry different columns, stacked by name.
    by_venue: dict[str, list] = {}
    for f in files:
        by_venue.setdefault(next(part for part in f.parts if part.startswith("venue=")), []).append(f)
    scans = [pl.scan_parquet(fs, hive_partitioning=False) for fs in by_venue.values()]
    lf = (scans[0] if len(scans) == 1 else pl.concat(scans, how="diagonal_relaxed")).filter(
        (pl.col("ts") >= at(lo)) & (pl.col("ts") < at(hi))
    )
    if bound is not None:
        # A bar is known at its close, a snapshot or an execution at its time.
        known = "close_ts" if kind in _BARS else "ts"
        lf = lf.filter(pl.col(known) <= at(bound))
    return lf


def _finish(lf: pl.LazyFrame | None, kind: str, engine: str, schema: dict | None = None):
    if engine not in _scan.ENGINES:
        raise Refused(f"engine={engine!r} is not one of {', '.join(_scan.ENGINES)}")
    schema = schema or _OUT[kind]
    if lf is None:
        return _scan.finish(pl.LazyFrame(schema=schema), engine)
    names = lf.collect_schema().names()
    # Each file is one day in the venue's order; the sort is stable, so ties keep it.
    out = lf.select(
        [pl.col(c) if c in names else pl.lit(None, dtype).alias(c) for c, dtype in schema.items()]
    ).sort(["venue", "ticker", "ts"], maintain_order=True)
    return _scan.finish(out, engine)
