"""`galata-history fetch <kind> derive-xyz ...`: Derive's history, from its public API, a day at a time.

Derive publishes no file archive, so a day is a query, not a download:

    day D ──▶ POST public/get_trade_history {instrument_name | currency + instrument_type,
                                              from_timestamp, to_timestamp, page_size 1000}
          ──▶ newest first; the next request ends where the last page's oldest row is
          ──▶ until a page comes back short; one row per trade_id
          ──▶ only the columns named in `_derive`; no account's identifier ──▶ day file ──▶ manifest row

- **Public methods only, no credential.** Every request is a POST to
  `https://api.derive.xyz/v3/public/<method>`; any other host or a method
  outside `public/` is refused before a socket opens.
- **A day is `ok` only when its whole window was read.** A request that
  fails, or a count that does not add up, writes nothing: the next run
  fetches the day whole.
- **No published checksum.** The manifest records the rows and the sha256 of
  the day file written; a refetch that differs is `mismatch`, and the held
  day is kept.
- **Today is never fetched**: its trades are still arriving. A running month
  of funding likewise.
- **A day before the dataset's first day** is recorded `absent` without a
  request, and the output names the first day.
- **Paced.** Derive documents 5 requests a second per IP for public methods
  (25 points per 5 s); this asks at most 4, one at a time, and waits on the
  rate-limit error, which arrives as HTTP 200.
"""

import hashlib
import json
import threading
import time
import urllib.error
import urllib.request
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import polars as pl

from .._errors import Refused
from . import _derive, _instruments, _manifest, _root

HOST = "api.derive.xyz"
BASE = f"https://{HOST}/v3/"
VENUE = _instruments.DERIVE
PAGE = 1000  # the most rows `get_trade_history` and `get_liquidation_history` give at once
PER_SECOND = 4.0
RATE_LIMITED = -32000
NOT_FOUND = 12001
_RETRIES = (1.0, 2.0, 4.0, 8.0)
# Without an instrument named, the venue cuts a trade window to the 30 days ending at `to_timestamp`.
WINDOW_DAYS = 30


class Failed(Exception):
    """One day could not be read whole: nothing is written for it, and the run goes on to the next."""


def _transport(url: str, body: bytes) -> tuple[int, bytes]:
    """The one place this module opens a socket. Tests replace it with recorded answers."""
    request = urllib.request.Request(url, data=body, method="POST", headers={"User-Agent": "galata-history", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=60) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


class Client:
    """Derive's public methods, paced, with every request counted.

    An answer is data only when it is HTTP 200 **and** has `result`: the venue
    reports a refusal, a bad parameter and the rate limit all as HTTP 200 with
    `error` in the body.
    """

    def __init__(self, per_second: float = PER_SECOND):
        self.requests = 0
        self.bytes = 0
        self._gap = 1.0 / per_second
        self._next = 0.0
        self._lock = threading.Lock()

    def _wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            pause = self._next - now
            self._next = max(now, self._next) + self._gap
        if pause > 0:
            time.sleep(pause)

    def call(self, method: str, params: dict):
        """`result` of one public method, or `Failed` once its retries are spent."""
        if not method.startswith("public/"):
            raise Refused(f"{method} is not a public method: this command never calls a venue account")
        url = BASE + method
        if urlsplit(url).hostname != HOST:
            raise Refused(f"{url} is not Derive's public API")
        body = json.dumps(params, separators=(",", ":"), sort_keys=True).encode()
        last = "no answer"
        for pause in (*_RETRIES, None):
            self._wait()
            self.requests += 1
            try:
                status, answer = _transport(url, body)
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
                last = f"{type(e).__name__}"
            else:
                self.bytes += len(answer)
                parsed = self._parse(answer)
                error = parsed.get("error") if isinstance(parsed, dict) else None
                if status == 200 and error is None and isinstance(parsed, dict) and "result" in parsed:
                    return parsed["result"]
                if error is not None and error.get("code") not in (RATE_LIMITED,) and status == 200:
                    # A refusal of the question itself: asking again would be answered the same.
                    raise DeriveError(error.get("code"), f"{method}: {error.get('message')} ({error.get('data')})")
                last = f"HTTP {status}" + (f", error {error.get('code')} {error.get('message')}" if error else "")
            if pause is None:
                break
            time.sleep(pause)
        raise Failed(f"{method} gave no answer after {len(_RETRIES) + 1} tries ({last})")

    @staticmethod
    def _parse(answer: bytes):
        try:
            return json.loads(answer)
        except ValueError:
            return None


class DeriveError(Failed):
    """The venue refused the question, by its own code."""

    def __init__(self, code, message: str):
        super().__init__(message)
        self.code = code


# ---- one dataset, one day --------------------------------------------------------


def _ms(at: datetime) -> int:
    return int((at - datetime(1970, 1, 1, tzinfo=UTC)) / timedelta(milliseconds=1))


def _seconds(at: datetime) -> int:
    return _ms(at) // 1000


def paged_by_time(client: Client, method: str, filters: dict, lo: datetime, hi: datetime, list_key: str, stamp: str, identity) -> list[dict]:
    """Every row of `[lo, hi)`, newest first, walking `to_timestamp` back to each page's oldest row.

    Pages are not asked by number: the venue's count moves as rows arrive, and
    a deep page is slow. A row on a page's boundary millisecond is read twice
    and kept once, by `identity`. The first answer's count is what the walk
    must end with, or the day is not written.
    """
    until, first_count = _ms(hi) - 1, None
    seen: dict = {}
    while True:
        result = client.call(method, {**filters, "from_timestamp": _ms(lo), "to_timestamp": until, "page_size": PAGE})
        rows = result[list_key]
        if first_count is None:
            first_count = (result.get("pagination") or {}).get("count")
        before = len(seen)
        for row in rows:
            seen.setdefault(identity(row), row)
        if len(rows) < PAGE:
            break
        oldest = min(int(r[stamp]) for r in rows)
        if len(seen) == before and oldest >= until:
            raise Failed(f"{method}: more than {PAGE} rows share the millisecond {oldest}; the day cannot be paged by time")
        until = oldest
    if first_count is not None and first_count != len(seen):
        raise Failed(f"{method}: the venue counted {first_count} rows in the window and {len(seen)} were read")
    return list(seen.values())


def _trade_identity(row: dict):
    return (row.get("trade_id"), row.get("liquidity_role"), row.get("direction"))


def day_trades(client: Client, ticker: str, symbol: str, day: date) -> pl.DataFrame:
    lo, hi = _derive.bounds(day)
    rows = paged_by_time(client, "public/get_trade_history", {"instrument_name": symbol}, lo, hi, "trades", "timestamp", _trade_identity)
    return _derive.trades(rows, ticker, symbol, day)


def day_option_trades(client: Client, ticker: str, symbol: str, day: date) -> pl.DataFrame:
    lo, hi = _derive.bounds(day)
    filters = {"currency": ticker, "instrument_type": "option"}
    rows = paged_by_time(client, "public/get_trade_history", filters, lo, hi, "trades", "timestamp", _trade_identity)
    return _derive.option_trades(rows, ticker, day)


def day_candles(client: Client, ticker: str, symbol: str, day: date) -> pl.DataFrame:
    lo, hi = _derive.bounds(day)
    params = {"instrument_name": symbol, "start_timestamp": _seconds(lo), "end_timestamp": _seconds(hi) - 1, "period": 60}
    return _derive.candles(client.call("public/get_tradingview_chart_data", params), ticker, symbol, day)


def day_index(client: Client, ticker: str, symbol: str, day: date) -> pl.DataFrame:
    lo, hi = _derive.bounds(day)
    params = {"currency": ticker, "start_timestamp": _seconds(lo), "end_timestamp": _seconds(hi) - 1}
    rows = client.call("public/get_index_chart_data", {**params, "period": 60})
    if 0 < len(rows) <= _derive.SAMPLED_AT_MOST:
        # The index was observed every 15 minutes this day (MEASURED in `_derive`): read as the 15m bars it is.
        return _derive.index(client.call("public/get_index_chart_data", {**params, "period": 900}), ticker, day, "15m")
    return _derive.index(rows, ticker, day, "1m")


def month_funding(client: Client, ticker: str, symbol: str, month: date) -> pl.DataFrame:
    lo, hi = _derive.month_bounds(month)
    # The venue stamps an hour at its open and a row here is stamped at its end: the hours that end in the month open an hour earlier.
    hour = timedelta(hours=1)
    params = {"instrument_name": symbol, "start_timestamp": _ms(lo - hour), "end_timestamp": _ms(hi - hour) - 1, "period": 3600}
    rows = client.call("public/get_funding_rate_history", params)["funding_rate_history"]
    return _derive.funding(rows, ticker, symbol, month)


def day_liquidations(client: Client, ticker: str, symbol: str, day: date) -> pl.DataFrame:
    lo, hi = _derive.bounds(day)
    seen: dict[str, dict] = {}
    page, pages = 1, 1
    while page <= pages:
        result = client.call("public/get_liquidation_history", {"start_timestamp": _ms(lo), "end_timestamp": _ms(hi) - 1, "page": page, "page_size": PAGE})
        for auction in result["auctions"]:
            seen.setdefault(str(auction["auction_id"]), auction)
        pages = (result.get("pagination") or {}).get("num_pages") or 1
        page += 1
    return _derive.liquidations(list(seen.values()), day)


def all_settlements(client: Client, ticker: str) -> pl.DataFrame:
    return _derive.settlements(client.call("public/get_option_settlement_prices", {"currency": ticker})["expiries"], ticker)


def all_instruments(client: Client, as_of: date) -> pl.DataFrame:
    """Every instrument the venue lists, live and expired: its `expired` flag selects one or the other, never both."""
    listed: list[dict] = []
    for kind, expired_too in (("perp", False), ("erc20", False), ("option", True)):
        for expired in (False, True) if expired_too else (False,):
            page, pages = 1, 1
            while page <= pages:
                try:
                    result = client.call("public/get_all_instruments", {"instrument_type": kind, "expired": expired, "page": page, "page_size": PAGE})
                except DeriveError as e:
                    if e.code == NOT_FOUND:
                        break  # an empty listing is answered as "not found"
                    raise
                listed += result["instruments"]
                pages = (result.get("pagination") or {}).get("num_pages") or 1
                page += 1
    return _derive.instruments(listed, as_of)


DAILY = {"trades": day_trades, "option_trades": day_option_trades, "candles": day_candles, "index": day_index, "liquidations": day_liquidations}


def _today() -> date:
    return datetime.now(UTC).date()


# ---- the run -----------------------------------------------------------------


def _write(frame: pl.DataFrame, path: Path) -> str:
    """The day file, written under a temporary name and renamed; its sha256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    frame.write_parquet(tmp)
    digest = hashlib.sha256(tmp.read_bytes()).hexdigest()
    tmp.replace(path)
    return digest


def _digest(frame: pl.DataFrame) -> str:
    import io

    buffer = io.BytesIO()
    frame.write_parquet(buffer)
    return hashlib.sha256(buffer.getvalue()).hexdigest()


def _source(kind: str, ticker: str) -> str:
    method = {
        "trades": "get_trade_history", "option_trades": "get_trade_history", "candles": "get_tradingview_chart_data",
        "index": "get_index_chart_data", "funding": "get_funding_rate_history", "settlements": "get_option_settlement_prices",
        "liquidations": "get_liquidation_history", "instruments": "get_all_instruments",
    }[kind]  # fmt: skip
    return f"{BASE}public/{method}"


def _symbol(kind: str, ticker: str) -> str:
    if ticker == _instruments.ALL:
        return _instruments.ALL
    perp = _instruments.instrument(VENUE, ticker).symbol
    return perp if kind in ("trades", "candles", "funding") else ticker


def first_day(kind: str, ticker: str) -> date:
    """The first day worth asking: the dataset's start at the venue, and for a ticker its listing."""
    start = _instruments.ARCHIVE_FROM[(VENUE, kind)]
    if ticker == _instruments.ALL:
        return start
    return max(start, _instruments.instrument(VENUE, ticker).listed if kind != "funding" else start)


def _tickers(args) -> list[str]:
    venue_wide = args.kind in _instruments.VENUE_WIDE
    if venue_wide:
        if [t for t in args.tickers if t != _instruments.ALL]:
            raise Refused(f"{args.kind} on {VENUE} is the venue's, not a ticker's: name no ticker")
        return [_instruments.ALL]
    if not args.tickers:
        held = sorted(t for v, t in _instruments.INSTRUMENTS if v == VENUE)
        raise Refused(f"name the {VENUE} tickers; it lists {', '.join(held)}")
    for ticker in args.tickers:
        _instruments.instrument(VENUE, ticker)
    return list(args.tickers)


def run(args, say) -> int:
    """One `fetch` on `derive-xyz`: plan the days, say or ask each, and write what was read whole."""
    from . import fetch

    _derive.refuse_kind(args.kind)
    if args.all or args.budget is not None or args.newest_first:
        raise Refused(f"--all, --budget and --newest-first are not for {VENUE}: its history is free and asked by ticker")
    tickers = _tickers(args)
    store, _ = _root.resolve()
    fetch._refuse_inside_the_record(store)
    today = _today()
    held = {(r["ticker"], r["date"]): r for r in _manifest.read(store).filter((pl.col("venue") == VENUE) & (pl.col("kind") == args.kind)).iter_rows(named=True)}
    client = Client()

    if args.kind == "instruments":
        return _run_instruments(args, say, store, client, today, held)
    first, last = getattr(args, "from"), args.to
    if first is None or last is None:
        raise Refused(f"{args.kind} on {VENUE} needs --from and --to")
    fetch._remember_sampling(store, args)

    monthly = args.kind in _instruments.MONTHLY
    work: list[tuple[str, date]] = []
    before: list[tuple[str, date]] = []
    skipped = 0
    for ticker in tickers:
        start = first_day(args.kind, ticker)
        if monthly:
            # A month is asked once it has ended, and held under its first day.
            days = sorted({d.replace(day=1) for d in fetch.days_between(first.replace(day=1), last)})
            running = [d for d in days if (d + timedelta(days=32)).replace(day=1) > today]
            days = [d for d in days if d not in running]
            if running:
                say(f"{args.kind} {VENUE} {ticker}: {running[0]:%Y-%m} is still running and is not fetched")
        else:
            days = fetch.days_between(first, last)
            if days and days[-1] >= today:
                say(f"{args.kind} {VENUE} {ticker}: {today} is today, UTC, and later days have not happened; they are not fetched")
                days = [d for d in days if d < today]
            chosen = fetch.declared(days, args.days, args.sample)
            days = days if chosen is None else chosen
        early = [d for d in days if d < (start.replace(day=1) if monthly else start)]
        if early:
            say(f"{args.kind} on {VENUE} begins {start} for {ticker}: {len(early)} earlier day(s) are recorded absent, not asked")
        for day in days:
            row = held.get((ticker, day))
            wanted = row is None or (row["status"] == "absent" and args.refetch_absent) or (row["status"] in ("ok", "mismatch") and args.refetch)
            if not wanted:
                skipped += 1
            elif day in early:
                before.append((ticker, day))
            else:
                work.append((ticker, day))

    if args.dry_run:
        return _dry_run(args, say, client, work, before, skipped, tickers)

    now = datetime.now(UTC)
    base = {"kind": args.kind, "venue": VENUE, "bytes": None, "sha256": None, "published_sha256": None, "fetched_at_recv": now, "rows": None}
    pending = [{**base, "ticker": t, "date": d, "url": _source(args.kind, t), "status": "absent"} for t, d in before]
    failed = 0
    settled: dict[str, pl.DataFrame] = {}
    for ticker, day in work:
        began, asked, size = time.perf_counter(), client.requests, client.bytes
        symbol = _symbol(args.kind, ticker)
        row = {**base, "ticker": ticker, "date": day, "url": _source(args.kind, ticker), "fetched_at_recv": datetime.now(UTC)}
        try:
            if args.kind == "settlements":
                if ticker not in settled:
                    settled[ticker] = all_settlements(client, ticker)
                frame = settled[ticker].filter(pl.col("expiry") == day)
            elif monthly:
                frame = month_funding(client, ticker, symbol, day)
            else:
                frame = DAILY[args.kind](client, ticker, symbol, day)
        except _derive.Unparsed as e:
            failed += 1
            kept = held.get((ticker, day))
            pending.append({**(kept if kept and kept["status"] == "ok" else row), "fetched_at_recv": row["fetched_at_recv"], "status": "mismatch"})
            say(f"{day} {args.kind} {VENUE} {ticker} MISMATCH: {e}; nothing is written for the day")
            continue
        except Failed as e:
            failed += 1
            say(f"{day} {args.kind} {VENUE} {ticker} FAILED: {e}; nothing is written for the day")
            continue
        row["bytes"] = client.bytes - size
        if frame.is_empty() and args.kind in ("settlements", "funding"):
            # No expiry that day, or a month the venue holds no hour of: asked, and the venue has none.
            pending.append({**row, "status": "absent"})
            say(f"{day} {args.kind} {VENUE} {ticker} absent")
            continue
        kept = held.get((ticker, day))
        if kept is not None and kept["status"] == "ok" and kept["sha256"] != _digest(frame):
            failed += 1
            pending.append({**kept, "fetched_at_recv": row["fetched_at_recv"], "status": "mismatch"})
            say(f"{day} {args.kind} {VENUE} {ticker} MISMATCH: the venue's answer changed since {kept['fetched_at_recv']:%Y-%m-%d}; the held day is kept")
            continue
        digest = _write(frame, _manifest.day_path(store, args.kind, VENUE, ticker, day))
        pending.append({**row, "sha256": digest, "rows": frame.height, "status": "ok"})
        say(f"{day} {args.kind} {VENUE} {ticker} ok {frame.height:,} rows, {client.requests - asked} request(s), {time.perf_counter() - began:.1f}s")
        if len(pending) >= 50:
            _manifest.upsert(store, pending)
            pending = []
    if pending:
        _manifest.upsert(store, pending)
    say(
        f"{len(work)} {'month' if monthly else 'day'}(s) asked in {client.requests} request(s), {failed} failed or mismatched; "
        f"{len(before)} before the dataset's first day; {skipped} already in the manifest"
    )
    return 1 if failed else 0


def _run_instruments(args, say, store: Path, client: Client, today: date, held: dict) -> int:
    """The listing as it stands now, held under today's date: the one kind that is a snapshot, not a day's events."""
    if getattr(args, "from") is not None or args.to is not None or args.days or args.sample:
        raise Refused(f"instruments on {VENUE} is the listing as it stands now: it takes no --from, --to, --days or --sample")
    if args.dry_run:
        say(f"instruments {VENUE}: the whole listing, live and expired, about 30 requests at {PAGE} instruments each; nothing asked")
        return 0
    ticker = _instruments.ALL
    row = {"kind": "instruments", "venue": VENUE, "ticker": ticker, "date": today, "url": _source("instruments", ticker),
           "published_sha256": None, "fetched_at_recv": datetime.now(UTC)}  # fmt: skip
    try:
        frame = all_instruments(client, today)
    except Failed as e:
        say(f"{today} instruments {VENUE} FAILED: {e}; nothing is written")
        return 1
    digest = _write(frame, _manifest.day_path(store, "instruments", VENUE, ticker, today))
    _manifest.upsert(store, [{**row, "bytes": client.bytes, "sha256": digest, "rows": frame.height, "status": "ok"}])
    counts = dict(frame.group_by("instrument_type").len().iter_rows())
    say(f"{today} instruments {VENUE} ok {frame.height:,} rows ({', '.join(f'{k} {v:,}' for k, v in sorted(counts.items()))}), {client.requests} request(s)")
    return 0


def _dry_run(args, say, client: Client, work, before, skipped, tickers) -> int:
    """What a run would ask, in requests. The venue is asked only for counts, one row at a time; nothing is written."""
    total = 0
    for ticker in tickers:
        days = sorted(d for t, d in work if t == ticker)
        if not days:
            continue
        rows = None
        if args.kind in ("trades", "option_trades"):
            filters = {"instrument_name": _symbol(args.kind, ticker)} if args.kind == "trades" else {"currency": ticker, "instrument_type": "option"}
            rows = sum(_count(client, "public/get_trade_history", filters, lo, hi) for lo, hi in _windows(days, None if args.kind == "trades" else WINDOW_DAYS))
            requests = len(days) + rows // PAGE
        elif args.kind == "liquidations":
            requests = len(days)
        elif args.kind == "settlements":
            requests = 1
        elif args.kind == "index":
            requests = len(days)  # twice that for the days observed every 15 minutes
        else:
            requests = len(days)
        total += requests
        stated = f", {rows:,} rows at the venue (two per trade)" if rows is not None else ""
        say(
            f"{args.kind} {VENUE} {ticker}: {len(days)} {'month' if args.kind in _instruments.MONTHLY else 'day'}(s), {days[0]} to {days[-1]}, "
            f"about {requests:,} request(s){stated}; its history begins {first_day(args.kind, ticker)}"
        )
    early = f"; {len(before)} before the dataset's first day would be recorded absent" if before else ""
    say(
        f"{len(work)} {'month' if args.kind in _instruments.MONTHLY else 'day'}(s) to fetch in about {total:,} request(s), about {total / PER_SECOND / 60:,.1f} minute(s) at {PER_SECOND:g} a second"
        f"{early}; {skipped} already in the manifest; nothing written"
    )
    return 0


def _windows(days: list[date], most: int | None):
    """Consecutive runs of days as `[lo, hi)` windows, none longer than `most` days."""
    run_start = previous = days[0]
    for day in [*days[1:], None]:
        if day is None or (day - previous).days != 1 or (most and (day - run_start).days >= most):
            yield _derive.bounds(run_start)[0], _derive.bounds(previous)[1]
            run_start = day
        previous = day


def _count(client: Client, method: str, filters: dict, lo: datetime, hi: datetime) -> int:
    result = client.call(method, {**filters, "from_timestamp": _ms(lo), "to_timestamp": _ms(hi) - 1, "page_size": 1})
    return (result.get("pagination") or {}).get("count") or 0
