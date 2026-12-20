"""`galata-history fetch funding hyperliquid ...`: Hyperliquid's settled hourly funding, from its public API, a month at a time.

The bucket (`hyperliquid-s3`) holds fills and nothing of funding, so a month is a query:

    month M ──▶ POST /info {"type": "fundingHistory", coin, startTime = M's first instant, endTime = M's last ms}
            ──▶ at most 500 rows; the next request starts an hour after the newest row held
            ──▶ until the month is covered or an answer comes back short
            ──▶ one row per settled hour (`_hyperliquid_api`) ──▶ month file ──▶ manifest row

- **The public info method only, no credential.** Every request is a POST of `fundingHistory` to
  `https://api.hyperliquid.xyz/info`; any other host or request type is refused before a socket
  opens. No wallet, key or token is read.
- **Paced, one request at a time.** The method is free, but each request costs weight on the
  caller's address, and that address may be shared with a capture. The pace is `--pace` seconds
  between requests, 10 by default: about 270 weight a minute against the venue's 1,200 an address.
- **Refused for the rate limit (HTTP 429):** the run waits 60 s and asks again. A second refusal
  for one instrument stops that instrument, naming the months it leaves; the others go on.
- **A month is `ok` only when it has ended and its whole window was read.** A running month is not
  fetched, as Derive's funding is not. A month the venue answers with no row is `absent`. A refetch
  that differs from the held month is `mismatch`, and the held month is kept.
- **A ticker is asked from its listing** (hyperliquid-s3's): months before it are recorded `absent`
  without a request.
"""

import hashlib
import io
import json
import time
import urllib.error
import urllib.request
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import polars as pl

from .._errors import Refused
from . import _hyperliquid_api, _instruments, _manifest, _root

HOST = "api.hyperliquid.xyz"
URL = f"https://{HOST}/info"
VENUE = _instruments.HYPERLIQUID_API
PAGE = 500  # the most rows one `fundingHistory` answer holds (MEASURED)
PACE = 10.0  # seconds between requests
BACK_OFF = 60.0  # seconds after a refusal for the rate limit
RATE_LIMITED = 429
_RETRIES = (2.0, 4.0, 8.0)  # for a transport error or a 5xx; never for 429


class Failed(Exception):
    """One month could not be read whole: nothing is written for it, and the run goes on to the next."""


class Limited(Failed):
    """The venue refused for the rate limit twice in a row: the instrument's run stops."""


def _transport(url: str, body: bytes) -> tuple[int, bytes]:
    """The one place this module opens a socket. Tests replace it."""
    request = urllib.request.Request(url, data=body, method="POST", headers={"User-Agent": "galata-history", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=60) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def _today() -> date:
    return datetime.now(UTC).date()


class Client:
    """The public `fundingHistory` method, one request at a time at a fixed pace, every request counted."""

    def __init__(self, pace: float = PACE):
        if not pace > 0:
            raise Refused(f"--pace {pace}: a number of seconds above zero")
        self.pace = pace
        self.requests = 0
        self.bytes = 0
        self._next = 0.0

    def _wait(self) -> None:
        now = time.monotonic()
        if self._next > now:
            time.sleep(self._next - now)
        self._next = max(now, self._next) + self.pace

    def funding_history(self, coin: str, start_ms: int, end_ms: int) -> list:
        body = {"type": "fundingHistory", "coin": coin, "startTime": start_ms, "endTime": end_ms}
        return self._call(body)

    def _call(self, body: dict):
        if body.get("type") != "fundingHistory":
            raise Refused(f"{body.get('type')!r} is not the public fundingHistory method: this command asks nothing else")
        if urlsplit(URL).hostname != HOST:
            raise Refused(f"{URL} is not Hyperliquid's info API")
        payload = json.dumps(body, separators=(",", ":"), sort_keys=True).encode()
        limited, last = 0, "no answer"
        retries = list(_RETRIES)
        while True:
            self._wait()
            self.requests += 1
            try:
                status, answer = _transport(URL, payload)
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
                status, answer, last = None, b"", type(e).__name__
            if status == 200:
                self.bytes += len(answer)
                try:
                    return json.loads(answer)
                except ValueError:
                    last = "an answer that is not JSON"
            elif status == RATE_LIMITED:
                limited += 1
                if limited >= 2:
                    raise Limited(f"refused for the rate limit twice, {BACK_OFF:g} s apart")
                time.sleep(BACK_OFF)
                continue
            elif status is not None:
                last = f"HTTP {status}"
            if not retries:
                raise Failed(f"fundingHistory gave no answer after {len(_RETRIES) + 1} tries ({last})")
            time.sleep(retries.pop(0))


def _ms(at: datetime) -> int:
    return int((at - datetime(1970, 1, 1, tzinfo=UTC)) / timedelta(milliseconds=1))


def month_funding(client: Client, ticker: str, symbol: str, month: date) -> tuple[pl.DataFrame, int]:
    """Every settlement whose hour falls in `month`, and the requests it took."""
    lo, hi = _hyperliquid_api.month_bounds(month)
    asked, rows, start = client.requests, [], _ms(lo)
    end = _ms(hi) - 1
    while True:
        page = client.funding_history(symbol, start, end)
        if not isinstance(page, list):
            raise _hyperliquid_api.Unparsed(f"fundingHistory answered {type(page).__name__}, not a list")
        rows += page
        if len(page) < PAGE:
            break
        newest = _hyperliquid_api.hour_of(max(int(r["time"]) for r in page))
        nxt = _ms(newest + _hyperliquid_api.HOUR)
        if nxt <= start or nxt > end:
            break
        start = nxt
    return _hyperliquid_api.funding(rows, ticker, symbol, month), client.requests - asked


def months_between(first: date, last: date) -> list[date]:
    out, m = [], first.replace(day=1)
    while m <= last:
        out.append(m)
        m = (m + timedelta(days=32)).replace(day=1)
    return out


def _write(frame: pl.DataFrame, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    frame.write_parquet(tmp)
    digest = hashlib.sha256(tmp.read_bytes()).hexdigest()
    tmp.replace(path)
    return digest


def _digest(frame: pl.DataFrame) -> str:
    buffer = io.BytesIO()
    frame.write_parquet(buffer)
    return hashlib.sha256(buffer.getvalue()).hexdigest()


def _tickers(args) -> list[str]:
    if not args.tickers:
        held = sorted(t for v, t in _instruments.INSTRUMENTS if v == _instruments.HYPERLIQUID)
        raise Refused(f"name the {VENUE} tickers; it lists {', '.join(held)}")
    for ticker in args.tickers:
        _instruments.instrument(VENUE, ticker)
    return list(dict.fromkeys(args.tickers))


def _requests_for(month: date, start: date) -> int:
    """The requests one month takes: its hours over the page size, rounded up, from the listing on."""
    lo, hi = _hyperliquid_api.month_bounds(month)
    begin = max(lo, datetime(start.year, start.month, start.day, tzinfo=UTC))
    hours = int((hi - begin) / _hyperliquid_api.HOUR)
    return max(1, -(-hours // PAGE))


def run(args, say) -> int:
    """One `fetch funding hyperliquid`: plan the months, say or ask each, and write what was read whole."""
    from . import fetch

    if args.kind not in _instruments.HYPERLIQUID_API_KINDS:
        raise Refused(f"{VENUE} is Hyperliquid's API for {', '.join(_instruments.HYPERLIQUID_API_KINDS)} only; {args.kind} is under {_instruments.HYPERLIQUID}")
    if args.all or args.budget is not None or args.newest_first or args.days or args.sample or args.jobs not in (None, 1):
        raise Refused(f"--all, --budget, --newest-first, --days, --sample and --jobs are not for {VENUE}: its months are asked one request at a time")
    tickers = _tickers(args)
    first, last = getattr(args, "from"), args.to
    if first is None or last is None:
        raise Refused(f"funding on {VENUE} needs --from and --to")
    client = Client(args.pace if args.pace is not None else PACE)
    store, _ = _root.resolve()
    fetch._refuse_inside_the_record(store)
    today = _today()
    held = {(r["ticker"], r["date"]): r for r in _manifest.read(store).filter((pl.col("venue") == VENUE) & (pl.col("kind") == args.kind)).iter_rows(named=True)}

    work: list[tuple[str, date]] = []
    before: list[tuple[str, date]] = []
    skipped = 0
    for ticker in tickers:
        start = _instruments.first_day(VENUE, args.kind, ticker)
        months = months_between(first, last)
        running = [m for m in months if (m + timedelta(days=32)).replace(day=1) > today]
        months = [m for m in months if m not in running]
        if running:
            say(f"funding {VENUE} {ticker}: {running[0]:%Y-%m} is still running and is not fetched")
        early = [m for m in months if (m + timedelta(days=32)).replace(day=1) <= start]
        if early:
            say(f"funding on {VENUE} begins {start} for {ticker}: {len(early)} earlier month(s) are recorded absent, not asked")
        for month in months:
            row = held.get((ticker, month))
            wanted = row is None or (row["status"] == "absent" and args.refetch_absent) or (row["status"] in ("ok", "mismatch") and args.refetch)
            if not wanted:
                skipped += 1
            elif month in early:
                before.append((ticker, month))
            else:
                work.append((ticker, month))

    if args.dry_run:
        total = 0
        for ticker in tickers:
            start = _instruments.first_day(VENUE, args.kind, ticker)
            mine = sorted(m for t, m in work if t == ticker)
            if not mine:
                continue
            requests = sum(_requests_for(m, start) for m in mine)
            total += requests
            say(f"funding {VENUE} {ticker}: {len(mine)} month(s), {mine[0]:%Y-%m} to {mine[-1]:%Y-%m}, about {requests} request(s); listed {start}")
        say(
            f"{len(work)} month(s) to fetch in about {total} request(s), about {total * client.pace / 60:.0f} minute(s) at one every {client.pace:g} s"
            f"{f'; {len(before)} before a listing would be recorded absent' if before else ''}; {skipped} already in the manifest; nothing asked, nothing written"
        )
        return 0

    base = {"kind": args.kind, "venue": VENUE, "url": URL, "published_sha256": None, "bytes": None, "sha256": None, "rows": None}
    pending = [{**base, "ticker": t, "date": m, "fetched_at_recv": datetime.now(UTC), "status": "absent"} for t, m in before]
    failed, stopped = 0, {}
    for ticker, month in work:
        if ticker in stopped:
            stopped[ticker].append(month)
            continue
        began, size = time.perf_counter(), client.bytes
        symbol = _instruments.instrument(VENUE, ticker).symbol
        row = {**base, "ticker": ticker, "date": month, "fetched_at_recv": datetime.now(UTC)}
        try:
            frame, requests = month_funding(client, ticker, symbol, month)
        except Limited as e:
            failed += 1
            stopped[ticker] = [month]
            say(f"{month:%Y-%m} funding {VENUE} {ticker} STOPPED: {e}; its later months are not asked")
            continue
        except (Failed, _hyperliquid_api.Unparsed) as e:
            failed += 1
            say(f"{month:%Y-%m} funding {VENUE} {ticker} FAILED: {e}; nothing is written for the month")
            continue
        row["bytes"] = client.bytes - size
        if frame.is_empty():
            pending.append({**row, "status": "absent"})
            say(f"{month:%Y-%m} funding {VENUE} {ticker} absent, {requests} request(s)")
            continue
        kept = held.get((ticker, month))
        if kept is not None and kept["status"] == "ok" and kept["sha256"] != _digest(frame):
            failed += 1
            pending.append({**kept, "fetched_at_recv": row["fetched_at_recv"], "status": "mismatch"})
            say(f"{month:%Y-%m} funding {VENUE} {ticker} MISMATCH: the venue's answer changed since {kept['fetched_at_recv']:%Y-%m-%d}; the held month is kept")
            continue
        digest = _write(frame, _manifest.day_path(store, args.kind, VENUE, ticker, month))
        pending.append({**row, "sha256": digest, "rows": frame.height, "status": "ok"})
        say(f"{month:%Y-%m} funding {VENUE} {ticker} ok {frame.height} hours, {requests} request(s), {time.perf_counter() - began:.1f}s")
        if len(pending) >= 50:
            _manifest.upsert(store, pending)
            pending = []
    if pending:
        _manifest.upsert(store, pending)
    for ticker, months in stopped.items():
        say(f"funding {VENUE} {ticker} stopped for the rate limit: {', '.join(f'{m:%Y-%m}' for m in months)} left to fetch; run again to continue")
    say(
        f"{len(work)} month(s) asked in {client.requests} request(s), {failed} failed, stopped or mismatched; {len(before)} before a listing; {skipped} already in the manifest"
    )
    return 1 if failed else 0
