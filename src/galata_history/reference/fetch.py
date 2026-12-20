"""`galata-history fetch`: a venue's published history, one day at a time, into the reference store.

**Public data only, never a venue account.** It downloads published archives
from the hosts in `HOSTS`, Hyperliquid's fills from its requester-pays bucket
(`S3_HOSTS`, its three prefixes only), and Derive's history from its public
API (`derive`). It never loads a wallet, a session key or an exchange API
key. The one credential it uses is the AWS identity that pays for
Hyperliquid's bucket: taken from the AWS credential chain, held in memory,
never written. The readers do not import this module, so loading never opens
a socket.

    galata-history fetch depth binance-um BTC ETH --from 2023-01-01 --to 2026-09-26 --dry-run
    galata-history fetch book bybit-linear BTC --from 2023-01-18 --to 2026-09-26 --sample weekly:wed
    galata-history fetch trades okx-swap BTC ETH --from 2023-01-02 --to 2026-09-26 --days 2026-09-26  # files of 09-26 and 09-27
    galata-history fetch update --dry-run   # every series held, from its last day to yesterday
    AWS_PROFILE=my-sso galata-history fetch candles hyperliquid-s3 BTC CL --from 2026-09-21 --to 2026-09-27 --sample every:1 --dry-run

- **Idempotent**: a day whose manifest row is `ok` is skipped; `--refetch`
  asks again and records `mismatch` if the bytes changed, keeping the old day.
- **Checked**: Binance's published `.CHECKSUM` must match the bytes, or the
  day is `mismatch` and nothing is written.
- **Absence stated**: HTTP 404 is `absent`, not asked again without
  `--refetch-absent`.
- **Declared days** for the heavy kinds: Bybit's book is 93 MB zipped a day
  for BTC and Binance's aggTrades 10 MB (2026-09); without `--days` or
  `--sample` the command refuses, stating what the whole range would cost.
- **hyperliquid-s3** is built, not copied: each day's 25 hour files are
  listed, downloaded once and read into every asked ticker's 1m bars and
  the day's gaps (`run_hyperliquid`). The bucket bills the requester, so it
  is signed (`Signer`: botocore's credential chain, the `[hyperliquid]`
  extra), always on declared days, and `--dry-run` and the refusal state the
  files, bytes and dollars still to download.
- **Its hour files are kept** (`_raw`): each download lands under the
  store's `raw/hyperliquid-s3/` at the bucket's key, with its row in the
  object ledger, and a day is built from disk. A held file is never asked
  for again, so another ticker of a day already fetched, or a day rebuilt,
  sends no request and needs no credentials. A `partial` day (an hour a
  gap) asks for its missing hours again only with `--refetch-absent`; an
  hour file whose bytes changed, in the bucket on `--refetch` or on disk,
  makes the day `mismatch`, and the held day is kept.
"""

import argparse
import hashlib
import http.client
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import polars as pl

from .. import _data
from .._errors import Refused
from . import _events, _hyperliquid, _instruments, _manifest, _raw, _root, _sources

# s3-ap-northeast-1.amazonaws.com is the bucket behind data.binance.vision, asked only for its listing.
HOSTS = ("data.binance.vision", "s3-ap-northeast-1.amazonaws.com", "public.bybit.com", "quote-saver.bycsi.com", "static.okx.com")
HEAVY = {("bybit-linear", "book"), ("binance-um", "trades"), ("okx-swap", "trades")}
MAX_JOBS = 4
MAX_JOBS_LIGHT = 64  # for the kinds of a few kilobytes a file: latency-bound, not bandwidth
_FLUSH = 500  # manifest rows written together
_WEEKDAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
_RETRIES = (1.0, 2.0, 4.0)


class Response:
    def __init__(self, status: int, body: bytes = b"", size: int | None = None, headers: dict[str, str] | None = None):
        self.status, self.body, self.size = status, body, size
        self.headers = headers or {}


def _transport(url: str, method: str, agent: str = "galata-history", headers: dict[str, str] | None = None) -> Response:
    """The one place a socket opens. Tests replace it with a fixture archive."""
    # A symbol in another script (币安人生USDT) is percent-encoded; an encoded URL is left as it is.
    url = urllib.parse.quote(url, safe=":/?&=%~+")
    request = urllib.request.Request(url, method=method, headers={"User-Agent": agent, **(headers or {})})
    try:
        with urllib.request.urlopen(request, timeout=120) as r:
            body = r.read() if method == "GET" else b""
            length = r.headers.get("Content-Length")
            answer = {k.lower(): v for k, v in r.headers.items()}
            return Response(r.status, body, int(length) if length else len(body), answer)
    except urllib.error.HTTPError as e:
        return Response(e.code, e.read())


def get(
    url: str,
    method: str = "GET",
    *,
    hosts: tuple[str, ...] = HOSTS,
    agent: str = "galata-history",
    headers=None,
) -> Response:
    """A listed host's answer, retried on a network error, a truncated body or a 5xx; any other host is refused.

    `headers`, when given, is a function of the URL and method returning the
    request's headers, asked again on every attempt: a signature is dated.
    """
    host = urlsplit(url).hostname
    if host not in hosts:
        raise Refused(f"{host} is not an archive this command fetches from; it fetches from {', '.join(hosts)}")
    for pause in (*_RETRIES, None):
        try:
            if headers is None:
                response = _transport(url, method, agent)
            else:
                response = _transport(url, method, agent, headers(method, url))
        # A body cut off mid-transfer (IncompleteRead) is retried like any network error.
        except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.IncompleteRead):
            if pause is None:
                raise
            time.sleep(pause)
            continue
        if response.status < 500 or pause is None:
            return response
        time.sleep(pause)
    raise AssertionError("unreachable")


def listing(prefix: str) -> tuple[list[str], list[str]]:
    """The archive's sub-prefixes and keys one level under `prefix`, every page of them."""
    import re as _re

    prefixes: list[str] = []
    keys: list[str] = []
    marker = ""
    while True:
        response = get(_sources.listing_url(prefix, marker))
        if response.status != 200:
            raise Refused(f"the archive's listing of {prefix} answered HTTP {response.status}")
        text = response.body.decode()
        prefixes += [p for p in _re.findall(r"<Prefix>([^<]*)</Prefix>", text) if p != prefix]
        keys += _re.findall(r"<Key>([^<]*)</Key>", text)
        if "<IsTruncated>true</IsTruncated>" not in text:
            return prefixes, keys
        found = _re.search(r"<NextMarker>([^<]*)</NextMarker>", text)
        marker = found.group(1) if found else (keys or prefixes)[-1]


def universe(kind: str) -> list[str]:
    """Every USDT perpetual the archive holds a kind for, as base-asset tickers, delisted ones included."""
    prefixes, _ = listing(_sources.monthly_prefix(kind))
    symbols = sorted(p.rstrip("/").rsplit("/", 1)[1] for p in prefixes)
    return [s.removesuffix("USDT") for s in symbols if s.endswith("USDT") and len(s) > 4]


# ---- hyperliquid-s3: Hyperliquid's own fills, from a requester-pays bucket ----------------------

# The one bucket asked with a signature, and only for its three prefixes (`_hyperliquid.allowed`).
S3_HOSTS = (_hyperliquid.HOST,)
# ap-northeast-1's published rates (MEASURED in `_instruments`): transfer to the internet per GB,
# then each GET and each LIST. The requester pays them, so the estimate is the user's bill.
TRANSFER_USD_PER_GB = 0.114
GET_USD = 0.0037 / 10_000
LIST_USD = 0.0047 / 1_000
_NO_CREDENTIALS = (
    "no AWS credentials were found, and the bucket is requester-pays: set AWS_PROFILE to a profile in "
    "~/.aws/config or ~/.aws/credentials (an SSO profile after aws sso login), or AWS_ACCESS_KEY_ID and "
    "AWS_SECRET_ACCESS_KEY"
)


class Signer:
    """SigV4 for the bucket, from botocore's credential chain; the credentials stay in memory, never named."""

    def __init__(self):
        try:
            from botocore.auth import S3SigV4Auth
            from botocore.awsrequest import AWSRequest
            from botocore.session import Session
        except ImportError:
            raise Refused("hyperliquid-s3 signs with botocore: install the extra with uv sync --extra hyperliquid") from None
        self._auth, self._request = S3SigV4Auth, AWSRequest
        self.profile = os.environ.get("AWS_PROFILE") or "default"
        try:
            credentials = Session().get_credentials()
        except Exception as e:  # noqa: BLE001 -- the chain's errors (SSO, profiles) are named by type only
            raise self._unloadable(e) from None
        if credentials is None:
            raise Refused(_NO_CREDENTIALS)
        self._credentials = credentials

    def _unloadable(self, e: Exception) -> Refused:
        return Refused(
            f"the AWS credentials of profile {self.profile} could not be loaded ({type(e).__name__}); "
            f"for an SSO profile, run aws sso login --profile {self.profile}"
        )

    def __call__(self, method: str, url: str) -> dict[str, str]:
        try:
            # Refreshed here if they expire during a long fetch.
            frozen = self._credentials.get_frozen_credentials()
        except Exception as e:  # noqa: BLE001
            raise self._unloadable(e) from None
        request = self._request(method=method, url=url, headers={"x-amz-request-payer": "requester"})
        self._auth(frozen, "s3", _hyperliquid.REGION).add_auth(request)
        return dict(request.headers.items())


def _signer() -> Signer:
    """The run's signer. Tests replace it."""
    return Signer()


class _LazySigner:
    """The run's signer, made at its first request: a run built wholly from held files asks for no credentials."""

    def __init__(self):
        self._made = None

    def _real(self):
        if self._made is None:
            self._made = _signer()
        return self._made

    @property
    def profile(self) -> str:
        return getattr(self._real(), "profile", "?")

    def __call__(self, method: str, url: str) -> dict[str, str]:
        return self._real()(method, url)


def s3(path: str, sign, method: str = "GET") -> Response:
    """One signed request to the bucket: a key, or `?list-type=2&prefix=...`, only under the three prefixes."""
    asked = urllib.parse.parse_qs(path[1:]).get("prefix", [""])[0] if path.startswith("?") else path
    if not _hyperliquid.allowed(asked):
        raise Refused(
            f"{asked!r} is outside what hyperliquid-s3 reads: s3://{_hyperliquid.BUCKET}/ under "
            + ", ".join(f"{p}/hourly/" for p in _hyperliquid.PREFIXES)
        )
    response = get(f"https://{_hyperliquid.HOST}/{path}", method, hosts=S3_HOSTS, headers=sign)
    if response.status in (401, 403):
        raise Refused(f"the bucket answered HTTP {response.status} ({_s3_code(response)}) for {asked}; is profile {getattr(sign, 'profile', '?')} logged in?")
    return response


def _s3_code(response: Response) -> str:
    import re as _re

    found = _re.search(rb"<Code>([^<]*)</Code>", response.body or b"")
    return found.group(1).decode() if found else "no error code"


def s3_listing(directory: str, sign) -> tuple[dict[str, tuple[int, str]], int]:
    """Every key under a day's directory, with its size and ETag, and the LIST requests it took."""
    from xml.etree import ElementTree

    files: dict[str, tuple[int, str]] = {}
    token, calls = None, 0
    while True:
        query = f"?list-type=2&prefix={urllib.parse.quote(directory, safe='')}"
        if token:
            query += f"&continuation-token={urllib.parse.quote(token, safe='')}"
        response = s3(query, sign)
        calls += 1
        if response.status != 200:
            raise Refused(f"the bucket's listing of {directory} answered HTTP {response.status} ({_s3_code(response)})")
        root = ElementTree.fromstring(response.body)
        local = {el: el.tag.rsplit("}", 1)[-1] for el in root.iter()}
        for item in (el for el, name in local.items() if name == "Contents"):
            fields = {local[c]: c.text or "" for c in item}
            files[fields["Key"]] = (int(fields["Size"]), fields["ETag"].strip('"'))
        truncated = next((el.text for el, name in local.items() if name == "IsTruncated"), "false")
        if truncated != "true":
            return files, calls
        token = next((el.text for el, name in local.items() if name == "NextContinuationToken"), None)
        if not token:
            raise Refused(f"the bucket's listing of {directory} is truncated without a continuation token")


def estimate(files: int, size: int, lists: int = 0) -> float:
    """What a fetch costs the requester, in USD, at the rates above."""
    return size / 1e9 * TRANSFER_USD_PER_GB + files * GET_USD + lists * LIST_USD


def run_hyperliquid(args, say) -> int:
    """`galata-history fetch candles hyperliquid-s3 TICKER...`: each day's hour files, kept and read once.

    A day's hour files are first made **held** (`_hold`: downloaded into the
    store's raw folder, each with its row in the object ledger), then the
    day is **built** from disk (`_build_hyperliquid_day`). A file already
    held is never asked for again, so a ticker added later, or a day
    rebuilt, costs nothing; only `--refetch` downloads a held file again,
    to compare it.

    A day is held per ticker in the manifest, `ok` or `partial` (some hour a
    gap, stated under `kind=gaps`). A `partial` or `absent` day is asked
    again only with `--refetch-absent`; the hours the archive lacked are not
    paid for twice by accident.
    """
    venue = _instruments.HYPERLIQUID
    if args.kind != "candles":
        raise Refused(f"{venue} is built as candles, its gaps beside them; it publishes no {args.kind}")
    if args.all or not args.tickers:
        raise Refused(f"name the {venue} tickers; --all lists {_instruments.OPEN_VENUE}'s monthly kinds only")
    symbols = _hyperliquid.symbols_for(args.tickers)
    listed = {t: _instruments.instrument(venue, t).listed for t in args.tickers}
    _hyperliquid.require_lz4()
    store, _ = _root.resolve()
    _refuse_inside_the_record(store)
    held = {(r["ticker"], r["date"]): r for r in _manifest.read(store).filter(pl.col("venue") == venue).iter_rows(named=True)}
    ledger = {r["key"]: r for r in _manifest.read_objects(store).iter_rows(named=True)}

    start = max(getattr(args, "from"), min(listed.values()))
    if getattr(args, "from") < start:
        say(f"{venue} holds none of {', '.join(args.tickers)} before {start}; {(start - getattr(args, 'from')).days} earlier day(s) not requested")
    days = days_between(start, args.to)
    chosen = declared(days, args.days, args.sample)

    def wanted(day: date) -> list[str]:
        asked = []
        for t in args.tickers:
            row = held.get((t, day))
            if listed[t] > day:
                continue
            if (
                row is None
                or (row["status"] in ("absent", "partial") and args.refetch_absent)
                or (row["status"] in ("ok", "mismatch") and args.refetch)
            ):
                asked.append(t)
        return asked

    def to_ask(day: date) -> list[str]:
        """The day's keys the bucket is asked for: those not held, and not known to be missing."""
        out = []
        for k in _hyperliquid.keys(day):
            if args.refetch:
                out.append(k)
            elif _raw.held(store, venue, k, ledger):
                continue
            elif (row := ledger.get(k)) is not None and row["status"] == _raw.ABSENT and not args.refetch_absent:
                continue
            else:
                out.append(k)
        return out

    work = [(d, w) for d in (days if chosen is None else chosen) if (w := wanted(d))]
    if args.newest_first:
        work.reverse()
    skipped = sum(len(args.tickers) for d in (days if chosen is None else chosen)) - sum(len(w) for _, w in work)
    sign = _LazySigner()
    listings: dict[str, dict[str, tuple[int, str]]] = {}
    lists = 0

    def listed(keys: list[str]) -> dict[str, tuple[int, str]]:
        """Those of `keys` the bucket lists, with their size and ETag; each folder is listed once a run."""
        nonlocal lists
        out = {}
        for k in keys:
            folder = k.rsplit("/", 1)[0] + "/"
            if folder not in listings:
                listings[folder], calls = s3_listing(folder, sign)
                lists += calls
            if k in listings[folder]:
                out[k] = listings[folder][k]
        return out

    def plan_spend() -> tuple[dict[date, dict[str, tuple[int, str]]], Spend]:
        # A day's last hour spills into the next day's first file: a file two days share is counted once.
        sizes = {d: listed(to_ask(d)) for d, _ in work}
        union = {k: v for s in sizes.values() for k, v in s.items()}
        return sizes, Spend(len(union), sum(b for b, _ in union.values()), lists)

    if chosen is None or args.dry_run:
        sizes, total = plan_spend()
        files, size, cost = total.files, total.size, total.usd
        if chosen is None and work:
            raise Refused(
                f"{venue} is fetched on declared days only: {len(work)} days need {files:,} hour files, "
                f"{size / 1e9:,.1f} GB, about ${cost:,.2f} to the requester (an estimate, at "
                f"${TRANSFER_USD_PER_GB}/GB from {_hyperliquid.REGION}); name them with --days or --sample weekly:wed"
            )
        for day, tickers in work:
            s = sizes[day]
            have = sum(_raw.held(store, venue, k, ledger) for k in _hyperliquid.keys(day)) if not args.refetch else 0
            kept = f"; {have} held, not downloaded" if have else ""
            say(f"{day} candles {venue} {', '.join(tickers)}: {len(s)} files, {sum(b for b, _ in s.values()) / 1e6:,.1f} MB{kept}")
        say(
            f"{len(work)} day(s) to fetch: {files:,} files, {size / 1e6:,.1f} MB, about ${cost:,.2f} "
            f"(an estimate, {lists} listing requests included); {skipped} ticker-day(s) already in the manifest"
        )
        return 0

    _remember_sampling(store, args)
    # Every day listed before the first is downloaded: the run's size and bill are known, and stated, up front.
    _, planned = plan_spend()
    progress = Progress(store.parent, len(work), planned)
    failed, state = 0, "finished"
    for n, (day, tickers) in enumerate(work):
        # Asked again here: the day before may have held this day's shared file.
        ask = to_ask(day)
        files = listed(ask)
        cost = Spend(len(files), sum(b for b, _ in files.values()))
        if args.budget is not None and (progress.spent + cost).usd + planned.lists * LIST_USD > args.budget:
            state = "stopped at the budget"
            say(
                f"stopping before {day}: it would take this run past the budget of ${args.budget:,.2f} "
                f"(about ${progress.usd:,.2f} spent); {len(work) - n} day(s) left"
            )
            break
        try:
            changed, downloaded = _hold(store, ask, files, sign, args.jobs, ledger)
            rows, objects, line, bad = _build_hyperliquid_day(store, day, tickers, symbols, args.jobs, ledger, held, changed, downloaded)
        except Refused:
            progress.write(f"refused at {day}", day)
            raise  # credentials, a 403, a host or key refused: every later day would fail the same way
        except Exception as e:  # noqa: BLE001 -- one day's failure is named, and the others still land
            failed += 1
            # A failed day's files were asked for too: they are counted as spent.
            say(f"{day} candles {venue} FAILED: {type(e).__name__}: {e}")
            say(progress.day(day, cost, ok=False))
            continue
        _manifest.upsert(store, rows)
        if objects:
            _manifest.upsert_objects(store, objects)
            ledger.update({o["key"]: o for o in objects})
        failed += bad
        say(line)
        say(progress.day(day, cost, ok=not bad))
    progress.write(state, work[-1][0] if work else None)
    say(f"{progress.done + progress.failed} day(s) asked, {failed} failed or mismatched; {skipped} ticker-day(s) were already in the manifest")
    return 1 if failed else 0


STATUS = "hl_backfill.status"


class Spend:
    """What a fetch asks of the bucket, and what that costs the requester at the rates above."""

    def __init__(self, files: int = 0, size: int = 0, lists: int = 0):
        self.files, self.size, self.lists = files, size, lists

    def __add__(self, other: "Spend") -> "Spend":
        return Spend(self.files + other.files, self.size + other.size, self.lists + other.lists)

    @property
    def usd(self) -> float:
        return estimate(self.files, self.size, self.lists)


class Progress:
    """A paid run's progress, said after every day and written to `<data>/hl_backfill.status`.

    The file states days, bytes and estimated dollars: never a credential,
    a profile's keys or a signed URL.
    """

    def __init__(self, data: Path, days: int, planned: Spend):
        self.path, self.days, self.planned = data / STATUS, days, planned
        self.done = self.failed = 0
        self.spent = Spend()
        self.began = time.monotonic()

    @property
    def usd(self) -> float:
        # The listings were made before the first day: they are spent whatever is fetched.
        return self.spent.usd + self.planned.lists * LIST_USD

    def line(self) -> str:
        elapsed = time.monotonic() - self.began
        rate = self.spent.size / elapsed if elapsed > 0 else 0
        return (
            f"{self.done + self.failed}/{self.days} days | {self.spent.size / 1e9:,.2f} of {self.planned.size / 1e9:,.2f} GB | "
            f"spent about ${self.usd:,.2f} of ${self.planned.usd:,.2f} | {rate / 1e6:,.1f} MB/s | {self.failed} failed"
        )

    def day(self, day: date, cost: Spend, *, ok: bool) -> str:
        self.spent = self.spent + cost
        self.done, self.failed = self.done + ok, self.failed + (not ok)
        self.write("running", day)
        return self.line()

    def write(self, state: str, day: date | None) -> None:
        import json

        record = {
            "at": datetime.now(UTC).isoformat(timespec="seconds"), "state": state, "day": day.isoformat() if day else None,
            "status": self.line(), "days_done": self.done, "days_failed": self.failed, "days_planned": self.days,
            "bytes_done": self.spent.size, "bytes_planned": self.planned.size,
            "usd_spent_estimate": round(self.usd, 4), "usd_planned_estimate": round(self.planned.usd, 4),
        }  # fmt: skip
        tmp = self.path.with_name(f".{STATUS}.tmp")
        tmp.write_text(json.dumps(record, indent=1) + "\n")
        tmp.replace(self.path)


def _hold(store: Path, ask: list[str], files: dict[str, tuple[int, str]], sign, jobs: int, ledger: dict[str, dict]) -> tuple[list[str], int]:
    """Make hour files held: download each asked key the bucket lists (`files`), keep it in the raw folder, record it.

    Returns the keys whose bytes differ from the ledger's (an hour the
    archive rewrote: its held file is left as it is), and how many files
    were downloaded. A key the bucket does not list is recorded `absent`,
    so it is not asked for again by accident. The ledger is written here,
    before the day is built: a file paid for is held even if the build
    then fails.
    """
    venue = _instruments.HYPERLIQUID
    if not ask:
        return [], 0
    now = datetime.now(UTC)

    def one(k: str):
        if k not in files:
            return k, None
        response = s3(k, sign)
        if response.status == 404:
            return k, None
        if response.status != 200:
            raise Refused(f"{k} answered HTTP {response.status} ({_s3_code(response)})")
        return k, response

    changed, records, downloaded = [], [], 0
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        for k, response in pool.map(one, sorted(ask)):
            if response is None:
                if not _raw.held(store, venue, k, ledger):
                    records.append({"bucket": _hyperliquid.BUCKET, "key": k, "etag": None, "bytes": None, "sha256": None,
                                    "fetched_at_recv": now, "status": _raw.ABSENT})  # fmt: skip
                continue
            downloaded += 1
            digest = hashlib.sha256(response.body).hexdigest()
            old = ledger.get(k)
            if old is not None and old["sha256"] is not None and old["sha256"] != digest:
                changed.append(k)
                continue
            _raw.write(store, venue, k, response.body)
            etag = response.headers.get("etag", "").strip('"') or files[k][1]
            records.append({"bucket": _hyperliquid.BUCKET, "key": k, "etag": etag, "bytes": len(response.body), "sha256": digest,
                            "fetched_at_recv": now, "status": old["status"] if old is not None and old["sha256"] == digest else "ok"})  # fmt: skip
    if records:
        _manifest.upsert_objects(store, records)
        ledger.update({r["key"]: r for r in records})
    return changed, downloaded


def _build_hyperliquid_day(
    store: Path, day: date, tickers: list[str], symbols: dict[str, str], jobs: int,
    ledger: dict[str, dict], held: dict, changed: list[str], downloaded: int = 0,
) -> tuple[list[dict], list[dict], str, int]:  # fmt: skip
    """Build one day for its tickers from the held hour files: manifest rows, ledger rows, a line, and 1 if it failed.

    Nothing here asks the bucket. The ledger rows returned are held files
    whose read status changed (an hour that now reads, or no longer does).
    """
    venue = _instruments.HYPERLIQUID
    began = time.perf_counter()
    now = datetime.now(UTC)
    coins = {symbols[t]: t for t in tickers}
    needed = _hyperliquid.keys(day)
    have = [k for k in needed if _raw.held(store, venue, k, ledger)]
    folders = sorted({k.rsplit("/", 1)[0] + "/" for k in have})
    base = {"kind": "candles", "venue": venue, "date": day, "url": " ".join(f"s3://{_hyperliquid.BUCKET}/{f}" for f in folders) or None,
            "published_sha256": None, "fetched_at_recv": now}  # fmt: skip

    def mismatched() -> list[dict]:
        # The day as loaded is kept: its rows say so, and a day never built gets rows that say only that.
        return [{**held[(t, day)], "fetched_at_recv": now, "status": "mismatch"} if (t, day) in held else
                {**base, "ticker": t, "bytes": None, "sha256": None, "rows": None, "status": "mismatch"} for t in tickers]  # fmt: skip

    if changed:
        # The archive rewrote an hour already read: keep the day as loaded, and say which hour.
        return mismatched(), [], f"{day} candles {venue} MISMATCH: {', '.join(changed)} changed since read; the held day is kept", 1
    if not any(p.own in have for p in _hyperliquid.parts(day) if p.own):
        rows = [{**base, "ticker": t, "bytes": None, "sha256": None, "rows": None, "status": "absent"} for t in tickers]
        return rows, [], f"{day} candles {venue} absent: the archive holds none of the day's hours", 0

    def one(k: str):
        try:
            body = _raw.read(store, venue, k, ledger)
        except _raw.Changed:
            return k, None, None
        try:
            return k, _hyperliquid.scan(body, k, coins), "ok"
        except _hyperliquid.HourFailed as e:
            return k, e, e.cause

    read_hours: dict = {k: None for k in needed}
    rotten, objects = [], []
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        for k, trades, status in pool.map(one, have):
            if status is None:
                rotten.append(k)
                continue
            read_hours[k] = trades
            if ledger[k]["status"] != status:
                objects.append({**ledger[k], "status": status})
    if rotten:
        # A held file is no longer the bytes the ledger recorded: it is not read, and the day as loaded is kept.
        line = f"{day} candles {venue} MISMATCH: {', '.join(rotten)} no longer match the ledger's sha256; the held day is kept (--refetch replaces them)"
        return mismatched(), [], line, 1

    bars, gaps = _hyperliquid.assemble(day, read_hours, {t: symbols[t] for t in tickers})
    for t in tickers:
        _write(bars.filter(pl.col("ticker") == t), _manifest.day_path(store, "candles", venue, t, day))
    _write(gaps, _manifest.gaps_path(store, venue, day))
    status = "partial" if gaps.height else "ok"
    total = sum(ledger[k]["bytes"] for k in have)
    digest = hashlib.sha256("\n".join(f"{k} {ledger[k]['sha256']}" for k in sorted(have)).encode()).hexdigest()
    counts = dict(bars.group_by("ticker").len().iter_rows())
    rows = [{**base, "ticker": t, "bytes": total, "sha256": digest, "rows": counts.get(t, 0), "status": status} for t in tickers]
    causes = gaps.group_by("cause").agg(pl.len(), (pl.col("to_ts") - pl.col("from_ts")).sum().alias("span")).sort("cause")
    stated = "; gaps: " + ", ".join(f"{c} {n} ({s})" for c, n, s in causes.iter_rows()) if gaps.height else ""
    line = (
        f"{day} candles {venue} {status} {bars.height:,} bars ({', '.join(f'{t} {counts.get(t, 0)}' for t in tickers)}) "
        f"from {len(have)} files ({downloaded} downloaded), {total / 1e6:,.1f} MB, {time.perf_counter() - began:.1f}s{stated}"
    )
    return rows, objects, line, 0


def _write(frame: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    frame.write_parquet(tmp)
    tmp.replace(path)


def held_months(kind: str, ticker: str) -> list[date]:
    """The months the archive holds a monthly kind for one ticker, from its listing: no month is guessed."""
    import re as _re

    symbol = _instruments.instrument("binance-um", ticker).symbol
    _, keys = listing(_sources.monthly_prefix(kind, symbol))
    months = {_re.search(r"-(\d{4})-(\d{2})\.zip$", k) for k in keys if k.endswith(".zip")}
    return sorted(date(int(m.group(1)), int(m.group(2)), 1) for m in months if m)


def days_between(first: date, last: date) -> list[date]:
    return [first + timedelta(days=d) for d in range((last - first).days + 1)]


def declared(days: list[date], listed: str | None, sample: str | None) -> list[date] | None:
    """The days asked for by `--days` or `--sample`; None when neither is given.

    - `weekly:<dow>`: one weekday, every week.
    - `monthly:<dow>`: the first such weekday of each month.
    - `every:<n>`: every n-th day counted from 0001-01-01, so the same days
      whatever `--from` is. With n = 3 (or any n coprime to 7) the days turn
      through the week evenly, which an hour-of-week profile needs and
      `weekly:wed` cannot give.
    """
    if listed:
        named = {date.fromisoformat(d.strip()) for d in listed.split(",") if d.strip()}
        return [d for d in days if d in named]
    if sample:
        kind, _, arg = sample.partition(":")
        if kind == "weekly" and arg in _WEEKDAYS:
            return [d for d in days if d.weekday() == _WEEKDAYS.index(arg)]
        if kind == "monthly" and arg in _WEEKDAYS:
            return [d for d in days if d.weekday() == _WEEKDAYS.index(arg) and d.day <= 7]
        if kind == "every" and arg.isdigit() and int(arg) >= 1:
            return [d for d in days if d.toordinal() % int(arg) == 0]
        raise Refused(f"--sample {sample!r} is not weekly:<dow>, monthly:<dow> or every:<n>, with dow one of {', '.join(_WEEKDAYS)}")
    return None


def _refuse_inside_the_record(store: Path) -> None:
    _data.refuse_inside_the_record(store)


def plan(
    kind: str,
    venue: str,
    ticker: str,
    first: date,
    last: date,
    listed: str | None,
    sample: str | None,
    say,
) -> list[date]:
    """The archive dates to consider for one series, after the listing clip and the declared-days rule.

    Days are asked as UTC days. Where a venue's archive day ends before the
    UTC day (OKX's ends at 16:00 UTC), a UTC day brings the two archive dates
    that hold it.
    """
    start = _instruments.first_day(venue, kind, ticker)
    if kind in _instruments.MONTHLY:
        # One file a month, held under its first day: every month the range touches.
        start = start.replace(day=1)
        first = first.replace(day=1)
    if first < start:
        say(f"{ticker} {kind} on {venue} is archived from {start}; {(start - first).days} earlier day(s) not requested")
    days = days_between(max(first, start), last)
    if kind in _instruments.MONTHLY:
        return sorted({d.replace(day=1) for d in days})
    chosen = declared(days, listed, sample)
    if chosen is None:
        if (venue, kind) in HEAVY and days:
            probe = get(_sources.url(kind, venue, ticker, days[-1]), "HEAD")
            each = probe.size or 0
            raise Refused(
                f"{kind} on {venue} is fetched on declared days only: {len(days)} days of {ticker} would be about "
                f"{each * len(days) / 1e9:.1f} GB ({each / 1e6:.1f} MB on {days[-1]}); name them with --days or --sample weekly:wed"
            )
        return days
    return sorted({a for d in chosen for a in _instruments.archive_days(venue, d)})


def _fetch_day(store: Path, kind: str, venue: str, ticker: str, day: date, held: dict | None) -> tuple[dict, str]:
    """Download, check, parse and write one day; the manifest row and a line to print."""
    archive = _sources.url(kind, venue, ticker, day)
    began = time.perf_counter()
    row = {
        "kind": kind, "venue": venue, "ticker": ticker, "date": day, "url": archive, "bytes": None,
        "sha256": None, "published_sha256": None, "fetched_at_recv": datetime.now(UTC), "rows": None,
    }  # fmt: skip
    response = get(archive)
    if response.status == 404:
        return {
            **row,
            "status": "absent",
        }, f"{day} {kind} {venue} {ticker} absent (404)"
    if response.status != 200:
        raise Refused(f"{archive} answered HTTP {response.status}")
    digest = hashlib.sha256(response.body).hexdigest()
    row.update(bytes=len(response.body), sha256=digest)
    if (checksum := _sources.checksum_url(venue, archive)) is not None:
        published = get(checksum)
        if published.status == 200:
            row["published_sha256"] = published.body.split()[0].decode()
            if row["published_sha256"] != digest:
                return (
                    {**row, "status": "mismatch"},
                    f"{day} {kind} {venue} {ticker} MISMATCH against the published checksum",
                )
    if held is not None and held["status"] == "ok" and held["sha256"] != digest:
        # The archive rewrote a day already held: keep what was loaded, say so.
        return {
            **held,
            "fetched_at_recv": row["fetched_at_recv"],
            "status": "mismatch",
        }, (
            f"{day} {kind} {venue} {ticker} MISMATCH: the archive's bytes changed since {held['fetched_at_recv']:%Y-%m-%d}; the held day is kept"
        )
    frame = _sources.parse(kind, venue, ticker, day, response.body, archive.rsplit("/", 1)[1])
    path = _manifest.day_path(store, kind, venue, ticker, day)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    frame.write_parquet(tmp)
    tmp.replace(path)
    row.update(rows=frame.height, status="ok")
    return (
        row,
        f"{day} {kind} {venue} {ticker} ok {frame.height:,} rows {len(response.body) / 1e6:.2f} MB {time.perf_counter() - began:.1f}s",
    )


def run_events(say=print) -> int:
    """`galata-history fetch events`: the FOMC and BLS calendars, whole, into `events/` beside the day store.

    bls.gov is asked only with `GALATA_CONTACT` set, and the contact rides in
    the User-Agent alone: no file, log or manifest holds it.
    """
    store, _ = _root.resolve()
    _refuse_inside_the_record(store)
    frames, sources, failed = [], [], []

    def page(url: str, agent: str = "galata-history") -> str:
        response = get(url, hosts=_events.HOSTS, agent=agent)
        if response.status != 200:
            raise Refused(f"{url} answered HTTP {response.status}")
        sources.append({"url": url, "bytes": len(response.body), "sha256": hashlib.sha256(response.body).hexdigest(),
                        "fetched_at_recv": datetime.now(UTC)})  # fmt: skip
        return response.body.decode("utf-8", "replace")

    def keep(frame, url):
        if frame.is_empty():
            raise Refused(f"{url} parsed to no event: the page has changed shape; nothing is written")
        sources[-1]["rows"] = frame.height
        frames.append(frame)
        say(f"{url}: {frame.height} events")

    calendar = _events.fomc_calendar(page(_events.FOMC_CALENDAR))
    keep(calendar, _events.FOMC_CALENDAR)
    for year in range(_events.FIRST_YEAR, calendar["date"].min().year):
        url = _events.FOMC_HISTORICAL.format(year=year)
        keep(_events.fomc_historical(page(url), url), url)
    contact = os.environ.get("GALATA_CONTACT", "").strip()
    held = store / "events" / "events.parquet"
    if not contact:
        # BLS rows fetched earlier with a contact are kept, not dropped by a run that may not ask bls.gov.
        kept = pl.read_parquet(held).filter(pl.col("source") == "bls") if held.is_file() else None
        if kept is not None and kept.height:
            frames.append(kept)
            say(f"bls.gov not asked (GALATA_CONTACT unset): {kept.height} BLS events from the last fetch kept")
        else:
            failed.append("bls.gov is asked only with GALATA_CONTACT set: its policy refuses a client without a contact")
    else:
        agent = f"galata-history (contact: {contact})"
        bls = []
        for event, url in _events.BLS_INDEX.items():
            keep(_events.bls_index(page(url, agent), event, url), url)
            bls.append(frames.pop())
            ahead = _events.BLS_SCHEDULE[event]
            keep(_events.bls_schedule(page(ahead, agent), event, ahead), ahead)
            bls.append(frames.pop())
        frames.append(_events.merge_bls(bls))

    folder = store / "events"
    folder.mkdir(parents=True, exist_ok=True)
    events = pl.concat(frames).sort("date", "source", "event")
    for name, frame in (("events", events), ("sources", pl.DataFrame(sources))):
        tmp = folder / f".{name}.tmp"
        frame.write_parquet(tmp)
        tmp.replace(folder / f"{name}.parquet")
    say(f"{events.height} events from {len(sources)} pages" + "".join(f"; REFUSED: {f}" for f in failed))
    return 1 if failed else 0


def _remember_sampling(store: Path, args) -> None:
    """A fetch under `--sample` declares its series' rule, which `fetch update` then follows."""
    if args.sample and not args.days and not args.dry_run and args.tickers:
        _manifest.upsert_series(store, [{"kind": args.kind, "venue": args.venue, "ticker": t, "sample": args.sample} for t in args.tickers])


def _update_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="galata-history fetch update",
        description="Bring every series the store holds from the day after its last held day through yesterday, UTC, "
        "and refetch the event calendar. A series fetched under --sample keeps its rule.",
    )
    p.add_argument("--dry-run", action="store_true", help="state each series' missing days and their size; download nothing")
    p.add_argument("--paid", action="store_true", help=f"also update {_instruments.HYPERLIQUID}, whose bucket bills the requester")
    p.add_argument("--budget", type=float, metavar="USD", help=f"with --paid: stop before the {_instruments.HYPERLIQUID} run's estimated spend passes this")
    return p


def run_update(dry_run: bool = False, say=print, today: date | None = None, *, paid: bool = False, budget: float | None = None) -> int:
    """`galata-history fetch update`: every series held, from the day after its last held day through yesterday, UTC.

    - **What is held is what is updated.** A series is a (kind, venue, ticker)
      with at least one day held; nothing is started here, since a series'
      first day is a choice made once by hand.
    - **A sampled series keeps its rule** (`series.parquet`, written by a
      fetch under `--sample`). A heavy kind with no rule recorded is named
      and left alone, never fetched whole.
    - **A day asked before its archive publishes it** is recorded `absent`,
      so the range's absent days are asked again.
    - **The paid venue is left alone without `--paid`**, so a routine catch-up
      spends nothing. With it, each of its tickers is read in one pass.
    - The event calendar is refetched whole unless `dry_run`.
    """
    if budget is not None and not paid:
        raise Refused("--budget bounds the paid venue's run: give it with --paid")
    store, _ = _root.resolve()
    manifest = _manifest.read(store).filter(pl.col("status").is_in(_manifest.HELD))
    rules = {(k, v, t): s for k, v, t, s in _manifest.read_series(store).iter_rows()}
    yesterday = (today or datetime.now(UTC).date()) - timedelta(days=1)
    dry = ["--dry-run"] if dry_run else []
    last = {(k, v, t): d for k, v, t, d in manifest.group_by("kind", "venue", "ticker").agg(pl.col("date").max()).sort("kind", "venue", "ticker").iter_rows()}
    if not last:
        say(f"the store {store} holds no series to update; fetch one first")
    code = 0
    paid_tickers: dict[str, date] = {}
    for (kind, venue, ticker), held in last.items():
        name = f"{kind} {venue} {ticker}"
        if venue == _instruments.HYPERLIQUID:
            paid_tickers[ticker] = held
            continue
        if kind == "instruments":
            # A listing is a snapshot, not a day's events: it is taken again, as it stands now.
            say(f"{name}: the listing as it stands now")
            code |= run([kind, venue] + dry, say)
            continue
        first = held + timedelta(days=1)
        if kind in _instruments.MONTHLY:
            # A month is published once it has ended: the month after the last held, through last month.
            first = (held.replace(day=1) + timedelta(days=32)).replace(day=1)
            until = yesterday.replace(day=1) - timedelta(days=1)
        else:
            until = yesterday
        if first > until:
            say(f"{name}: current through {held}")
            continue
        sample = rules.get((kind, venue, ticker))
        if sample is None and (venue, kind) in HEAVY:
            say(f"{name}: left alone. It is a heavy kind with no sampling rule recorded; declare one with galata-history fetch {name} --sample ... once")
            continue
        argv = [kind, venue, ticker, "--from", first.isoformat(), "--to", until.isoformat(), "--refetch-absent"]
        if sample:
            argv += ["--sample", sample]
        elif kind not in _instruments.MONTHLY:
            argv += ["--days", ",".join(d.isoformat() for d in days_between(first, until))]
        say(f"{name}: {first} to {until}" + (f", {sample}" if sample else ""))
        code |= run(argv + dry, say)
    if paid_tickers:
        venue = _instruments.HYPERLIQUID
        first = min(paid_tickers.values()) + timedelta(days=1)
        if first > yesterday:
            say(f"candles {venue}: current through {yesterday}")
        elif not paid:
            say(
                f"candles {venue}: left alone, {(yesterday - first).days + 1} day(s) behind ({first} to {yesterday}). "
                "Its bucket bills the requester: update it with --paid"
            )
        else:
            # One pass over each hour file serves every ticker. The range starts after the last held day,
            # so no day already held partial is paid for again.
            argv = ["candles", venue, *sorted(paid_tickers), "--from", first.isoformat(), "--to", yesterday.isoformat(), "--refetch-absent",
                    "--days", ",".join(d.isoformat() for d in days_between(first, yesterday))]  # fmt: skip
            if budget is not None:
                argv += ["--budget", str(budget)]
            say(f"candles {venue} {len(paid_tickers)} ticker(s): {first} to {yesterday}")
            code |= run(argv + dry, say)
    if not dry_run:
        code |= run_events(say)
    return code


def run(argv: list[str] | None = None, say=print) -> int:
    if argv is None:
        argv = sys.argv[1:]
    if argv[:1] == ["events"]:
        return run_events(say)
    if argv[:1] == ["update"]:
        asked = _update_parser().parse_args(argv[1:])
        return run_update(asked.dry_run, say, paid=asked.paid, budget=asked.budget)
    args = _parser().parse_args(argv)
    first, last = getattr(args, "from"), args.to
    if first is not None and last is not None and last < first:
        raise Refused("--to is before --from")
    if args.venue == _instruments.DERIVE:
        from . import derive

        return derive.run(args, say)
    if args.venue == _instruments.HYPERLIQUID_API:
        from . import hyperliquid_api

        return hyperliquid_api.run(args, say)
    if args.pace is not None:
        raise Refused(f"--pace is for {_instruments.HYPERLIQUID_API}, the venue asked one request at a time")
    if args.kind not in _instruments.ARCHIVE_KINDS:
        raise Refused(f"{args.kind} is {_instruments.DERIVE}'s alone: {args.venue} publishes no {args.kind} archive")
    if first is None or last is None:
        raise Refused("--from and --to are required: the first and last UTC day, inclusive")
    if args.venue != _instruments.HYPERLIQUID and (args.budget is not None or args.newest_first):
        raise Refused(f"--budget and --newest-first are for {_instruments.HYPERLIQUID}, the venue whose bucket bills the requester")
    if args.budget is not None and args.budget <= 0:
        raise Refused("--budget is a number of US dollars above zero")
    if args.venue == _instruments.HYPERLIQUID:
        if args.jobs is None:
            args.jobs = MAX_JOBS
        if not 1 <= args.jobs <= MAX_JOBS:
            raise Refused(f"--jobs {args.jobs} is outside 1..{MAX_JOBS} for {args.venue}")
        return run_hyperliquid(args, say)
    most = MAX_JOBS_LIGHT if args.kind in _instruments.LIGHT else MAX_JOBS
    if args.jobs is None:
        args.jobs = most
    if not 1 <= args.jobs <= most:
        raise Refused(f"--jobs {args.jobs} is outside 1..{most} for {args.kind}")
    months: dict[str, list[date]] | None = None
    if args.all:
        if args.tickers:
            raise Refused("--all names every ticker the archive holds; give no tickers with it")
        if args.venue != _instruments.OPEN_VENUE or args.kind not in _instruments.MONTHLY:
            raise Refused(f"--all lists {_instruments.OPEN_VENUE}'s monthly kinds ({', '.join(sorted(_instruments.MONTHLY))}) only")
        listed = universe(args.kind)
        args.tickers, skipped_names = [], []
        for t in listed:
            try:
                _instruments.instrument(args.venue, t)
                args.tickers.append(t)
            except Refused:
                skipped_names.append(t)
        say(f"the archive lists {len(listed)} USDT perpetuals with {args.kind}")
        if skipped_names:
            say(f"not fetched, as the record's names for other assets: {', '.join(skipped_names)}")
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            months = dict(zip(args.tickers, pool.map(lambda t: held_months(args.kind, t), args.tickers), strict=True))
    elif not args.tickers:
        raise Refused("name the tickers, or give --all")
    for ticker in args.tickers:
        _instruments.instrument(args.venue, ticker)
    _instruments.first_day(args.venue, args.kind, args.tickers[0])

    store, _ = _root.resolve()
    _refuse_inside_the_record(store)
    held = {(r["kind"], r["venue"], r["ticker"], r["date"]): r for r in _manifest.read(store).iter_rows(named=True)}
    _remember_sampling(store, args)

    work: list[tuple[str, date]] = []
    skipped = 0
    for ticker in args.tickers:
        asked = plan(args.kind, args.venue, ticker, getattr(args, "from"), args.to, args.days, args.sample, say)
        if months is not None:
            # Only the months the listing shows: a delisted coin's months stop where its archive does.
            listed = set(months[ticker])
            asked = [d for d in asked if d in listed]
        for day in asked:
            row = held.get((args.kind, args.venue, ticker, day))
            if (
                row is None
                or (row["status"] == "absent" and args.refetch_absent)
                or (row["status"] == "ok" and args.refetch)
            ):
                work.append((ticker, day))
            else:
                skipped += 1

    if args.dry_run:
        total = 0
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            sizes = pool.map(lambda w: get(_sources.url(args.kind, args.venue, w[0], w[1]), "HEAD"), work)
            for (ticker, day), size in zip(work, sizes, strict=True):
                shown = "absent" if size.status == 404 else f"{(size.size or 0) / 1e6:.2f} MB"
                total += (size.size or 0) if size.status == 200 else 0
                say(f"{day} {args.kind} {args.venue} {ticker} {shown}")
        say(f"{len(work)} day(s) to fetch, {total / 1e6:,.1f} MB; {skipped} already in the manifest")
        return 0

    failed = 0
    pending: list[dict] = []
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = {
            pool.submit(
                _fetch_day,
                store,
                args.kind,
                args.venue,
                t,
                d,
                held.get((args.kind, args.venue, t, d)),
            ): (t, d)
            for t, d in work
        }
        for future in as_completed(futures):
            ticker, day = futures[future]
            try:
                row, line = future.result()
            except Exception as e:  # noqa: BLE001 -- one day's failure is named, and the others still land
                failed += 1
                say(f"{day} {args.kind} {args.venue} {ticker} FAILED: {e}")
                continue
            pending.append(row)
            if len(pending) >= _FLUSH:
                _manifest.upsert(store, pending)
                pending = []
            failed += row["status"] == "mismatch"
            say(line)
    if pending:
        _manifest.upsert(store, pending)
    say(f"{len(work)} day(s) asked, {failed} failed or mismatched; {skipped} were already in the manifest")
    return 1 if failed else 0


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="galata-history fetch",
        description="Fetch a venue's published historical archive into the reference store. "
        f"Kinds: {', '.join(_instruments.KINDS)}. Venues: {', '.join(_instruments.VENUES)}. "
        "`galata-history fetch events` fetches the FOMC and BLS calendars instead (BLS needs GALATA_CONTACT); "
        "`galata-history fetch update [--dry-run] [--paid]` brings every series held up to yesterday.",
    )
    p.add_argument("kind", choices=_instruments.KINDS, help=", ".join(_instruments.KINDS))
    p.add_argument("venue", choices=_instruments.VENUES)
    p.add_argument("tickers", nargs="*", metavar="TICKER")
    p.add_argument("--all", action="store_true", help="every USDT perpetual the archive lists (binance-um, monthly kinds)")
    p.add_argument(
        "--from",
        type=date.fromisoformat,
        help="first UTC day, inclusive",
    )
    p.add_argument("--to", type=date.fromisoformat, help="last UTC day, inclusive")
    p.add_argument("--days", help="comma-separated UTC days, instead of every day")
    p.add_argument("--sample", help="weekly:<mon..sun>, monthly:<mon..sun> (the first of the month) or every:<n>, instead of every day")
    p.add_argument("--dry-run", action="store_true", help="state days and bytes; download nothing")
    p.add_argument("--jobs", type=int, default=None, help=f"parallel requests: at most {MAX_JOBS}, or {MAX_JOBS_LIGHT} for the light kinds")
    p.add_argument("--refetch", action="store_true", help="ask again for days held ok, and compare")
    p.add_argument(
        "--refetch-absent",
        action="store_true",
        help="ask again for days the archive lacked",
    )
    p.add_argument("--budget", type=float, metavar="USD", help=f"{_instruments.HYPERLIQUID}: stop before this run's estimated spend passes this many US dollars")
    p.add_argument("--newest-first", action="store_true", help=f"{_instruments.HYPERLIQUID}: fetch the latest days first")
    p.add_argument("--pace", type=float, metavar="SECONDS", help=f"{_instruments.HYPERLIQUID_API}: seconds between requests (default 10)")
    return p


def main() -> None:
    try:
        sys.exit(run())
    except Refused as e:
        print(f"galata-history fetch: {e}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
