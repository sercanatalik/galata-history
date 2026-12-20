# galata-history

Galata's historical market data, in one place: fetch venues' published history into a store on this machine, export it as one table per data type, verify it, read it from Python, and mirror it to a backup folder.

```
  venue archives ─┐
  Hyperliquid S3 ─┤
 Hyperliquid API ─┼─ fetch ─▶ <data>/reference ─ export ─▶ <data>/crypto ─ verify
      Derive API ─┘                  │                            │
                                    └──────── backup ────────────┴─▶ <backup folder>
                               read (galata_history.candles, .trades, ...)
```

Every step is started by a person. Nothing here installs a schedule, a service or a timer.

## The rules

- **Public data only, never a venue account.** No wallet, session key or exchange API key is ever loaded.
- **One credential, used and never stored.** Hyperliquid's bucket bills whoever asks, so that fetch signs with the AWS credential chain (`AWS_PROFILE`, an `aws login` or SSO profile, or keys in the environment). The credential stays in memory. It is never written to the store, a log or a status file.
- **Sized before it is fetched.** `--dry-run` states the days and their size, and for Hyperliquid the estimated dollars, and downloads nothing.
- **Nothing is invented.** A day the venue lacks is recorded `absent`. A gap stays a gap. A sampled range stays sparse.

## Install

Needs [uv](https://docs.astral.sh/uv/), which brings Python 3.11+.

```sh
git clone git@github.com:sercanatalik/galata-history.git
cd galata-history
uv sync --extra hyperliquid      # the extra signs and reads Hyperliquid's bucket; leave it out if you never fetch it
uv run galata-history --help
```

## The data folder

One folder holds everything: `--data <folder>`, else `GALATA_HISTORY_DATA`, else `~/marketdata`. It must exist; a missing folder is refused and never created.

```
<data>/
  reference/                 the reference store: what fetch writes
    manifest.parquet         one row per (kind, venue, ticker, date), with its status
    series.parquet           the sampling rule of each series fetched under --sample
    objects.parquet          Hyperliquid's hour files: key, ETag, sha256
    raw/hyperliquid-s3/      those hour files, kept at the bucket's key (~28 MB each, ~700 MB a day)
    kind=.../venue=.../ticker=.../date=<day>.parquet
    events/                  the CPI, jobs and FOMC calendars
  crypto/                    the archive: what export writes, and only here
    trades/year=/month=/<date>.parquet       one file per UTC day
    book_1s/year=/month=/<date>.parquet
    candles_1m/year=/month=/data.parquet     one file per month
    depth/  premium_1m/                      one file per month
    option_trades/  index/  liquidations/    one file per month (Derive)
    funding/year=/data.parquet               one file per year
    perp_daily/  gaps/                       one file per year
    settlements/  instruments/               one file per year (Derive)
    _catalog/{exports,ingested,coverage,datasets}.parquet
    views.sql                                one DuckDB view per table
  tradfi/                    another tool's archive: mirrored by backup, otherwise untouched
  hl_backfill.status         the last paid run's progress
```

A day's manifest status is `ok`, `partial` (bars with a stated gap), `absent` (asked, and the venue has none) or `mismatch` (a checksum disagreed, or a refetch differed; the held day is kept).

## Fetch

```sh
galata-history fetch <kind> <venue> <tickers...> --from <date> --to <date> [--days ...|--sample ...] [--dry-run]
```

| Venue | Kinds | Source | From |
|---|---|---|---|
| `binance-um` | `candles`, `depth`, `trades`, `funding`, `premium`, `daily` | `data.binance.vision` | candles and trades 2019-12-31, depth 2023-01-01 |
| `bybit-linear` | `trades`, `book` | `public.bybit.com`, `quote-saver.bycsi.com` | trades 2020-03-25, book 2023-01-18 |
| `okx-swap` | `trades` | `static.okx.com` | 2021-11-01 |
| `hyperliquid-s3` | `candles` (built from fills), with its gaps | `s3://hl-mainnet-node-data`, requester-pays | 2025-03-22 |
| `derive-xyz` | `trades`, `option_trades`, `candles`, `index`, `funding`, `settlements`, `liquidations`, `instruments` | `api.derive.xyz/v3/public`, no credential | see [Derive](#derive) |
| `hyperliquid` | `funding` (settled, hourly) | `api.hyperliquid.xyz/info`, `fundingHistory`, no credential | each ticker's `hyperliquid-s3` listing; see [Hyperliquid's funding](#hyperliquids-funding) |

Always size it first:

```sh
galata-history fetch candles binance-um BTC ETH --from 2026-10-27 --to 2026-10-28 --dry-run
galata-history fetch depth   binance-um BTC     --from 2026-10-27 --to 2026-10-28 --dry-run
galata-history fetch trades  binance-um BTC     --from 2026-10-01 --to 2026-10-31 --sample every:9 --dry-run
galata-history fetch trades  okx-swap   BTC ETH --from 2026-10-27 --to 2026-10-28 --days 2026-10-27 --dry-run
```

Then run the same line without `--dry-run`.

- **Idempotent.** A day held `ok` is skipped. `--refetch` asks again and records `mismatch` if the bytes changed, keeping the held day.
- **Checked.** Binance's published checksum must match, or the day is `mismatch` and nothing is written.
- **Heavy kinds need declared days.** Bybit `book`, Binance and OKX `trades`, and everything from `hyperliquid-s3` are refused without `--days` or `--sample` (`weekly:<dow>`, `monthly:<dow>`, `every:<n>`); the refusal states the range's size.
- **OKX's day is Beijing's.** A named UTC day fetches that date's file and the next.
- **The event calendar:** `galata-history fetch events` reads federalreserve.gov, and bls.gov only when `GALATA_CONTACT` names a contact for its User-Agent, which is never stored.

### Hyperliquid, the paid venue

The bucket bills the AWS account that asks: about $0.114 a GB out of `ap-northeast-1`, about $41 for the whole ~360 GB archive (2026-10-25). Log in first (`aws login --profile hl`, or `aws sso login`), then:

```sh
AWS_PROFILE=hl galata-history fetch candles hyperliquid-s3 BTC ETH HYPE --from 2026-12-01 --to 2026-12-07 --sample every:1 --dry-run
AWS_PROFILE=hl galata-history fetch candles hyperliquid-s3 BTC ETH HYPE --from 2026-12-01 --to 2026-12-07 --sample every:1 --budget 2
```

- `--dry-run` lists each day's files and megabytes and the run's estimated dollars.
- `--budget <usd>` stops before the run's estimated spend passes that amount, exits 0, and says how many days are left. Run the same line again to carry on: days held are skipped.
- `--newest-first` fetches the latest days first.
- Every hour file is read once for all the tickers named, so name them together.
- **Every hour file downloaded is kept** under `reference/raw/hyperliquid-s3/`, at the bucket's key, and a day is built from disk. A ticker added later, or a day rebuilt, downloads nothing and needs no AWS login; `--dry-run` counts only the files not held. The price is disk: about 25 files of ~28 MB a day, ~700 MB, so ~250 GB a year of days, and `backup` mirrors them. A file whose bytes no longer match the ledger's sha256 is not read: the day is `mismatch`, and `--refetch` downloads it again.
- Progress is written after every day to `<data>/hl_backfill.status`: days done and failed, bytes, and estimated dollars. It never holds a credential.
- A day with a missing hour or a silence of 10 s or more is `partial`, and is asked again only with `--refetch-absent`.

### Derive

Derive publishes no files, so a day is a query to its public API, paged to its end. No credential is used, and no wallet, subaccount, bidder or transaction hash is kept: the columns written are chosen by name.

| Kind | What a row is | Asked by | From |
|---|---|---|---|
| `trades` | one perpetual trade: price, size, the taker's side, the venue's mark and index at the trade | ticker | 2023-12-14 |
| `option_trades` | one option trade, with its contract read apart: `expiry`, `strike`, `option_type`, and `block` for a trade negotiated off the book | underlying | 2023-12-14 |
| `candles` | the venue's 1m bar of a perpetual; a minute with no trade has none | ticker | 2023-12-14 |
| `index` | the index price in bars: 1m from 2025-09-10, 15m before 2025-09-02 (`interval` says which) | underlying | 2023-12-06 |
| `funding` | the hourly funding rate, stamped at the end of its hour, held a month at a time | ticker | 2026-10-06 18:00 |
| `settlements` | an option expiry's settlement price | underlying | 2026-10-07 |
| `liquidations` | one auction, bid and instrument liquidated; the whole venue's, so no ticker is named | venue | 2023-12-19 |
| `instruments` | the listing as it stands today: perpetuals, options live and expired, spot assets | venue | options expired since 2026-10-07 |

Tickers: ADA, BNB, BTC, CC, DOGE, ETH, HYPE, LINK, LIT, NVDA, PUMP, SOL, VVV, XRP, ZEC. A ticker is the perpetual for `trades`, `candles` and `funding`, and the underlying for `option_trades`, `index` and `settlements`.

```sh
galata-history fetch trades        derive-xyz BTC ETH --from 2026-12-09 --to 2026-12-10 --dry-run
galata-history fetch option_trades derive-xyz BTC     --from 2026-12-09 --to 2026-12-10 --dry-run
galata-history fetch candles       derive-xyz BTC     --from 2026-12-09 --to 2026-12-10 --dry-run
galata-history fetch index         derive-xyz BTC     --from 2026-12-09 --to 2026-12-10 --dry-run
galata-history fetch funding       derive-xyz BTC     --from 2026-10-01 --to 2026-11-30 --dry-run
galata-history fetch settlements   derive-xyz BTC     --from 2026-12-01 --to 2026-12-10 --dry-run
galata-history fetch liquidations  derive-xyz         --from 2026-12-09 --to 2026-12-10 --dry-run
galata-history fetch instruments   derive-xyz --dry-run
```

- **`--dry-run` states requests, not megabytes**, and each dataset's first day. For trades it asks the venue for the row count, one row at a time, and nothing else.
- **A day is `ok` only when its whole window was read** and the rows read equal the venue's count. A page that fails writes nothing for that day; the next run fetches it whole.
- **Each trade is one row.** The venue lists a trade twice, once for the maker and once for the taker; the taker's direction is the `aggressor`.
- **Today is never fetched**, nor a month of funding that is still running.
- **A day before a dataset's first day** is recorded `absent` without a request.
- **Paced** at 4 requests a second, one at a time. The venue allows 5 a second per IP and reports its rate limit, like every error, inside an HTTP 200.
- **No checksum is published.** A refetch that differs from the held day is `mismatch`, and the held day is kept.

What Derive does not serve as history, and so is not here: the order book (`depth` and `book` are refused), implied volatility, greeks, open interest, funding before 2026-10-06, settlement prices and expired options before 2026-10-07. Its own tickers ANT, WTI, XAUT, US100 and US500 are not mapped to a galata key yet, and are refused until they are.

Measured 2026-12-12, BTC, the UTC day 2026-12-10:

| Kind | Rows | Requests | Seconds |
|---|---|---|---|
| `trades` | 2,906 | 6 | 8.9 |
| `option_trades` | 1,264 | 3 | 3.2 |
| `candles` | 639 | 1 | 1.1 |
| `index` | 1,440 | 1 | 1.0 |
| `funding`, October and November 2026 | 1,325 | 2 | 2.1 |
| `liquidations`, two days | 114 | 2 | 0.8 |
| `instruments` | 27,858 | 31 | about 10 |

The bars' volume equals the trades' in each of the 639 minutes that traded. `export --full` then `verify` passed on all eight tables.

### Hyperliquid's funding

Hyperliquid's bucket holds fills and no funding, so the settled hourly rate is read from the venue's public `fundingHistory` method under its own venue name, `hyperliquid`, one UTC month per ticker. No credential is used. The tickers and coins are `hyperliquid-s3`'s (`GOLD` is asked as `xyz:GOLD`), and each is asked from its listing.

```sh
galata-history fetch funding hyperliquid BTC GOLD --from 2025-03-01 --to 2026-11-30 --dry-run
galata-history fetch funding hyperliquid BTC GOLD --from 2025-03-01 --to 2026-11-30 [--pace 10]
```

- **A row is the hour ending at `ts`**, with the rate settled then, as Derive's funding is. The venue stamps a settlement 0 to 185 ms after its hour (measured), and `ts` is the hour. The premium is not kept.
- **A month is asked once it has ended**, in requests of at most 500 rows. One that ends before the ticker's listing is recorded `absent` without a request; one the venue answers with no row is `absent`; a refetch that differs is `mismatch`, and the held month is kept.
- **Paced at one request every 10 s** (`--pace`), one at a time. The method is free, but each request costs weight on the caller's address, which may be shared with a capture: at this pace about 270 a minute of the venue's 1,200 an address. A refusal for the rate limit (HTTP 429) is waited out for 60 s and asked again; a second one stops that ticker, and the run names the months it left.
- **The whole history is about 580 requests**: 298 months of the 22 tickers from their listings to November 2026, about 96 minutes at the default pace. `--dry-run` states the figure per ticker and asks nothing.

Measured 2026-12-20: every answer HTTP 200, a JSON list of `{coin, fundingRate, premium, time}`, oldest first, at most 500 rows, one an hour; `startTime` and `endTime` both inclusive; a day before a market's listing answers `[]`.

### Keeping it current

```sh
galata-history fetch update --dry-run     # each series' missing days and their size
galata-history fetch update               # every free series, through yesterday UTC, and the event calendar
galata-history fetch update --paid --budget 2    # Hyperliquid too
```

`update` extends every series the store already holds, from the day after its last held day. It starts nothing new.

- A series fetched under `--sample` keeps its rule, so trades sampled `every:9` stay on those days.
- A heavy kind with no recorded rule is named and left alone.
- A day asked before the venue published it is recorded `absent` and asked again next time.
- Hyperliquid is left alone without `--paid`, so a routine catch-up never spends money.
- Derive's `instruments` is taken again as it stands, under today's date.
- Hyperliquid's funding is extended like any free series, a month after it ends. That calls the venue's API from the host `update` runs on, about one request a ticker a month.

## Export

```sh
galata-history export --dry-run     # each partition to write or remove, with its days and rows; writes nothing
galata-history export --full        # the first time, or after a format change: rebuild everything
galata-history export               # after that: only the partitions whose days changed
```

Export reads the store and writes only under `<data>/crypto/`. It never downloads and never writes to the store.

- Every row carries `key` (galata's ticker), `venue`, `venue_symbol` and `ccy`. Times are UTC microseconds on the venue's clock, sizes are in the base asset, prices in `ccy`. Units for every column are in `crypto/_catalog/datasets.parquet`.
- An incremental run leaves every table identical to what `--full` would write.
- A duplicate primary key stops the run before that partition is replaced.
- Each file is written under a temporary name and renamed into place, and the catalog is written last. A run killed at any point is repaired by the next one.
- An archive of another format version is refused until `--full` rebuilds it.

## Verify

```sh
galata-history verify
```

For each table it compares the days the store holds with the days coverage lists, the rows DuckDB reads through `views.sql` with the rows the manifest records, and each row's `year`/`month` with its `ts` in UTC. Exit code 1 is a mismatch. When only `covered` differs from `days`, the store changed after the last export: run `export`, then `verify` again.

```
table             days  covered           rows     store rows  year/month  result
trades               8        8     17,424,438     17,424,438          ok  ok
candles_1m          58       58         83,520         83,520          ok  ok
```

## Read

```python
import galata_history as gh

bars = gh.candles(["BTC"], "2026-10-27T00:00Z", "2026-10-29T00:00Z", venues=["binance-um"]).collect()
gh.trades(["BTC"], start, end, rpi=False)      # signed trades, without retail-price-improvement fills
gh.depth(["BTC"], start, end)                  # Binance's depth per band, every 30 s
gh.book(["BTC"], start, end)                   # Bybit's book, one row per second
gh.funding(["BTC"], start, end)                # settled funding with its interval
gh.gaps(["CL"], start, end, venues=["hyperliquid-s3"])
gh.events(start, end)                          # CPI, jobs and FOMC release instants
gh.coverage()                                  # first, last and day counts per series

gh.trades(["BTC"], start, end, venues=["derive-xyz"])        # with mark_price and index_price
gh.option_trades(["BTC"], start, end, expiry="2026-12-25")   # Derive's option trades, one expiry
gh.index(["BTC"], start, end)                                # Derive's index, 1m or 15m bars
gh.settlements(["BTC"], start, end)                          # option settlement prices
gh.liquidations(None, start, end)                            # liquidation auctions, every underlying
gh.instruments(["BTC"], instrument_type="option")            # the latest listing held
```

Readers return a polars `LazyFrame` (or a DuckDB relation with `engine="duckdb"`). They never open a socket and never write. A candle is known at `close_ts`, and `as_of=` filters on it. No frame has a receipt time: an archive has none, and none is made up.

Or with DuckDB alone, from the data folder:

```sh
cd ~/marketdata
duckdb -c ".read crypto/views.sql" -c "SELECT venue, key, count(*) FROM trades GROUP BY ALL"
```

## Backup

```sh
galata-history backup --dry-run --to "/Volumes/<share>/market-data"    # each file to copy, with its size
galata-history backup --to "/Volumes/<share>/market-data"
```

Or set the folder once, `export GALATA_HISTORY_BACKUP="/Volumes/<share>/market-data"`, and run `galata-history backup`.

The backup mirrors the data folder (`reference/`, `crypto/`, `tradfi/` and the status file) as plain files, readable where they land: `cd` to the backup and `duckdb -c ".read crypto/views.sql"` works there too.

- **Mount the share first.** In Finder: Go, Connect to Server, `smb://<your NAS>/<share>`. A destination under `/Volumes` whose volume is not mounted is refused, so a backup is never written to a folder left on the local disk.
- **The folder must exist.** Create `market-data` on the share once by hand; a mistyped path is refused, never filled.
- **Verified first.** `verify` runs before anything is copied, and a mismatch stops the backup. `--no-verify` skips it.
- **Nothing is deleted** at the backup, so a mistake here cannot erase the copy. `--prune` removes only files under `crypto/` that an `export --full` no longer writes; `reference/` and `tradfi/` are never pruned.
- **Only what changed is copied**, by size and modification time, so a second run copies nothing.
- `.DS_Store`, `._*`, lock files and temporary files are never copied.

## Development

```sh
uv sync --extra hyperliquid
uv run ruff check
uv run pytest -q
```

No test asks a venue: each serves a fixture archive written in the test, Derive's are its recorded answers with every address replaced, and Hyperliquid's funding is two recorded days of `fundingHistory`. The fetch and export code was lifted from `galata-research` at commit `0a22ca7`, where its measurements and history are.

## Licence

MIT.
