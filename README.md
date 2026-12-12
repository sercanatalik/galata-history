# galata-history

Galata's historical market data, in one place: fetch venues' published history into a store on this machine, export it as one table per data type, verify it, read it from Python, and mirror it to a backup folder.

```
 venue archives ─┐
 Hyperliquid S3 ─┼─ fetch ─▶ <data>/reference ─ export ─▶ <data>/crypto ─ verify
 Derive API ─────┘                 │                            │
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
    kind=.../venue=.../ticker=.../date=<day>.parquet
    events/                  the CPI, jobs and FOMC calendars
  crypto/                    the archive: what export writes, and only here
    trades/year=/month=/<date>.parquet       one file per UTC day
    book_1s/year=/month=/<date>.parquet
    candles_1m/year=/month=/data.parquet     one file per month
    depth/  premium_1m/                      one file per month
    funding/year=/data.parquet               one file per year
    perp_daily/  gaps/                       one file per year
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
- Progress is written after every day to `<data>/hl_backfill.status`: days done and failed, bytes, and estimated dollars. It never holds a credential.
- A day with a missing hour or a silence of 10 s or more is `partial`, and is asked again only with `--refetch-absent`.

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
```

Readers return a polars `LazyFrame` (or a DuckDB relation with `engine="duckdb"`). They never open a socket and never write. A candle is known at `close_ts`, and `as_of=` filters on it. No frame has a receipt time: an archive has none, and none is made up.

Or with DuckDB alone, from the data folder:

```sh
cd ~/marketdata
duckdb -c ".read crypto/views.sql" -c "SELECT venue, key, count(*) FROM trades GROUP BY ALL"
```

## Development

```sh
uv sync --extra hyperliquid
uv run ruff check
uv run pytest -q
```

No test asks a venue: each serves a fixture archive written in the test. The fetch and export code was lifted from `galata-research` at commit `0a22ca7`, where its measurements and history are.

## Licence

MIT.
