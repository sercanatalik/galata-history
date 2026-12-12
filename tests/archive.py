"""The crypto archive, exported from a fixture reference store each test writes.

Day files are written where `_manifest.day_path` puts them and the manifest is
upserted as `fetch` does, so the export reads a store in the store's own shape.
"""

import ast
import hashlib
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl
import pytest

import galata_history
from galata_history import Refused
from galata_history.archive import _catalog, _root, _tables, export
from galata_history.reference import _derive, _hyperliquid, _instruments, _manifest, _sources

HL = _instruments.HYPERLIQUID


def _at(day: date, second: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(seconds=second)


@pytest.fixture(name="store")
def _store(tmp_path, monkeypatch):
    path = tmp_path / "reference"
    path.mkdir()
    monkeypatch.setenv("GALATA_HISTORY_DATA", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    return path


@pytest.fixture(name="root")
def _archive_root(tmp_path):
    path = tmp_path / "archive"
    path.mkdir()
    return path


def _held(store, kind, venue, ticker, day, rows, *, status="ok", sha="a", fetched=None):
    """A day of the store: its file at day_path, and its manifest row."""
    schema = _hyperliquid.CANDLES if (venue, kind) == (HL, "candles") else _sources.SCHEMAS[kind]
    symbol = _instruments.INSTRUMENTS.get((venue, ticker), _instruments.Instrument(ticker, day)).symbol
    base = {"venue": venue, "ticker": ticker, "symbol": symbol}
    if "interval" in schema:
        base["interval"] = "1d" if kind == "daily" else "1m"
    frame = pl.DataFrame([{**base, **r} for r in rows], schema=schema)
    path = _manifest.day_path(store, kind, venue, ticker, day)
    if status in _manifest.HELD:
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.write_parquet(path)
    _manifest.upsert(
        store,
        [
            {
                "kind": kind, "venue": venue, "ticker": ticker, "date": day, "url": f"https://x/{kind}/{day}",
                "bytes": 1, "sha256": sha, "published_sha256": None,
                "fetched_at_recv": fetched or datetime(2026, 11, 26, tzinfo=UTC),
                "rows": frame.height if status in _manifest.HELD else None, "status": status,
            }
        ],
    )  # fmt: skip


def _gaps(store, venue, day, rows):
    path = _manifest.gaps_path(store, venue, day)
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame([{"venue": venue, **r} for r in rows], schema=_hyperliquid.GAPS).write_parquet(path)


def _trade(day, n, price=100.0, size=1.0):
    return {"ts": _at(day, n), "price": price, "size": size, "aggressor": "buy", "trade_id": str(n), "rpi": None}


def _bar(day, minute, **more):
    return {"ts": _at(day, minute * 60), "close_ts": _at(day, minute * 60 + 59), "open": 1.0, "high": 2.0, "low": 0.5,
            "close": 1.5, "volume": 3.0, "trade_count": 4, **more}  # fmt: skip


def _run(root, *flags) -> list[str]:
    said: list[str] = []
    assert export.run(["--to", str(root), *flags], say=said.append) == 0
    return said


def _table(root, name) -> pl.DataFrame:
    files = sorted((root / "crypto" / name).glob(_tables.BY_NAME[name].glob))
    if not files:
        return pl.DataFrame(schema=_tables.BY_NAME[name].columns)
    return pl.concat([pl.read_parquet(f) for f in files])


def _files(root) -> dict[str, bytes]:
    return {str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


def _exports(root) -> pl.DataFrame:
    return _catalog.read_exports(root)


D1, D2, D3 = date(2026, 11, 18), date(2026, 11, 19), date(2026, 11, 20)


# ---- the root and the store ------------------------------------------------


def a_missing_root_is_refused(store, tmp_path):
    with pytest.raises(Refused, match=r"nowhere.*does not exist.*--to"):
        export.run(["--to", str(tmp_path / "nowhere")])
    assert not (tmp_path / "nowhere").exists()


def the_archive_lands_in_the_data_folder_unless_another_is_named(store, tmp_path, root):
    assert _root.root(None) == tmp_path, "the data folder"
    assert _root.root(str(root)) == root, "--to before it"
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    assert export.run([], say=lambda _: None) == 0
    assert (tmp_path / "crypto" / "trades" / "year=2026" / "month=11" / "2026-11-18.parquet").is_file()


def a_missing_store_is_refused(tmp_path, monkeypatch, root):
    monkeypatch.setenv("GALATA_HISTORY_DATA", str(tmp_path / "data"))
    (tmp_path / "data").mkdir()
    with pytest.raises(Refused, match=r"data/reference does not exist"):
        export.run(["--to", str(root)])
    assert not any(root.iterdir()), "nothing written under the archive root"


def no_archive_is_written_inside_the_store(store):
    with pytest.raises(Refused, match="inside the reference store"):
        export.run(["--to", str(store)])
    assert not (store / "crypto").exists()


def no_network_module_is_imported():
    package = Path(export.__file__).parent
    for module in package.glob("*.py"):
        for node in ast.walk(ast.parse(module.read_text())):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [f"{'.' * node.level}{node.module or ''}"] + [a.name for a in node.names]
            for name in names:
                assert name.split(".")[0] not in ("urllib", "http", "requests", "socket"), (module.name, name)
                assert "fetch" not in name.split("."), (module.name, name)
    init = ast.parse(Path(galata_history.__file__).read_text())
    imported = {a.name for n in ast.walk(init) if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
    imported |= {n.module or "" for n in ast.walk(init) if isinstance(n, ast.ImportFrom)}
    assert not any("archive" in name for name in imported), "the library must not import the export"


def a_run_leaves_the_store_untouched(store, root):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    before = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in store.rglob("*") if p.is_file()}
    _run(root)
    after = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in store.rglob("*") if p.is_file()}
    assert after == before


# ---- tables and the mapping --------------------------------------------------


def every_venue_has_a_ccy():
    assert set(_tables.CCY) == set(_instruments.VENUES)


def every_store_kind_has_a_table():
    assert set(_tables.BY_KIND) == set(_sources.SCHEMAS) | {_instruments.GAPS} | set(_derive.SCHEMAS)
    assert set(_tables.BY_KIND) == set(_instruments.KINDS) | {_instruments.GAPS}
    assert [t.name for t in _tables.TABLES] == [
        "trades", "book_1s", "candles_1m", "depth", "premium_1m", "funding", "perp_daily", "gaps",
        "option_trades", "index", "settlements", "liquidations", "instruments",
    ]  # fmt: skip


def an_okx_size_stays_in_the_base_asset(store, root):
    # The store holds OKX sizes converted already: 3 contracts of 0.01 BTC.
    _held(store, "trades", "okx-swap", "BTC", D1, [_trade(D1, 1, size=0.03)])
    _run(root)
    assert _table(root, "trades")["size"].to_list() == [0.03]


def the_venues_share_a_table(store, root):
    for venue in ("binance-um", "bybit-linear", "okx-swap"):
        _held(store, "trades", venue, "BTC", D1, [_trade(D1, 1)])
    _run(root)
    rows = _table(root, "trades")
    assert sorted(rows["venue"].to_list()) == ["binance-um", "bybit-linear", "okx-swap"]
    assert len(list((root / "crypto" / "trades").rglob("*.parquet"))) == 1, "one day, one file"
    assert rows["ccy"].unique().to_list() == ["USDT"]


def a_binance_candle_has_null_hyperliquid_columns(store, root):
    _held(store, "candles", "binance-um", "BTC", D1, [_bar(D1, 0)])
    _held(store, "candles", HL, "BTC", D1, [_bar(D1, 0, notional=150.0, taker_buy_volume=1.0, liquidations=0, high_all=2.5, low_all=0.4)])
    _run(root)
    rows = _table(root, "candles_1m").sort("venue")
    binance, hyperliquid = rows.row(0, named=True), rows.row(1, named=True)
    for column in ("notional", "taker_buy_volume", "liquidations", "high_all", "low_all"):
        assert binance[column] is None, column
    assert hyperliquid["notional"] == 150.0 and hyperliquid["liquidations"] == 0
    assert (binance["ccy"], hyperliquid["ccy"]) == ("USDT", "USDC")
    assert "interval" not in rows.columns


def a_key_on_two_venues_is_one_key(store, root):
    _held(store, "candles", "bybit-linear", "GOLD", D1, [_bar(D1, 0)])
    _held(store, "candles", HL, "GOLD", D1, [_bar(D1, 0)])
    _run(root)
    rows = _table(root, "candles_1m").sort("venue")
    assert rows["key"].to_list() == ["GOLD", "GOLD"]
    assert rows.select("venue", "venue_symbol", "ccy").rows() == [
        ("bybit-linear", "XAUUSDT", "USDT"),
        (HL, "xyz:GOLD", "USDC"),
    ]


def a_gap_is_exported_beside_hyperliquids_bars(store, root):
    _held(store, "candles", HL, "GOLD", D1, [_bar(D1, 0)], status="partial")
    _gaps(store, HL, D1, [
        {"ticker": "GOLD", "series": "candles", "cause": "hour_missing", "from_ts": _at(D1, 3600), "to_ts": _at(D1, 7200)},
        {"ticker": None, "series": "candles", "cause": "hour_unreadable", "from_ts": _at(D1, 0), "to_ts": _at(D1, 60)},
    ])  # fmt: skip
    _run(root)
    rows = _table(root, "gaps").sort("from_ts")
    assert rows["key"].to_list() == [None, "GOLD"], "a gap of every ticker keeps a null key"
    assert rows["venue_symbol"].to_list() == [None, "xyz:GOLD"]
    assert (root / "crypto" / "gaps" / "year=2026" / "data.parquet").is_file()


def a_duplicate_key_fails_the_run(store, root, monkeypatch, capsys):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    _run(root)
    path = root / "crypto" / "trades" / "year=2026" / "month=11" / "2026-11-18.parquet"
    kept = path.read_bytes()
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1), _trade(D1, 1)], sha="b")
    monkeypatch.setattr("sys.argv", ["galata-history export", "--to", str(root)])
    with pytest.raises(SystemExit) as stopped:
        export.main()
    assert stopped.value.code != 0
    said = capsys.readouterr().err
    assert "crypto/trades/year=2026/month=11/2026-11-18.parquet" in said
    assert "'trade_id': '1'" in said and "not replaced" in said
    assert path.read_bytes() == kept, "the old file is kept"
    assert _exports(root).height == 1, "no catalog written for the failed run"


def a_trades_day_lands_in_its_day_file(store, root):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 2), _trade(D1, 1)])
    _held(store, "trades", "binance-um", "ETH", D1, [_trade(D1, 1)])
    _run(root)
    path = root / "crypto" / "trades" / "year=2026" / "month=11" / "2026-11-18.parquet"
    rows = pl.read_parquet(path)
    assert rows.select("key", "trade_id").rows() == [("BTC", "1"), ("BTC", "2"), ("ETH", "1")], "by key, venue, ts"
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    read = con.execute(
        "select year, month, year(ts), month(ts) "
        f"from read_parquet('{root}/crypto/trades/*/*/*.parquet', hive_partitioning = true)"
    ).fetchall()
    assert len(read) == 3 and all((y, m) == (ty, tm) for y, m, ty, tm in read), read


def a_sampled_range_stays_sparse(store, root):
    days = [date(2026, 10, 1 + 9 * i) for i in range(3)]
    for d in days:
        _held(store, "trades", "binance-um", "BTC", d, [_trade(d, 1)])
    _run(root)
    written = sorted(p.name for p in (root / "crypto" / "trades").rglob("*.parquet"))
    assert written == [f"{d.isoformat()}.parquet" for d in days]


# ---- the incremental export and the catalog ----------------------------------


def a_second_run_writes_nothing(store, root):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    _run(root)
    data = {k: v for k, v in _files(root).items() if "_catalog" not in k and not k.endswith("views.sql")}
    _run(root)
    last = _exports(root).row(-1, named=True)
    assert (last["days_ingested"], last["partitions_written"], last["partitions_removed"]) == (0, 0, 0)
    assert {k: v for k, v in _files(root).items() if k in data} == data


def a_new_day_rewrites_one_file(store, root):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    _held(store, "candles", "binance-um", "BTC", D1, [_bar(D1, 0)])
    _run(root)
    before = {p: p.stat().st_mtime_ns for p in (root / "crypto").rglob("*.parquet") if "_catalog" not in str(p)}
    _held(store, "trades", "okx-swap", "ETH", D2, [_trade(D2, 1)])
    _run(root)
    last = _exports(root).row(-1, named=True)
    assert (last["days_ingested"], last["partitions_written"]) == (1, 1)
    assert all(p.stat().st_mtime_ns == m for p, m in before.items()), "nothing else rewritten"
    assert (root / "crypto" / "trades" / "year=2026" / "month=11" / "2026-11-19.parquet").is_file()


def a_mismatched_day_leaves_its_table(store, root):
    _held(store, "funding", "binance-um", "BTC", date(2026, 11, 1), [{"ts": _at(D1), "rate": 0.0001, "interval_hours": 8}])
    _run(root)
    assert (root / "crypto" / "funding" / "year=2026" / "data.parquet").is_file()
    _held(store, "funding", "binance-um", "BTC", date(2026, 11, 1), [], status="mismatch", sha="z")
    _run(root)
    assert not (root / "crypto" / "funding").exists(), "no held day, no file, no folder"
    cover = _catalog.read_coverage(root)
    assert cover.filter(pl.col("dataset") == "funding")["status"].to_list() == ["mismatch"]


def an_absent_day_is_not_missing(store, root):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    _held(store, "trades", "binance-um", "BTC", D2, [], status="absent")
    _run(root)
    cover = _catalog.read_coverage(root).select("date", "status").rows()
    assert cover == [(D1, "ok"), (D2, "absent")], "an absent day is stated; a day never fetched (D3) has no row"
    assert _table(root, "trades").height == 1


def the_views_load_in_duckdb(store, root, monkeypatch):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1), _trade(D1, 2)])
    _held(store, "daily", "binance-um", "BTC", date(2026, 11, 1), [_bar(D1, 0)])
    _run(root)
    monkeypatch.chdir(root)
    con = duckdb.connect()
    con.execute((root / "crypto" / "views.sql").read_text())
    assert con.execute("select count(*) from trades").fetchone() == (2,)
    assert con.execute("select count(*) from perp_daily").fetchone() == (1,)
    views = {r[0] for r in con.execute("select view_name from duckdb_views() where not internal").fetchall()}
    assert views == {"trades", "perp_daily"}, "a view for every table that holds files"
    units = pl.read_parquet(root / "crypto" / "_catalog" / "datasets.parquet").filter(pl.col("table") == "trades")
    columns = {c["name"]: c["unit"] for c in units["columns"][0]}
    assert columns["size"] == "base asset" and columns["price"] == "ccy" and "UTC microseconds" in columns["ts"]
    assert units["primary_key"][0].to_list() == ["key", "venue", "ts", "trade_id"]


def every_run_appends_one_export(store, root):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    _run(root)
    _run(root)
    runs = _exports(root)
    assert runs.height == 2
    assert runs["format"].to_list() == [_tables.FORMAT] * 2
    assert runs["full"].to_list() == [False, False]


def _steps(store):
    """Several fetches: new days, a refetch, a day that turns out mismatched, and Hyperliquid's gaps."""
    yield lambda: _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    yield lambda: _held(store, "candles", "bybit-linear", "BTC", D1, [_bar(D1, 0), _bar(D1, 1)])
    yield lambda: (
        _held(store, "candles", HL, "BTC", D2, [_bar(D2, 0)], status="partial"),
        _gaps(store, HL, D2, [{"ticker": "BTC", "series": "candles", "cause": "hour_missing", "from_ts": _at(D2, 60), "to_ts": _at(D2, 120)}]),
    )  # fmt: skip
    yield lambda: _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1), _trade(D1, 2)], sha="b")
    yield lambda: _held(store, "candles", "bybit-linear", "BTC", D1, [], status="mismatch", sha="m")
    yield lambda: _held(store, "trades", "okx-swap", "ETH", D3, [_trade(D3, 5)])


def an_incremental_run_equals_a_full_one(store, root, tmp_path):
    for step in _steps(store):
        step()
        _run(root)
    full = tmp_path / "full"
    full.mkdir()
    _run(full, "--full")
    for t in _tables.TABLES:
        assert _table(root, t.name).sort(list(t.sort)).equals(_table(full, t.name).sort(list(t.sort))), t.name
    assert _catalog.read_coverage(root).equals(_catalog.read_coverage(full))
    assert _exports(full)["full"].to_list() == [True]


def a_new_format_needs_full(store, root, monkeypatch):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    _run(root)
    monkeypatch.setattr(_tables, "FORMAT", _tables.FORMAT + 1)
    before = _files(root)
    with pytest.raises(Refused, match="--full"):
        export.run(["--to", str(root)])
    assert _files(root) == before, "nothing written"
    _run(root, "--full")
    assert _exports(root)["format"].to_list()[-1] == _tables.FORMAT


def a_stopped_run_is_repaired(store, root, tmp_path, monkeypatch):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1)])
    _run(root)
    _held(store, "trades", "binance-um", "BTC", D2, [_trade(D2, 1)])
    _held(store, "trades", "binance-um", "BTC", D3, [_trade(D3, 1)])
    _held(store, "candles", "binance-um", "BTC", D2, [_bar(D2, 0)])
    real, calls = export.build, []

    def stops(store_, table_, sources):
        calls.append(table_.name)
        if len(calls) == 2:
            raise KeyboardInterrupt  # stopped after one partition was replaced
        return real(store_, table_, sources)

    monkeypatch.setattr(export, "build", stops)
    with pytest.raises(KeyboardInterrupt):
        _run(root)
    monkeypatch.setattr(export, "build", real)
    for t in _tables.TABLES:
        _table(root, t.name)  # every table still reads
    assert _exports(root).height == 1, "the stopped run wrote no catalog"
    _run(root)
    full = tmp_path / "full"
    full.mkdir()
    _run(full, "--full")
    for t in _tables.TABLES:
        assert _table(root, t.name).sort(list(t.sort)).equals(_table(full, t.name).sort(list(t.sort))), t.name


def a_dry_run_writes_nothing(store, root):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1), _trade(D1, 2)])
    _run(root)
    _held(store, "trades", "binance-um", "BTC", D2, [_trade(D2, 1)])
    before = _files(root)
    said = _run(root, "--dry-run")
    assert _files(root) == before, "the root's tree and bytes are unchanged"
    assert any("crypto/trades/year=2026/month=11/2026-11-19.parquet" in line and "1 day(s)" in line and "1 rows" in line for line in said), said
    assert "nothing written" in said[-1]
