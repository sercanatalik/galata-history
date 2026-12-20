"""Hyperliquid's settled funding: every answer is a recorded fixture or made in the test; none asks the venue.

The fixtures under `tests/data/hyperliquid_api/` are the venue's own `fundingHistory` answers of
2026-12-20, a day each: BTC on 2025-12-01 and xyz:GOLD on 2026-12-01. They hold no account: the method
is public and its rows name only a coin.
"""

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

import galata_history as gh
from galata_history import Refused
from galata_history.archive import _catalog, _tables, export
from galata_history.reference import _hyperliquid_api, _instruments, _manifest, fetch, hyperliquid_api

DATA = Path(__file__).parent / "data" / "hyperliquid_api"
TODAY = date(2026, 12, 20)
HOUR_MS = 3_600_000


def fixture(name: str) -> list:
    return json.loads((DATA / f"{name}.json").read_text())


def _ms(at: datetime) -> int:
    return int(at.timestamp() * 1000)


class Venue:
    """`fundingHistory`, answered from each coin's hours as the venue answers them: oldest first, at most 500
    a request, each settlement 73 ms after its hour, none before the coin's first hour or in a hole."""

    def __init__(self, monkeypatch, first: dict[str, datetime], holes: set = frozenset(), status=None, rate: str = "0.0000125"):
        self.first, self.holes, self.status, self.rate = first, holes, status, rate
        self.asked: list[dict] = []
        self.slept: list[float] = []
        monkeypatch.setattr(hyperliquid_api, "_transport", self)
        monkeypatch.setattr(hyperliquid_api, "_today", lambda: TODAY)
        monkeypatch.setattr(hyperliquid_api.time, "sleep", self.slept.append)

    def __call__(self, url: str, body: bytes) -> tuple[int, bytes]:
        assert url == "https://api.hyperliquid.xyz/info", url
        params = json.loads(body)
        self.asked.append(params)
        if self.status is not None:
            answer = self.status(params, len(self.asked))
            if answer is not None:
                return answer
        assert params["type"] == "fundingHistory"
        coin, lo, hi = params["coin"], params["startTime"], params["endTime"]
        hour = max(lo - lo % HOUR_MS, _ms(self.first[coin])) if coin in self.first else None
        rows = []
        while hour is not None and len(rows) < hyperliquid_api.PAGE:
            at = hour + 73
            if at > hi:
                break
            if at >= lo and (coin, hour) not in self.holes:
                rows.append({"coin": coin, "fundingRate": self.rate, "premium": "0.0003", "time": at})
            hour += HOUR_MS
        return 200, json.dumps(rows).encode()


@pytest.fixture(name="store")
def _store(tmp_path, monkeypatch):
    monkeypatch.setenv("GALATA_HISTORY_DATA", str(tmp_path))
    (tmp_path / "reference").mkdir()
    return tmp_path / "reference"


def run(*argv: str) -> tuple[int, str]:
    said: list[str] = []
    return fetch.run(list(argv), said.append), "\n".join(said)


def manifest(store) -> list[tuple]:
    return sorted(_manifest.read(store).filter(pl.col("venue") == "hyperliquid").select("ticker", "date", "status", "rows").iter_rows())


BTC_FROM = {"BTC": datetime(2023, 5, 12, tzinfo=UTC), "xyz:GOLD": datetime(2025, 12, 22, 10, tzinfo=UTC)}


# ---- the recorded answers ---------------------------------------------------------------


def the_recorded_btc_day_parses_to_its_24_hours():
    rows = fixture("btc_2025-12-01")
    frame = _hyperliquid_api.funding(rows, "BTC", "BTC", date(2025, 12, 1))
    assert frame.schema == pl.Schema(_hyperliquid_api.FUNDING) and frame.height == 24
    assert frame["ts"].to_list() == [datetime(2025, 12, 1, h, tzinfo=UTC) for h in range(24)]
    assert frame["rate"][0] == float(rows[0]["fundingRate"]) and frame["interval_hours"].unique().to_list() == [1]
    assert frame.select("venue", "ticker", "symbol").unique().rows() == [("hyperliquid", "BTC", "BTC")]


def the_recorded_xyz_gold_day_is_stored_under_gold():
    frame = _hyperliquid_api.funding(fixture("xyz_gold_2026-12-01"), "GOLD", "xyz:GOLD", date(2026, 12, 1))
    assert frame.height == 24 and frame.select("ticker", "symbol").unique().rows() == [("GOLD", "xyz:GOLD")]


def an_answer_for_another_coin_or_twice_in_an_hour_is_refused():
    rows = fixture("btc_2025-12-01")
    with pytest.raises(_hyperliquid_api.Unparsed, match="a row of ETH"):
        _hyperliquid_api.funding([{**rows[0], "coin": "ETH"}], "BTC", "BTC", date(2025, 12, 1))
    with pytest.raises(_hyperliquid_api.Unparsed, match="two settlements in the hour"):
        _hyperliquid_api.funding([rows[0], {**rows[0], "time": rows[0]["time"] + 5}], "BTC", "BTC", date(2025, 12, 1))


# ---- one settlement, an hour not stated, an xyz market -----------------------------------


def one_settlement_is_the_hour_it_falls_in(store, monkeypatch):
    Venue(monkeypatch, BTC_FROM)
    code, said = run("funding", "hyperliquid", "BTC", "--from", "2025-12-01", "--to", "2025-12-31")
    assert code == 0, said
    rates = gh.funding(["BTC"], "2025-12-01T00:00Z", "2026-01-01T00:00Z", venues=["hyperliquid"]).collect()
    assert rates.height == 31 * 24 and rates["ts"].n_unique() == 31 * 24
    row = rates.filter(pl.col("ts") == datetime(2025, 12, 1, 14, tzinfo=UTC))
    assert row.select("rate", "interval_hours").rows() == [(0.0000125, 1)]


def an_hour_the_venue_does_not_state_has_no_row(store, monkeypatch):
    hole = _ms(datetime(2025, 12, 3, 5, tzinfo=UTC))
    Venue(monkeypatch, BTC_FROM, holes={("BTC", hole)})
    assert run("funding", "hyperliquid", "BTC", "--from", "2025-12-01", "--to", "2025-12-31")[0] == 0
    assert manifest(store) == [("BTC", date(2025, 12, 1), "ok", 31 * 24 - 1)]
    rates = gh.funding(["BTC"], "2025-12-03T00:00Z", "2025-12-04T00:00Z", venues=["hyperliquid"]).collect()
    assert datetime(2025, 12, 3, 5, tzinfo=UTC) not in rates["ts"].to_list() and rates.height == 23


def an_xyz_market_is_asked_as_its_coin_from_its_listing_month(store, monkeypatch):
    venue = Venue(monkeypatch, BTC_FROM)
    code, said = run("funding", "hyperliquid", "GOLD", "--from", "2025-10-01", "--to", "2026-01-31")
    assert code == 0, said
    assert {p["coin"] for p in venue.asked} == {"xyz:GOLD"}
    # October and November end before GOLD's listing (2025-12-22): recorded absent, never asked.
    assert manifest(store) == [
        ("GOLD", date(2025, 10, 1), "absent", None), ("GOLD", date(2025, 11, 1), "absent", None),
        ("GOLD", date(2025, 12, 1), "ok", 9 * 24 + 14), ("GOLD", date(2026, 1, 1), "ok", 31 * 24),
    ]  # fmt: skip
    assert min(p["startTime"] for p in venue.asked) == _ms(datetime(2025, 12, 1, tzinfo=UTC))


def a_ticker_not_mapped_is_refused_by_name(store, monkeypatch):
    venue = Venue(monkeypatch, BTC_FROM)
    with pytest.raises(Refused, match="DOGE"):
        run("funding", "hyperliquid", "BTC", "DOGE", "--from", "2025-12-01", "--to", "2025-12-31")
    assert venue.asked == [] and manifest(store) == []


def another_kind_on_the_api_venue_is_refused(store, monkeypatch):
    Venue(monkeypatch, BTC_FROM)
    with pytest.raises(Refused, match="funding only"):
        run("candles", "hyperliquid", "BTC", "--from", "2025-12-01", "--to", "2025-12-31")


# ---- months: held, running, paged, changed ----------------------------------------------


def a_month_held_is_not_asked_again(store, monkeypatch):
    venue = Venue(monkeypatch, BTC_FROM)
    assert run("funding", "hyperliquid", "BTC", "--from", "2025-11-01", "--to", "2025-11-30")[0] == 0
    asked = len(venue.asked)
    code, said = run("funding", "hyperliquid", "BTC", "--from", "2025-11-01", "--to", "2025-11-30")
    assert code == 0 and len(venue.asked) == asked and "1 already in the manifest" in said


def the_month_in_progress_is_not_fetched(store, monkeypatch):
    venue = Venue(monkeypatch, BTC_FROM)
    code, said = run("funding", "hyperliquid", "BTC", "--from", "2026-11-01", "--to", "2026-12-20")
    assert code == 0 and "2026-12 is still running and is not fetched" in said
    assert manifest(store) == [("BTC", date(2026, 11, 1), "ok", 720)]
    assert all(p["endTime"] < _ms(datetime(2026, 12, 1, tzinfo=UTC)) for p in venue.asked)


def a_month_longer_than_a_page_is_paged_forward_by_the_hour(store, monkeypatch):
    venue = Venue(monkeypatch, BTC_FROM)
    assert run("funding", "hyperliquid", "BTC", "--from", "2025-12-01", "--to", "2025-12-31")[0] == 0
    assert len(venue.asked) == 2
    first, second = venue.asked
    assert second["startTime"] == first["startTime"] + 500 * HOUR_MS and second["endTime"] == first["endTime"]
    assert manifest(store) == [("BTC", date(2025, 12, 1), "ok", 744)]


def a_refetch_that_differs_is_a_mismatch_and_the_held_month_is_kept(store, monkeypatch):
    Venue(monkeypatch, BTC_FROM)
    assert run("funding", "hyperliquid", "BTC", "--from", "2025-11-01", "--to", "2025-11-30")[0] == 0
    Venue(monkeypatch, BTC_FROM, rate="0.00002")
    code, said = run("funding", "hyperliquid", "BTC", "--from", "2025-11-01", "--to", "2025-11-30", "--refetch")
    assert code == 1 and "MISMATCH" in said
    assert manifest(store) == [("BTC", date(2025, 11, 1), "mismatch", 720)]
    held = pl.read_parquet(_manifest.day_path(store, "funding", "hyperliquid", "BTC", date(2025, 11, 1)))
    assert held["rate"].unique().to_list() == [0.0000125]


# ---- pace, refusals, dry run, the public method only --------------------------------------


def the_client_keeps_its_pace(monkeypatch):
    clock = [1000.0]
    slept: list[float] = []

    def sleep(s):
        slept.append(s)
        clock[0] += s

    monkeypatch.setattr(hyperliquid_api.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(hyperliquid_api.time, "sleep", sleep)
    monkeypatch.setattr(hyperliquid_api, "_transport", lambda url, body: (200, b"[]"))
    client = hyperliquid_api.Client(pace=10)
    for _ in range(4):
        client.funding_history("BTC", 0, 1)
    assert client.requests == 4 and slept == [10.0, 10.0, 10.0]


def a_refusal_for_the_rate_limit_is_waited_on_and_asked_again(store, monkeypatch):
    refused = {"n": 0}

    def status(params, n):
        if n == 1:
            refused["n"] += 1
            return 429, b"rate limited"
        return None

    venue = Venue(monkeypatch, BTC_FROM, status=status)
    code, said = run("funding", "hyperliquid", "BTC", "--from", "2025-11-01", "--to", "2025-11-30")
    assert code == 0, said and refused["n"] == 1
    assert hyperliquid_api.BACK_OFF in venue.slept
    assert manifest(store) == [("BTC", date(2025, 11, 1), "ok", 720)]


def a_second_refusal_stops_that_instrument_and_names_its_months(store, monkeypatch):
    def status(params, n):
        return (429, b"rate limited") if params["coin"] == "BTC" else None

    Venue(monkeypatch, BTC_FROM, status=status)
    code, said = run("funding", "hyperliquid", "BTC", "GOLD", "--from", "2025-12-01", "--to", "2026-02-28")
    assert code == 1
    assert "funding hyperliquid BTC stopped for the rate limit: 2025-12, 2026-01, 2026-02 left to fetch" in said
    # GOLD goes on.
    assert [m for t, m, s, _ in manifest(store) if t == "GOLD" and s == "ok"] == [date(2025, 12, 1), date(2026, 1, 1), date(2026, 2, 1)]
    assert not [r for r in manifest(store) if r[0] == "BTC"]


def a_dry_run_asks_nothing_and_states_the_requests(store, monkeypatch):
    venue = Venue(monkeypatch, BTC_FROM)
    code, said = run("funding", "hyperliquid", "BTC", "GOLD", "--from", "2025-03-01", "--to", "2026-12-20", "--dry-run")
    assert code == 0 and venue.asked == [] and manifest(store) == []
    assert "funding hyperliquid BTC: 21 month(s), 2025-03 to 2026-11" in said
    assert "funding hyperliquid GOLD: 12 month(s), 2025-12 to 2026-11" in said
    assert "minute(s) at one every 10 s" in said and "nothing asked, nothing written" in said


def a_run_calls_only_the_public_method_and_reads_no_secret(store, monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith("GALATA_") and name != "GALATA_HISTORY_DATA":
            monkeypatch.delenv(name)
    venue = Venue(monkeypatch, BTC_FROM)
    assert run("funding", "hyperliquid", "BTC", "--from", "2025-11-01", "--to", "2025-11-30")[0] == 0
    assert venue.asked and all(set(p) == {"type", "coin", "startTime", "endTime"} and p["type"] == "fundingHistory" for p in venue.asked)
    source = (Path(hyperliquid_api.__file__)).read_text() + Path(_hyperliquid_api.__file__).read_text()
    assert "vault" not in source.lower() and "private_key" not in source and "environ" not in source
    with pytest.raises(Refused, match="not the public fundingHistory method"):
        hyperliquid_api.Client()._call({"type": "userFills", "user": "0x0"})


def a_pace_is_refused_on_another_venue(store):
    with pytest.raises(Refused, match="--pace is for hyperliquid"):
        run("funding", "binance-um", "BTC", "--from", "2025-11-01", "--to", "2025-11-30", "--pace", "5")


# ---- into the archive ----------------------------------------------------------------------


def hyperliquids_funding_exports_to_the_funding_table(store, monkeypatch, tmp_path):
    Venue(monkeypatch, BTC_FROM)
    assert run("funding", "hyperliquid", "BTC", "GOLD", "--from", "2025-12-01", "--to", "2026-01-31")[0] == 0
    assert export.run(["--full"], lambda line: None) == 0
    crypto = tmp_path / "crypto"
    table = pl.concat([pl.read_parquet(p) for p in sorted((crypto / "funding").rglob("data.parquet"))])
    assert table.select("venue", "ccy").unique().rows() == [("hyperliquid", "USDC")]
    assert sorted(table.select("key", "venue_symbol").unique().rows()) == [("BTC", "BTC"), ("GOLD", "xyz:GOLD")]
    assert table.filter(pl.col("key") == "BTC").height == 31 * 24 * 2
    assert table.select("key", "venue", "ts").is_duplicated().sum() == 0
    coverage = _catalog.read_coverage(crypto).filter((pl.col("dataset") == "funding") & (pl.col("venue") == "hyperliquid"))
    assert sorted(coverage.select("key", "date", "status").rows()) == [
        ("BTC", date(2025, 12, 1), "ok"), ("BTC", date(2026, 1, 1), "ok"), ("GOLD", date(2025, 12, 1), "ok"), ("GOLD", date(2026, 1, 1), "ok"),
    ]  # fmt: skip
    assert _tables.CCY[_instruments.HYPERLIQUID_API] == "USDC"


def an_incremental_export_of_hyperliquid_funding_equals_a_full_one(store, monkeypatch, tmp_path):
    import hashlib

    Venue(monkeypatch, BTC_FROM)
    tree = lambda root: {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((root / "crypto").rglob("*.parquet")) if "_catalog" not in p.parts
    }
    assert run("funding", "hyperliquid", "BTC", "--from", "2025-11-01", "--to", "2025-11-30")[0] == 0
    assert export.run(["--full"], lambda line: None) == 0
    assert run("funding", "hyperliquid", "BTC", "GOLD", "--from", "2025-12-01", "--to", "2026-01-31")[0] == 0
    assert export.run([], lambda line: None) == 0
    other = tmp_path / "rebuilt"
    other.mkdir()
    assert export.run(["--full", "--to", str(other)], lambda line: None) == 0
    assert tree(tmp_path) == tree(other) and tree(other)


def the_hours_of_a_month_step_by_one(monkeypatch):
    lo, hi = _hyperliquid_api.month_bounds(date(2025, 12, 1))
    assert (lo, hi) == (datetime(2025, 12, 1, tzinfo=UTC), datetime(2026, 1, 1, tzinfo=UTC))
    assert _hyperliquid_api.hour_of(1764547200073) == datetime(2025, 12, 1, tzinfo=UTC)
    assert hi - lo == timedelta(days=31)


def the_update_extends_hyperliquid_funding_like_any_series(store, monkeypatch):
    venue = Venue(monkeypatch, BTC_FROM)
    monkeypatch.setattr(fetch, "run_events", lambda say=print: 0)  # the calendars are another venue's
    assert run("funding", "hyperliquid", "BTC", "--from", "2026-09-01", "--to", "2026-09-30")[0] == 0
    venue.asked.clear()
    said: list[str] = []
    assert fetch.run_update(False, said.append, today=TODAY) == 0, "\n".join(said)
    assert "funding hyperliquid BTC: 2026-10-01 to 2026-11-30" in "\n".join(said)
    assert [m for t, m, s, _ in manifest(store) if s == "ok"] == [date(2026, 9, 1), date(2026, 10, 1), date(2026, 11, 1)]
    assert all(p["coin"] == "BTC" for p in venue.asked)
