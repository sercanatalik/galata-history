"""Derive's history: every answer is a recorded fixture or written in the test; none asks the venue.

The fixtures under `tests/data/derive_xyz/` are the venue's own answers of
2026-12-12, cut short, with every wallet, subaccount, bidder and transaction
hash replaced. `rate_limited.json` is written by hand from the venue's
documentation: that error was never met.
"""

import json
import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

import galata_history as gh
from galata_history import Refused, verify
from galata_history.archive import _tables, export
from galata_history.reference import _derive, _instruments, _manifest, derive, fetch

DATA = Path(__file__).parent / "data" / "derive_xyz"
DAY = date(2026, 12, 10)
TODAY = date(2026, 12, 12)
ACCOUNT = {"wallet", "subaccount_id", "bidder_id", "tx_hash", "quote_id", "rfq_id"}


def fixture(name: str) -> dict:
    return json.loads((DATA / f"{name}.json").read_text())


class Venue:
    """Derive, answering from a table of method -> answer, with every request kept."""

    def __init__(self, monkeypatch, answers: dict):
        self.answers = answers
        self.asked: list[tuple[str, dict]] = []
        monkeypatch.setattr(derive, "_transport", self)
        monkeypatch.setattr(derive, "_today", lambda: TODAY)
        monkeypatch.setattr(derive.time, "sleep", lambda s: None)

    def __call__(self, url: str, body: bytes) -> tuple[int, bytes]:
        assert url.startswith("https://api.derive.xyz/v3/public/"), url
        method, params = url.rsplit("/", 1)[1], json.loads(body)
        self.asked.append((method, params))
        answer = self.answers[method]
        answer = answer(params) if callable(answer) else answer
        return (answer if isinstance(answer, tuple) else (200, json.dumps(answer).encode()))


@pytest.fixture(name="store")
def _store(tmp_path, monkeypatch):
    monkeypatch.setenv("GALATA_HISTORY_DATA", str(tmp_path))
    return tmp_path / "reference"


def run(*argv: str) -> tuple[int, str]:
    said: list[str] = []
    return fetch.run(list(argv), said.append), "\n".join(said)


def manifest(store) -> list[tuple]:
    return sorted(_manifest.read(store).select("kind", "ticker", "date", "status", "rows").iter_rows())


def _trades_between(rows: list[dict]):
    """`get_trade_history` over `rows`: the window, newest first, a page at a time, as the venue serves it."""

    def answer(params: dict) -> dict:
        inside = [r for r in rows if params["from_timestamp"] <= r["timestamp"] <= params["to_timestamp"]]
        inside.sort(key=lambda r: -r["timestamp"])
        return {"result": {"trades": inside[: params["page_size"]], "pagination": {"num_pages": 1, "count": len(inside)}}}

    return answer


def _made(n: int, day: date = DAY, symbol: str = "BTC-PERP") -> list[dict]:
    """`n` trades across a day, each listed twice as the venue lists them, three sharing each millisecond."""
    lo = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp() * 1000)
    out = []
    for i in range(n):
        base = {
            "trade_id": f"t{i:06d}", "instrument_name": symbol, "timestamp": lo + (i // 3) * 7_000, "trade_price": "50000.5", "trade_amount": "0.01",
            "mark_price": "50001", "index_price": "50002", "wallet": "0x" + "0" * 40, "subaccount_id": 1, "tx_hash": "0x" + "0" * 64,
            "quote_id": None, "rfq_id": None, "block_trade_id": None,
        }  # fmt: skip
        taker = "buy" if i % 2 else "sell"
        out += [{**base, "direction": taker, "liquidity_role": "taker"}, {**base, "direction": "sell" if taker == "buy" else "buy", "liquidity_role": "maker"}]
    return out


# ---- the fixtures themselves ---------------------------------------------------------


def no_fixture_holds_a_real_address():
    for path in DATA.glob("*.json"):
        for found in re.findall(r"0x[0-9a-fA-F]{40,64}", path.read_text()):
            assert set(found[2:]) == {"0"}, f"{path.name} holds {found}"


# ---- trades ------------------------------------------------------------------


def a_trade_listed_twice_is_one_row_with_the_takers_side():
    rows = fixture("perp_trades")["result"]["trades"]
    assert len(rows) == 6
    frame = _derive.trades(rows, "BTC", "BTC-PERP", DAY)
    assert frame.schema == pl.Schema(_derive.TRADES)
    assert frame.height == 3 and frame["trade_id"].n_unique() == 3
    # Oldest first; the taker sold the first and bought the next two.
    assert frame["aggressor"].to_list() == ["sell", "buy", "buy"]
    assert frame["ts"][0] == datetime(2026, 12, 10, 0, 3, 0, 377000, tzinfo=UTC)
    assert frame.row(0, named=True) | {"ts": None, "trade_id": None} == {
        "venue": "derive-xyz", "ticker": "BTC", "symbol": "BTC-PERP", "ts": None, "price": 50210.2, "size": 0.0215, "aggressor": "sell",
        "trade_id": None, "rpi": None, "mark_price": 50234.121514195597, "index_price": 50260.880267030465,
    }  # fmt: skip


def a_trade_with_only_its_makers_row_takes_the_other_side():
    maker = [r for r in fixture("perp_trades")["result"]["trades"] if r["liquidity_role"] == "maker"]
    takers = _derive.trades(fixture("perp_trades")["result"]["trades"], "BTC", "BTC-PERP", DAY)
    assert _derive.trades(maker, "BTC", "BTC-PERP", DAY)["aggressor"].to_list() == takers["aggressor"].to_list()


def a_trade_whose_two_rows_disagree_is_refused():
    rows = fixture("perp_trades")["result"]["trades"]
    rows[1] = {**rows[1], "trade_price": "1"}
    with pytest.raises(_derive.Unparsed, match="disagree"):
        _derive.trades(rows, "BTC", "BTC-PERP", DAY)


def a_fetched_day_holds_no_account_identifier(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_trade_history": _trades_between(fixture("perp_trades")["result"]["trades"])})
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 0, said
    path = _manifest.day_path(store, "trades", "derive-xyz", "BTC", DAY)
    assert set(pl.read_parquet_schema(path)) == set(_derive.TRADES)
    assert not ACCOUNT & set(pl.read_parquet_schema(path))
    assert manifest(store) == [("trades", "BTC", DAY, "ok", 3)]
    assert [m for m, _ in venue.asked] == ["get_trade_history"]
    assert venue.asked[0][1] == {
        "instrument_name": "BTC-PERP", "from_timestamp": 1796860800000, "to_timestamp": 1796947199999, "page_size": 1000,
    }  # fmt: skip


def a_day_longer_than_a_page_is_walked_back_by_time_and_each_trade_kept_once(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_trade_history": _trades_between(_made(1700))})
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 0, said
    frame = pl.read_parquet(_manifest.day_path(store, "trades", "derive-xyz", "BTC", DAY))
    assert frame.height == 1700 and frame["trade_id"].n_unique() == 1700
    assert frame["ts"].is_sorted()
    # 3,400 rows at 1,000 a page, each page starting at the last one's oldest millisecond.
    ends = [p["to_timestamp"] for _, p in venue.asked]
    assert len(ends) >= 4 and ends == sorted(ends, reverse=True) and len(set(ends)) == len(ends)
    assert {p["from_timestamp"] for _, p in venue.asked} == {1796860800000}


def a_count_that_does_not_add_up_writes_nothing(store, monkeypatch):
    rows = fixture("perp_trades")["result"]["trades"]
    Venue(monkeypatch, {"get_trade_history": {"result": {"trades": rows, "pagination": {"num_pages": 1, "count": 8}}}})
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 1 and "FAILED" in said and "counted 8 rows" in said
    assert manifest(store) == [] and not list(store.rglob("date=*.parquet"))


def a_day_held_is_not_asked_again(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_trade_history": _trades_between(fixture("perp_trades")["result"]["trades"])})
    run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    asked = len(venue.asked)
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 0 and len(venue.asked) == asked and "1 already in the manifest" in said


def a_refetch_that_differs_is_a_mismatch_and_the_held_day_is_kept(store, monkeypatch):
    rows = fixture("perp_trades")["result"]["trades"]
    venue = Venue(monkeypatch, {"get_trade_history": _trades_between(rows)})
    run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    path = _manifest.day_path(store, "trades", "derive-xyz", "BTC", DAY)
    held = path.read_bytes()
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10", "--refetch")
    assert code == 0 and "ok 3 rows" in said  # the same answer is the same day
    venue.answers["get_trade_history"] = _trades_between(rows[:4])
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10", "--refetch")
    assert code == 1 and "MISMATCH" in said
    assert path.read_bytes() == held
    assert manifest(store) == [("trades", "BTC", DAY, "mismatch", 3)]


# ---- the client ----------------------------------------------------------------


def an_error_in_a_200_body_is_not_data(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_tradingview_chart_data": fixture("invalid_params")})
    code, said = run("candles", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 1 and "FAILED" in said and "Invalid params" in said
    assert len(venue.asked) == 1  # a refusal of the question is not asked again
    assert manifest(store) == []


def a_rate_limit_is_waited_on_and_asked_again(store, monkeypatch):
    answers = iter([fixture("rate_limited"), (503, b"busy"), (200, b"not json"), fixture("candles")])
    venue = Venue(monkeypatch, {"get_tradingview_chart_data": lambda params: next(answers)})
    code, said = run("candles", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 0, said
    assert len(venue.asked) == 4 and manifest(store) == [("candles", "BTC", DAY, "ok", 1)]


def an_answer_that_never_comes_fails_the_day_and_the_run_goes_on(store, monkeypatch):
    def answer(params):
        return fixture("rate_limited") if params["start_timestamp"] == 1796860800 else fixture("candles")

    Venue(monkeypatch, {"get_tradingview_chart_data": answer})
    code, said = run("candles", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-11")
    assert code == 1 and "2026-12-10 candles derive-xyz BTC FAILED" in said
    assert [(d, s) for _, _, d, s, _ in manifest(store)] == [(date(2026, 12, 11), "ok")]


def only_a_public_method_of_the_venue_is_ever_called(monkeypatch):
    venue = Venue(monkeypatch, {})
    with pytest.raises(Refused, match="not a public method"):
        derive.Client().call("private/get_trade_history", {})
    with pytest.raises(Refused, match="not Derive's public API"):
        monkeypatch.setattr(derive, "BASE", "https://example.org/v3/")
        derive.Client().call("public/get_trade_history", {})
    assert venue.asked == []


def the_client_asks_no_faster_than_four_a_second(monkeypatch):
    clock = {"now": 100.0}
    slept: list[float] = []
    monkeypatch.setattr(derive.time, "monotonic", lambda: clock["now"])
    monkeypatch.setattr(derive.time, "sleep", lambda s: (slept.append(s), clock.__setitem__("now", clock["now"] + s)))
    monkeypatch.setattr(derive, "_transport", lambda url, body: (200, b'{"result": []}'))
    client = derive.Client()
    for _ in range(9):
        client.call("public/get_index_chart_data", {})
    assert clock["now"] - 100.0 == pytest.approx(8 * 0.25) and len(slept) == 8


# ---- options -------------------------------------------------------------------


def an_option_trade_carries_its_contract_read_from_its_name(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_trade_history": _trades_between(fixture("option_trades")["result"]["trades"])})
    code, said = run("option_trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 0, said
    assert venue.asked[0][1] | {"to_timestamp": 0} == {
        "currency": "BTC", "instrument_type": "option", "from_timestamp": 1796860800000, "to_timestamp": 0, "page_size": 1000,
    }  # fmt: skip
    frame = pl.read_parquet(_manifest.day_path(store, "option_trades", "derive-xyz", "BTC", DAY))
    assert frame.schema == pl.Schema(_derive.OPTION_TRADES) and not ACCOUNT & set(frame.columns)
    assert frame.select("symbol", "expiry", "strike", "option_type").rows() == [
        ("BTC-20261212-45000-P", date(2026, 12, 12), 45000.0, "put"),
        ("BTC-20270129-50000-P", date(2027, 1, 29), 50000.0, "put"),
        ("BTC-20261211-42000-P", date(2026, 12, 11), 42000.0, "put"),
        ("BTC-20261211-47000-C", date(2026, 12, 11), 47000.0, "call"),
    ]
    assert frame["aggressor"].is_in(["buy", "sell"]).all()

    start, end = "2026-12-10T00:00Z", "2026-12-11T00:00Z"
    assert gh.option_trades(["BTC"], start, end).collect().height == 4
    assert gh.option_trades("BTC", start, end, expiry="2026-12-11").collect()["strike"].to_list() == [42000.0, 47000.0]
    assert gh.option_trades(["BTC"], start, end, expiry=[date(2027, 1, 29)], engine="duckdb").pl().height == 1


def an_option_name_is_read_or_refused():
    assert _derive.option("ETH-20240105-2250-C") == ("ETH", date(2024, 1, 5), 2250.0, "call")
    assert _derive.option("XRP-20261212-2_05-P") == ("XRP", date(2026, 12, 12), 2.05, "put")
    for name in ("BTC-PERP", "BTC-20261340-50000-C", "BTC-20261212-50000-X"):
        with pytest.raises(_derive.Unparsed):
            _derive.option(name)


# ---- bars, the index, funding ------------------------------------------------------------


def a_quiet_minute_has_no_bar(store, monkeypatch):
    # The recorded answer is the one minute of ten that traded; a second bar four minutes on is added here.
    recorded = fixture("candles")["result"]
    later = {**recorded[0], "timestamp": recorded[0]["timestamp"] + 240, "timestamp_bucket": recorded[0]["timestamp"] + 240}
    Venue(monkeypatch, {"get_tradingview_chart_data": {"result": [later, *recorded]}})
    assert run("candles", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")[0] == 0
    bars = gh.candles(["BTC"], "2026-12-10T00:00Z", "2026-12-11T00:00Z", venues=["derive-xyz"]).collect()
    assert bars.schema == pl.Schema(_derive.CANDLES)
    assert bars["ts"].to_list() == [datetime(2026, 12, 10, 0, 3, tzinfo=UTC), datetime(2026, 12, 10, 0, 7, tzinfo=UTC)]
    assert (bars["close_ts"] - bars["ts"]).unique().to_list() == [timedelta(minutes=1)]
    assert bars.row(0, named=True) | {"ts": 0, "close_ts": 0} == {
        "venue": "derive-xyz", "ticker": "BTC", "symbol": "BTC-PERP", "interval": "1m", "ts": 0, "close_ts": 0, "open": 50210.2, "high": 50210.2,
        "low": 50147.3, "close": 50147.3, "volume": 0.3215, "trade_count": None, "notional": 16142.1134812216639975,
    }  # fmt: skip


def _index_rows(day: date, every: int, offset: int = 0) -> list[dict]:
    lo = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())
    return [
        {"price": "61000", "open_price": "61000", "high_price": "61010", "low_price": "60990", "close_price": "61005",
         "timestamp": lo + n * every + offset, "timestamp_bucket": lo + n * every + offset}
        for n in range(86400 // every)
    ]  # fmt: skip


def a_day_the_index_was_observed_every_15_minutes_is_15m_bars(store, monkeypatch):
    old, new = date(2024, 3, 1), date(2025, 9, 10)

    def answer(params):
        day = datetime.fromtimestamp(params["start_timestamp"], UTC).date()
        if day == new:
            return {"result": _index_rows(new, 60)}
        # Asked at 1m, a 15-minute observation lands in whichever minute it fell.
        return {"result": _index_rows(old, 900, offset=60 if params["period"] == 60 else 0)}

    venue = Venue(monkeypatch, {"get_index_chart_data": answer})
    assert run("index", "derive-xyz", "BTC", "--from", "2024-03-01", "--to", "2024-03-01")[0] == 0
    assert run("index", "derive-xyz", "BTC", "--from", "2025-09-10", "--to", "2025-09-10")[0] == 0
    assert [p["period"] for _, p in venue.asked] == [60, 900, 60]
    assert manifest(store) == [("index", "BTC", old, "ok", 96), ("index", "BTC", new, "ok", 1440)]
    bars = gh.index(["BTC"], "2024-03-01T00:00Z", "2024-03-02T00:00Z").collect()
    assert bars["interval"].unique().to_list() == ["15m"] and bars["ts"][0] == datetime(2024, 3, 1, tzinfo=UTC)
    assert (bars["close_ts"] - bars["ts"]).unique().to_list() == [timedelta(minutes=15)]
    # Known at its close: the 00:00 bar is not known at 00:10.
    assert gh.index(["BTC"], "2024-03-01T00:00Z", "2024-03-02T00:00Z", as_of="2024-03-01T00:10Z").collect().height == 0
    assert gh.index("BTC", "2025-09-10T00:00Z", "2025-09-11T00:00Z").collect()["interval"].unique().to_list() == ["1m"]


def funding_is_the_hourly_rate_stamped_at_the_hours_end(store, monkeypatch):
    def answer(params):
        lo, hi = params["start_timestamp"], params["end_timestamp"]
        first = 1791309600000  # 2026-10-06 18:00 UTC, the first hour the venue holds
        hours = range(max(lo, first), hi + 1, 3_600_000)
        return {"result": {"funding_rate_history": [{"timestamp": h, "funding_rate": "0.0000125", "currency": "BTC"} for h in hours]}}

    venue = Venue(monkeypatch, {"get_funding_rate_history": answer})
    code, said = run("funding", "derive-xyz", "BTC", "--from", "2026-09-01", "--to", "2026-12-12")
    assert code == 0, said
    assert "2026-12 is still running" in said and "1 earlier day(s) are recorded absent" in said
    assert [(d, s, n) for _, _, d, s, n in manifest(store)] == [
        (date(2026, 9, 1), "absent", None), (date(2026, 10, 1), "ok", 605), (date(2026, 11, 1), "ok", 720),
    ]  # fmt: skip
    assert [p["instrument_name"] for _, p in venue.asked] == ["BTC-PERP", "BTC-PERP"]
    rates = gh.funding(["BTC"], "2026-10-01T00:00Z", "2026-12-01T00:00Z", venues=["derive-xyz"]).collect()
    assert rates.height == 1325 and rates["interval_hours"].unique().to_list() == [1]
    assert rates["ts"][0] == datetime(2026, 10, 6, 19, tzinfo=UTC)
    # The hour ending as November begins is November's first row, and each hour is there once.
    assert datetime(2026, 11, 1, tzinfo=UTC) in rates["ts"].to_list() and rates["ts"].n_unique() == 1325
    assert rates["ts"][-1] == datetime(2026, 11, 30, 23, tzinfo=UTC)


def the_recorded_funding_answer_parses():
    rows = fixture("funding")["result"]["funding_rate_history"]
    frame = _derive.funding(rows, "BTC", "BTC-PERP", date(2026, 12, 1))
    assert frame.schema == pl.Schema(_derive.FUNDING) and frame.height == len(rows)
    assert frame["ts"][0] == datetime(2026, 12, 10, 1, tzinfo=UTC) and frame["rate"][0] == -0.000002069


# ---- settlements, liquidations, instruments -------------------------------------------------


def a_settlement_is_held_under_its_expiry_day(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_option_settlement_prices": fixture("settlements")})
    code, said = run("settlements", "derive-xyz", "BTC", "--from", "2026-12-08", "--to", "2026-12-11")
    assert code == 0, said
    assert len(venue.asked) == 1 and venue.asked[0][1] == {"currency": "BTC"}
    # The fixture holds the 9th to the 12th: the 8th was asked and the venue states none.
    assert [(d, s, n) for _, _, d, s, n in manifest(store)] == [
        (date(2026, 12, 8), "absent", None), (date(2026, 12, 9), "ok", 1), (date(2026, 12, 10), "ok", 1), (date(2026, 12, 11), "ok", 1),
    ]  # fmt: skip
    held = gh.settlements(["BTC"], "2026-12-01T00:00Z", "2026-12-12T00:00Z").collect()
    assert held.select("ts", "expiry", "price").rows()[0] == (datetime(2026, 12, 9, 8, tzinfo=UTC), date(2026, 12, 9), 48234.689379453113)


def a_liquidation_keeps_no_account_and_its_id_is_hashed(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_liquidation_history": fixture("liquidations")})
    code, said = run("liquidations", "derive-xyz", "--from", "2026-12-09", "--to", "2026-12-09")
    assert code == 0, said
    assert venue.asked[0][1] == {"start_timestamp": 1796774400000, "end_timestamp": 1796860799999, "page": 1, "page_size": 1000}
    frame = pl.read_parquet(_manifest.day_path(store, "liquidations", "derive-xyz", "ALL", date(2026, 12, 9)))
    assert frame.schema == pl.Schema(_derive.LIQUIDATIONS) and not ACCOUNT & set(frame.columns)
    raw = {a["auction_id"] for a in fixture("liquidations")["result"]["auctions"]}
    assert frame["auction_id"].n_unique() == 2 and not raw & set(frame["auction_id"])
    assert set(frame["auction_id"]) == {_derive.auction_id(r) for r in raw}
    # One row per instrument a bid took, under that instrument's underlying.
    first = frame.filter((pl.col("bid_n") == 0) & (pl.col("ts") == datetime(2026, 12, 9, 16, 24, 38, tzinfo=UTC)))
    assert dict(first.select("symbol", "amount").rows())["BTC-20261210-50000-C"] == 0.01
    assert set(first["ticker"]) == {"BTC", "DRV", "ETH", "USDC"}
    start, end = "2026-12-09T00:00Z", "2026-12-10T00:00Z"
    assert gh.liquidations(None, start, end).collect().height == frame.height
    assert set(gh.liquidations("ETH", start, end).collect()["ticker"]) == {"ETH"}


def liquidations_take_no_ticker(store, monkeypatch):
    Venue(monkeypatch, {})
    with pytest.raises(Refused, match="name no ticker"):
        run("liquidations", "derive-xyz", "BTC", "--from", "2026-12-09", "--to", "2026-12-09")


def the_listing_is_live_and_expired_instruments_under_the_day_it_was_read(store, monkeypatch):
    def answer(params):
        if params["instrument_type"] == "perp":
            return fixture("perps")
        if params["instrument_type"] == "option" and params["expired"]:
            return fixture("expired_options")
        return fixture("not_found")  # how the venue answers an empty listing

    venue = Venue(monkeypatch, {"get_all_instruments": answer})
    code, said = run("instruments", "derive-xyz")
    assert code == 0, said
    assert [(p["instrument_type"], p["expired"]) for _, p in venue.asked] == [("perp", False), ("erc20", False), ("option", False), ("option", True)]
    assert manifest(store) == [("instruments", "ALL", TODAY, "ok", 5)]
    listing = gh.instruments()
    assert listing.schema == pl.Schema(_derive.INSTRUMENTS) and listing["as_of"].unique().to_list() == [TODAY]
    put = listing.filter(pl.col("symbol") == "BTC-20261212-55000-P").row(0, named=True)
    assert (put["expiry"], put["strike"], put["option_type"], put["settlement_price"], put["is_active"]) == (
        date(2026, 12, 12), 55000.0, "put", 47508.735996237768, False,
    )  # fmt: skip
    perps = gh.instruments(instrument_type="perp")
    assert perps.height == 3 and perps["delisted_ts"].null_count() == 3 and perps["index"].str.ends_with("-USD").all()
    assert gh.instruments(["BTC"]).height == 2
    with pytest.raises(Refused, match="takes no --from"):
        run("instruments", "derive-xyz", "--from", "2026-12-09", "--to", "2026-12-09")


# ---- sizing and refusals -------------------------------------------------------------


def a_dry_run_asks_only_for_counts_and_writes_nothing(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_trade_history": _trades_between(_made(1700) + _made(40, date(2026, 12, 11)))})
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-11", "--dry-run")
    assert code == 0
    assert "trades derive-xyz BTC: 2 day(s), 2026-12-10 to 2026-12-11, about 5 request(s), 3,480 rows at the venue" in said
    assert "its history begins 2023-12-14" in said and "nothing written" in said
    assert [p["page_size"] for _, p in venue.asked] == [1]
    assert not store.exists() or not list(store.rglob("*.parquet"))


def a_book_is_refused_since_the_venue_serves_none(store, monkeypatch):
    venue = Venue(monkeypatch, {})
    for kind in ("depth", "book"):
        with pytest.raises(Refused, match="serves no order book history"):
            run(kind, "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    with pytest.raises(Refused, match="serves no premium history"):
        run("premium", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert venue.asked == []


def a_day_before_the_datasets_first_is_absent_and_never_asked(store, monkeypatch):
    venue = Venue(monkeypatch, {})
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2023-12-12", "--to", "2023-12-13")
    assert code == 0 and "begins 2023-12-14 for BTC: 2 earlier day(s) are recorded absent" in said
    assert venue.asked == []
    assert [(d, s) for _, _, d, s, _ in manifest(store)] == [(date(2023, 12, 12), "absent"), (date(2023, 12, 13), "absent")]
    # A perpetual listed later begins at its listing.
    code, said = run("trades", "derive-xyz", "HYPE", "--from", "2025-10-27", "--to", "2025-10-27")
    assert "begins 2025-10-28 for HYPE" in said and venue.asked == []


def today_is_not_fetched(store, monkeypatch):
    venue = Venue(monkeypatch, {"get_tradingview_chart_data": fixture("candles")})
    code, said = run("candles", "derive-xyz", "BTC", "--from", "2026-12-11", "--to", "2026-12-13")
    assert code == 0 and "2026-12-12 is today" in said
    assert len(venue.asked) == 1 and [d for _, _, d, _, _ in manifest(store)] == [date(2026, 12, 11)]


def a_ticker_the_venue_is_not_mapped_for_is_refused(store, monkeypatch):
    Venue(monkeypatch, {})
    with pytest.raises(Refused, match="derive-xyz lists no WTI; it lists ADA, BNB, BTC"):
        run("trades", "derive-xyz", "WTI", "--from", "2026-12-10", "--to", "2026-12-10")
    with pytest.raises(Refused, match="name the derive-xyz tickers"):
        run("trades", "derive-xyz", "--from", "2026-12-10", "--to", "2026-12-10")
    with pytest.raises(Refused, match="needs --from and --to"):
        run("trades", "derive-xyz", "BTC")
    with pytest.raises(Refused, match="not for derive-xyz"):
        run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10", "--budget", "1")


def derives_kinds_are_refused_for_a_venue_of_files(store):
    with pytest.raises(Refused, match="option_trades is derive-xyz's alone"):
        run("option_trades", "binance-um", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    with pytest.raises(Refused, match="--from and --to are required"):
        run("candles", "binance-um", "BTC")


# ---- update, export, verify ------------------------------------------------------------


def an_update_extends_each_derive_series_and_takes_the_listing_again(store, monkeypatch):
    listing = lambda params: fixture("perps") if params["instrument_type"] == "perp" else fixture("not_found")
    venue = Venue(monkeypatch, {"get_tradingview_chart_data": fixture("candles"), "get_all_instruments": listing})
    monkeypatch.setattr(fetch, "run_events", lambda say: 0)
    monkeypatch.setattr(derive, "_today", lambda: date(2026, 12, 9))
    run("candles", "derive-xyz", "BTC", "--from", "2026-12-08", "--to", "2026-12-08")
    run("instruments", "derive-xyz")
    monkeypatch.setattr(derive, "_today", lambda: TODAY)
    venue.asked.clear()
    said: list[str] = []
    assert fetch.run_update(False, said.append, TODAY) == 0
    bars = [datetime.fromtimestamp(p["start_timestamp"], UTC).date() for m, p in venue.asked if m == "get_tradingview_chart_data"]
    assert bars == [date(2026, 12, 9), date(2026, 12, 10), date(2026, 12, 11)]
    assert [d for k, _, d, _, _ in manifest(store) if k == "instruments"] == [date(2026, 12, 9), TODAY]
    assert gh.instruments()["as_of"].unique().to_list() == [TODAY]
    assert gh.instruments(as_of="2026-12-10T00:00Z")["as_of"].unique().to_list() == [date(2026, 12, 9)]


def derives_days_export_to_their_tables_and_verify(store, monkeypatch, tmp_path):
    listing = lambda params: fixture("perps") if params["instrument_type"] == "perp" else fixture("not_found")
    Venue(
        monkeypatch,
        {
            "get_trade_history": lambda p: _trades_between(fixture("perp_trades" if "instrument_name" in p else "option_trades")["result"]["trades"])(p),
            "get_tradingview_chart_data": fixture("candles"),
            "get_index_chart_data": {"result": _index_rows(DAY, 60)},
            "get_option_settlement_prices": fixture("settlements"),
            "get_liquidation_history": fixture("liquidations"),
            "get_all_instruments": listing,
        },
    )
    for kind in ("trades", "option_trades", "candles", "index", "settlements"):
        assert run(kind, "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")[0] == 0, kind
    assert run("liquidations", "derive-xyz", "--from", "2026-12-09", "--to", "2026-12-09")[0] == 0
    assert run("instruments", "derive-xyz")[0] == 0
    assert export.run(["--full"], lambda line: None) == 0
    crypto = tmp_path / "crypto"
    assert sorted(p.name for p in crypto.iterdir() if p.is_dir() and p.name != "_catalog") == [
        "candles_1m", "index", "instruments", "liquidations", "option_trades", "settlements", "trades",
    ]  # fmt: skip
    trades = pl.read_parquet(crypto / "trades/year=2026/month=12/2026-12-10.parquet")
    assert trades.select("key", "venue", "venue_symbol", "ccy").unique().rows() == [("BTC", "derive-xyz", "BTC-PERP", "USDC")]
    assert trades["mark_price"].null_count() == 0 and not ACCOUNT & set(trades.columns)
    options = pl.read_parquet(crypto / "option_trades/year=2026/month=12/data.parquet")
    assert options.height == 4 and {"expiry", "strike", "option_type", "block"} <= set(options.columns)
    assert pl.read_parquet(crypto / "index/year=2026/month=12/data.parquet")["interval"].unique().to_list() == ["1m"]
    assert pl.read_parquet(crypto / "instruments/year=2026/data.parquet")["as_of"].unique().to_list() == [TODAY]
    said: list[str] = []
    assert verify.run([], said.append) == 0, "\n".join(said)
    assert not [line for line in said if "MISMATCH" in line or "MISSING" in line]
    # An incremental run after it has nothing to do.
    lines: list[str] = []
    assert export.run([], lines.append) == 0 and "0 day(s) changed" in lines[-1]


def a_venue_that_states_no_mark_price_holds_null(store):
    assert {"mark_price", "index_price"} <= set(_tables.BY_NAME["trades"].columns)
    assert _tables.FORMAT == 2 and _tables.CCY[_instruments.DERIVE] == "USDC"
    assert {t.kind for t in _tables.TABLES} >= set(_derive.SCHEMAS)


def an_option_name_that_does_not_parse_is_a_mismatch_and_writes_nothing(store, monkeypatch):
    rows = [{**r, "instrument_name": "BTC-SOMETHING-ELSE"} for r in fixture("option_trades")["result"]["trades"]]
    Venue(monkeypatch, {"get_trade_history": _trades_between(rows)})
    code, said = run("option_trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 1 and "MISMATCH" in said and "is not an option name" in said
    assert manifest(store) == [("option_trades", "BTC", DAY, "mismatch", None)]
    assert not list(store.rglob("date=*.parquet"))


def a_page_that_fails_leaves_no_day_file(store, monkeypatch):
    serve, pages = _trades_between(_made(1700)), []

    def answer(params):
        pages.append(params)
        return (500, b"") if len(pages) >= 2 else serve(params)

    Venue(monkeypatch, {"get_trade_history": answer})
    code, said = run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")
    assert code == 1 and "FAILED" in said and "HTTP 500" in said
    assert manifest(store) == [] and not list(store.rglob("date=*.parquet"))


def an_incremental_export_of_derive_days_equals_a_full_one(store, monkeypatch, tmp_path):
    import hashlib

    Venue(monkeypatch, {"get_trade_history": _trades_between(_made(30) + _made(20, date(2026, 12, 11))), "get_option_settlement_prices": fixture("settlements")})
    tree = lambda root: {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((root / "crypto").rglob("*.parquet")) if "_catalog" not in p.parts}
    assert run("trades", "derive-xyz", "BTC", "--from", "2026-12-10", "--to", "2026-12-10")[0] == 0
    assert export.run(["--full"], lambda line: None) == 0
    assert run("trades", "derive-xyz", "BTC", "--from", "2026-12-11", "--to", "2026-12-11")[0] == 0
    assert run("settlements", "derive-xyz", "BTC", "--from", "2026-12-09", "--to", "2026-12-11")[0] == 0
    assert export.run([], lambda line: None) == 0
    other = tmp_path / "rebuilt"
    other.mkdir()
    assert export.run(["--full", "--to", str(other)], lambda line: None) == 0
    assert tree(tmp_path) == tree(other) and len(tree(other)) == 3
