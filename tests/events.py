"""The event calendar: FOMC and BLS pages parsed from excerpts of the real pages, written in the test."""

from datetime import date

import polars as pl
import pytest
from conftest import utc

import galata_history as gh
from galata_history import Refused
from galata_history.reference import _events, fetch


def _calendar(blocks: dict[int, list[tuple[str, str]]]) -> str:
    """An excerpt of fomccalendars.htm: one `<h4>` per year, one month/date pair per meeting."""
    out = []
    for i, (year, meetings) in enumerate(blocks.items()):
        out.append(f'<h4><a id="{40000 + i}">{year} FOMC Meetings</a></h4><div class="panel">')
        for month, days in meetings:
            out.append(
                f'<div class="row fomc-meeting"><div class="fomc-meeting__month col-xs-5"><strong>{month}</strong></div>'
                f'<div class="fomc-meeting__date col-xs-4">{days}</div></div>'
            )
        out.append("</div>")
    return "\n".join(out)


HISTORICAL_2020 = """
<h5 class="panel-heading">January 28-29 Meeting - 2020</h5>
<h5 class="panel-heading">March 2 (unscheduled) Meeting - 2020</h5>
<h5 class="panel-heading">March 17-18 (cancelled) Meeting - 2020</h5>
<h5 class="panel-heading">April 28-29 Meeting - 2020</h5>
"""

CPI_INDEX = """
<li><a href="/news.release/archives/cpi_07142026.htm">June 2026 Consumer Price Index</a>
<li><a href="/news.release/archives/cpi_01112019.htm">December 2018 Consumer Price Index</a>
"""


def the_meeting_across_two_months_is_dated_by_its_last_day():
    got = _events.fomc_calendar(_calendar({2024: [("Apr/May", "30-1")]})).row(0, named=True)
    assert got["date"] == date(2024, 5, 1) and got["ts"] == utc("2024-05-01T18:00")


def the_projections_votes_and_unscheduled_calls():
    cal = _events.fomc_calendar(_calendar({2025: [("March", "18-19*"), ("August", "22 (notation vote)")]}))
    assert cal["date"].to_list() == [date(2025, 3, 19)] and cal["detail"].to_list() == ["sep"]
    hist = _events.fomc_historical(HISTORICAL_2020, "u")
    assert hist["date"].to_list() == [date(2020, 1, 29), date(2020, 3, 2), date(2020, 4, 29)]
    march = hist.filter(pl.col("date") == date(2020, 3, 2)).row(0, named=True)
    assert march["scheduled"] is False and march["ts"] is None
    assert hist.filter(pl.col("date") == date(2020, 1, 29))["ts"].item() == utc("2020-01-29T19:00")


def a_cpi_release_in_winter_and_in_summer():
    got = _events.bls_index(CPI_INDEX, "cpi", "u")
    assert got["date"].to_list() == [date(2019, 1, 11), date(2026, 7, 14)]
    assert got["ts"].to_list() == [utc("2019-01-11T13:30"), utc("2026-07-14T12:30")]


class _Site:
    def __init__(self, pages):
        self.pages, self.agents = pages, []

    def __call__(self, url, method, agent="galata-history"):
        self.agents.append((url, agent))
        body = self.pages.get(url)
        return fetch.Response(404) if body is None else fetch.Response(200, body.encode(), len(body))


@pytest.fixture(name="store")
def _store(tmp_path, monkeypatch):
    monkeypatch.setenv("GALATA_HISTORY_DATA", str(tmp_path))
    return tmp_path / "reference"


def _schedule(rows: list[tuple[str, str, str]]) -> str:
    """An excerpt of bls.gov's schedule/news_release/<name>.htm: the release-list table, as served on 2026-12-01."""
    body = "".join(f'<tr class="release-list-even-row"> <td>{m}</td> <td>{d}</td> <td>{t}</td> </tr>' for m, d, t in rows)
    return (
        '<h2>Schedule of Releases for the Consumer Price Index</h2> <hr> <table class="release-list"> <thead> <tr> '
        "<th>Reference Month</th> <th>Release Date</th> <th>Release Time</th> </tr> </thead> <tbody> "
        f"{body} </tbody> </table>"
    )


def _pages():
    return {
        _events.FOMC_CALENDAR: _calendar({2021: [("January", "26-27")]}),
        _events.FOMC_HISTORICAL.format(year=2019): "<h5>July 30-31 Meeting - 2019</h5>",
        _events.FOMC_HISTORICAL.format(year=2020): HISTORICAL_2020,
        _events.BLS_INDEX["cpi"]: CPI_INDEX,
        _events.BLS_INDEX["jobs"]: '<a href="/news.release/archives/empsit_09042026.htm">x</a>',
        _events.BLS_SCHEDULE["cpi"]: _schedule([("June 2026", "Jul. 14, 2026", "08:30 AM"), ("December 2026", "Jan. 13, 2027", "08:30 AM")]),
        _events.BLS_SCHEDULE["jobs"]: _schedule([("December 2026", "Jan. 08, 2027", "08:30 AM")]),
    }


def a_redesigned_page_is_refused(store, monkeypatch):
    pages = _pages()
    pages[_events.FOMC_CALENDAR] = "<html>a new design</html>"
    monkeypatch.setattr(fetch, "_transport", _Site(pages))
    with pytest.raises(Refused, match="fomccalendars.htm parsed to no event"):
        fetch.run(["events"], say=lambda _: None)
    assert not (store / "events" / "events.parquet").exists()


def no_contact_no_bls(store, monkeypatch):
    site = _Site(_pages())
    monkeypatch.setattr(fetch, "_transport", site)
    monkeypatch.delenv("GALATA_CONTACT", raising=False)
    said = []
    assert fetch.run(["events"], say=said.append) == 1
    assert "GALATA_CONTACT" in said[-1]
    assert not any("bls.gov" in url for url, _ in site.agents)
    assert set(pl.read_parquet(store / "events" / "events.parquet")["source"]) == {"fomc"}


def the_contact_is_not_stored(store, monkeypatch):
    site = _Site(_pages())
    monkeypatch.setattr(fetch, "_transport", site)
    monkeypatch.setenv("GALATA_CONTACT", "a@b.c")
    assert fetch.run(["events"], say=lambda _: None) == 0
    assert all(("a@b.c" in agent) == ("bls.gov" in url) for url, agent in site.agents)
    for path in store.rglob("*"):
        if path.is_file():
            assert b"a@b.c" not in path.read_bytes(), path
    got = gh.reference.events("2019-01-01T00:00Z", "2027-01-01T00:00Z")
    assert got.group_by("source").len().sort("source")["len"].to_list() == [3, 5]  # bls: 2 cpi + 1 jobs; fomc: 2019, three of 2020, 2021


def no_calendar_fetched_is_refused(store):
    store.mkdir(parents=True)
    with pytest.raises(Refused, match="galata-history fetch events"):
        gh.reference.events("2020-01-01T00:00Z", "2021-01-01T00:00Z")


def the_held_bls_events_survive_a_run_without_a_contact(store, monkeypatch):
    monkeypatch.setattr(fetch, "_transport", _Site(_pages()))
    monkeypatch.setenv("GALATA_CONTACT", "a@b.c")
    assert fetch.run(["events"], say=lambda _: None) == 0
    monkeypatch.delenv("GALATA_CONTACT")
    said = []
    assert fetch.run(["events"], say=said.append) == 0
    assert any("5 BLS events from the last fetch kept" in s for s in said)  # 3 from the archives, 2 scheduled ahead
    assert pl.read_parquet(store / "events" / "events.parquet").group_by("source").len().sort("source")["len"].to_list() == [5, 5]


def the_schedule_lists_releases_not_yet_out():
    got = _events.bls_schedule(_schedule([("December 2026", "Jan. 13, 2027", "08:30 AM"), ("May 2027", "Jun. 10, 2027", "08:30 AM")]), "cpi", "u")
    assert got["date"].to_list() == [date(2027, 1, 13), date(2027, 6, 10)]
    assert got["ts"].to_list() == [utc("2027-01-13T13:30"), utc("2027-06-10T12:30")]  # EST, then EDT
    assert got["scheduled"].to_list() == [True, True]


def the_schedule_reads_its_stated_time():
    got = _events.bls_schedule(_schedule([("x", "May 07, 2027", "10:00 AM"), ("y", "Sep. 03, 2027", "01:15 PM")]), "jobs", "u")
    assert got["ts"].to_list() == [utc("2027-05-07T14:00"), utc("2027-09-03T17:15")]


def a_redesigned_schedule_is_refused(store, monkeypatch):
    pages = _pages()
    pages[_events.BLS_SCHEDULE["cpi"]] = "<html>a new design</html>"
    monkeypatch.setattr(fetch, "_transport", _Site(pages))
    monkeypatch.setenv("GALATA_CONTACT", "a@b.c")
    with pytest.raises(Refused, match="schedule/news_release/cpi.htm parsed to no event"):
        fetch.run(["events"], say=lambda _: None)


def a_release_in_both_sources_is_kept_once_with_upcoming_ones(store, monkeypatch):
    monkeypatch.setattr(fetch, "_transport", _Site(_pages()))
    monkeypatch.setenv("GALATA_CONTACT", "a@b.c")
    assert fetch.run(["events"], say=lambda _: None) == 0
    got = gh.reference.events("2026-07-01T00:00Z", "2027-02-01T00:00Z", sources="bls").sort("date", "event")
    assert list(zip(got["event"], got["date"], strict=True)) == [
        ("cpi", date(2026, 7, 14)), ("jobs", date(2026, 9, 4)), ("jobs", date(2027, 1, 8)), ("cpi", date(2027, 1, 13)),
    ]  # fmt: skip
    assert got.filter(pl.col("date") == date(2026, 7, 14))["url"].to_list() == [_events.BLS_SCHEDULE["cpi"]]
