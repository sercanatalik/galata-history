"""`verify`: the archive against the store it was exported from, and an export killed partway.

The store is a fixture written in the test, in the store's own shape, as in `archive.py`.
"""

import os
import shutil
import signal
import subprocess
import sys

import polars as pl
import pytest
from archive import D1, D2, D3, _bar, _held, _trade

from galata_history import Refused, verify
from galata_history.archive import _catalog, export


@pytest.fixture(name="store")
def _store(tmp_path, monkeypatch):
    (tmp_path / "reference").mkdir()
    monkeypatch.setenv("GALATA_HISTORY_DATA", str(tmp_path))
    return tmp_path / "reference"


def _export(*flags):
    assert export.run(list(flags), say=lambda _: None) == 0


def _verify() -> tuple[int, str]:
    said: list[str] = []
    return verify.run([], say=said.append), "\n".join(said)


def _seed(store):
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1), _trade(D1, 2)])
    _held(store, "trades", "binance-um", "BTC", D2, [_trade(D2, 1)])
    _held(store, "candles", "binance-um", "BTC", D1, [_bar(D1, 0), _bar(D1, 1)])


def an_archive_that_agrees_with_its_store_passes(store):
    _seed(store)
    _export()
    code, said = _verify()
    assert code == 0 and "MISMATCH" not in said
    trades = next(line for line in said.splitlines() if line.startswith("trades"))
    assert trades.split() == ["trades", "2", "2", "3", "3", "ok", "ok"], "days, covered, rows, store rows, year/month, result"
    assert "last exports:" in said and "incremental" in said


def a_store_that_moved_on_fails_and_says_an_export_is_due(store):
    _seed(store)
    _export()
    _held(store, "trades", "binance-um", "BTC", D3, [_trade(D3, 1)])
    code, said = _verify()
    assert code == 1 and "an export is due" in said
    assert next(line for line in said.splitlines() if line.startswith("trades")).split()[-1] == "MISMATCH"
    _export()
    assert _verify()[0] == 0, "and the export repairs it"


def a_kind_fetched_and_never_exported_is_missing(store):
    _seed(store)
    _export()
    _held(store, "depth", "binance-um", "BTC", D1, [{"ts": _trade(D1, 4)["ts"], "band_pct": -0.2, "depth": 1.0, "notional": 2.0}])
    code, said = _verify()
    assert code == 1 and "MISSING" in next(line for line in said.splitlines() if line.startswith("depth"))


def a_row_under_the_wrong_year_is_found(store, tmp_path):
    _seed(store)
    _export()
    (tmp_path / "crypto" / "trades" / "year=2026").rename(tmp_path / "crypto" / "trades" / "year=2025")
    code, said = _verify()
    assert code == 1 and "3 off" in said


def an_absent_day_is_neither_a_day_nor_covered(store):
    _seed(store)
    _held(store, "trades", "binance-um", "BTC", D3, [], status="absent")
    _export()
    code, said = _verify()
    assert code == 0 and next(line for line in said.splitlines() if line.startswith("trades")).split()[1:3] == ["2", "2"]


def nothing_to_verify_is_refused(store):
    with pytest.raises(Refused, match="views.sql is missing.*galata-history export"):
        verify.run([])


def a_verify_writes_nothing(store, tmp_path):
    _seed(store)
    _export()
    before = {p: (p.stat().st_mtime_ns, p.stat().st_size) for p in tmp_path.rglob("*") if p.is_file()}
    _verify()
    assert {p: (p.stat().st_mtime_ns, p.stat().st_size) for p in tmp_path.rglob("*") if p.is_file()} == before


# ---- a killed export -----------------------------------------------------------

# The child stops itself at a chosen point of a --full run and says so; the parent then kills it with
# SIGKILL, so nothing in the export gets to clean up.
_CHILD = """
import os, sys, time
from galata_history.archive import _catalog, export
written = []
def stop():
    print("ready", flush=True)
    time.sleep(120)
real_replace = os.replace
def replace(tmp, path):
    if sys.argv[1] == "mid-write" and len(written) == 1:
        stop()                      # the second partition's temporary file exists; its final name does not
    real_replace(tmp, path)
    written.append(path)
    if sys.argv[1] == "after-a-partition" and len(written) == 1:
        stop()                      # one partition replaced, the catalog not yet written
_catalog.os.replace = replace
export.run(["--full"])
"""


@pytest.mark.parametrize("where", ["after-a-partition", "mid-write"])
def a_killed_export_leaves_every_file_readable_and_the_next_run_repairs_it(store, tmp_path, where):
    _seed(store)
    _export("--full")
    kept = _catalog.read_exports(tmp_path).height
    _held(store, "trades", "binance-um", "BTC", D1, [_trade(D1, 1), _trade(D1, 2), _trade(D1, 3)], sha="b")

    child = subprocess.Popen([sys.executable, "-c", _CHILD, where], stdout=subprocess.PIPE, text=True, env={**os.environ, "GALATA_HISTORY_DATA": str(tmp_path)})
    try:
        assert child.stdout.readline().strip() == "ready", "the child reached its stopping point"
        child.send_signal(signal.SIGKILL)
        child.wait(timeout=10)
    finally:
        if child.poll() is None:
            child.kill()
    assert child.returncode == -signal.SIGKILL

    crypto = tmp_path / "crypto"
    for file in crypto.rglob("*.parquet"):
        pl.read_parquet_schema(file)  # no partial file under a final name
    assert _catalog.read_exports(tmp_path).height == kept, "the killed run wrote no exports row"
    assert bool(list(crypto.rglob("*.tmp-*"))) == (where == "mid-write"), "a temporary file is left only when killed mid-write"

    _export("--full")
    assert not list(crypto.rglob("*.tmp-*")), "the next run removes what the killed one left"
    code, said = _verify()
    assert code == 0, said
    assert next(line for line in said.splitlines() if line.startswith("trades")).split()[3] == "4"


def the_installed_command_verifies(store, tmp_path):
    _seed(store)
    _export()
    command = shutil.which("galata-history")
    assert command, "the console script is installed in the test environment"
    out = subprocess.run([command, "--data", str(tmp_path), "verify"], capture_output=True, text=True)
    assert out.returncode == 0 and "trades" in out.stdout, out.stderr


def a_sidecar_a_network_share_leaves_beside_a_file_is_not_read(store, tmp_path):
    """macOS writes `._<name>` beside each file it copies to a share; the views must still read there."""
    _seed(store)
    _export()
    for path in list((tmp_path / "crypto").rglob("*.parquet")):
        path.with_name(f"._{path.name}").write_bytes(b"\x00\x05\x16\x07 not parquet")
    code, said = _verify()
    assert code == 0, said
    # And a full export, which removes what it did not write, leaves the sidecars alone.
    _export("--full")
    assert _verify()[0] == 0
