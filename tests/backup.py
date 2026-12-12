"""The backup: over temporary folders, with the real rsync. No test touches a share."""

import hashlib
from pathlib import Path

import pytest

from galata_history import Refused, backup, verify


def _tree(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(root.rglob("*")) if p.is_file()}


@pytest.fixture(name="data")
def _data_folder(tmp_path, monkeypatch):
    data = tmp_path / "marketdata"
    for name, text in {
        "reference/manifest.parquet": "manifest",
        "reference/kind=candles/venue=binance-um/ticker=BTC/interval=1m/date=2026-10-27.parquet": "a day",
        "crypto/candles_1m/year=2026/month=10/data.parquet": "a month",
        "crypto/views.sql": "views",
        "tradfi/prices.parquet": "prices",
        "hl_backfill.status": "status",
    }.items():
        path = data / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    monkeypatch.setenv("GALATA_HISTORY_DATA", str(data))
    # The archive here is a stand-in, not an export: what verify says is each test's to choose.
    monkeypatch.setattr(verify, "run", lambda argv, say: 0)
    return data


@pytest.fixture(name="dest")
def _dest(tmp_path):
    dest = tmp_path / "share" / "market-data"
    dest.mkdir(parents=True)
    return dest


def _backup(*argv: str) -> str:
    said: list[str] = []
    assert backup.run(list(argv), said.append) == 0
    return "\n".join(said)


def a_backup_mirrors_the_data_folder_and_a_second_run_copies_nothing(data, dest):
    said = _backup("--to", str(dest))
    assert _tree(dest) == _tree(data)
    assert "6 file(s) copied" in said and "copied  crypto/views.sql  5 bytes" in said
    assert "0 file(s) copied, 0.0 MB" in _backup("--to", str(dest))


def the_destination_can_come_from_the_environment(data, dest, monkeypatch):
    monkeypatch.setenv(backup.ENV, str(dest))
    assert "6 file(s) copied" in _backup()


def no_destination_named_is_refused(data):
    with pytest.raises(Refused, match="no backup folder named"):
        backup.run([], lambda line: None)


def a_destination_that_does_not_exist_is_refused_and_not_created(data, tmp_path):
    with pytest.raises(Refused, match="does not exist"):
        backup.run(["--to", str(tmp_path / "mistyped")], lambda line: None)
    assert not (tmp_path / "mistyped").exists()


def a_share_that_is_not_mounted_is_refused_and_nothing_is_created(data, monkeypatch):
    probed: list[Path] = []
    monkeypatch.setattr(backup, "_mounted", lambda volume: probed.append(volume) or False)
    target = "/Volumes/galata-history-test-share/sercan/market-data"
    with pytest.raises(Refused, match="/Volumes/galata-history-test-share is not mounted"):
        backup.run(["--to", target], lambda line: None)
    assert probed == [Path("/Volumes/galata-history-test-share")] and not Path(target).exists()


def a_mounted_share_is_probed_by_its_volume_and_then_must_hold_the_folder(data, monkeypatch):
    monkeypatch.setattr(backup, "_mounted", lambda volume: True)
    # Mounted, by the probe; the folder inside it still has to exist.
    with pytest.raises(Refused, match="does not exist"):
        backup.run(["--to", "/Volumes/galata-history-test-share/market-data"], lambda line: None)
    assert not Path("/Volumes/galata-history-test-share").exists()


def a_file_deleted_at_the_source_survives_at_the_destination(data, dest):
    _backup("--to", str(dest))
    day = "reference/kind=candles/venue=binance-um/ticker=BTC/interval=1m/date=2026-10-27.parquet"
    (data / day).unlink()
    (data / "crypto/candles_1m/year=2026/month=10/data.parquet").unlink()
    _backup("--to", str(dest))
    assert (dest / day).read_text() == "a day"
    assert (dest / "crypto/candles_1m/year=2026/month=10/data.parquet").is_file()


def a_prune_removes_only_from_the_archive(data, dest):
    _backup("--to", str(dest))
    gone = ["reference/manifest.parquet", "tradfi/prices.parquet", "hl_backfill.status", "crypto/candles_1m/year=2026/month=10/data.parquet"]
    for name in gone:
        (data / name).unlink()
    before = _tree(dest)
    said = _backup("--to", str(dest), "--prune", "--dry-run")
    assert "remove  crypto/candles_1m/year=2026/month=10/data.parquet" in said and "1 to remove from crypto/" in said
    assert _tree(dest) == before
    said = _backup("--to", str(dest), "--prune")
    assert "1 removed from crypto/" in said
    assert sorted(set(before) - set(_tree(dest))) == ["crypto/candles_1m/year=2026/month=10/data.parquet"]
    assert (dest / "crypto/views.sql").is_file()


def a_dry_run_lists_files_and_bytes_and_changes_nothing(data, dest):
    said = _backup("--to", str(dest), "--dry-run")
    assert "copy  reference/manifest.parquet  8 bytes" in said
    assert "6 file(s) to copy" in said and "nothing changed" in said
    assert _tree(dest) == {}


def clutter_is_never_copied(data, dest):
    for name in (".DS_Store", "reference/.DS_Store", "reference/._manifest.parquet", "reference/.manifest.lock",
                 "reference/.manifest.parquet.123.tmp", "crypto/candles_1m/data.parquet.tmp-99", "reference/kind=candles/date=2026-10-27.tmp"):  # fmt: skip
        (data / name).write_text("clutter")
    said = _backup("--to", str(dest))
    assert "6 file(s) copied" in said
    assert not [name for name in _tree(dest) if "DS_Store" in name or "lock" in name or "tmp" in name or "/._" in name]


def a_failed_verify_copies_nothing(data, dest, monkeypatch):
    monkeypatch.setattr(verify, "run", lambda argv, say: 1)
    with pytest.raises(Refused, match="verify found a mismatch, so nothing was copied"):
        backup.run(["--to", str(dest)], lambda line: None)
    assert _tree(dest) == {}
    assert "6 file(s) copied" in _backup("--to", str(dest), "--no-verify")


def a_destination_inside_the_data_folder_is_refused(data):
    inside = data / "backup"
    inside.mkdir()
    with pytest.raises(Refused, match="one inside the other"):
        backup.run(["--to", str(inside)], lambda line: None)
    with pytest.raises(Refused, match="one inside the other"):
        backup.run(["--to", str(data.parent)], lambda line: None)
