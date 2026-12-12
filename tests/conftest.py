"""What the tests share. Every test writes its own fixture archive or store; none asks the network."""

from datetime import UTC, datetime

import pytest

from galata_history import _data


def utc(iso: str) -> datetime:
    return datetime.fromisoformat(iso).replace(tzinfo=UTC)


@pytest.fixture(autouse=True)
def _no_data_folder_of_the_machine(monkeypatch, tmp_path):
    """No test reads or writes the machine's own data folder: the default is pointed at nothing."""
    monkeypatch.delenv(_data.ENV, raising=False)
    monkeypatch.delenv("GALATA_VAR", raising=False)
    monkeypatch.setattr(_data, "DEFAULT", tmp_path / "no-default-data-folder")
    _data.named(None)
