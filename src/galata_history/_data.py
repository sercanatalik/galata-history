"""Where the data folder is: `--data`, else `GALATA_HISTORY_DATA`, else `~/marketdata`.

    <data>/
      reference/   the reference store: what `fetch` writes, one manifest row per series and day
      crypto/      the archive: what `export` writes, one table per data type
      tradfi/      another tool's archive, mirrored by `backup` and otherwise untouched

Resolved on every call, never cached, so a notebook that changes the variable
reads the new folder on its next call. **Named, never guessed**: a folder that
does not exist is refused, and nothing is created in its place.
"""

import os
from pathlib import Path

from ._errors import Refused

ENV = "GALATA_HISTORY_DATA"
DEFAULT = Path("~/marketdata")
STORE = "reference"
# Set by the command line's --data for the length of one run; a library caller sets the variable.
_override: Path | None = None


def named(path: str | os.PathLike | None) -> None:
    """Name the data folder for this process, as `--data` does; `None` clears it."""
    global _override
    _override = None if path is None else Path(path).expanduser()


def resolve() -> tuple[Path, str]:
    """The data folder and where it came from, whether or not it exists."""
    if _override is not None:
        return _override, "--data"
    if env := os.environ.get(ENV):
        return Path(env).expanduser(), ENV
    return DEFAULT.expanduser(), f"the default, {DEFAULT}"


def root() -> Path:
    """The data folder, which must exist."""
    path, source = resolve()
    if not path.is_dir():
        raise Refused(f"the data folder {path} does not exist (from {source}); name one with --data or {ENV}. Nothing was written")
    return path


def records(store: Path) -> list[Path]:
    """Every galata-datawatch record the store would be inside: `GALATA_VAR`, and any folder above it holding `tape/`."""
    found = []
    if env := os.environ.get("GALATA_VAR"):
        found.append(Path(env).expanduser().resolve())
    found += [p for p in store.resolve().parents if (p / "tape").is_dir()]
    return found


def refuse_inside_the_record(store: Path) -> None:
    """The record is galata-datawatch's alone: no fetch writes a store under it."""
    for record in records(store):
        if (record / "tape").is_dir() and store.resolve().is_relative_to(record):
            raise Refused(f"the reference store {store} is inside the record {record}; history is never written to the record")
