"""Where the reference store is: `reference/` under the data folder (`_data`)."""

from pathlib import Path

from .. import _data
from .._errors import Refused


def resolve() -> tuple[Path, str]:
    """The store's path and where it came from, whether or not it exists yet.

    The data folder must exist; the store under it is made by the first fetch.
    """
    data = _data.root()
    return data / _data.STORE, f"{_data.STORE}/ under {_data.resolve()[1]}"


def root() -> Path:
    """The reference store's root, which must exist."""
    path, source = resolve()
    if not path.is_dir():
        raise Refused(f"the reference store {path} does not exist (from {source}); fetch into it with galata-history fetch")
    return path
