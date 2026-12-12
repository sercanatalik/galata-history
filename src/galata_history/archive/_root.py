"""Where the archive is written: `--to`, else the data folder (`_data`). Everything lands under `<root>/crypto/`.

`--to` exists to build an archive somewhere else from the same store, as the
check that an incremental run equals a full one does. A root that does not
exist is refused, and nothing is created in its place.
"""

from pathlib import Path

from .. import _data
from .._errors import Refused


def root(to: str | None) -> Path:
    """The archive root, which must exist."""
    if not to:
        return _data.root()
    path = Path(to).expanduser()
    if not path.is_dir():
        raise Refused(f"the archive root {path} does not exist (from --to); nothing was written")
    return path
