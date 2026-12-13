"""The raw files a venue built from many files is read from, kept in the store. No network here.

hyperliquid-s3's hour files are the one download that costs money (the
bucket bills the requester), so each is kept where it was fetched to,
`<store>/raw/hyperliquid-s3/<the bucket's key>`, and a day is built by
reading them from disk: a ticker added later, or a day rebuilt, asks the
bucket for nothing.

- **The object ledger vouches for a file.** A file is held only when it is
  on disk *and* the ledger has its row with a SHA-256: a file with no row is
  a stray, downloaded over.
- **Written whole.** A file is written under a temporary name in its folder
  and renamed, so a stopped download leaves no file of that key.
- **Checked before it is read.** `read` gives the bytes only when their
  SHA-256 is the ledger's; a file that changed on disk is `Changed`.
"""

import hashlib
import os
from pathlib import Path

FOLDER = "raw"
# The ledger status of a key the bucket's listing did not hold when it was asked: nothing on disk.
ABSENT = "absent"


class Changed(Exception):
    """A held file whose bytes are no longer the ones the ledger recorded."""

    def __init__(self, key: str):
        super().__init__(key)
        self.key = key


def path(store: Path, venue: str, key: str) -> Path:
    """Where a bucket key is kept: under the venue's raw folder, at the key itself."""
    return store / FOLDER / venue / key


def held(store: Path, venue: str, key: str, ledger: dict[str, dict]) -> bool:
    """Whether a key's bytes are held: its file is on disk and the ledger has its digest."""
    row = ledger.get(key)
    return row is not None and row.get("sha256") is not None and path(store, venue, key).is_file()


def write(store: Path, venue: str, key: str, body: bytes) -> Path:
    """Keep a downloaded file at its key, written under a temporary name and renamed into place."""
    target = path(store, venue, key)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("wb") as out:
            out.write(body)
        os.replace(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return target


def read(store: Path, venue: str, key: str, ledger: dict[str, dict]) -> bytes:
    """A held file's bytes, checked against the ledger's SHA-256; `Changed` when they differ."""
    body = path(store, venue, key).read_bytes()
    if hashlib.sha256(body).hexdigest() != ledger[key]["sha256"]:
        raise Changed(key)
    return body
