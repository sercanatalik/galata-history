"""`galata-history backup`: the data folder, mirrored to a folder on another machine as plain files.

    <data>/ ──verify──▶ rsync -a (no delete) ──▶ <backup folder>/
                         └ with --prune: also remove from <backup>/crypto/ what <data>/crypto/ no longer has

- **Started by a person.** Nothing schedules it.
- **Verified first.** A stale or broken archive is not mirrored: `verify`
  runs first and a mismatch stops the backup, unless `--no-verify`.
- **Nothing is deleted** at the destination, so a mistake in the source
  cannot erase the copy. `--prune` removes only files under `crypto/` that
  the source no longer has: `crypto/` is rebuilt from `reference/` by
  `export`, so a stale partition there is clutter, while `reference/` and
  `tradfi/` are what a rebuild would need.
- **The destination must exist**, and under `/Volumes` it must be on a
  mounted volume: an unmounted share leaves a plain folder on the local
  disk, and a backup written there is no backup.
- **Sized first.** `--dry-run` lists each file to copy with its size, and
  with `--prune` each to remove, and changes nothing.
- Finder's files, locks and temporary files are never copied.

The copy is `rsync`'s: only files that are new or differ in size or
modification time, each written under a temporary name and renamed.
"""

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

from . import _data, verify
from ._errors import Refused

ENV = "GALATA_HISTORY_BACKUP"
VOLUMES = Path("/Volumes")
# Never copied: Finder's and the share's own files, the manifest's lock, and a write in progress.
EXCLUDE = (".DS_Store", "._*", ".Spotlight-V100", ".fseventsd", ".TemporaryItems", ".Trashes", "*.lock", "*.tmp", "*.tmp-*")
# The one folder `--prune` may remove from: the archive, which `export` rebuilds from the store.
PRUNED = "crypto"
_LISTED = 40  # files named in the output before the rest are counted


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="galata-history backup",
        description="Mirror the data folder (reference/, crypto/, tradfi/ and status files) to a backup folder. "
        "Copies only what is new or differs, and deletes nothing unless --prune.",
    )
    p.add_argument("--to", metavar="FOLDER", help=f"the backup folder; else {ENV}. It must exist")
    p.add_argument("--dry-run", action="store_true", help="list the files and bytes to copy (and, with --prune, to remove); change nothing")
    p.add_argument("--prune", action="store_true", help=f"also remove from the backup's {PRUNED}/ the files the source's {PRUNED}/ no longer has")
    p.add_argument("--no-verify", action="store_true", help="skip the verify that runs first")
    return p


def _mounted(volume: Path) -> bool:
    """Whether a folder directly under /Volumes is a mounted volume, not a leftover folder on the local disk."""
    return os.path.ismount(volume)


def destination(named: str | None) -> Path:
    """The backup folder, or a refusal: named nowhere, not mounted, missing, or tangled with the source."""
    raw = named or os.environ.get(ENV)
    if not raw:
        raise Refused(f"no backup folder named: give --to <folder> or set {ENV}")
    dest = Path(raw).expanduser()
    if dest.is_absolute() and dest.parts[:2] == VOLUMES.parts and len(dest.parts) > 2:
        volume = Path(*dest.parts[:3])
        if not _mounted(volume):
            raise Refused(f"{volume} is not mounted: the share is not connected, and nothing is written to a folder left in its place. Mount it and run again")
    if not dest.is_dir():
        raise Refused(f"the backup folder {dest} does not exist: create it once by hand, so a mistyped path is never filled")
    return dest


def _rsync(source: Path, dest: Path, *, dry_run: bool, delete: bool) -> list[str]:
    """One rsync pass, itemized: the lines of what it copied or removed, or would."""
    program = shutil.which("rsync")
    if program is None:
        raise Refused("rsync is not installed, and the backup is rsync's")
    argv = [program, "-a", "--itemize-changes", *(f"--exclude={pattern}" for pattern in EXCLUDE)]
    if dry_run:
        argv.append("--dry-run")
    if delete:
        argv.append("--delete")
    done = subprocess.run([*argv, f"{source}/", f"{dest}/"], capture_output=True, text=True)
    if done.returncode != 0:
        raise Refused(f"rsync stopped with code {done.returncode}: {done.stderr.strip()[-600:] or 'no message'}. What it had copied is whole; run again to carry on")
    return done.stdout.splitlines()


def _copied(lines: list[str]) -> list[str]:
    """The files an itemized pass sent: `>f` lines, their path after the flags."""
    return [line.split(" ", 1)[1] for line in lines if line.startswith(">f") and " " in line]


def _deleted(lines: list[str]) -> list[str]:
    return [line.removeprefix("*deleting").strip() for line in lines if line.startswith("*deleting")]


def run(argv: list[str] | None = None, say=print) -> int:
    args = _parser().parse_args(sys.argv[1:] if argv is None else argv)
    source = _data.root()
    dest = destination(args.to)
    here, there = source.resolve(), dest.resolve()
    if here == there or here in there.parents or there in here.parents:
        raise Refused(f"the backup folder {dest} and the data folder {source} are one inside the other")

    if not args.no_verify:
        if verify.run([], lambda line: None) != 0:
            raise Refused("verify found a mismatch, so nothing was copied: run galata-history verify to see it, then export, or pass --no-verify")

    removed: list[str] = []
    if args.prune and (source / PRUNED).is_dir() and (dest / PRUNED).is_dir():
        removed = [f"{PRUNED}/{path}" for path in _deleted(_rsync(source / PRUNED, dest / PRUNED, dry_run=True, delete=True)) if not path.endswith("/")]
        if not args.dry_run and removed:
            _rsync(source / PRUNED, dest / PRUNED, dry_run=False, delete=True)
    files = _copied(_rsync(source, dest, dry_run=True, delete=False))
    sizes = {f: (source / f).stat().st_size for f in files if (source / f).is_file()}
    if not args.dry_run and files:
        _rsync(source, dest, dry_run=False, delete=False)

    doing = "to copy" if args.dry_run else "copied"
    for name in files[:_LISTED]:
        say(f"{'copy' if args.dry_run else 'copied'}  {name}  {sizes.get(name, 0):,} bytes")
    if len(files) > _LISTED:
        say(f"... and {len(files) - _LISTED:,} more")
    for name in removed[:_LISTED]:
        say(f"{'remove' if args.dry_run else 'removed'}  {name}")
    if len(removed) > _LISTED:
        say(f"... and {len(removed) - _LISTED:,} more to remove")
    total = sum(sizes.values())
    pruned = f", {len(removed):,} {'to remove' if args.dry_run else 'removed'} from {PRUNED}/" if args.prune else ""
    say(f"{len(files):,} file(s) {doing}, {total / 1e6:,.1f} MB{pruned}; {source} -> {dest}" + ("; nothing changed" if args.dry_run else ""))
    return 0
