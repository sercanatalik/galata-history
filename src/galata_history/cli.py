"""`galata-history`: fetch, export, verify, backup. Each is started by a person; nothing here schedules anything.

    galata-history [--data <folder>] fetch <kind> <venue> <tickers...> --from <date> --to <date> [--dry-run]
    galata-history [--data <folder>] fetch events | fetch update [--dry-run] [--paid]
    galata-history [--data <folder>] export [--full] [--dry-run]
    galata-history [--data <folder>] verify
    galata-history [--data <folder>] backup [--to <folder>] [--prune] [--dry-run] [--no-verify]

The data folder is `--data`, else `GALATA_HISTORY_DATA`, else `~/marketdata`.
Each subcommand's own `--help` lists its arguments.
"""

import sys

from . import _data
from ._errors import Refused

COMMANDS = ("fetch", "export", "verify", "backup")
USAGE = f"""usage: galata-history [--data <folder>] <command> [arguments]

commands:
  fetch    a venue's published history into the reference store (also: fetch events, fetch update)
  export   the store as one table per data type under <data>/crypto
  verify   the archive against the store's manifest
  backup   mirror the data folder to a backup folder

The data folder is --data, else {_data.ENV}, else {_data.DEFAULT}.
`galata-history <command> --help` lists a command's arguments.
"""


def _command(name: str):
    if name == "fetch":
        from .reference import fetch

        return fetch.run
    if name == "export":
        from .archive import export

        return export.run
    if name == "verify":
        from . import verify

        return verify.run
    from . import backup

    return backup.run


def run(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    data = None
    while argv and argv[0].startswith("--data"):
        flag = argv.pop(0)
        if "=" in flag:
            data = flag.split("=", 1)[1]
        elif argv:
            data = argv.pop(0)
        else:
            raise Refused("--data needs a folder")
    if not argv or argv[0] in ("-h", "--help"):
        print(USAGE, end="")
        return 0
    name, rest = argv[0], argv[1:]
    if name not in COMMANDS:
        raise Refused(f"{name!r} is not a command; the commands are {', '.join(COMMANDS)}")
    _data.named(data)
    try:
        return _command(name)(rest)
    finally:
        _data.named(None)


def main() -> None:
    try:
        sys.exit(run())
    except Refused as e:
        print(f"galata-history: {e}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
