"""The package's surface: the readers research code calls, at the top level, with the signatures it calls them by."""

import ast
import inspect
from pathlib import Path

import galata_history as gh

# As `galata_research.reference` had them when the readers moved here (galata-research 0a22ca7).
SIGNATURES = {
    "trades": "(tickers: collections.abc.Sequence[str] | str | None, start: datetime.datetime | str, end: datetime.datetime | str, *, "
    "venues: collections.abc.Sequence[str] | str | None = None, as_of: datetime.datetime | str | None = None, rpi: bool | None = None, engine: str = 'polars')",
    "depth": "(tickers, start, end, *, venues=None, as_of=None, engine: str = 'polars')",
    "book": "(tickers, start, end, *, venues=None, as_of=None, engine: str = 'polars')",
    "candles": "(tickers, start, end, *, venues=None, as_of=None, engine: str = 'polars')",
    "funding": "(tickers, start, end, *, venues=None, as_of=None, engine: str = 'polars')",
    "premium": "(tickers, start, end, *, venues=None, as_of=None, engine: str = 'polars')",
    "daily": "(tickers, start, end, *, venues=None, as_of=None, engine: str = 'polars')",
    "gaps": "(tickers, start, end, *, venues=None) -> polars.dataframe.frame.DataFrame",
    "events": "(start, end, *, sources: collections.abc.Sequence[str] | str | None = None) -> polars.dataframe.frame.DataFrame",
    "coverage": "() -> polars.dataframe.frame.DataFrame",
    "funding_hours": "(settled: polars.lazyframe.frame.LazyFrame | polars.dataframe.frame.DataFrame) -> polars.dataframe.frame.DataFrame",
}


def every_reader_is_at_the_top_level_with_its_signature():
    for name, signature in SIGNATURES.items():
        assert getattr(gh, name) is getattr(gh.reference, name), name
        assert str(inspect.signature(getattr(gh, name))) == signature, name
        assert name in gh.__all__


def no_import_of_the_package_reaches_the_network_or_a_writer():
    """`import galata_history` loads the readers alone: not the fetch, the export, the verify or the backup."""
    package = Path(gh.__file__).parent
    for module in (package / "__init__.py", package / "reference" / "__init__.py"):
        tree = ast.parse(module.read_text())
        names = {a.name for n in ast.walk(tree) if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
        names |= {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
        for banned in ("fetch", "export", "archive", "backup", "verify", "cli", "urllib", "http", "socket", "derive"):
            assert not any(banned in name.split(".") for name in names), (module.name, banned)
