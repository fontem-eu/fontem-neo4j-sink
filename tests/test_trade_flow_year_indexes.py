"""The composite indexes fontem-api's country pages hint by name."""
import importlib.util
import pathlib


def _load_migration():
    path = (pathlib.Path(__file__).resolve().parents[1] / "migrations"
            / "trade_flow_year_indexes_2026_10.py")
    spec = importlib.util.spec_from_file_location("trade_year_index", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_migration_creates_both_country_year_indexes_re_runnably():
    """fontem-api writes `USING INDEX f:TradeFlow(reporter, year)` and the
    partner twin; a hint naming an index that does not exist fails the
    query, so the property order and IF NOT EXISTS both matter."""
    module = _load_migration()
    runs: list[str] = []

    class _Session:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def run(self, stmt, *_args, **_kwargs):
            runs.append(stmt)

    class _Driver:
        def session(self):
            return _Session()

    module.migrate(_Driver())
    assert runs == [
        "CREATE INDEX trade_flow_reporter_year IF NOT EXISTS "
        "FOR (f:TradeFlow) ON (f.reporter, f.year)",
        "CREATE INDEX trade_flow_partner_year IF NOT EXISTS "
        "FOR (f:TradeFlow) ON (f.partner, f.year)",
    ]
