"""The :TradeTotal schema fontem-api's country pages read through."""
import importlib.util
import pathlib


def _load_migration():
    path = (pathlib.Path(__file__).resolve().parents[1] / "migrations"
            / "trade_total_indexes_2026_10.py")
    spec = importlib.util.spec_from_file_location("trade_total_index", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_migration_keys_totals_and_indexes_both_sides_re_runnably():
    """The MERGE seeks on total_id, and the pages filter a member state by
    reporter and anyone else by partner; IF NOT EXISTS lets it run on an
    environment that already has them."""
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
        "CREATE CONSTRAINT trade_total_total_id_unique IF NOT EXISTS "
        "FOR (t:TradeTotal) REQUIRE t.total_id IS UNIQUE",
        "CREATE INDEX trade_total_reporter IF NOT EXISTS "
        "FOR (t:TradeTotal) ON (t.reporter)",
        "CREATE INDEX trade_total_partner IF NOT EXISTS "
        "FOR (t:TradeTotal) ON (t.partner)",
    ]
