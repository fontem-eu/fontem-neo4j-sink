"""The rebuild and the retirement write without a database: what they send.

The behaviour itself is exercised against a real Neo4j in
tests/test_listing_key.py (skipped where Docker is unavailable, as in CI).
"""
# pylint: disable=protected-access,import-outside-toplevel
from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from neo4j_sink import rebuild_listings
from neo4j_sink.listing import render_upsert_listing
from neo4j_sink.rebuild_listings import delete_listings, fold, write_listings

MOTA = "9d2d9b38-844e-57dc-b350-30241dab71d0"


class _Driver:
    """Records every statement; answers deletes from a list of counts."""

    def __init__(self, deleted=()):
        self.runs = []
        self._deleted = list(deleted)

    def session(self):
        driver = self

        class _Session:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def run(self, cypher, **params):
                driver.runs.append((cypher, params))
                result = MagicMock()
                result.single.return_value = {"deleted": driver._deleted.pop(0)
                                              if driver._deleted else 0}
                return result
        return _Session()


def _listing(ticker, venue):
    return {"ticker": ticker, "company_gmr_id": MOTA, "exchange": venue, "active": True}


def test_delete_goes_in_batches_until_one_comes_back_short():
    driver = _Driver(deleted=[5000, 5000, 1200])
    assert delete_listings(driver, batch=5000, pause_s=0, report=lambda *_a: None) == 11200
    assert [p["n"] for _c, p in driver.runs] == [5000, 5000, 5000]


def test_write_sends_nodes_in_first_seen_order_in_batches():
    folded = fold([_listing("EGL", "ER"), _listing("EGL", "PL"), _listing("GALP", "PL")])
    driver = _Driver()
    assert write_listings(driver, folded, batch=2, pause_s=0) == 3
    sent = [(r["ticker"], r["venue"], r["companies"]) for _c, p in driver.runs for r in p["rows"]]
    assert sent == [("EGL", "ER", [MOTA]), ("EGL", "PL", [MOTA]), ("GALP", "PL", [MOTA])]
    assert len(driver.runs) == 2


def test_dry_run_reports_and_writes_nothing(monkeypatch, capsys):
    monkeypatch.setenv("EVENTS_DATABASE_URL", "postgres://stub/stub")
    payloads = [_listing("EGL", "ER"), {"ticker": "EGL", "company_gmr_id": MOTA, "active": False}]
    with patch.object(rebuild_listings, "read_payloads", return_value=iter(payloads)), \
         patch("neo4j.GraphDatabase.driver") as driver:
        rebuild_listings.main(["--dry-run"])
    assert "'retirements': 1" in capsys.readouterr().out
    driver.assert_not_called()


@pytest.fixture(name="sink")
def _sink(monkeypatch):
    monkeypatch.setenv("NEO4J_URI", "bolt://neo4j.test:7687")
    monkeypatch.setenv("NEO4J_PASSWORD", "secret")
    from neo4j_sink.sink import Neo4jSink
    with patch("neo4j_sink.sink.EventConsumer.__init__", lambda self, *a, **k: None), \
         patch("neo4j_sink.sink.GraphDatabase.driver", return_value=_Driver()):
        return Neo4jSink()


def test_a_retirement_is_sent_as_a_deactivation_of_the_companys_ticker(sink):
    sink._apply_batch([render_upsert_listing(
        {"ticker": "MOTA.LS", "company_gmr_id": MOTA, "active": False})])
    (cypher, params), = sink._driver.runs
    assert "SET l.active = false" in cypher
    assert params["rows"] == [{"ticker": "MOTA.LS", "company_gmr_id": MOTA}]


def test_the_index_migration_creates_the_ticker_venue_index():
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "listing_venue_index", "migrations/listing_venue_index_2026_11.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    driver = _Driver()
    module.migrate(driver)
    assert [c for c, _p in driver.runs] == [
        "CREATE INDEX listing_ticker_venue IF NOT EXISTS FOR (l:Listing) ON (l.ticker, l.venue)"]
