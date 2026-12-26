"""The rebuild and the retirement write without a database: what they send.

The behaviour itself is exercised against a real Neo4j in
tests/test_listing_key.py (skipped where Docker is unavailable, as in CI).
"""
# pylint: disable=protected-access,import-outside-toplevel
from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from neo4j_sink import rebuild_listings
from neo4j_sink.cypher import render_unlink_listing, render_upsert_listing
from neo4j_sink.rebuild_listings import delete_listings, fold, write_listings

MOTA = "9d2d9b38-844e-57dc-b350-30241dab71d0"
BOUYGUES = "cd4d1c19-4e75-5a8e-8fb8-3b2fdb315b8a"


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
    folded = fold([("UpsertListing", _listing("EGL", "ER")),
                   ("UpsertListing", _listing("EGL", "PL")),
                   ("UpsertListing", _listing("GALP", "PL"))])
    driver = _Driver()
    assert write_listings(driver, folded, batch=2, pause_s=0) == 3
    sent = [(r["ticker"], r["venue"], r["companies"]) for _c, p in driver.runs for r in p["rows"]]
    assert sent == [("EGL", "ER", [MOTA]), ("EGL", "PL", [MOTA]), ("GALP", "PL", [MOTA])]
    assert len(driver.runs) == 2


def test_dry_run_reports_and_writes_nothing(monkeypatch, capsys):
    monkeypatch.setenv("EVENTS_DATABASE_URL", "postgres://stub/stub")
    events = [("UpsertListing", _listing("EGL", "ER")),
              ("UpsertListing", {"ticker": "EGL", "company_gmr_id": MOTA, "active": False}),
              ("UnlinkListing", {"ticker": "EGL", "company_gmr_id": MOTA, "exchange": "ER",
                                 "reason": "isin_owned_by_other_lei"})]
    with patch.object(rebuild_listings, "read_events", return_value=iter(events)), \
         patch("neo4j.GraphDatabase.driver") as driver:
        rebuild_listings.main(["--dry-run"])
    out = capsys.readouterr().out
    assert "'retirements': 1" in out
    assert "'unlinks': 1" in out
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


def test_the_isin_index_migration_creates_the_isin_index():
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "listing_isin_index", "migrations/listing_isin_index_2026_12.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    driver = _Driver()
    module.migrate(driver)
    assert [c for c, _p in driver.runs] == [
        "CREATE INDEX listing_isin IF NOT EXISTS FOR (l:Listing) ON (l.isin)"]


def _unlink(ticker, venue, company=BOUYGUES):
    return render_unlink_listing({"ticker": ticker, "company_gmr_id": company,
                                  "exchange": venue, "reason": "isin_owned_by_other_lei"})


def test_an_unlink_is_sent_as_the_removal_of_one_companys_edge(sink):
    sink._apply_batch([_unlink("B9Y", "GR")])
    (cypher, params), = sink._driver.runs
    assert "DELETE r" in cypher
    assert "SET l.active = false" in cypher
    assert params["rows"] == [{"ticker": "B9Y", "venue": "GR", "company_gmr_id": BOUYGUES}]


def test_a_link_upserted_after_its_unlink_in_one_batch_stands(sink):
    """One event at a time the upsert would win, so the unlink is dropped."""
    sink._apply_batch([
        _unlink("B9Y", "GR"),
        render_upsert_listing({"ticker": "B9Y", "company_gmr_id": BOUYGUES,
                               "exchange": "GR", "active": True})])
    assert not [c for c, _p in sink._driver.runs if "DELETE r" in c]


def test_a_link_upserted_before_its_unlink_in_one_batch_goes(sink):
    sink._apply_batch([
        render_upsert_listing({"ticker": "B9Y", "company_gmr_id": BOUYGUES,
                               "exchange": "GR", "active": True}),
        _unlink("B9Y", "GR"),
        _unlink("B9Y", "GR", company=MOTA)])
    (_c, params), = [(c, p) for c, p in sink._driver.runs if "DELETE r" in c]
    assert [r["company_gmr_id"] for r in params["rows"]] == [BOUYGUES, MOTA]
