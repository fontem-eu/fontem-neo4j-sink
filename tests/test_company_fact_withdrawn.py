"""A business register takes a fact back, against a real Neo4j. Needs Docker,
like test_contract_chain_replay."""
# pylint: disable=redefined-outer-name,unused-import,unused-argument
from __future__ import annotations

import pytest

from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401

pytestmark = pytest.mark.skipif(not _docker_available(), reason="needs a reachable Docker daemon")


def _company(gid, seq, **facts):
    return _ev("UpsertCompany", {"gmr_id": gid, "name": "Alpha", **facts}, seq)


def _held(driver, gid):
    with driver.session() as s:
        return s.run("MATCH (c:Company {gmr_id: $g}) RETURN c.name AS name, c.struck_off_date "
                     "AS struck, c.share_capital AS capital", g=gid).single().data()


def test_a_strike_off_is_withdrawn_and_the_rest_stays(neo4j, sink):
    _, driver = neo4j
    sink.handle([_company("w-1", 1, struck_off_date="2026-02-25", share_capital=10.0)])
    sink.handle([_company("w-1", 2)])  # says nothing of it
    assert _held(driver, "w-1") == {"name": "Alpha", "struck": "2026-02-25", "capital": 10.0}
    sink.handle([_company("w-1", 3, struck_off_date=None)])
    assert _held(driver, "w-1") == {"name": "Alpha", "struck": None, "capital": 10.0}


def test_a_filler_creation_date_is_withdrawn(neo4j, sink):
    _, driver = neo4j
    sink.handle([_company("w-4", 1, entity_creation_date="1900-01-01T00:00:00Z", city="Lyon")])
    sink.handle([_ev("UpsertCompany", {"gmr_id": "w-4", "entity_creation_date": None}, 2)])
    with driver.session() as s:
        row = s.run("MATCH (c:Company {gmr_id: 'w-4'}) RETURN c.entity_creation_date AS d, "
                    "c.city AS city, c.name AS name").single().data()
    assert row == {"d": None, "city": "Lyon", "name": "Alpha"}


def test_another_companys_vat_is_withdrawn(neo4j, sink):
    """Amarante near Lille carried the VAT of the one that trains EU staff."""
    _, driver = neo4j
    sink.handle([_company("w-5", 1, vat="FR32831133772", registered_as="788678720")])
    sink.handle([_ev("UpsertCompany", {"gmr_id": "w-5", "vat": None}, 2)])
    with driver.session() as s:
        row = s.run("MATCH (c:Company {gmr_id: 'w-5'}) RETURN c.vat AS vat, "
                    "c.registered_as AS number, c.name AS name").single().data()
    assert row == {"vat": None, "number": "788678720", "name": "Alpha"}


def test_the_last_word_in_a_batch_counts(neo4j, sink):
    _, driver = neo4j
    sink.handle([_company("w-2", 1, share_capital=10.0), _company("w-2", 2, share_capital=None)])
    assert _held(driver, "w-2")["capital"] is None
    sink.handle([_company("w-3", 1, share_capital=None), _company("w-3", 2, share_capital=20.0)])
    assert _held(driver, "w-3")["capital"] == 20.0


def test_a_notice_profile_replaces_the_last(neo4j, sink):
    """A profile comes whole; what it leaves null goes, the register's facts stay."""
    _, driver = neo4j
    sink.handle([_company("w-6", 1, city="Rungis", notice_postal_codes=["94523", "31000"],
                          notice_websites=["trescal.com"], notice_listed=True)])
    sink.handle([_ev("UpsertCompany", {"gmr_id": "w-6", "notice_postal_codes": ["31000"],
                                       "notice_websites": None, "notice_listed": None}, 2)])
    with driver.session() as s:
        row = s.run("MATCH (c:Company {gmr_id: 'w-6'}) RETURN c.notice_postal_codes AS codes, "
                    "c.notice_websites AS web, c.notice_listed AS listed, "
                    "c.city AS city").single().data()
    assert row == {"codes": ["31000"], "web": None, "listed": None, "city": "Rungis"}
