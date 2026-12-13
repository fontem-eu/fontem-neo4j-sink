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


def test_the_last_word_in_a_batch_counts(neo4j, sink):
    _, driver = neo4j
    sink.handle([_company("w-2", 1, share_capital=10.0), _company("w-2", 2, share_capital=None)])
    assert _held(driver, "w-2")["capital"] is None
    sink.handle([_company("w-3", 1, share_capital=None), _company("w-3", 2, share_capital=20.0)])
    assert _held(driver, "w-3")["capital"] == 20.0
