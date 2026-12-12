"""RetireRegisterContract, and DECP's price on the TED award it covers, against
a real Neo4j. Needs Docker, like test_contract_chain_replay."""
# pylint: disable=redefined-outer-name,unused-import,unused-argument
from __future__ import annotations

import pytest

from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401
from tests.test_register_values import _covers, _figures, _ted

pytestmark = pytest.mark.skipif(not _docker_available(), reason="needs a reachable Docker daemon")


def _decp(key, seq, **over):
    p = {"source": "decp-fr", "source_id": key.split(":")[1], "contract_key": key,
         "title": "Travaux", "authority_id": "a-1", "company_gmr_id": "co-1"}
    p.update(over)
    return _ev("UpsertContract", p, seq)


def _retire(key, seq, kept=None, source="decp-fr"):
    p = {"contract_key": key, "source": source,
         "reason": "merged_copy" if kept else "no_longer_published"}
    if kept:
        p["superseded_by"] = kept
    return _ev("RetireRegisterContract", p, seq)


def _keys(driver, prefix):
    with driver.session() as s:
        return [r["k"] for r in s.run("MATCH (c:Contract) WHERE c.contract_key STARTS WITH $p "
                                      "RETURN c.contract_key AS k ORDER BY k", p=prefix)]


def test_a_merged_copy_goes_and_its_neighbours_stay(neo4j, sink):
    _, driver = neo4j
    sink.handle([_decp("decp-fr:r1", 1), _decp("decp-fr:r2", 2)])
    sink.handle([_retire("decp-fr:r2", 3, kept="decp-fr:r1")])
    assert _keys(driver, "decp-fr:r") == ["decp-fr:r1"]
    with driver.session() as s:
        assert s.run("MATCH (c:Company {gmr_id: 'co-1'}) RETURN count(c) AS n").single()["n"] == 1


def test_a_copy_stays_while_what_it_names_is_absent(neo4j, sink):
    _, driver = neo4j
    sink.handle([_decp("decp-fr:s1", 1)])
    sink.handle([_retire("decp-fr:s1", 2, kept="decp-fr:nowhere"),
                 _retire("decp-fr:s1", 3, source="base-pt")])
    assert _keys(driver, "decp-fr:s") == ["decp-fr:s1"]
    sink.handle([_retire("decp-fr:s1", 4)])
    assert not _keys(driver, "decp-fr:s")


def test_decp_prices_an_award_only_where_ted_does_not(neo4j, sink):
    _, driver = neo4j
    _ted(driver, "ted-p1", 900.0)
    _ted(driver, "ted-p2", None)
    sink.handle([_decp("decp-fr:p1", 1, value_eur=100.0), _decp("decp-fr:p2", 2, value_eur=250.0),
                 _decp("decp-fr:p3", 3, value_eur=9e9, value_low_confidence=True)])
    sink.handle([_covers("decp-fr:p1", "ted-p1", 4), _covers("decp-fr:p2", "ted-p2", 5),
                 _covers("decp-fr:p3", "ted-p2", 6)])
    assert _figures(driver, "ted-p1") == (None, None, 900.0)
    assert _figures(driver, "ted-p2") == (250.0, 250.0, None)
    sink.handle([_retire("decp-fr:p2", 7)])
    assert _figures(driver, "ted-p2") == (None, None, None)
