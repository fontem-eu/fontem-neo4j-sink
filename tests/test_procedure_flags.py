"""Flags of a procedure that says nothing about competition, against a real
Neo4j. Needs Docker, like test_contract_chain_replay."""
# pylint: disable=redefined-outer-name,unused-import,unused-argument
from __future__ import annotations

import pytest

from neo4j_sink import procedure_flags
from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401

pytestmark = pytest.mark.skipif(not _docker_available(), reason="needs a reachable Docker daemon")

_FLAGS = ("is_single_bidder", "is_price_only", "is_non_open", "is_no_call", "integrity_red_flags")


def _notice(seq, **facts):
    return _ev("UpsertContract", {"ted_notice_id": "1-2025", "contract_key": "k-1", "title": "x",
                                  "publication_date": "2025-01-02", **facts}, seq)


def _flags(driver, label):
    with driver.session() as s:
        node = s.run(f"MATCH (n:{label}) RETURN n").single()["n"]
    return {k: node.get(k) for k in _FLAGS}


def _as_before(driver, **flags):
    """The nodes as an earlier sink left them."""
    with driver.session() as s:
        s.run("MATCH (n) WHERE n:Contract OR n:Notice SET n += $f", f=flags).consume()


def test_a_notice_read_again_loses_the_flags(neo4j, sink):
    _, driver = neo4j
    sink.handle([_notice(1, procedure_type="oth-single", tenders_received=1)])
    _as_before(driver, is_non_open=True, is_no_call=True, integrity_red_flags=3)
    sink.handle([_notice(2, procedure_type="oth-single", tenders_received=1)])
    for label in ("Contract", "Notice"):
        assert _flags(driver, label) == {
            "is_single_bidder": True, "is_price_only": None, "is_non_open": None,
            "is_no_call": None, "integrity_red_flags": 1}


def test_the_correction_touches_only_unclassified_procedures(neo4j, sink):
    _, driver = neo4j
    with driver.session() as s:
        s.run("UNWIND [['a','oth-single',null,null,true,true,2], "
              "['b','oth-mult',true,true,true,false,3], "
              "['c','neg-wo-call',null,null,true,true,2], "
              "['d','unpublished',false,null,false,false,0]] AS x "
              "CREATE (:Contract {contract_key: x[0], procedure_type: x[1], "
              "is_single_bidder: x[2], is_price_only: x[3], is_non_open: x[4], is_no_call: x[5], "
              "integrity_red_flags: x[6]})").consume()
    assert procedure_flags.correct(driver, "Contract", apply=False, batch=3, pause_s=0) == 3
    assert procedure_flags.correct(driver, "Contract", apply=True, batch=3, pause_s=0) == 3
    assert procedure_flags.correct(driver, "Contract", apply=True, batch=3, pause_s=0) == 0
    with driver.session() as s:
        got = {r["k"]: (r["o"], r["c"], r["n"]) for r in s.run(
            "MATCH (c:Contract) RETURN c.contract_key AS k, c.is_non_open AS o, "
            "c.is_no_call AS c, c.integrity_red_flags AS n")}
    assert got == {"a": (None, None, None), "b": (None, None, 2),
                   "c": (True, True, 2), "d": (None, None, 0)}
