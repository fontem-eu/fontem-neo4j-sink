"""A register contract's party edges, value and price marks, through the
sink into a real Neo4j. Its own module: a module importing
tests.test_contract_chain_replay is skipped whole where testcontainers is
missing, CI included, and the unit tests in test_register_contract_detail
must still run there."""

# pylint: disable=redefined-outer-name,unused-import
import pytest

from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401
from tests.test_register_contract_detail import _base, _withheld

needs_docker = pytest.mark.skipif(not _docker_available(), reason="needs a reachable Docker daemon")


def _published(winner, seq, **over):
    p = _base(parties=[{"company_gmr_id": winner, "name": winner, "role": "winner"},
                       {"company_gmr_id": "c-inv", "name": "Invited", "role": "invited"}], **over)
    return _ev("UpsertContract", p, seq)


def _edges(driver):
    with driver.session() as s:
        return sorted((r["t"], r["other"]) for r in s.run(
            "MATCH (c:Contract {contract_key: 'base-pt:1'})-[r]-(x) "
            "RETURN type(r) AS t, coalesce(x.gmr_id, x.authority_id, x.contract_key) AS other"))


@needs_docker
def test_a_republished_register_contract_keeps_only_its_latest_parties(sink, neo4j):
    _, driver = neo4j
    sink.handle([_published("c-old", 1)])
    with driver.session() as s:  # a COVERED_BY written meanwhile must survive the reset
        s.run("MERGE (t:Contract {contract_key: 'ted-1'}) WITH t "
              "MATCH (c:Contract {contract_key: 'base-pt:1'}) MERGE (c)-[:COVERED_BY]->(t)")
    sink.handle([_published("c-new", 2)])
    assert _edges(driver) == [("AWARDED", "a-1"), ("AWARDED_TO", "c-new"),
                              ("COVERED_BY", "ted-1"), ("INVITED_TO", "c-inv")]


@needs_docker
def test_a_register_contract_is_counted_and_keeps_its_award_value(sink, neo4j):
    """is_current and award_value are always_props on a write with no guard:
    the unguarded batch path used to drop them, so no aggregate (which reads
    is_current) counted a register contract."""
    _, driver = neo4j
    sink.handle([_published("c-1", 1, current_value=150.0)])
    with driver.session() as s:
        row = s.run("MATCH (c:Contract {contract_key: 'base-pt:1'}) "
                    "RETURN c.is_current AS cur, c.award_value AS award, "
                    "c.current_value AS now").single()
    assert (row["cur"], row["award"], row["now"]) == (True, 100.0, 150.0)


def _values(driver, key):
    with driver.session() as s:
        return s.run("MATCH (c:Contract {contract_key: $k}) RETURN c.value_eur AS v, "
                     "c.current_value AS now, c.award_value AS award, "
                     "c.value_quarantined AS q, c.register_value_eur AS reg", k=key).single()


@needs_docker
def test_a_withheld_price_leaves_the_register_contract_and_its_ted_twin(sink, neo4j):
    """A negative price first stored as published, then withheld: nothing
    derived from it survives, on the register contract or as the price of
    the TED contract it covers -- and a corrected price comes back clean."""
    _, driver = neo4j
    with driver.session() as s:
        s.run("MERGE (t:Contract {contract_key: 'ted-1'}) SET t.value_eur = 90.0")
    sink.handle([_published("c-1", 1, value_eur=-207000.0)])
    sink.handle([_ev("UpsertRelationship", {
        "src_iri": "http://data.fontem.eu/id/ContractEntity/base-pt:1",
        "dst_iri": "http://data.fontem.eu/id/ContractEntity/ted-1",
        "predicate": "http://data.fontem.eu/ontology#coveredBy"}, 2)])
    assert _values(driver, "ted-1")["reg"] == -207000.0
    withheld = _withheld("concession_negative", parties=[
        {"company_gmr_id": "c-1", "name": "c-1", "role": "winner"}])
    sink.handle([_ev("UpsertContract", withheld, 3)])
    row = _values(driver, "base-pt:1")
    assert (row["v"], row["now"], row["award"], row["q"]) == (None, None, None, True)
    assert _values(driver, "ted-1")["reg"] is None
    sink.handle([_published("c-1", 4, value_eur=207000.0)])
    row = _values(driver, "base-pt:1")
    assert (row["v"], row["now"], row["award"], row["q"]) == (207000.0, 207000.0, 207000.0, None)
    assert _values(driver, "ted-1")["reg"] == 207000.0
