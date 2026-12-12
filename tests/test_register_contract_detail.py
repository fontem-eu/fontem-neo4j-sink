"""A register contract's full detail: new party roles, the SME mark, its own
restated value, the supplier's seat and the buyer's activity, and party edges
that follow the latest publication."""

# pylint: disable=redefined-outer-name,unused-import
from unittest.mock import MagicMock

import pytest

from neo4j_sink import register_edges
from neo4j_sink.contract_edges import party_edge
from neo4j_sink.cypher import render_upsert_authority, render_upsert_company, render_upsert_contract
from neo4j_sink.writes import CypherWrite
from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401

CO = "http://data.fontem.eu/id/Company/c-1"


def _base(**over):
    p = {"source": "base-pt", "source_id": "1", "contract_key": "base-pt:1", "title": "x",
         "value_eur": 100.0, "authority_id": "a-1"}
    p.update(over)
    return p


def test_each_party_role_gets_its_own_edge():
    assert party_edge({"company_gmr_id": "c-1", "role": "winner", "sme": True}) == (
        "AWARDED_TO", CO, {"_direction": "from_source", "sme": True})
    assert party_edge({"company_gmr_id": "c-1", "role": "named_tenderer"})[0] == "BID_ON"
    assert party_edge({"company_gmr_id": "c-1", "role": "invited"}) == (
        "INVITED_TO", CO, {"_direction": "from_target"})
    assert party_edge({"company_gmr_id": "c-1", "role": "subcontractor"}) == (
        "SUBCONTRACTOR_ON", CO, {"_direction": "from_target"})


def test_a_register_contract_keeps_its_restated_value_and_its_detail():
    write = render_upsert_contract(_base(current_value=150.0, legal_basis="Art. 20.º",
                                         modification_values=[120.0, 150.0], submission_days=30))
    assert write.set_props["current_value"] == 150.0
    assert write.always_props["award_value"] == 100.0
    assert write.set_props["legal_basis"] == "Art. 20.º"
    assert write.set_props["modification_values"] == [120.0, 150.0]
    assert write.set_props["submission_days"] == 30


def test_without_a_restated_value_the_award_value_is_current():
    assert render_upsert_contract(_base()).set_props["current_value"] == 100.0


def _withheld(reason, **over):
    """A register emit whose price the loader withheld: no value_eur."""
    p = _base(value_quality_flag=reason, value_quarantined=True,
              value_quarantine_reason=reason, **over)
    del p["value_eur"]
    return p


def test_a_withheld_price_takes_every_figure_derived_from_it():
    write = render_upsert_contract(_withheld("concession_negative"))
    assert {"value_eur", "current_value", "award_value"} <= set(write.clear_props)
    assert "current_value" not in write.set_props and "award_value" not in write.always_props
    assert write.set_props["value_quarantine_reason"] == "concession_negative"
    # A published 0 says nothing about the estimate: that stays.
    zero = render_upsert_contract(_withheld("zero_value", estimated_value_eur=5000.0))
    assert "estimated_value_eur" not in zero.clear_props
    assert zero.set_props["estimated_value_eur"] == 5000.0


def test_no_named_winner_withholds_the_award_value():
    p = _base(value_quality_flag="no_awarded_value")
    del p["value_eur"]
    write = render_upsert_contract(p)
    assert {"value_eur", "current_value", "award_value", "value_quarantined"} <= set(
        write.clear_props)
    assert write.set_props["value_quality_flag"] == "no_awarded_value"


def test_a_healthy_republication_drops_the_marks_it_no_longer_carries():
    write = render_upsert_contract(_base())
    assert sorted(write.clear_props) == [
        "is_single_bidder", "tenders_received", "value_low_confidence",
        "value_quality_flag", "value_quarantine_reason", "value_quarantined"]
    assert write.set_props["current_value"] == 100.0
    assert write.always_props["award_value"] == 100.0


def test_a_suppliers_seat_and_a_buyers_activity_are_kept():
    assert render_upsert_company({"gmr_id": "c-1", "name": "CJR", "nuts": "PT16G"}).set_props[
        "nuts"] == "PT16G"
    assert render_upsert_authority({"authority_id": "a-1", "main_activity": "Saúde"}).set_props[
        "main_activity"] == "Saúde"


def test_only_register_contracts_have_their_party_edges_reset():
    writes = [
        CypherWrite(label="Contract", primary_key={"contract_key": "base-pt:1"},
                    set_props={"source": "base-pt"}),
        CypherWrite(label="Contract", primary_key={"contract_key": "123-2025"},
                    set_props={"title": "a TED notice's entity"}),
        CypherWrite(label="Company", primary_key={"gmr_id": "c-1"}, set_props={}),
    ]
    assert register_edges.register_contract_keys(writes) == ["base-pt:1"]
    driver = MagicMock()
    assert register_edges.clear(driver, writes) == 1
    query = driver.session.return_value.__enter__.return_value.run.call_args
    assert "AWARDED_TO|BID_ON|INVITED_TO|SUBCONTRACTOR_ON" in query.args[0]
    assert "COVERED_BY" not in query.args[0] and query.kwargs["keys"] == ["base-pt:1"]


def test_a_batch_without_register_contracts_runs_nothing():
    driver = MagicMock()
    assert register_edges.clear(driver, []) == 0
    driver.session.assert_not_called()


# --- against a real Neo4j (needs Docker, like test_contract_chain_replay) ---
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
