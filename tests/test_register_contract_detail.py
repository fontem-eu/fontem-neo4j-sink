"""A register contract's full detail: new party roles, the SME mark, its own
restated value, the supplier's seat and the buyer's activity, and party edges
that follow the latest publication."""

from unittest.mock import MagicMock

from neo4j_sink import register_edges
from neo4j_sink.contract_edges import party_edge
from neo4j_sink.cypher import render_upsert_authority, render_upsert_company, render_upsert_contract
from neo4j_sink.writes import CypherWrite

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
    assert "current_value" not in write.set_props
    assert "award_value" not in write.always_props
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
    assert "COVERED_BY" not in query.args[0]
    assert query.kwargs["keys"] == ["base-pt:1"]


def test_a_batch_without_register_contracts_runs_nothing():
    driver = MagicMock()
    assert register_edges.clear(driver, []) == 0
    driver.session.assert_not_called()
