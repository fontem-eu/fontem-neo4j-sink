"""A TED contract keeps only the winners its notices name now (ted_winners).

No Neo4j fixtures here, so CI runs these; the sink against a real Neo4j is
in test_ted_winners_neo4j.py."""

from unittest.mock import MagicMock

from neo4j_sink import ted_winners
from neo4j_sink.cypher import render_upsert_contract

_ALSTOM = ("Alstom Ferroviária Portugal, S.A., Alstom Transporte S.A.U, "
           "Domingos da Silva teixeira, S.A.")


def _payload(**extra):
    p = {"ted_notice_id": "n-1", "contract_key": "proc:P-1", "notice_kind": "award",
         "title": "117 veículos", "publication_date": "2026-03-01", "value_eur": 746042424.94,
         "country": "PRT", "authority_id": "auth-cp", "company_gmr_id": "co-1"}
    p.update(extra)
    return p


def _cleaned_placeholder(**extra):
    """The re-emit after cleaning: the template organisation withheld."""
    fields = {"company_gmr_id": None, "cleaning_rules": ["generic.org_is_form_placeholder"],
              "suppliers_withheld": [{"name_raw": "Preencher", "role": "winner",
                                      "reason": "generic.org_is_form_placeholder",
                                      "org_id": "ORG-0002", "declared_name": _ALSTOM}]}
    fields.update(extra)
    return _payload(**fields)


def test_a_cleaned_notice_states_its_winners_and_clears_the_ones_it_dropped():
    notice = render_upsert_contract(_cleaned_placeholder())[0]
    assert notice.set_props["parties_known"] is True
    assert "winner_ids" not in notice.set_props
    assert {"winner_ids", "winner_names"} <= set(notice.clear_props)


def test_on_a_versioned_notice_the_clear_is_a_null_under_the_guard():
    notice = render_upsert_contract(_cleaned_placeholder(notice_version="02"))[0]
    assert notice.guard_prop == "notice_version"
    assert notice.set_props["winner_ids"] is None
    assert notice.set_props["winner_names"] is None


def test_a_cleaned_notice_that_names_its_winner_keeps_it():
    notice = render_upsert_contract(_payload(cleaning_rules=[]))[0]
    assert notice.set_props["winner_ids"] == ["co-1"]
    assert "winner_ids" not in (notice.clear_props or [])


def test_an_emit_that_was_never_cleaned_states_nothing_about_winners():
    notice = render_upsert_contract(_payload(company_gmr_id=None))[0]
    assert "parties_known" not in notice.set_props
    assert "winner_ids" not in (notice.clear_props or [])


def test_the_declared_name_stays_aligned_with_the_withheld_names():
    notice = render_upsert_contract(_cleaned_placeholder(suppliers_withheld=[
        {"name_raw": "xxx", "role": "winner", "reason": "generic.name_is_placeholder"},
        {"name_raw": "Preencher", "role": "winner", "reason": "generic.org_is_form_placeholder",
         "declared_name": _ALSTOM}]))[0]
    assert notice.set_props["suppliers_withheld_names"] == ["xxx", "Preencher"]
    assert notice.set_props["suppliers_withheld_declared"] == ["", _ALSTOM]


def test_only_notices_that_state_their_winners_are_reconciled():
    stated = render_upsert_contract(_cleaned_placeholder())[0]
    legacy = render_upsert_contract(_payload(ted_notice_id="n-2", contract_key="proc:P-2"))[0]
    assert ted_winners.stated_notice_ids([stated, legacy]) == ["n-1"]


def test_a_batch_without_stated_notices_runs_nothing():
    driver = MagicMock()
    legacy = render_upsert_contract(_payload())[0]
    assert ted_winners.reconcile(driver, [legacy]) == 0
    driver.session.assert_not_called()


def test_the_reconcile_starts_from_the_stated_notices_not_their_emitted_keys():
    """A modification emitted under its own key hangs off its award's
    contract once the chain step has run; the query reaches the contract
    through the notice (test_ted_winners_neo4j has it against Neo4j)."""
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    session.run.return_value.single.return_value = {"dropped": 3}
    mod = render_upsert_contract(_payload(ted_notice_id="m-1", contract_key="proc:M-1",
                                          notice_kind="modification", cleaning_rules=[]))[0]
    assert ted_winners.reconcile(driver, [mod]) == 6            # 3 awards, 3 bids
    for call in session.run.call_args_list:
        assert call.kwargs == {"ids": ["m-1"]}
        assert "(:Notice {ted_notice_id: nid})-[:NOTICE_OF]->(k:Contract)" in call.args[0]


def test_a_cleaned_notice_states_its_losing_bidders_none_included():
    parties = [{"company_gmr_id": "co-1", "name": "A", "role": "winner"},
               {"company_gmr_id": "co-2", "name": "B", "role": "named_tenderer"}]
    named = render_upsert_contract(_payload(cleaning_rules=[], parties=parties))[0]
    assert named.set_props["bidder_ids"] == ["co-2"]
    assert named.set_props["winner_ids"] == ["co-1"]
    assert render_upsert_contract(_payload(cleaning_rules=[]))[0].set_props["bidder_ids"] == []
    assert "bidder_ids" not in render_upsert_contract(_payload())[0].set_props
