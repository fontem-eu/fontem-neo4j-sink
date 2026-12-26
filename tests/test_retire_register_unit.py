"""RetireRegisterContract and DECP's fields without a database: the renderers,
the Cypher's guards and the apply path on a mock driver
(test_retire_register.py runs it against a real Neo4j, with Docker)."""
from __future__ import annotations

from unittest.mock import MagicMock

from neo4j_sink import retire_register
from neo4j_sink.cypher import RENDERERS
from neo4j_sink.register_values import RESTATE
from neo4j_sink.value_clears import register_value_clears
from tests.test_bracket_loss_repro import _make_sink_with_mock_driver

KEY, KEPT = "decp-fr:a", "decp-fr:b"


def _retire(**over):
    return RENDERERS["RetireRegisterContract"]({
        "contract_key": KEY, "source": "decp-fr", "superseded_by": KEPT,
        "reason": "merged_copy", **over})


def test_the_renderer_names_the_copy_its_register_and_what_stays():
    w = _retire()
    assert w.label == retire_register.LABEL
    assert w.primary_key == {"contract_key": KEY}
    assert w.set_props == {"source": "decp-fr", "kept": KEPT}
    assert _retire(superseded_by=None).set_props["kept"] is None


def _driver(contracts, covered):
    driver = MagicMock()
    session = driver.session.return_value.__enter__.return_value
    tx = MagicMock()
    tx.run.return_value.single.return_value = {"contracts": contracts, "covered": covered}
    session.execute_write.side_effect = lambda fn, rows: fn(tx, rows)
    return driver, tx


def test_a_retired_copy_restates_the_contracts_it_covered():
    driver, tx = _driver(1, ["ted-2", "ted-1", "ted-2"])
    assert retire_register.apply_retirements(driver, [_retire()]) == 1
    first, second = tx.run.call_args_list
    assert "c.source = row.source" in first.args[0]
    assert "DETACH DELETE c" in first.args[0]
    assert first.kwargs["rows"] == [{"key": KEY, "source": "decp-fr", "kept": KEPT}]
    assert second.kwargs["keys"] == ["ted-1", "ted-2"]


def test_nothing_to_retire_opens_no_session(caplog):
    driver = MagicMock()
    assert retire_register.apply_retirements(driver, []) == 0
    driver.session.assert_not_called()
    driver, tx = _driver(0, [])
    with caplog.at_level("INFO"):
        assert retire_register.apply_retirements(driver, [_retire()]) == 0
    assert "1 of 1 register contracts not removed" in caplog.text
    assert tx.run.call_count == 1


def test_the_sink_retires_after_the_batch_is_written():
    instance, _ = _make_sink_with_mock_driver()
    instance._flush_nodes = MagicMock(return_value=[])  # pylint: disable=protected-access
    retired = MagicMock()
    original = retire_register.apply_retirements
    retire_register.apply_retirements = retired
    try:
        instance._apply_batch([_retire()])  # pylint: disable=protected-access
    finally:
        retire_register.apply_retirements = original
    assert instance._flush_nodes.call_args.args[0] == []  # pylint: disable=protected-access
    assert [w.label for w in retired.call_args.args[1]] == [retire_register.LABEL]


def test_decp_fields_reach_the_contract_and_the_company():
    w = RENDERERS["UpsertContract"]({
        "source": "decp-fr", "source_id": "a", "contract_key": KEY, "value_eur": 10.0,
        "source_ids": ["a", "a00"], "source_feeds": ["pes_marche_2024"],
        "price_form": "Unitaire", "is_innovative": False, "advance_rate": 0.05})
    assert w.set_props["source_ids"] == ["a", "a00"]
    assert w.set_props["is_innovative"] is False
    assert w.set_props["advance_rate"] == 0.05
    assert w.set_props["current_value"] == 10.0
    c = RENDERERS["UpsertCompany"]({"gmr_id": "g", "activity_code": "43.99C",
                                    "size_category": "PME"})
    assert c.set_props == {"activity_code": "43.99C", "size_category": "PME"}


def test_a_registers_capital_and_strike_off_reach_the_company():
    """What INPI's register says of a company itself."""
    stated = {"share_capital": 150179.0, "share_capital_currency": "EUR",
              "struck_off_date": "2024-05-31"}
    assert RENDERERS["UpsertCompany"]({"gmr_id": "g", **stated}).set_props == stated


def test_a_fact_the_register_withdraws_leaves_the_company():
    """An explicit null clears; a company sent without the key keeps it."""
    write = RENDERERS["UpsertCompany"]({"gmr_id": "g", "name": "Alpha", "struck_off_date": None})
    assert write.clear_props == ["struck_off_date"]
    assert write.set_props == {"name": "Alpha"}
    assert RENDERERS["UpsertCompany"]({"gmr_id": "g", "name": "Alpha"}).clear_props is None


def test_a_bidder_count_the_register_no_longer_has_is_cleared():
    """EDF's feed states 99 tenders on every contract; the loader drops it."""
    gone = {"tenders_received", "is_single_bidder"}
    assert gone <= set(register_value_clears({"value_eur": 10.0}))
    assert not gone & set(register_value_clears({"value_eur": 10.0, "tenders_received": 4}))


def test_a_doubt_the_register_no_longer_has_is_cleared():
    assert "value_low_confidence" in register_value_clears({"value_eur": 10.0})
    assert "value_low_confidence" not in register_value_clears(
        {"value_eur": 10.0, "value_low_confidence": True})


def test_decp_stands_in_only_where_ted_has_no_trusted_value():
    assert "coalesce(s.source, '') <> 'decp-fr' OR t.value_eur IS NULL" in RESTATE
    assert "NOT coalesce(s.value_low_confidence, false)" in RESTATE
