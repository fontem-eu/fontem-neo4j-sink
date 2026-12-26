"""COVERED_BY (a BASE contract duplicating a TED one) stamps covered = true
on the BASE contract and restates the register's price on the TED one, on
both relationship paths; other edges stamp nothing."""
# pylint: disable=protected-access
from unittest import mock

from tests.test_bracket_loss_repro import _make_sink_with_mock_driver

BASE = "http://data.fontem.eu/id/ContractEntity/base-pt:11486932"
TED = "http://data.fontem.eu/id/ContractEntity/a0124e4f-68dd-4f99-8a42-0e2fba80c6ce"


def _write(predicate, src=BASE, dst=TED):
    w = mock.MagicMock()
    w.label = "_Relationship"
    w.primary_key = {"src_iri": src, "dst_iri": dst, "predicate": predicate}
    w.set_props = {"confidence": 0.999, "method": "contract_match/1"}
    return w


def test_batched_covered_by_stamps_the_base_contract():
    sink, calls = _make_sink_with_mock_driver()
    sink._flush_typed_relationships([_write("coveredBy")])
    q = next(c[0] for c in calls if "COVERED_BY" in c[0])
    assert "MERGE (a)-[r:COVERED_BY]->(b)" in q
    assert "SET a.covered = true WITH DISTINCT b AS t" in q
    assert q.rstrip().endswith(
        "SET t.register_value_eur = signed, t.register_current_value = latest")


def test_single_covered_by_stamps_the_base_contract():
    sink, calls = _make_sink_with_mock_driver()
    sink._apply_typed_relationship(_write("coveredBy"))
    q = next(c[0] for c in calls if "MERGE (a)-[r:COVERED_BY]" in c[0])
    assert "SET a.covered = true WITH DISTINCT b AS t" in q
    assert "t.register_value_eur = signed" in q


def test_other_edges_stamp_nothing():
    sink, calls = _make_sink_with_mock_driver()
    sink._flush_typed_relationships([_write(
        "parentOf", "http://data.fontem.eu/id/Company/p", "http://data.fontem.eu/id/Company/c")])
    q = next(c[0] for c in calls if "PARENT_OF" in c[0])
    assert "covered" not in q
    assert "register_value" not in q
