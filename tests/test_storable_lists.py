"""Neo4j stores no null inside a list property, and one such value fails
the whole batch, which the consumer retries forever. A list with a gap is
withheld and cleared instead (writes.storable).

No Neo4j fixtures here: a module importing tests.test_contract_chain_replay
is skipped whole where testcontainers is missing, as in CI. The sink run
against a real Neo4j is in test_storable_lists_neo4j.py."""

from neo4j_sink.writes import CypherWrite, storable


def _write(**over):
    fields = {"label": "Contract", "primary_key": {"contract_key": "k"},
              "set_props": {"title": "x", "modification_values": [None, 32310.0]}}
    fields.update(over)
    return CypherWrite(**fields)


def test_a_write_without_a_gap_is_left_alone():
    write = _write(set_props={"modification_values": [1.0, 2.0]},
                   extra_relationships=[("AWARDED_TO", "c", None)])
    assert storable(write) is write


def test_a_list_with_a_gap_is_withheld_and_cleared_not_compacted():
    out = storable(_write(clear_props=["value_eur"]))
    assert out.set_props == {"title": "x"}
    assert out.clear_props == ["modification_values", "value_eur"]


def test_on_a_guarded_write_the_clear_is_a_null_the_guard_decides_on():
    out = storable(_write(guard_prop="notice_version",
                          always_props={"award_value": 1.0, "codes": ["a", None]}))
    assert out.set_props == {"title": "x", "modification_values": None, "codes": None}
    assert out.always_props == {"award_value": 1.0}
    assert out.clear_props is None


def test_an_edge_keeps_its_other_props():
    out = storable(_write(set_props={}, extra_relationships=[
        ("AWARDED_TO", "c", {"_direction": "from_source", "shares": [None]}),
        ("AWARDED", "a", None)]))
    assert out.extra_relationships == [("AWARDED_TO", "c", {"_direction": "from_source"}),
                                       ("AWARDED", "a", None)]
