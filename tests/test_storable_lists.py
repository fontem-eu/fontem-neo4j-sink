"""Neo4j stores no null inside a list property, and one such value fails
the whole batch, which the consumer retries forever. A list with a gap is
withheld and cleared instead (writes.storable)."""

# pylint: disable=redefined-outer-name,unused-import
from neo4j_sink.writes import CypherWrite, storable
from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401
from tests.test_register_contract_detail import needs_docker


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


def _contract(seq, key, **over):
    p = {"source": "base-pt", "source_id": key, "contract_key": f"base-pt:{key}",
         "title": "Aquisição de serviços", "value_eur": 32310.0, "authority_id": "a-1",
         "modification_count": 2, "current_value": 32310.0}
    p.update(over)
    return _ev("UpsertContract", p, seq)


@needs_docker
def test_a_gap_neither_stops_the_batch_nor_leaves_an_older_list(sink, neo4j):
    """The prod event of 2026-12-07 (base-pt:649066), its batch neighbour,
    and a republication over a list stored before."""
    _, driver = neo4j
    sink.handle([_contract(1, "2", modification_values=[30000.0, 32310.0])])
    sink.handle([_contract(2, "1", modification_values=[None, 32310.0]),
                 _contract(3, "2", modification_values=[None, 32310.0]),
                 _contract(4, "3", modification_values=[31000.0, 32310.0])])
    with driver.session() as s:
        rows = {r["k"]: (r["mods"], r["now"]) for r in s.run(
            "MATCH (c:Contract) WHERE c.contract_key STARTS WITH 'base-pt:' "
            "RETURN c.contract_key AS k, c.modification_values AS mods, "
            "c.current_value AS now")}
    assert rows == {"base-pt:1": (None, 32310.0), "base-pt:2": (None, 32310.0),
                    "base-pt:3": ([31000.0, 32310.0], 32310.0)}
