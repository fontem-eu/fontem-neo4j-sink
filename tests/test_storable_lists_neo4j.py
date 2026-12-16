"""A list with a gap, through the sink into a real Neo4j: the batch is
written and no older list survives (writes.storable)."""

# pylint: disable=redefined-outer-name,unused-import
from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401
from tests.test_register_contract_detail_neo4j import needs_docker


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
