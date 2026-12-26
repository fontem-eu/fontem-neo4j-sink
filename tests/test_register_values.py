"""The register's price on the TED contract it covers (register_values.py):
summed over every covering register contract, restated when a COVERED_BY
lands and when a covering contract is re-published, and backfilled for
edges written before the stamp existed."""
# pylint: disable=redefined-outer-name,unused-argument,unused-import
from unittest.mock import MagicMock

import pytest

from neo4j_sink import register_values
from neo4j_sink.writes import CypherWrite
from tests.test_bracket_loss_repro import _ev, _make_sink_with_mock_driver
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401

ENTITY = "http://data.fontem.eu/id/ContractEntity/"
COVERED_BY = "http://data.fontem.eu/ontology#coveredBy"


def _register(key, **set_props):
    return CypherWrite(label="Contract", primary_key={"contract_key": key},
                       set_props={"source": "base-pt", **set_props})


def test_a_batch_of_register_contracts_restates_what_they_cover():
    driver = MagicMock()
    writes = [_register("base-pt:2"), _register("base-pt:1"),
              CypherWrite(label="Contract", primary_key={"contract_key": "ted-1"},
                          set_props={"title": "a TED notice's entity"})]
    assert register_values.restate_after_batch(driver, writes) == 2
    call = driver.session.return_value.__enter__.return_value.run.call_args
    assert call.kwargs["keys"] == ["base-pt:1", "base-pt:2"]
    assert "-[:COVERED_BY]->(t:Contract) WITH DISTINCT t" in call.args[0]


def test_a_batch_without_register_contracts_runs_nothing():
    driver = MagicMock()
    assert register_values.restate_after_batch(driver, []) == 0
    driver.session.assert_not_called()


def test_the_sink_restates_after_writing_a_register_batch():
    instance, calls = _make_sink_with_mock_driver()
    instance._apply_batch([_register("base-pt:1", title="x")])  # pylint: disable=protected-access
    queries = [q for q, _ in calls]
    clear = next(i for i, q in enumerate(queries) if "DELETE r" in q)
    restate = next(i for i, q in enumerate(queries) if "register_value_eur" in q)
    assert clear < restate


def test_a_batch_with_notices_restates_their_contracts_after_the_chains():
    driver = MagicMock()
    notice = CypherWrite(label="Notice", primary_key={"ted_notice_id": "1-2024"}, set_props={})
    assert register_values.restate_for_notices(driver, [notice, _register("base-pt:1")]) == 1
    call = driver.session.return_value.__enter__.return_value.run.call_args
    assert call.kwargs["ids"] == ["1-2024"]
    assert "COVERED_BY" in call.args[0]
    driver.reset_mock()
    assert register_values.restate_for_notices(driver, [_register("base-pt:1")]) == 0
    driver.session.assert_not_called()


# --- against a real Neo4j (needs Docker, like test_contract_chain_replay) ---
needs_docker = pytest.mark.skipif(not _docker_available(), reason="needs a reachable Docker daemon")


def _contract(key, seq, **over):
    p = {"source": "base-pt", "source_id": key.split(":")[1], "contract_key": key,
         "title": "x", "authority_id": "a-1"}
    p.update(over)
    return _ev("UpsertContract", p, seq)


def _covers(base_key, ted_key, seq):
    return _ev("UpsertRelationship", {"src_iri": ENTITY + base_key, "dst_iri": ENTITY + ted_key,
                                      "predicate": COVERED_BY}, seq)


def _ted(driver, key, value):
    with driver.session() as s:
        s.run("MERGE (t:Contract {contract_key: $k}) SET t.value_eur = $v, t.is_current = true",
              k=key, v=value)


def _figures(driver, key):
    with driver.session() as s:
        row = s.run("MATCH (t:Contract {contract_key: $k}) "
                    "RETURN t.register_value_eur AS signed, t.register_current_value AS latest, "
                    "t.value_eur AS own", k=key).single()
    return row["signed"], row["latest"], row["own"]


@needs_docker
def test_covered_contract_carries_the_sum_of_its_register_contracts(sink, neo4j):
    _, driver = neo4j
    _ted(driver, "ted-1", 90.0)
    sink.handle([_contract("base-pt:1", 1, value_eur=100.0),
                 _contract("base-pt:2", 2, value_eur=50.0, current_value=70.0)])
    assert _figures(driver, "ted-1") == (None, None, 90.0)
    sink.handle([_covers("base-pt:1", "ted-1", 3)])
    assert _figures(driver, "ted-1") == (100.0, 100.0, 90.0)
    sink.handle([_covers("base-pt:2", "ted-1", 4)])
    # TED's own reading is kept: the contract page sets the two side by side.
    assert _figures(driver, "ted-1") == (150.0, 170.0, 90.0)


@needs_docker
def test_two_edges_to_one_contract_in_one_batch_count_both(sink, neo4j):
    _, driver = neo4j
    _ted(driver, "ted-1", 90.0)
    sink.handle([_contract("base-pt:1", 1, value_eur=100.0),
                 _contract("base-pt:2", 2, value_eur=50.0),
                 _covers("base-pt:1", "ted-1", 3), _covers("base-pt:2", "ted-1", 4)])
    assert _figures(driver, "ted-1")[:2] == (150.0, 150.0)


@needs_docker
def test_a_republished_price_reaches_the_covered_contract(sink, neo4j):
    _, driver = neo4j
    _ted(driver, "ted-1", 90.0)
    sink.handle([_contract("base-pt:1", 1, value_eur=100.0), _covers("base-pt:1", "ted-1", 2)])
    sink.handle([_contract("base-pt:1", 3, value_eur=100.0, current_value=130.0)])
    assert _figures(driver, "ted-1")[:2] == (100.0, 130.0)


@needs_docker
def test_decps_price_goes_when_ted_comes_to_have_one_and_returns(sink, neo4j):
    """The award was first read without a value; its notice is read again."""
    _, driver = neo4j

    def notice(seq, **value):
        return _ev("UpsertContract", {"ted_notice_id": "1-2024", "contract_key": "ted-1",
                                      "title": "x", "authority_id": "a-1", "country": "FRA",
                                      "publication_date": "2024-01-02", **value}, seq)

    sink.handle([notice(1, value_quality_flag="no_awarded_value"),
                 _contract("decp-fr:1", 2, source="decp-fr", value_eur=100.0),
                 _covers("decp-fr:1", "ted-1", 3)])
    assert _figures(driver, "ted-1") == (100.0, 100.0, None)
    sink.handle([notice(4, value_eur=90.0, award_value=90.0, value_currency="EUR")])
    assert _figures(driver, "ted-1") == (None, None, 90.0)


@needs_docker
def test_no_stated_price_leaves_the_contract_its_own(sink, neo4j):
    _, driver = neo4j
    _ted(driver, "ted-1", 90.0)
    sink.handle([_contract("base-pt:1", 1), _covers("base-pt:1", "ted-1", 2)])
    assert _figures(driver, "ted-1") == (None, None, 90.0)


@needs_docker
def test_backfill_restates_edges_written_before_the_stamp(sink, neo4j):
    _, driver = neo4j
    for n in range(1, 4):
        _ted(driver, f"ted-{n}", 1.0)
        with driver.session() as s:  # an edge as the old sink left it: no figures
            s.run("MATCH (t:Contract {contract_key: $t}) "
                  "MERGE (b:Contract {contract_key: $b}) SET b.value_eur = $v, b.covered = true "
                  "MERGE (b)-[:COVERED_BY]->(t)", t=f"ted-{n}", b=f"base-pt:{n}", v=10.0 * n)
    assert register_values.backfill(driver, apply=False) == 3
    assert _figures(driver, "ted-2")[:2] == (None, None)
    assert register_values.backfill(driver, apply=True, batch=2, pause_s=0) == 3
    assert [_figures(driver, f"ted-{n}")[:2] for n in range(1, 4)] == [
        (10.0, 10.0), (20.0, 20.0), (30.0, 30.0)]
