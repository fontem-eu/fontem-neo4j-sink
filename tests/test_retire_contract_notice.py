"""RetireContractNotice against a real Neo4j: the July 2026 backfill made a
second contract for each pre-eForms notice, keyed by its Official Journal
reference, beside the one keyed by its publication number. Retiring the
reference removes its notice and contract and nothing else.

Needs Docker, like test_contract_chain_replay; the renderer tests do not.
"""
# pylint: disable=redefined-outer-name,unused-import
from __future__ import annotations

import pytest

from neo4j_sink.cypher import RENDERERS
from neo4j_sink.retire import LABEL, render_retire_contract_notice
from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401

OJS = "2019/S 200-484950"
PUB = "484950-2019"


def _award(nid, key, **extra):
    p = {
        "ted_notice_id": nid, "contract_key": key,
        "notice_kind": "award", "notice_type": "can-standard",
        "publication_date": "2019-10-16", "value_eur": 6_000_000.0,
        "title": "Contrat-cadre", "authority_id": "auth-1",
        "company_gmr_id": "co-1",
    }
    p.update(extra)
    return p


def _retire(nid, kept, seq):
    return _ev("RetireContractNotice",
               {"ted_notice_id": nid, "superseded_by": kept,
                "reason": "ojs_reference_twin"}, seq)


def test_the_renderer_is_registered():
    assert RENDERERS["RetireContractNotice"] is render_retire_contract_notice
    w = render_retire_contract_notice(
        {"ted_notice_id": OJS, "superseded_by": PUB, "reason": "ojs_reference_twin"})
    assert w.label == LABEL
    assert w.primary_key == {"ted_notice_id": OJS}
    assert w.set_props == {"superseded_by": PUB}


needs_docker = pytest.mark.skipif(not _docker_available(),
                                  reason="needs a reachable Docker daemon")


def _graph(driver) -> dict:
    with driver.session() as s:
        return {
            "notices": sorted(r["id"] for r in s.run(
                "MATCH (n:Notice) RETURN n.ted_notice_id AS id")),
            "contracts": sorted(r["key"] for r in s.run(
                "MATCH (c:Contract) RETURN c.contract_key AS key")),
            "awarded": s.run("MATCH (:Authority {authority_id: 'auth-1'})-[r:AWARDED]->() "
                             "RETURN count(r) AS n").single()["n"],
            "awarded_to": s.run("MATCH ()-[r:AWARDED_TO]->(:Company {gmr_id: 'co-1'}) "
                                "RETURN count(r) AS n").single()["n"],
            "parties": s.run("MATCH (x) WHERE x:Authority OR x:Company "
                             "RETURN count(x) AS n").single()["n"],
        }


@needs_docker
def test_retiring_the_reference_leaves_the_publication_number(sink, neo4j):
    _, driver = neo4j
    sink.handle([_ev("UpsertContract", _award(OJS, OJS), 1),
                 _ev("UpsertContract", _award(PUB, PUB, ted_publication_number=PUB), 2)])
    before = _graph(driver)
    assert before["contracts"] == sorted([OJS, PUB])
    assert before["awarded"] == 2
    assert before["awarded_to"] == 2

    sink.handle([_retire(OJS, PUB, 3)])

    after = _graph(driver)
    assert after["notices"] == [PUB]
    assert after["contracts"] == [PUB]
    assert after["awarded"] == 1
    assert after["awarded_to"] == 1
    assert after["parties"] == before["parties"]  # buyer and supplier stay


@needs_docker
def test_a_retirement_naming_nothing_that_stays_is_refused(sink, neo4j):
    _, driver = neo4j
    sink.handle([_ev("UpsertContract", _award(OJS, OJS), 1)])
    sink.handle([_retire(OJS, PUB, 2)])  # PUB was never loaded
    assert _graph(driver)["contracts"] == [OJS]
    sink.handle([_retire(OJS, OJS, 3)])  # nor may a notice stand for itself
    assert _graph(driver)["contracts"] == [OJS]


@needs_docker
def test_a_contract_with_another_notice_stays(sink, neo4j):
    _, driver = neo4j
    mod = {"ted_notice_id": "M1", "contract_key": OJS, "notice_kind": "modification",
           "notice_type": "can-modif", "modifies_notice_id": OJS,
           "publication_date": "2020-03-01", "authority_id": "auth-1",
           "company_gmr_id": "co-1"}
    sink.handle([_ev("UpsertContract", _award(OJS, OJS), 1),
                 _ev("UpsertContract", mod, 2),
                 _ev("UpsertContract", _award(PUB, PUB, ted_publication_number=PUB), 3)])
    sink.handle([_retire(OJS, PUB, 4)])
    after = _graph(driver)
    assert OJS not in after["notices"]
    assert after["contracts"] == sorted([OJS, PUB])


@needs_docker
def test_a_batch_retires_what_it_upserted_and_replays_the_same(sink, neo4j):
    _, driver = neo4j
    batch = [_ev("UpsertContract", _award(PUB, PUB, ted_publication_number=PUB), 1),
             _ev("UpsertContract", _award(OJS, OJS), 2),
             _retire(OJS, PUB, 3)]
    sink.handle(batch)
    once = _graph(driver)
    sink.handle(batch)  # replay: the upsert makes it again, the retirement takes it away
    assert _graph(driver) == once
    assert once["contracts"] == [PUB]


@needs_docker
def test_a_bare_contract_without_its_notice_goes_too(sink, neo4j):
    """The 2011-2013 backfill events carry no contract_key; replayed, they
    make a :Contract with no :Notice. The retirement still removes it."""
    _, driver = neo4j
    bare = {k: v for k, v in _award(OJS, OJS).items()
            if k not in ("contract_key", "notice_kind", "notice_type")}
    sink.handle([_ev("UpsertContract", bare, 1),
                 _ev("UpsertContract", _award(PUB, PUB, ted_publication_number=PUB), 2)])
    with driver.session() as s:
        shape = s.run("MATCH (c:Contract {ted_notice_id: $nid}) "
                      "RETURN c.contract_key AS key, "
                      "COUNT { (:Notice)-[:NOTICE_OF]->(c) } AS notices",
                      nid=OJS).single()
    assert shape is not None
    assert shape["notices"] == 0  # the shape replay builds
    sink.handle([_retire(OJS, PUB, 3)])
    after = _graph(driver)
    assert after["contracts"] == [PUB]
    assert after["awarded"] == 1
    assert after["awarded_to"] == 1


@needs_docker
def test_a_contract_is_put_together_again_from_the_notice_it_keeps(sink, neo4j):
    """The unpadded copy of a modification was the contract's current notice
    and never stated its suppliers; the padded one names the new supplier."""
    _, driver = neo4j
    mod = {"contract_key": PUB, "notice_kind": "modification", "notice_type": "can-modif",
           "modifies_publication_number": PUB, "publication_date": "2023-02-17",
           "authority_id": "auth-1", "company_gmr_id": "co-2"}
    sink.handle([
        _ev("UpsertContract", _award(
            PUB, PUB, ted_publication_number=PUB, cleaning_rules=[],
            company_gmr_id="co-2"), 1),
        _ev("UpsertContract", {**mod, "ted_notice_id": "92074-2023", "value_eur": 5.0,
                               "company_gmr_id": "co-1"}, 2),
        _ev("UpsertContract", {**mod, "ted_notice_id": "092074-2023", "value_eur": 7.0,
                               "cleaning_rules": []}, 3)])
    seen = ("MATCH (c:Contract {contract_key: $key}) RETURN c.ted_notice_id AS current, "
            "c.current_value AS value, c.notice_count AS notices, c.history_notice_ids AS history, "
            "[(c)-[:AWARDED_TO]->(w) | w.gmr_id] AS winners")
    with driver.session() as s:
        before = s.run(seen, key=PUB).single().data()
    assert before["current"] == "92074-2023"
    assert sorted(before["winners"]) == ["co-1", "co-2"]

    retire = _retire("92074-2023", "092074-2023", 4)
    sink.handle([retire])
    sink.handle([retire])  # again: nothing more to do

    with driver.session() as s:
        after = s.run(seen, key=PUB).single().data()
    assert after == {"current": "092074-2023", "value": 7.0, "notices": 2,
                     "history": [PUB, "092074-2023"], "winners": ["co-2"]}
