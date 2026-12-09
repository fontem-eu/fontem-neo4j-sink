"""RetractRelationship and RetractMintedEntity: a dataset takes back the
edges and nodes it no longer asserts (AMF's misread holder names), and
nothing another dataset holds.

The renderer tests run anywhere; the rest need Docker, like
test_retire_contract_notice.
"""
# pylint: disable=redefined-outer-name,unused-import
from __future__ import annotations

import pytest

from neo4j_sink.cypher import RENDERERS
from neo4j_sink.retract import (ENTITY_LABEL, REL_LABEL, entity_cypher,
                                render_retract_minted_entity, render_retract_relationship)
from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401

ID = "http://data.fontem.eu/id/"
AMF = "amf-bdif"
JUNK, DIOR, LVMH, OTHER = "junk-dior", "dior", "lvmh", "other"
PERSON = "p-arnault"


def _company(gid, name, seq, **extra):
    return _ev("UpsertCompany", {"gmr_id": gid, "name": name, "country": "FRA", **extra}, seq)


def _owns(src, dst, seq, ds=AMF, src_seg="Company"):
    props = {"pct_capital": 42.48} | ({"source_dataset": ds} if ds else {})
    return _ev("UpsertRelationship", {"src_iri": f"{ID}{src_seg}/{src}",
                                      "dst_iri": f"{ID}Company/{dst}",
                                      "predicate": "owns", "properties": props}, seq)


def _retract_edge(src, dst, seq, ds=AMF, src_seg="Company"):
    return _ev("RetractRelationship", {"src_iri": f"{ID}{src_seg}/{src}",
                                       "dst_iri": f"{ID}Company/{dst}", "predicate": "owns",
                                       "source_dataset": ds, "reason": "no_longer_asserted"}, seq)


def _retract_node(gid, seq, ds=AMF, seg="Company"):
    return _ev("RetractMintedEntity", {"entity_iri": f"{ID}{seg}/{gid}", "source_dataset": ds,
                                       "reason": "no_longer_asserted"}, seq)


def test_the_renderers_are_registered():
    assert RENDERERS["RetractRelationship"] is render_retract_relationship
    assert RENDERERS["RetractMintedEntity"] is render_retract_minted_entity
    w = render_retract_relationship({"src_iri": f"{ID}Company/a", "dst_iri": f"{ID}Company/b",
                                     "predicate": "owns", "source_dataset": AMF,
                                     "reason": "no_longer_asserted"})
    assert w.label == REL_LABEL
    assert w.primary_key == {"src_iri": f"{ID}Company/a", "dst_iri": f"{ID}Company/b",
                             "predicate": "owns"}
    assert w.set_props == {"source_dataset": AMF}
    w = render_retract_minted_entity({"entity_iri": f"{ID}Person/p", "source_dataset": AMF,
                                      "reason": "no_longer_asserted"})
    assert w.label == ENTITY_LABEL
    assert w.primary_key == {"entity_iri": f"{ID}Person/p"}


def test_a_node_goes_only_unlinked_and_without_a_hard_identifier():
    cypher = entity_cypher("Company|InvestmentFund", "gmr_id")
    assert "NOT EXISTS { MATCH (n)--() }" in cypher
    for prop in ("lei", "vat", "cik", "registered_as"):
        assert f"n.{prop} IS NULL" in cypher
    assert "coalesce(n.source_dataset, row.ds) = row.ds" in cypher
    assert "DETACH" not in cypher


needs_docker = pytest.mark.skipif(not _docker_available(),
                                  reason="needs a reachable Docker daemon")


def _ids(driver, label="Company") -> list[str]:
    with driver.session() as s:
        return sorted(r["id"] for r in s.run(f"MATCH (n:{label}) RETURN n.gmr_id AS id"))


def _owns_edges(driver) -> list[tuple]:
    with driver.session() as s:
        return sorted((r["a"], r["b"], r["ds"]) for r in s.run(
            "MATCH (a)-[r:OWNS]->(b) RETURN a.gmr_id AS a, b.gmr_id AS b, "
            "r.source_dataset AS ds"))


@needs_docker
def test_a_misread_holder_and_its_stake_go(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(LVMH, "LVMH", 1), _company(JUNK, "Christian Dior2&", 2),
                 _company(DIOR, "CHRISTIAN DIOR", 3, lei="969500M98ZUFQXQN4F72"),
                 _owns(JUNK, LVMH, 4), _owns(DIOR, LVMH, 5)])
    sink.handle([_retract_edge(JUNK, LVMH, 6), _retract_node(JUNK, 7)])
    assert _ids(driver) == [DIOR, LVMH]
    assert _owns_edges(driver) == [(DIOR, LVMH, AMF)]


@needs_docker
def test_a_batch_upserts_then_retracts_as_one_event_at_a_time_would(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(LVMH, "LVMH", 1), _company(JUNK, "Christian Dior2&", 2),
                 _owns(JUNK, LVMH, 3), _retract_edge(JUNK, LVMH, 4), _retract_node(JUNK, 5)])
    assert _ids(driver) == [LVMH]
    assert not _owns_edges(driver)


@needs_docker
def test_another_datasets_edge_stays_and_keeps_its_node(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(LVMH, "LVMH", 1), _company(JUNK, "Christian Dior2&", 2),
                 _owns(JUNK, LVMH, 3, ds="lv_business_register")])
    sink.handle([_retract_edge(JUNK, LVMH, 4), _retract_node(JUNK, 5)])
    assert _ids(driver) == [JUNK, LVMH]
    assert _owns_edges(driver) == [(JUNK, LVMH, "lv_business_register")]


@needs_docker
def test_an_edge_without_a_dataset_stays(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(LVMH, "LVMH", 1), _company(OTHER, "Other SA", 2),
                 _owns(OTHER, LVMH, 3, ds=None)])
    sink.handle([_retract_edge(OTHER, LVMH, 4)])
    assert _owns_edges(driver) == [(OTHER, LVMH, None)]


@needs_docker
def test_a_node_with_a_hard_identifier_or_still_linked_stays(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(LVMH, "LVMH", 1), _company(DIOR, "CHRISTIAN DIOR", 2,
                                                     lei="969500M98ZUFQXQN4F72"),
                 _company(OTHER, "Other SA", 3), _owns(OTHER, LVMH, 4)])
    sink.handle([_retract_node(DIOR, 5), _retract_node(OTHER, 6), _retract_node(LVMH, 7)])
    assert _ids(driver) == [DIOR, LVMH, OTHER]


@needs_docker
def test_a_person_goes_only_for_the_dataset_that_made_it(sink, neo4j):
    _, driver = neo4j
    sink.handle([_ev("UpsertPerson", {"gmr_id": PERSON, "name": "Bernard Arnault",
                                      "source_dataset": "lv_business_register"}, 1)])
    sink.handle([_retract_node(PERSON, 2, seg="Person")])
    assert _ids(driver, "Person") == [PERSON]
    sink.handle([_ev("UpsertPerson", {"gmr_id": "p-junk", "name": "et Madame Jacques Tricot",
                                      "source_dataset": AMF}, 3),
                 _retract_node("p-junk", 4, seg="Person")])
    assert _ids(driver, "Person") == [PERSON]


@needs_docker
def test_other_kinds_of_node_are_refused(sink, neo4j):
    _, driver = neo4j
    sink.handle([_ev("UpsertAuthority", {"authority_id": "auth-1", "name": "Ville de Paris",
                                         "country": "FRA"}, 1)])
    sink.handle([_ev("RetractMintedEntity", {"entity_iri": f"{ID}Authority/auth-1",
                                             "source_dataset": AMF,
                                             "reason": "no_longer_asserted"}, 2)])
    with driver.session() as s:
        assert s.run("MATCH (a:Authority) RETURN count(a) AS n").single()["n"] == 1
