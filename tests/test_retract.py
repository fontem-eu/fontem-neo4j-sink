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
    assert ("NOT EXISTS { MATCH (n)-[r]-()   WHERE NOT (type(r) = 'SAME_AS' AND "
            "coalesce(r.reviewed, false) = false) }") in cypher
    for prop in ("lei", "vat", "cik", "registered_as"):
        assert f"n.{prop} IS NULL" in cypher
    assert "coalesce(n.source_dataset, row.ds) = row.ds" in cypher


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


class _FakeSession:
    """Answers each retraction query with a canned count; records the calls."""

    def __init__(self, removed):
        self.removed = removed
        self.calls: list[tuple[str, list]] = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def run(self, cypher, rows):
        """One record: how many the query removed."""
        self.calls.append((cypher, rows))
        removed = self.removed

        class _Result:  # pylint: disable=too-few-public-methods
            def single(self):
                """The count."""
                return {"removed": removed}
        return _Result()


class _FakeDriver:  # pylint: disable=too-few-public-methods
    def __init__(self, removed):
        self.session_ = _FakeSession(removed)

    def session(self):
        """The one session."""
        return self.session_


def _locate(iri):
    label, _, key = iri.rsplit("/id/", 1)[-1].partition("/")
    return ("Company|InvestmentFund" if label == "Company" else label), "gmr_id", key


def test_edge_retractions_group_by_shape_and_count_what_went(caplog):
    from neo4j_sink import retract  # pylint: disable=import-outside-toplevel
    writes = [render_retract_relationship({"src_iri": f"{ID}{seg}/{a}", "dst_iri": f"{ID}Company/b",
                                           "predicate": "owns", "source_dataset": AMF})
              for seg, a in (("Company", "x"), ("Company", "y"), ("Person", "p"))]
    driver = _FakeDriver(removed=1)
    with caplog.at_level("INFO"):
        removed = retract.apply_relationship_retractions(driver, writes, _locate,
                                                         lambda p: p.upper())
    calls = driver.session_.calls
    assert removed == 2                      # one per group: Company→Company, Person→Company
    assert len(calls) == 2
    assert calls[0][1] == [{"ak": "x", "bk": "b", "ds": AMF}, {"ak": "y", "bk": "b", "ds": AMF}]
    assert "-[r:OWNS]->" in calls[0][0] and "WHERE r.source_dataset = row.ds" in calls[0][0]
    assert "1 of 3 edges not removed" in caplog.text


def test_entity_retractions_refuse_other_kinds_and_count_what_stays(caplog):
    from neo4j_sink import retract  # pylint: disable=import-outside-toplevel
    writes = [render_retract_minted_entity({"entity_iri": f"{ID}{seg}/{k}", "source_dataset": AMF})
              for seg, k in (("Company", "a"), ("Person", "p"), ("Authority", "auth-1"))]
    driver = _FakeDriver(removed=0)
    with caplog.at_level("INFO"):
        removed = retract.apply_entity_retractions(
            driver, writes, _locate, lambda iri: iri.rsplit("/id/", 1)[-1].split("/")[0])
    assert removed == 0
    assert [rows for _, rows in driver.session_.calls] == [[{"k": "a", "ds": AMF}],
                                                           [{"k": "p", "ds": AMF}]]
    assert "Authority/auth-1 is not a Company or Person; refused" in caplog.text
    assert "2 of 3 entities kept" in caplog.text


def test_the_sink_applies_edges_before_nodes():
    from neo4j_sink import retract  # pylint: disable=import-outside-toplevel
    from neo4j_sink.sink import Neo4jSink  # pylint: disable=import-outside-toplevel
    order: list[str] = []
    sink = Neo4jSink.__new__(Neo4jSink)
    sink._driver = object()  # pylint: disable=protected-access
    writes = [render_retract_minted_entity({"entity_iri": f"{ID}Company/a", "source_dataset": AMF}),
              render_retract_relationship({"src_iri": f"{ID}Company/a", "dst_iri": f"{ID}Company/b",
                                           "predicate": "owns", "source_dataset": AMF})]
    saved = (retract.apply_relationship_retractions, retract.apply_entity_retractions)
    try:
        retract.apply_relationship_retractions = lambda *a: order.append("edges") or 1
        retract.apply_entity_retractions = lambda *a: order.append("nodes") or 1
        sink._apply_retractions(writes)  # pylint: disable=protected-access
    finally:
        retract.apply_relationship_retractions, retract.apply_entity_retractions = saved
    assert order == ["edges", "nodes"]
    assert Neo4jSink._locate(f"{ID}Company/a") == (  # pylint: disable=protected-access
        "Company|InvestmentFund", "gmr_id", "a")


@needs_docker
def test_an_unreviewed_same_as_goes_with_the_node_a_reviewed_one_keeps_it(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(LVMH, "LVMH", 1), _company(JUNK, "Natixis", 2),
                 _company(OTHER, "NATIXIS", 3, lei="KX1WK48MPD4Y2NCUIZ63"),
                 _owns(JUNK, LVMH, 4)])
    with driver.session() as s:
        s.run("MATCH (a:Company {gmr_id: $a}), (b:Company {gmr_id: $b}) "
              "MERGE (a)-[:SAME_AS {method: 'exact_name', confidence: 0.98}]->(b)",
              a=JUNK, b=OTHER)
    sink.handle([_retract_edge(JUNK, LVMH, 5), _retract_node(JUNK, 6)])
    assert _ids(driver) == [LVMH, OTHER]
    with driver.session() as s:
        assert s.run("MATCH ()-[r:SAME_AS]-() RETURN count(r) AS n").single()["n"] == 0

    sink.handle([_company("kept", "Natixis SA", 7)])
    with driver.session() as s:
        s.run("MATCH (a:Company {gmr_id: 'kept'}), (b:Company {gmr_id: $b}) "
              "MERGE (a)-[:SAME_AS {reviewed: true}]->(b)", b=OTHER)
    sink.handle([_retract_node("kept", 8)])
    assert "kept" in _ids(driver)
