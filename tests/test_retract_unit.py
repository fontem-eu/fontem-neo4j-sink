"""RetractRelationship and RetractMintedEntity without a database: the
renderers, the Cypher's guards, and the apply paths on a fake driver
(test_retract.py runs the same against a real Neo4j, with Docker)."""
# pylint: disable=too-few-public-methods
from __future__ import annotations

from neo4j_sink.cypher import RENDERERS
from neo4j_sink.retract import (ENTITY_LABEL, REL_LABEL, entity_cypher,
                                render_retract_minted_entity, render_retract_relationship)

ID = "http://data.fontem.eu/id/"
AMF = "amf-bdif"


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
    assert "-[r:OWNS]->" in calls[0][0]
    assert "WHERE r.source_dataset = row.ds" in calls[0][0]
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
