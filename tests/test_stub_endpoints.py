"""Source-stated relationships must never be silently dropped: a missing
endpoint gets a {_stub: true} placeholder MERGEd in the same write, and
the entity's own upsert later clears the flag (#269). SAME_AS is the
deliberate exception — a derived proposal about entities the consolidator
read from this graph, void if an endpoint vanished."""
# pylint: disable=protected-access
from unittest import mock

from neo4j_sink.sink import Neo4jSink
from tests.test_bracket_loss_repro import _contract, _ev, _make_sink_with_mock_driver


def test_extra_relationship_stubs_missing_target():
    """AWARDED_TO's Company target: stub-created when absent, matched via
    the Company|InvestmentFund disjunction when present."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_contract("d-2026", seq=1)])
    q = next(c[0] for c in calls if "[r:AWARDED_TO]" in c[0])
    assert "OPTIONAL MATCH (t0:Company|InvestmentFund" in q
    assert "MERGE (ts:Company" in q
    assert "SET ts._stub = true" in q
    # the edge still MATCHes the disjunction (never a bare :Company)
    assert "MATCH (t:Company|InvestmentFund" in q


def test_node_merge_cyphers_clear_stub():
    """Every node-upsert path clears the placeholder flag, so a stub
    becomes a real entity the moment its own event arrives."""
    for cy in (Neo4jSink._IFUND_MERGE_CYPHER,
               Neo4jSink._COMPANY_REFRESH_FUND_CYPHER,
               Neo4jSink._COMPANY_MERGE_NON_FUND_CYPHER,
               Neo4jSink._COMPANY_REVERT_CYPHER):
        assert "REMOVE" in cy, cy[:60]
        assert "._stub" in cy, cy[:60]


def test_typed_relationship_stubs_both_endpoints():
    """UpsertRelationship: neither endpoint is the event's own node, so
    both sides get the stub treatment."""
    sink, calls = _make_sink_with_mock_driver()
    w = mock.MagicMock()
    w.label = "_Relationship"
    w.primary_key = {
        "src_iri": "http://data.fontem.eu/id/Company/g-parent",
        "dst_iri": "http://data.fontem.eu/id/Company/g-child",
        "predicate": "parentOf",
    }
    w.set_props = {"source": "gleif-rr"}
    sink._flush_typed_relationships([w])  # pylint: disable=protected-access
    q = next(c[0] for c in calls if "PARENT_OF" in c[0])
    assert q.count("SET as._stub = true") == 1
    assert q.count("SET bs._stub = true") == 1


def test_not_same_as_stays_match_only():
    """Corrections are never stubbed — they are statements about
    entities already in the graph, not source facts that must survive
    ingest-order timing.

    (The old SAME_AS equivalents are gone with the edge type: identity
    lives in Virtuoso and this sink writes no equivalences.)
    """
    sink, calls = _make_sink_with_mock_driver()
    w = mock.MagicMock()
    w.label = "_NotSameAs"
    w.primary_key = {
        "a_iri": "http://data.fontem.eu/id/Company/g-a",
        "b_iri": "http://data.fontem.eu/id/Company/g-b",
    }
    w.set_props = {"reason": "different registration numbers"}
    sink._apply_not_same_as(w)  # pylint: disable=protected-access
    q = next(c[0] for c in calls if "NOT_SAME_AS" in c[0])
    assert "_stub" not in q


def test_not_same_as_self_reference_is_skipped():
    sink, calls = _make_sink_with_mock_driver()
    w = mock.MagicMock()
    w.label = "_NotSameAs"
    w.primary_key = {
        "a_iri": "http://data.fontem.eu/id/Company/same",
        "b_iri": "http://data.fontem.eu/id/Company/same",
    }
    w.set_props = {"reason": "x"}
    sink._apply_not_same_as(w)  # pylint: disable=protected-access
    assert not [c for c in calls if "NOT_SAME_AS" in c[0]]


def test_trade_flows_batch_into_one_node_and_three_edge_writes():
    """A batch of trade years is one UNWIND for the nodes and one per edge
    type, each edge MATCHing its :Country / :HsCode target on the indexed
    `code` — the shape a 15-million-event backfill depends on."""
    sink, calls = _make_sink_with_mock_driver()
    years = [_ev("UpsertTradeFlow", {
        "reporter": "SVK", "partner": "RUS", "product": "2709",
        "flow": "import", "year": year,
        "value_eur": 1.0, "quantity_kg": 1,
        "monthly_value_eur": [1.0] + [0.0] * 11,
        "monthly_quantity_kg": [1] + [0] * 11,
    }, seq=year) for year in (2024, 2025, 2026)]
    sink.handle(years)
    assert len(calls) == 4, [q for q, _ in calls]
    node_q, node_params = next(c for c in calls if "MERGE (n:TradeFlow" in c[0])
    assert [r["flow_id"] for r in node_params["rows"]] == [
        "SVK-RUS-2709-import-2024", "SVK-RUS-2709-import-2025",
        "SVK-RUS-2709-import-2026"]
    assert "{ flow_id: row.flow_id }" in node_q
    for rel, target in (("REPORTED_BY", "Country"), ("WITH_PARTNER", "Country"),
                        ("OF_PRODUCT", "HsCode")):
        q = next(c[0] for c in calls if f"[r:{rel}]" in c[0])
        assert f"MATCH (t:{target} {{ code: row.tgt_key }})" in q, q


def test_trade_totals_batch_into_one_node_and_two_edge_writes():
    """Totals take the flows' path without the product edge: one UNWIND
    for the nodes, one per country edge, targets MATCHed on `code`."""
    sink, calls = _make_sink_with_mock_driver()
    years = [_ev("UpsertTradeTotal", {
        "reporter": "DEU", "partner": "RUS", "flow": "export", "year": year,
        "value_eur": 1.0, "quantity_kg": 1,
        "monthly_value_eur": [1.0] + [0.0] * 11,
        "monthly_quantity_kg": [1] + [0] * 11,
    }, seq=year) for year in (2013, 2014)]
    sink.handle(years)
    assert len(calls) == 3, [q for q, _ in calls]
    node_q, node_params = next(c for c in calls if "MERGE (n:TradeTotal" in c[0])
    assert [r["total_id"] for r in node_params["rows"]] == [
        "DEU-RUS-export-2013", "DEU-RUS-export-2014"]
    assert "{ total_id: row.total_id }" in node_q
    for rel in ("REPORTED_BY", "WITH_PARTNER"):
        q = next(c[0] for c in calls if f"[r:{rel}]" in c[0])
        assert "MATCH (s:TradeTotal { total_id: row.total_id })" in q, q
        assert "MATCH (t:Country { code: row.tgt_key })" in q, q


def test_a_conflict_batches_into_its_node_and_one_write_per_role():
    """Each role is its own edge type, so a conflict with a primary and
    a supporting government writes the node and two edge groups, the
    targets MATCHed on Country.code."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_ev("UpsertArmedConflict", {
        "conflict_id": 13243, "location": "Russia (Soviet Union), Ukraine",
        "side_a": "Government of Russia (Soviet Union)",
        "side_b": "Government of Ukraine", "incompatibility": 3,
        "years": [2024], "intensity_levels": [2], "conflict_types": [2],
        "episodes": [{"start_date": "2022-02-24", "start_precision": 1}],
        "participants": [
            {"country": "RUS", "side": "A", "primary": True,
             "name": "Government of Russia (Soviet Union)", "years": [2024]},
            {"country": "PRK", "side": "A", "primary": False,
             "name": "Government of North Korea", "years": [2024]},
        ],
        "version": "26.1",
    }, seq=1)])
    node_q, node_params = next(c for c in calls if "MERGE (n:ArmedConflict" in c[0])
    assert "{ conflict_id: row.conflict_id }" in node_q
    assert node_params["rows"][0]["conflict_id"] == 13243
    for rel in ("ON_SIDE_A", "SUPPORTS_SIDE_A"):
        q = next(c[0] for c in calls if f"[r:{rel}]" in c[0])
        assert "MATCH (s:ArmedConflict { conflict_id: row.conflict_id })" in q, q
        assert "MATCH (t:Country { code: row.tgt_key })" in q, q
