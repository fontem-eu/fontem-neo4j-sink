"""Native Contract/Notice model (the shape project_contracts built in batch).

A new-model UpsertContract (contract_key + real notice fields) renders as
one :Notice node, one :Contract entity keyed by contract_key, a NOTICE_OF
edge, and AWARDED / AWARDED_TO / BID_ON edges attached to the entity.
Old-shape events (no contract_key) and collapse_modifications rollup
partials keep the legacy notice-grain render byte-for-byte — the event log
is append-only and replayable from seq 0."""
# pylint: disable=protected-access
from neo4j_sink import chain as chain_mod
from neo4j_sink.cypher import render_upsert_contract
from neo4j_sink.sink import Neo4jSink
from neo4j_sink.chain import CHAIN_ROLLUP_CYPHER
from tests.test_bracket_loss_repro import _ev, _make_sink_with_mock_driver


def _new_model_payload(**extra):
    payload = {
        "ted_notice_id": "uuid-award-1",
        "contract_key": "proc:P-77",
        "notice_kind": "award",
        "title": "Bridge works",
        "publication_date": "2026-03-01",
        "value_eur": 1000.0,
        "cpv": "45000000",
        "country": "PRT",
        "tenders_received": 3,
        "procedure_type": "open",
        "authority_id": "auth-1",
        "company_gmr_id": "co-1",
        "match_tier": "lei",
        "match_confidence": 1.0,
        "match_layer": 2,
    }
    payload.update(extra)
    return payload


def _contract_event(payload, seq=1):
    return _ev("UpsertContract", payload, seq)


# ── renderer split ────────────────────────────────────────────────


def test_new_shape_renders_notice_and_contract_entity():
    notice, contract, _chain = render_upsert_contract(_new_model_payload())
    assert notice.label == "Notice"
    assert notice.primary_key == {"ted_notice_id": "uuid-award-1"}
    assert notice.set_props["notice_kind"] == "award"
    assert notice.set_props["contract_key"] == "proc:P-77"
    assert notice.set_props["value_eur"] == 1000.0
    # per-notice provenance keeps the raw fields + red flags
    assert notice.set_props["tenders_received"] == 3

    assert contract.label == "Contract"
    assert contract.primary_key == {"contract_key": "proc:P-77"}
    assert contract.guard_prop == "canonical_publication_date"
    assert contract.set_props["canonical_publication_date"] == "2026-03-01"
    assert contract.set_props["current_value"] == 1000.0
    assert contract.set_props["value_eur"] == 1000.0
    assert contract.set_props["ted_notice_id"] == "uuid-award-1"
    assert contract.always_props == {"is_current": True,
                                     "award_value": 1000.0}


def test_notice_of_edge_targets_contract_entity_iri():
    notice, _, _ = render_upsert_contract(_new_model_payload())
    rels = notice.extra_relationships or []
    assert rels == [(
        "NOTICE_OF",
        "http://data.fontem.eu/id/ContractEntity/proc:P-77",
        {"_direction": "from_source"},
    )]


def test_awarded_edges_attach_to_contract_entity_not_notice():
    notice, contract, _chain = render_upsert_contract(_new_model_payload())
    notice_types = {r[0] for r in (notice.extra_relationships or [])}
    assert notice_types == {"NOTICE_OF"}
    rels = {r[0]: r for r in (contract.extra_relationships or [])}
    assert rels["AWARDED"][1].endswith("/Authority/auth-1")
    assert rels["AWARDED"][2] == {"_direction": "from_target"}
    assert rels["AWARDED_TO"][1].endswith("/Company/co-1")
    assert rels["AWARDED_TO"][2]["match_tier"] == "lei"


def test_modification_notice_kind_derived_from_notice_type():
    """Events without producer-stamped notice_kind derive it the way
    project_contracts' relabel phase did (can-modif => modification)."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        notice_kind=None, notice_type="can-modif", value_eur=1200.0,
    ))
    assert notice.set_props["notice_kind"] == "modification"
    # a modification must NOT stamp award_value, and notice_type stays
    # per-notice (the entity's is nulled by the model)
    assert contract.always_props == {"is_current": True}
    assert "notice_type" not in contract.set_props
    assert notice.set_props["notice_type"] == "can-modif"


def test_red_flags_land_on_contract_entity_too():
    """contract_red_flags is recomputed per notice; the flags must reach
    the display entity, not just the Notice."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        tenders_received=1, procedure_type="neg-wo-call",
        award_criterion_type="price",
    ))
    for w in (notice, contract):
        assert w.set_props["is_single_bidder"] is True
        assert w.set_props["integrity_red_flags"] >= 3


# ── parties[] fan-out ─────────────────────────────────────────────


def test_parties_winner_gets_awarded_to_with_props():
    _, contract, _ = render_upsert_contract(_new_model_payload(parties=[{
        "company_gmr_id": "co-1", "name": "Acme", "role": "winner",
        "rank": 1, "is_consortium_member": False,
        "match_tier": "lei", "match_confidence": 1.0, "match_layer": 2,
    }]))
    awarded_to = [r for r in contract.extra_relationships
                  if r[0] == "AWARDED_TO"]
    # legacy company_gmr_id edge + parties winner edge: same rel type,
    # same endpoints — the sink MERGE coalesces them onto one edge.
    assert len(awarded_to) == 2
    targets = {r[1] for r in awarded_to}
    assert targets == {"http://data.fontem.eu/id/Company/co-1"}
    party_edge = awarded_to[1][2]
    assert party_edge["_direction"] == "from_source"
    assert party_edge["rank"] == 1
    assert party_edge["is_consortium_member"] is False
    assert party_edge["match_tier"] == "lei"


def test_parties_named_tenderer_gets_bid_on_company_to_contract():
    """BID_ON is a named losing bidder — Company->Contract."""
    _, contract, _ = render_upsert_contract(_new_model_payload(parties=[{
        "company_gmr_id": "co-9", "name": "Loser Ltd",
        "role": "named_tenderer", "match_tier": "name_country",
        "match_confidence": 0.95, "match_layer": 2,
    }]))
    bid_on = [r for r in contract.extra_relationships if r[0] == "BID_ON"]
    assert len(bid_on) == 1
    _, target, props = bid_on[0]
    assert target == "http://data.fontem.eu/id/Company/co-9"
    assert props["_direction"] == "from_target"   # Company -> Contract
    assert props["match_tier"] == "name_country"


def test_consortium_members_carry_shared_party_props_no_summing():
    """Consortium members share one undivided value: the sink carries
    is_consortium_member / tendering_party_id verbatim on each edge and
    performs no value arithmetic."""
    _, contract, _ = render_upsert_contract(_new_model_payload(
        company_gmr_id=None,
        parties=[
            {"company_gmr_id": "co-a", "name": "A", "role": "winner",
             "is_consortium_member": True, "tendering_party_id": "TPA-1"},
            {"company_gmr_id": "co-b", "name": "B", "role": "winner",
             "is_consortium_member": True, "tendering_party_id": "TPA-1"},
        ]))
    awarded_to = [r for r in contract.extra_relationships
                  if r[0] == "AWARDED_TO"]
    assert len(awarded_to) == 2
    for _, _, props in awarded_to:
        assert props["is_consortium_member"] is True
        assert props["tendering_party_id"] == "TPA-1"
    # the shared value stays on the entity, once
    assert contract.set_props["value_eur"] == 1000.0


# ── backward compat: old shapes render exactly as before ──────────


def test_old_shape_event_renders_legacy_cypher_byte_identical():
    """No contract_key => the exact node MERGE + edge Cypher the sink
    has always produced for notice-grain :Contract events."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_contract_event({
        "ted_notice_id": "2019-OJS100-1", "title": "Old",
        "publication_date": "2019-06-01", "value_eur": 5.0,
        "authority_id": "auth-1", "company_gmr_id": "co-1",
    })])
    node = [c for c in calls if "MERGE (n:" in c[0]]
    assert len(node) == 1
    assert node[0][0] == (
        "UNWIND $rows AS row "
        "MERGE (n:Contract { ted_notice_id: row.ted_notice_id }) "
        "SET n += row.props REMOVE n._stub"
    )
    assert node[0][1]["rows"][0]["props"]["value_eur"] == 5.0
    awarded_to = next(c for c in calls if "[r:AWARDED_TO]" in c[0])
    assert awarded_to[0] == (
        "UNWIND $rows AS row "
        "MATCH (s:Contract { ted_notice_id: row.ted_notice_id }) "
        "OPTIONAL MATCH (t0:Company|InvestmentFund "
        "{ gmr_id: row.tgt_key }) "
        "FOREACH (_ IN CASE WHEN t0 IS NULL THEN [1] ELSE [] END | "
        "MERGE (ts:Company { gmr_id: row.tgt_key }) "
        "SET ts._stub = true) "
        "WITH s, row "
        "MATCH (t:Company|InvestmentFund { gmr_id: row.tgt_key }) "
        "MERGE (s)-[r:AWARDED_TO]->(t) "
        "SET r += row.props"
    )


def test_chain_rollup_does_not_resurrect_a_quarantined_value():
    """The rollup picks the newest notice that still HAS a value. A
    quarantined notice has none by design, so without a guard the rollup
    reaches past it to an older notice and writes that figure back onto
    the entity, undoing the quarantine clear.

    That was the whole of values.quarantined_carries_no_value — 860 prod
    violations on 2026-09-23, each a contract whose chain still held an
    older notice with a number (traced on contract_key
    56911733-ea51-474a-aaab-f9f6f65d1d0b: two 2026-09-13 notices at EUR
    1.67bn and 570m, then a 2026-09-23 notice quarantined as
    ambiguous_scale_x100_or_x1000; the entity kept 570m)."""
    c = CHAIN_ROLLUP_CYPHER
    assert "coalesce(latest.value_quarantined, false) AS quarantined" in c
    # every monetary prop the rollup writes has to honour the guard
    for prop in ("e.current_value", "e.value_eur", "e.value_original",
                 "e.value_currency"):
        i = c.index(prop + " =")
        assert "quarantined THEN null" in c[i:i + 120], prop
    # ... and the marker itself follows the canonical notice, so an
    # entity cannot end up quarantined by an old notice while a newer
    # healthy one supplies the value (214 of the 862 violations).
    assert "e.value_quarantined = CASE WHEN quarantined THEN true ELSE null END" in c
    i = c.index("e.value_quarantine_reason =")
    assert "ELSE null END" in c[i:i + 120]


def test_rollup_partial_restates_current_value_on_the_entity():
    """A collapse_modifications rollup that carries contract_key restates
    current_value on the canonical :Contract entity (keyed by
    contract_key), never a ted_notice_id-grain :Contract. It must not set
    contract_key as a property (that is the primary key of a SECOND node),
    which would trip contract_contract_key_unique, nor mint a :Notice."""
    w = render_upsert_contract({
        "ted_notice_id": "uuid-n1",
        "contract_key": "proc:P-1",
        "current_value": 42.0,
        "is_current": False,
    })
    assert not isinstance(w, list)
    assert w.label == "Contract"
    assert w.primary_key == {"contract_key": "proc:P-1"}
    assert w.set_props == {"current_value": 42.0}
    # is_current is a per-notice flag; the single entity is inherently
    # current, so the rollup never restates it.
    assert "is_current" not in w.set_props
    # contract_key rides in the primary_key, never smuggled as a prop
    # onto a ted_notice_id node.
    assert "ted_notice_id" not in w.primary_key
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_contract_event({
        "ted_notice_id": "uuid-n1", "contract_key": "proc:P-1",
        "current_value": 42.0, "is_current": False,
    })])
    assert not any(":Notice" in q for q, _ in calls), calls
    # the MERGE keys on contract_key, not ted_notice_id
    assert any("contract_key: row.contract_key" in q for q, _ in calls), calls


def test_modification_rollup_keys_on_contract_not_notice():
    """Regression for the neo4j DLQ contract_key collision: a
    collapse_modifications rollup for a modification notice carries a
    ted_notice_id (the modification) DIFFERENT from its contract_key (the
    canonical contract). The old render MERGEd (:Contract {ted_notice_id})
    and SET contract_key = <canonical>, minting a second node that claims
    a contract_key already owned by the canonical entity —
    ConstraintValidationFailed. The write must key on contract_key so it
    lands on the one canonical node."""
    w = render_upsert_contract({
        "ted_notice_id": "modif-notice-n2",
        "contract_key": "proc:P-canonical",
        "current_value": 1242270.42,
        "is_current": False,
    })
    assert w.primary_key == {"contract_key": "proc:P-canonical"}
    assert "ted_notice_id" not in w.set_props
    assert "contract_key" not in w.set_props


def test_keyless_modification_renders_notice_not_contract():
    """A can-modif event that arrives without a native contract_key
    (pre-model legacy events, and value/scale-correction re-emits of an
    old payload) must render as a :Notice, never :Contract — otherwise it
    regresses onto the :Contract label and value aggregates double-count
    the restatement (grain.no_contract_is_a_modification)."""
    w = render_upsert_contract({
        "ted_notice_id": "uuid-mod-legacy",
        "title": "Modification of the bridge works",
        "publication_date": "2024-02-01",
        "value_eur": 2200.0,
        "notice_type": "can-modif",
        "authority_id": "auth-1",
        "company_gmr_id": "co-1",
    })
    assert not isinstance(w, list)
    assert w.label == "Notice"
    assert w.primary_key == {"ted_notice_id": "uuid-mod-legacy"}
    assert w.set_props["notice_kind"] == "modification"
    # aggregatable award edges must NOT ride on a notice
    assert w.extra_relationships is None
    # a bare legacy modification has no contract_key -> no NOTICE_OF, but
    # crucially it is not a :Contract
    assert "contract_key" not in w.set_props


def test_keyed_modification_native_path_never_labels_contract_modif():
    """A modification carrying a real contract_key + notice fields takes
    the native path: a :Notice keeps notice_type='can-modif', the entity
    is updated via the high-water guard, and the :Contract entity never
    carries notice_type — so it can never be a :Contract{can-modif}."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        ted_notice_id="uuid-mod-2", notice_kind="modification",
        notice_type="can-modif", publication_date="2026-06-01",
        value_eur=3300.0,
    ))
    assert notice.label == "Notice"
    assert notice.set_props["notice_kind"] == "modification"
    assert contract.label == "Contract"
    assert "notice_type" not in contract.set_props


def test_keyless_modification_never_hits_contract_label_at_sink():
    """End-to-end through the sink: a keyless can-modif produces a
    :Notice MERGE and no :Contract MERGE at all."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_contract_event({
        "ted_notice_id": "uuid-mod-3", "title": "Mod",
        "publication_date": "2024-04-01", "value_eur": 10.0,
        "notice_type": "can-modif", "authority_id": "auth-1",
        "company_gmr_id": "co-1",
    })])
    assert any("MERGE (n:Notice" in q for q, _ in calls), calls
    assert not any("MERGE (n:Contract" in q for q, _ in calls), calls


def test_keyless_award_still_renders_contract_notice_grain():
    """The fix is scoped to modifications: a keyless *award* keeps the
    frozen legacy notice-grain :Contract render."""
    w = render_upsert_contract({
        "ted_notice_id": "2019-OJS100-1", "title": "Old award",
        "publication_date": "2019-06-01", "value_eur": 5.0,
        "authority_id": "auth-1", "company_gmr_id": "co-1",
    })
    assert w.label == "Contract"
    assert w.primary_key == {"ted_notice_id": "2019-OJS100-1"}


def test_legacy_modifies_iri_resolution_unchanged():
    """link_ted_modifications events reference notices as
    id/Contract/<ted_notice_id>; that segment must keep resolving to
    :Contract{ted_notice_id} forever. The entity uses the dedicated
    ContractEntity segment (label :Contract, key contract_key)."""
    assert Neo4jSink._key_field("Contract") == "ted_notice_id"
    assert Neo4jSink._key_field("ContractEntity") == "contract_key"
    assert Neo4jSink._key_field("Notice") == "ted_notice_id"
    assert Neo4jSink._match_label("ContractEntity") == "Contract"


# ── sink write shapes for the new model ───────────────────────────


def test_new_model_contract_write_uses_high_water_guard():
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_contract_event(_new_model_payload())])
    contract = next(c for c in calls
                    if "MERGE (n:Contract { contract_key: row.contract_key })"
                    in c[0])
    assert contract[0] == (
        "UNWIND $rows AS row "
        "MERGE (n:Contract { contract_key: row.contract_key }) "
        "SET n += row.always "
        "FOREACH (_ IN CASE WHEN "
        "coalesce(row.props.canonical_publication_date, '') >= "
        "coalesce(n.canonical_publication_date, '') THEN [1] ELSE [] END | "
        "SET n += row.props) "
        "REMOVE n._stub"
    )
    row = contract[1]["rows"][0]
    assert row["contract_key"] == "proc:P-77"
    assert row["props"]["canonical_publication_date"] == "2026-03-01"
    assert row["always"] == {"is_current": True, "award_value": 1000.0}


def test_notice_of_edge_increments_notice_count_on_create_only():
    """notice_count is an ON CREATE side-effect of the NOTICE_OF MERGE:
    a replayed batch (offset commit is not transactional with the
    write) re-MERGEs the existing edge and must not inflate it."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_contract_event(_new_model_payload())])
    notice_of = next(c for c in calls if "[r:NOTICE_OF]" in c[0])
    assert ("MERGE (s)-[r:NOTICE_OF]->(t) "
            "ON CREATE SET t.notice_count = "
            "coalesce(t.notice_count, 0) + 1 " in notice_of[0])
    # the stub for a missing entity is minted under the real :Contract
    # label with the contract_key field
    assert ("MERGE (ts:Contract { contract_key: row.tgt_key }) "
            "SET ts._stub = true" in notice_of[0])
    # notice_count never rides in node props (it would replay-inflate)
    contract = next(c for c in calls
                    if "MERGE (n:Contract { contract_key" in c[0])
    for row in contract[1]["rows"]:
        assert "notice_count" not in row["props"]
        assert "notice_count" not in row["always"]


def test_same_batch_notices_stay_separate_guarded_rows_in_seq_order():
    """Two notices of one contract in one batch must NOT dict-collapse:
    each stays its own UNWIND row (in seq order) so the in-Cypher guard
    decides which one's display fields stick — an award followed by a
    later-published modification converges on the modification, and a
    late-delivered older notice cannot regress current_value."""
    sink, calls = _make_sink_with_mock_driver()
    award = _new_model_payload()
    mod = _new_model_payload(
        ted_notice_id="uuid-mod-1", notice_kind="modification",
        publication_date="2026-05-01", value_eur=1500.0,
        notice_type="can-modif",
    )
    # deliver out of pub-date order: the guard, not arrival order,
    # must decide (the earlier award may not regress the restated value)
    sink.handle([_contract_event(mod, seq=1), _contract_event(award, seq=2)])
    contract = next(c for c in calls
                    if "MERGE (n:Contract { contract_key" in c[0])
    rows = contract[1]["rows"]
    assert len(rows) == 2
    assert rows[0]["props"]["current_value"] == 1500.0
    assert rows[0]["props"]["canonical_publication_date"] == "2026-05-01"
    assert rows[1]["props"]["canonical_publication_date"] == "2026-03-01"
    # both Notice nodes still merge independently
    notice = next(c for c in calls if "MERGE (n:Notice" in c[0])
    assert len(notice[1]["rows"]) == 2


def test_replay_of_identical_batch_produces_identical_writes():
    """Delivering the same batch twice yields exactly the same Cypher +
    rows: MERGE-idempotent nodes/edges, guard re-passes with equal
    dates (>=) restating identical props, notice_count guarded by the
    edge ON CREATE. Converged state, no drift."""
    sink1, calls1 = _make_sink_with_mock_driver()
    sink2, calls2 = _make_sink_with_mock_driver()
    batch = [_contract_event(_new_model_payload())]
    sink1.handle(batch)
    sink2.handle(batch)
    sink2.handle(batch)          # the replay
    assert calls2[:len(calls1)] == calls1
    assert calls2[len(calls1):] == calls1


def test_quarantined_new_model_notice_clears_entity_values_guarded():
    """A quarantined canonical notice strips the entity's monetary
    fields via guarded nulls (SET += removes null-valued keys) — a
    stale quarantined notice behind the high-water mark cannot."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        value_eur=1.8e14, estimated_value_eur=2.0e14,
        value_quarantined=True,
        value_quarantine_reason="implausible_magnitude",
    ))
    assert "value_eur" in (notice.clear_props or [])
    assert contract.clear_props is None          # folded into guarded nulls
    assert contract.set_props["value_eur"] is None
    assert contract.set_props["current_value"] is None
    assert contract.set_props["estimated_value_eur"] is None
    assert "award_value" not in contract.always_props


def test_healthy_reemit_clears_stale_marker_on_entity_and_notice():
    """A re-scored healthy canonical notice strips the stale
    value_quarantined / reason on BOTH the :Notice (clear_props REMOVE)
    and the :Contract entity (guarded null) while keeping the value —
    the fix for values.quarantined_carries_no_value on a contract whose
    latest emit is healthy but was quarantined by an earlier backfill."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        value_eur=367977.2, value_quality_flag="ok",
    ))
    assert notice.set_props["value_eur"] == 367977.2
    assert "value_quarantined" in (notice.clear_props or [])
    assert "value_quarantine_reason" in (notice.clear_props or [])
    # entity clears via guarded nulls (SET += removes null-valued keys)
    assert contract.clear_props is None
    assert contract.set_props["value_quarantined"] is None
    assert contract.set_props["value_quarantine_reason"] is None
    assert contract.set_props["value_eur"] == 367977.2   # value survives
    assert contract.set_props["current_value"] == 367977.2


def test_no_awarded_value_clears_negative_on_entity_guarded():
    """no_awarded_value on the canonical notice must clear a prior
    (sign-flipped, negative) award value off the entity via guarded
    nulls — values.contract_value_nonneg."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        value_eur=None, value_original=None,
        value_quality_flag="no_awarded_value",
    ))
    assert "value_eur" in (notice.clear_props or [])
    assert contract.clear_props is None
    assert contract.set_props["value_eur"] is None
    assert contract.set_props["current_value"] is None


def test_nonpositive_tenders_cleared_on_entity_and_notice():
    """A 0 bidder count is dropped from both writes and REMOVEd from the
    node — values.contract_bidder_count_positive."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        tenders_received=0, value_quality_flag="ok",
    ))
    assert "tenders_received" not in notice.set_props
    assert "tenders_received" in (notice.clear_props or [])
    # entity clears via a guarded null (present as None; SET += removes it)
    assert contract.set_props["tenders_received"] is None


def test_a_withheld_bidder_count_clears_the_stored_one():
    """The cleaning stage withheld the count (148462-2026 published
    2,416,436): the emit carries cleaning_rules and the raw figure but no
    tenders_received, and the value an older emit stored must go from
    both the :Notice and the entity, or the re-emit fixes nothing."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        value_quality_flag="ok", tenders_received=None,
        tenders_received_raw=2416436,
        cleaning_rules=["generic.bidder_count_impossible"],
    ))
    assert "tenders_received" in (notice.clear_props or [])
    assert notice.set_props["tenders_received_raw"] == 2416436
    assert contract.set_props["tenders_received"] is None
    # The published figure is what ONE notice printed: notice-only.
    assert "tenders_received_raw" not in contract.set_props


def test_a_cleaned_emit_that_publishes_no_count_clears_a_stale_one():
    """An empty cleaning_rules still marks a cleaned reading."""
    notice, _contract, _chain = render_upsert_contract(_new_model_payload(
        value_quality_flag="ok", tenders_received=None, cleaning_rules=[],
    ))
    assert "tenders_received" in (notice.clear_props or [])


def test_an_emit_from_before_the_cleaning_stage_clears_no_count():
    """No cleaning_rules: not a statement about the count (a replay of an
    old event, a rollup partial)."""
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        value_quality_flag="ok", tenders_received=None,
    ))
    assert "tenders_received" not in (notice.clear_props or [])
    assert "tenders_received" not in contract.set_props


def test_a_cleaned_count_is_kept():
    notice, contract, _chain = render_upsert_contract(_new_model_payload(
        value_quality_flag="ok", tenders_received=3, tenders_received_raw=325350,
        cleaning_rules=["generic.bidder_count_impossible"],
    ))
    assert notice.set_props["tenders_received"] == 3
    assert "tenders_received" not in (notice.clear_props or [])
    assert contract.set_props["tenders_received"] == 3


# ── stub lifecycle ────────────────────────────────────────────────


def test_unwind_merge_clears_stub_on_real_arrival():
    """A Contract minted as a {_stub: true} placeholder by a NOTICE_OF
    edge must lose the flag when its real write arrives — on both the
    guarded (Contract entity) and generic (legacy/Notice) UNWIND paths,
    which historically never cleared it."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_contract_event(_new_model_payload())])
    node_calls = [q for q, _ in calls if "MERGE (n:" in q]
    assert node_calls
    assert all("REMOVE n._stub" in q for q in node_calls)


def test_explicit_null_current_value_falls_back_to_value_eur():
    """Producers may serialise current_value: null on a full emit; the
    entity's collapsed figure then falls back to the notice value."""
    _, contract, _ = render_upsert_contract(_new_model_payload(
        current_value=None,
    ))
    assert contract.set_props["current_value"] == 1000.0
    assert contract.set_props["value_eur"] == 1000.0


# ── contract chain (native linking + adoption) ─────────────────────


def test_native_emit_carries_a_chain_write_keyed_by_the_notice():
    _, _, chain = render_upsert_contract(_new_model_payload(
        notice_kind="modification", notice_type="can-modif",
        notice_version="02",
        modifies_publication_number="549184-2020",
    ))
    assert chain.label == "_ContractChain"
    assert chain.primary_key == {"ted_notice_id": "uuid-award-1"}
    # the back-link is read off the version-guarded :Notice, not this emit
    assert chain.set_props == {}


def test_identity_stamps_stay_on_the_notice_not_the_entity():
    notice, contract, _ = render_upsert_contract(_new_model_payload(
        notice_version="02", modifies_notice_id="uuid-prev",
        legacy_procedure_id="EKR001152382021",
    ))
    assert notice.set_props["notice_version"] == "02"
    assert notice.set_props["modifies_notice_id"] == "uuid-prev"
    assert notice.set_props["legacy_procedure_id"] == "EKR001152382021"
    assert "notice_version" not in contract.set_props
    assert "modifies_notice_id" not in contract.set_props
    # the authority's file reference is queryable on the entity too
    assert contract.set_props["legacy_procedure_id"] == "EKR001152382021"


def test_chain_step_runs_after_notice_of_and_before_typed_relationships():
    """Link → adopt → roll up, once per batch, after the NOTICE_OF edges
    exist (the adopt step walks them) and before UpsertRelationship
    writes (a legacy MODIFIES event must see the final entity)."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([
        _contract_event(_new_model_payload()),
        _contract_event(_new_model_payload(
            ted_notice_id="uuid-mod-1", notice_kind="modification",
            modifies_notice_id="uuid-award-1", publication_date="2026-04-01",
        ), seq=2),
    ])
    queries = [q for q, _ in calls]
    notice_of = next(i for i, q in enumerate(queries) if "[r:NOTICE_OF]" in q)
    # the link step opens by gathering each candidate link's facts; what it
    # then writes depends on the verdicts (none here: the mock graph is empty)
    link = queries.index(chain_mod.CHAIN_CANDIDATES_CYPHER)
    adopt = next(i for i, q in enumerate(queries) if "apoc.refactor.mergeNodes" in q)
    rollup = next(i for i, q in enumerate(queries) if "SET e.award_ingested" in q)
    assert notice_of < link < adopt < rollup
    # one UNWIND per step for the whole batch, rows in seq order
    rows = calls[link][1]["rows"]
    assert rows == [{"nid": "uuid-award-1"}, {"nid": "uuid-mod-1"}]
    # adopt runs once per notice (a merge deletes a node a later UNWIND
    # row may already hold); link and roll-up once per batch
    adopts = [c for c in calls if "apoc.refactor.mergeNodes" in c[0]]
    assert [c[1]["nid"] for c in adopts] == ["uuid-award-1", "uuid-mod-1"]
    assert calls[rollup][1]["rows"] == rows
    # the chain write never becomes a node MERGE
    assert not any("_ContractChain" in q for q in queries)


def test_chain_cypher_resolves_back_links_by_indexed_seeks_not_or():
    """Both back-link forms are separate OPTIONAL MATCHes on their own
    indexed property; an OR across two properties would label-scan
    every :Notice (see the Neo4j OR-disjunction note)."""
    link = chain_mod.CHAIN_CANDIDATES_CYPHER
    assert ("OPTIONAL MATCH (p1:Notice { ted_notice_id: n.modifies_notice_id })"
            in link)
    assert ("OPTIONAL MATCH (p2:Notice) WHERE p2.ted_publication_number IN "
            "[ltrim(n.modifies_publication_number, '0')" in link)
    assert " OR " not in link
    # resolving a back-link writes nothing: only judged links are merged
    assert "MERGE" not in link
    assert "SET" not in link
    assert chain_mod.CHAIN_LINK_CYPHER.startswith("UNWIND $links AS l ")
    adopt = chain_mod.CHAIN_ADOPT_CYPHER
    # the root's entity is the one under its currently stamped key
    assert ("MATCH (root)-[:NOTICE_OF]->(e:Contract "
            "{ contract_key: root.contract_key })" in adopt)
    assert "{properties: 'discard', mergeRels: true}" in adopt
    # never fold in an entity whose award outside the chain disagrees with
    # the root; a silent outside award does not block
    assert ("NOT EXISTS { (o)<-[:NOTICE_OF]-(a:Notice { notice_kind: 'award' }) "
            "WHERE NOT a IN chain AND (doubtful " in adopt)
    assert ("a.procedure_id IS NOT NULL AND root.procedure_id IS NOT NULL "
            "AND a.procedure_id <> root.procedure_id" in adopt)
    assert "a.modifies_notice_id IS NOT NULL" in adopt
    assert "UNWIND $rows" not in adopt
    rollup = chain_mod.CHAIN_ROLLUP_CYPHER
    assert "SET x.is_current = (x = latest)" in rollup
    assert "x.contract_key = e.contract_key" in rollup


def test_rollup_orders_by_the_chain_before_the_calendar():
    """A notice another notice of the contract names in its back-link is
    never the latest, and only a back-link counts: the retired linker's
    procedure-wide MODIFIES edges must not order anything."""
    rollup = chain_mod.CHAIN_ROLLUP_CYPHER
    assert ("EXISTS { (y:Notice)-[:MODIFIES]->(x) WHERE (y)-[:NOTICE_OF]->(e) "
            "AND (y.modifies_notice_id = x.ted_notice_id "
            "OR ltrim(y.modifies_publication_number, '0') = "
            "ltrim(x.ted_publication_number, '0')) } "
            "AS superseded" in rollup)
    assert ("ORDER BY superseded, coalesce(x.publication_date, '') DESC, "
            "x.ted_notice_id DESC" in rollup)


# ── notice versions ───────────────────────────────────────────────


def test_versioned_notice_is_guarded_by_its_version():
    """An eForms notice's versions share one :Notice, so the write is
    guarded by notice_version: an older version never overwrites a newer
    one. Clears fold into the guarded props as nulls, as on the entity."""
    notice, _, _ = render_upsert_contract(_new_model_payload(
        notice_version="02", value_eur=1.8e14,
        value_quarantined=True, value_quarantine_reason="implausible_magnitude",
    ))
    assert notice.guard_prop == "notice_version"
    assert notice.set_props["notice_version"] == "02"
    assert notice.clear_props is None
    assert "value_eur" in notice.set_props
    assert notice.set_props["value_eur"] is None
    assert notice.extra_relationships[0][0] == "NOTICE_OF"


def test_unversioned_notice_writes_unguarded():
    """Legacy TED keys each publication by its own id: no version, no
    guard, clears stay REMOVEs."""
    notice, _, _ = render_upsert_contract(_new_model_payload(
        value_eur=None, value_quality_flag="no_awarded_value",
    ))
    assert notice.guard_prop is None
    assert "value_eur" in (notice.clear_props or [])
    assert "value_eur" not in notice.set_props


def test_versioned_notices_apply_through_the_guarded_merge():
    """Two versions of one notice in one batch stay separate guarded
    rows in seq order, so the in-Cypher version guard decides."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([
        _contract_event(_new_model_payload(notice_version="02", value_eur=1200.0)),
        _contract_event(_new_model_payload(notice_version="01"), seq=2),
    ])
    guarded = [(q, params) for q, params in calls
               if "MERGE (n:Notice" in q and "n.notice_version" in q]
    assert len(guarded) == 1
    q, params = guarded[0]
    assert ("coalesce(row.props.notice_version, '') >= "
            "coalesce(n.notice_version, '')" in q)
    assert [r["props"]["notice_version"] for r in params["rows"]] == ["02", "01"]


# ── cleaning stage fields (data-backlog Part 5, C2/C4/C6) ─────────


def test_as_published_fields_stay_on_the_notice_not_the_entity():
    """The raw strings say what ONE notice printed (the PT gateway
    watermark pair among them); the entity keeps the platform's
    reading, so they never denormalise."""
    raw = {
        "award_date_raw": "2000-01-01",
        "tender_result_award_date_raw": "2000-01-01",
        "tender_reference": "0.0",
        "notice_language": "POR",
        "eforms_sdk": "eforms-sdk-1.14",
        "value_raw": "24474133 EUR",
    }
    notice, contract, _ = render_upsert_contract(_new_model_payload(**raw))
    for k, v in raw.items():
        assert notice.set_props[k] == v
        assert k not in contract.set_props


def test_cleaning_rules_and_quarantine_reason_land_on_both_labels():
    notice, contract, _ = render_upsert_contract(_new_model_payload(
        cleaning_rules=["pt.gateway_watermark", "c4.ambiguous_scale"],
        value_quarantined=True,
        value_quarantine_reason="ambiguous_scale_x100_or_x1000",
    ))
    for w in (notice, contract):
        assert w.set_props["cleaning_rules"] == [
            "pt.gateway_watermark", "c4.ambiguous_scale"]
        assert w.set_props["value_quarantine_reason"] == (
            "ambiguous_scale_x100_or_x1000")
        # the quarantine withholds the value, never its explanation
        assert w.set_props.get("value_eur") is None
        assert "value_quarantine_reason" not in (w.clear_props or [])


def test_empty_cleaning_rules_means_cleaned_and_nothing_fired():
    """Absent = not cleaned; [] = cleaned, nothing fired. The empty list
    is a statement and is written."""
    notice, contract, _ = render_upsert_contract(_new_model_payload(
        cleaning_rules=[]))
    assert notice.set_props["cleaning_rules"] == []
    assert contract.set_props["cleaning_rules"] == []
    notice, contract, _ = render_upsert_contract(_new_model_payload())
    assert "cleaning_rules" not in notice.set_props
    assert "cleaning_rules" not in contract.set_props


def test_suppliers_withheld_flatten_to_parallel_lists_in_order():
    """Neo4j stores no list of maps: names[i] was withheld for
    reasons[i], payload order kept, count alongside — on the notice and
    (guarded) on the entity. The map list itself never reaches a node."""
    withheld = [
        {"name_raw": "Gara aggiudicata come da determina n. 543 del 2013",
         "reason": "it.notice_text_in_supplier_name", "role": "winner",
         "org_id": "ORG-0002"},
        {"name_raw": "n/a", "reason": "generic.placeholder",
         "role": "named_tenderer", "org_id": None},
    ]
    notice, contract, _ = render_upsert_contract(_new_model_payload(
        company_gmr_id=None, suppliers_withheld=withheld))
    for w in (notice, contract):
        assert w.set_props["suppliers_withheld_names"] == [
            "Gara aggiudicata come da determina n. 543 del 2013", "n/a"]
        assert w.set_props["suppliers_withheld_reasons"] == [
            "it.notice_text_in_supplier_name", "generic.placeholder"]
        assert w.set_props["suppliers_withheld_count"] == 2
        assert "suppliers_withheld" not in w.set_props
    # withheld suppliers are not parties: no edge, no winner name
    assert not [r for r in contract.extra_relationships or []
                if r[0] in ("AWARDED_TO", "BID_ON")]
    assert "winner_names" not in notice.set_props


def test_suppliers_withheld_explicit_empty_list_is_written():
    notice, contract, _ = render_upsert_contract(_new_model_payload(
        suppliers_withheld=[]))
    for w in (notice, contract):
        assert w.set_props["suppliers_withheld_names"] == []
        assert w.set_props["suppliers_withheld_reasons"] == []
        assert w.set_props["suppliers_withheld_count"] == 0


def test_suppliers_withheld_absent_neither_sets_nor_clears():
    """An emit that says nothing about withheld suppliers leaves what an
    earlier one wrote: the props are absent from SET += (which never
    deletes) and from the clears, and the entity write stays under the
    high-water guard like every other display field."""
    notice, contract, _ = render_upsert_contract(_new_model_payload())
    for w in (notice, contract):
        for k in ("suppliers_withheld_names", "suppliers_withheld_reasons",
                  "suppliers_withheld_count"):
            assert k not in w.set_props
            assert k not in (w.clear_props or [])
    assert contract.guard_prop == "canonical_publication_date"


def test_withheld_item_without_name_is_dropped_lists_stay_aligned():
    notice, _, _ = render_upsert_contract(_new_model_payload(
        suppliers_withheld=[
            {"name_raw": "", "reason": "x", "role": "winner"},
            {"name_raw": "diversi", "role": "winner"},
        ]))
    assert notice.set_props["suppliers_withheld_names"] == ["diversi"]
    assert notice.set_props["suppliers_withheld_reasons"] == [""]
    assert notice.set_props["suppliers_withheld_count"] == 1


def test_framework_facts_land_on_both_labels():
    facts = {
        "framework_max_value_eur": 5_000_000.0,
        "framework_reestimated_value_eur": 3_200_000.0,
        "framework_duration_months": 48,
        "framework_max_operators": 3,
    }
    notice, contract, _ = render_upsert_contract(_new_model_payload(
        is_framework=True, **facts))
    for w in (notice, contract):
        for k, v in facts.items():
            assert w.set_props[k] == v
    # an establishing contract is not a call-off of anything
    assert not [r for r in contract.extra_relationships
                if r[0] == "CALL_OFF_OF"]


def test_call_off_writes_framework_id_and_call_off_of_edge():
    """A call-off names the framework it draws from: the id is a prop on
    both labels, and the entity gets Contract-[:CALL_OFF_OF]->
    FrameworkAgreement (from_source, like AWARDED_TO). The edge is the
    entity's, never the notice's."""
    notice, contract, _ = render_upsert_contract(_new_model_payload(
        framework_id="proc:FA-1"))
    assert notice.set_props["framework_id"] == "proc:FA-1"
    assert contract.set_props["framework_id"] == "proc:FA-1"
    assert ("CALL_OFF_OF",
            "http://data.fontem.eu/id/FrameworkAgreement/proc:FA-1",
            {"_direction": "from_source"}) in contract.extra_relationships
    assert {r[0] for r in notice.extra_relationships} == {"NOTICE_OF"}


def test_call_off_edge_stubs_a_framework_agreement_not_yet_established():
    """The establishing event may arrive after the call-off: the sink
    mints a {_stub: true} :FrameworkAgreement keyed by framework_id so
    the edge is never dropped, and UpsertFrameworkAgreement's MERGE on
    the same key fills it in (REMOVE n._stub)."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([_contract_event(_new_model_payload(framework_id="proc:FA-1"))])
    q, params = next(c for c in calls if "[r:CALL_OFF_OF]" in c[0])
    assert "MATCH (s:Contract { contract_key: row.contract_key })" in q
    assert ("MERGE (ts:FrameworkAgreement { framework_id: row.tgt_key }) "
            "SET ts._stub = true" in q)
    assert "MATCH (t:FrameworkAgreement { framework_id: row.tgt_key })" in q
    assert "MERGE (s)-[r:CALL_OFF_OF]->(t)" in q
    assert params["rows"] == [{"contract_key": "proc:P-77",
                               "tgt_key": "proc:FA-1", "props": {}}]


def test_legacy_notice_grain_render_ignores_cleaning_fields():
    """The keyless shape is frozen for byte-identical replay from seq 0;
    a cleaning field on such an event (there should be none — the
    cleaner emits the native shape) is dropped, not smuggled in."""
    w = render_upsert_contract({
        "ted_notice_id": "2025-OJS111-000002", "title": "T",
        "value_raw": "1 EUR", "cleaning_rules": ["x"],
        "suppliers_withheld": [{"name_raw": "n/a", "reason": "r",
                                "role": "winner"}],
        "framework_id": "proc:FA-1",
    })
    assert w.label == "Contract"
    assert set(w.set_props) == {"title"}
    assert w.extra_relationships is None


def test_cleaning_fields_replay_is_byte_identical():
    """The new props ride the same MERGE-idempotent, guarded writes:
    delivering the batch again yields the same Cypher and rows."""
    sink1, calls1 = _make_sink_with_mock_driver()
    sink2, calls2 = _make_sink_with_mock_driver()
    batch = [_contract_event(_new_model_payload(
        framework_id="proc:FA-1", cleaning_rules=["c4.scale"],
        value_raw="1000 EUR", award_date_raw="2000-01-01",
        suppliers_withheld=[{"name_raw": "n/a", "reason": "r",
                             "role": "winner"}]))]
    sink1.handle(batch)
    sink2.handle(batch)
    sink2.handle(batch)          # the replay
    assert calls2[:len(calls1)] == calls1
    assert calls2[len(calls1):] == calls1


# ── title language ──────────────────────────────────────────────────


def test_the_title_language_travels_with_the_title_onto_the_entity():
    """The entity's title is the canonical notice's, so is its language:
    translation reads it off the :Contract, not the :Notice."""
    notice, contract, _ = render_upsert_contract(_new_model_payload(
        title="lavori di manutenzione", title_lang="it"))
    for w in (notice, contract):
        assert w.set_props["title"] == "lavori di manutenzione"
        assert w.set_props["title_lang"] == "it"


def test_no_title_language_claims_none():
    notice, contract, _ = render_upsert_contract(_new_model_payload())
    assert "title_lang" not in notice.set_props
    assert "title_lang" not in contract.set_props
