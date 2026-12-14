"""The contract chain, maintained by the sink at write time.

A contract is one :Contract entity with every notice of its chain
(the award and each modification) attached by NOTICE_OF. This module
is what makes that true on the FIRST write of each notice, so no
linking or collapse pass is needed afterwards, and a replay of the log
from seq 0 converges on the same graph whatever order the notices came
in. Three idempotent steps per batch, applied by the sink right after
the NOTICE_OF edges (see Neo4jSink._apply_batch).
"""
from __future__ import annotations

import logging

from . import publication_number
from .plausibility import DOUBTFUL, OK, REJECT, assess_link
from .writes import CypherWrite

logger = logging.getLogger(__name__)

# What a verdict leaves on the modifying notice (back_link_status).
_STATUS_ON_NOTICE = {OK: None, DOUBTFUL: "doubtful", REJECT: "rejected"}

# 1. Link. The notice's back-link resolves to the previous notice by
#    notice id or by publication number (two indexed seeks, not an
#    OR-disjunction), with or without its leading zeros
#    (publication_number.py). The back-link is read off the :Notice node, not
#    the event: the node holds the newest version (the write is guarded
#    by notice_version), so a rescan re-emitting an older version cannot
#    bring back a back-link the buyer later corrected. Then the reverse
#    direction: notices already in
#    the graph whose back-link names THIS notice (a late award, or a
#    late middle notice). A `{prop: null}` pattern never matches, so
#    absent back-links cost nothing.
#
#    Resolving is not linking. The number in a back-link is typed by
#    the buyer and is sometimes wrong, and a MODIFIES edge is what lets
#    the adopt step fold two entities into one — so every candidate is
#    judged first (plausibility.assess_link) on what the two notices
#    themselves say: procedure, buyer, contractor, title, country. The
#    query only gathers those facts; the verdict is Python's, so the
#    rule has one home and unit tests that need no database.
#
#    A notice written before parties were stamped on notices
#    (cypher.notice_parties) has no buyer_id of its own; the parties of
#    the entity it sits on stand in. On a wrongly fused entity that set
#    is polluted, which can only make a link look MORE plausible —
#    repair_chains judges such entities from the event log instead.
def _facts(var: str) -> str:
    return (
        f"{var} {{ nid: {var}.ted_notice_id, .procedure_id, "
        f".legacy_procedure_id, .title, .country, .ted_publication_number, "
        f".modifies_publication_number, .modifies_notice_id, "
        f"winner_names: coalesce({var}.winner_names, []), "
        f"buyer_ids: CASE WHEN {var}.buyer_id IS NOT NULL THEN [{var}.buyer_id] "
        f"ELSE [({var})-[:NOTICE_OF]->(:Contract)<-[:AWARDED]-(a:Authority) "
        f"| a.authority_id] END, "
        f"winner_ids: coalesce({var}.winner_ids, "
        f"[({var})-[:NOTICE_OF]->(:Contract)-[:AWARDED_TO]->(c:Company) "
        f"| c.gmr_id]) }}"
    )


CHAIN_CANDIDATES_CYPHER = (
    "UNWIND $rows AS row "
    "MATCH (n:Notice { ted_notice_id: row.nid }) "
    "OPTIONAL MATCH (p1:Notice { ted_notice_id: n.modifies_notice_id }) "
    "OPTIONAL MATCH (p2:Notice) WHERE p2.ted_publication_number IN "
    f"{publication_number.forms('n.modifies_publication_number')} "
    "WITH n, p1, p2 ORDER BY p2.ted_notice_id "
    "WITH n, p1, head(collect(p2)) AS p2 "
    "WITH n, coalesce(p1, p2) AS p "
    "OPTIONAL MATCH (s1:Notice { modifies_notice_id: n.ted_notice_id }) "
    "WITH n, p, collect(s1) AS by_id "
    "OPTIONAL MATCH (s2:Notice) WHERE s2.modifies_publication_number IN "
    f"{publication_number.forms('n.ted_publication_number')} "
    "WITH n, p, by_id, collect(s2) AS by_pub "
    "WITH n, p, by_id + by_pub AS succ "
    f"RETURN {_facts('n')} AS notice, "
    f"CASE WHEN p IS NOT NULL AND p <> n THEN {_facts('p')} END AS target, "
    f"[s IN succ WHERE s <> n | {_facts('s')}] AS successors"
)
# `status` is null for an ordinary link, so the two properties exist
# only on the few notices that need a second look.
CHAIN_LINK_CYPHER = (
    "UNWIND $links AS l "
    "MATCH (m:Notice { ted_notice_id: l.m }) "
    "MATCH (t:Notice { ted_notice_id: l.t }) "
    "MERGE (m)-[:MODIFIES]->(t) "
    "SET m.back_link_status = l.status, m.back_link_reason = l.reason"
)
# A rejected link also removes an edge an earlier version of the sink
# may have written. That stops the chain from growing through it; an
# entity it already fused is taken apart by repair_chains.
CHAIN_REJECT_CYPHER = (
    "UNWIND $links AS l "
    "MATCH (m:Notice { ted_notice_id: l.m }) "
    "SET m.back_link_status = l.status, m.back_link_reason = l.reason "
    "WITH m, l "
    "MATCH (m)-[r:MODIFIES]->(:Notice { ted_notice_id: l.t }) "
    "DELETE r"
)
# 2. Adopt. The chain is everything reachable over MODIFIES. Its root
#    is the earliest award, or the earliest notice when no award has
#    been ingested. Every other :Contract entity the chain's notices
#    point at is folded INTO the root's entity with
#    apoc.refactor.mergeNodes, which keeps the root's properties and
#    moves the edges — NOTICE_OF, AWARDED, AWARDED_TO, BID_ON — so
#    nothing is lost. The root's entity is the one keyed by the root's
#    own stamped contract_key: a notice re-stamped with a new key
#    briefly has two NOTICE_OF edges, and the newly stamped identity
#    must win.
#
#    An entity is NOT folded when it holds an award outside the chain
#    that explicitly disagrees with the root: an award in a different
#    eForms procedure from the root's, an award that names some other
#    notice in a back-link of its own, or any outside award while the
#    chain rests on a back-link the link step marked doubtful. A silent
#    outside award is not a disagreement. This used to refuse on ANY
#    outside award, to stop a mistyped back-link dragging a whole
#    contract along; the link step's plausibility check now catches
#    those (0 of 42,986 eForms-ID back-links refused on prod,
#    2026-09-28, 398 of 239,053 typed numbers), and the blanket refusal
#    left notices hanging off two entities instead: 1,497 on prod,
#    1,416 of them against an outside award that said nothing, e.g. a
#    framework's pre-eForms lot awards and its eForms lot award plus a
#    modification naming the former. Each re-emit re-created them.
#
#    One notice per statement, not an UNWIND over the batch: a merge
#    deletes a node, and a later row of the same statement that had
#    already resolved that node (its chain shares an entity through
#    NOTICE_OF but not through MODIFIES) fails with "Node not found".
#    For the same reason there is exactly ONE root entity (a graph
#    without contract_contract_key_unique — fontem-shared, 2026-09-28 —
#    can hold two :Contract nodes under the root's key; the second is
#    simply folded in) and the entities to fold are collected first and
#    merged in ONE call, so no row reads an entity an earlier row has
#    merged away.
CHAIN_ADOPT_CYPHER = (
    "MATCH (n:Notice { ted_notice_id: $nid }) "
    "MATCH (n)-[:MODIFIES*0..30]-(x:Notice) "
    "WITH collect(DISTINCT x) AS chain "
    "WITH chain, [x IN chain WHERE x.notice_kind = 'award'] AS awards, "
    "any(x IN chain WHERE x.back_link_status = 'doubtful') AS doubtful "
    "WITH chain, doubtful, "
    "CASE WHEN size(awards) > 0 THEN awards ELSE chain END AS cands "
    "UNWIND cands AS c "
    "WITH chain, doubtful, c ORDER BY coalesce(c.publication_date, ''), c.ted_notice_id "
    "WITH chain, doubtful, head(collect(c)) AS root "
    "MATCH (root)-[:NOTICE_OF]->(e:Contract { contract_key: root.contract_key }) "
    "WITH chain, doubtful, root, head(collect(e)) AS e "
    "UNWIND chain AS x "
    "MATCH (x)-[:NOTICE_OF]->(o:Contract) WHERE o <> e "
    "AND NOT EXISTS { (o)<-[:NOTICE_OF]-(a:Notice { notice_kind: 'award' }) "
    "WHERE NOT a IN chain AND (doubtful "
    "OR a.modifies_notice_id IS NOT NULL OR a.modifies_publication_number IS NOT NULL "
    "OR (a.procedure_id IS NOT NULL AND root.procedure_id IS NOT NULL "
    "AND a.procedure_id <> root.procedure_id)) } "
    "WITH e, collect(DISTINCT o) AS folded "
    "CALL apoc.refactor.mergeNodes([e] + folded, "
    "{properties: 'discard', mergeRels: true}) YIELD node "
    "RETURN size(folded) AS merged"
)
# 3. Roll up. On each entity the chain touched: is_current on exactly
#    the latest notice, the contract's history (every notice in order),
#    the display date and the value with its flag and confidence taken
#    from the canonical notices, award_ingested /
#    notice_kind from whether an award is in the chain, notice_count
#    from the chain, current_value = the latest restated value
#    (the newest notice whose value was not withheld), and every
#    notice's contract_key restated as the entity's, so notice and
#    entity never disagree on identity.
#
#    "Latest" is the chain's order first, the calendar's second. A
#    notice that another notice of this contract names in its own
#    back-link has been superseded, whatever the dates say: a same-day
#    modification (eForms ids are random UUIDs, so the id tie-break was
#    a coin flip — about half of the 245 same-day pairs on prod
#    2026-09-27 came out backwards, and TED publication numbers split
#    them 50/50 too), or an award republished as a later version after
#    it was modified. Only back-links count: the retired
#    link_ted_modifications wrote MODIFIES from every modification to
#    every award of its procedure, dates regardless, and those edges
#    order nothing. Among the notices nothing supersedes, the newest
#    publication date wins, then the id, so the result stays a function
#    of the chain and not of arrival order.
CHAIN_ROLLUP_CYPHER = (
    "UNWIND $rows AS row "
    "MATCH (:Notice { ted_notice_id: row.nid })-[:NOTICE_OF]->(e:Contract) "
    "WITH DISTINCT e "
    "MATCH (e)<-[:NOTICE_OF]-(x:Notice) "
    # A notice that hangs off two contracts (a source contradiction the
    # adopt step will not merge away; known_exceptions in the DQ catalog)
    # counts for exactly ONE of them: the contract under the notice's own
    # key, else the smallest key. Counted by both, it was the current
    # notice of both and its value was summed twice — 9 notices, about
    # EUR 100M, on 2026-09-29. The other contract keeps the edge but not
    # the notice's value, date, current flag or place in its history.
    "WITH e, x, [(x)-[:NOTICE_OF]->(h:Contract) | h.contract_key] AS homes, "
    "coalesce(x.procedure_id, x.ted_publication_number, x.ted_notice_id) AS own "
    "WHERE size(homes) = 1 OR e.contract_key = CASE WHEN own IN homes THEN own "
    "ELSE apoc.coll.min(homes) END "
    "WITH e, x, EXISTS { (y:Notice)-[:MODIFIES]->(x) "
    "WHERE (y)-[:NOTICE_OF]->(e) AND (y.modifies_notice_id = x.ted_notice_id "
    f"OR {publication_number.plain('y.modifies_publication_number')} = "
    f"{publication_number.plain('x.ted_publication_number')}) }} AS superseded "
    "WITH e, x ORDER BY superseded, coalesce(x.publication_date, '') DESC, "
    "x.ted_notice_id DESC "
    "WITH e, collect(x) AS ordered "
    "WITH e, ordered, ordered[0] AS latest, "
    "[x IN ordered WHERE x.value_eur IS NOT NULL] AS valued, "
    "any(x IN ordered WHERE x.notice_kind = 'award') AS has_award "
    # A quarantined canonical notice means the platform does not stand
    # behind this contract's value. `valued` skips that notice (it
    # carries no value_eur, by design), so without this guard the
    # rollup reaches PAST it to an older notice and writes that figure
    # back onto the entity — silently undoing the quarantine clear the
    # entity write just made. That is the whole of
    # values.quarantined_carries_no_value: 860 prod violations on
    # 2026-09-23, every one of them a contract whose chain holds an
    # older notice that still had a number.
    "WITH e, ordered, latest, valued, has_award, "
    "coalesce(latest.value_quarantined, false) AS quarantined "
    # The notice whose value the entity shows; its whole verdict comes
    # with it (see below).
    "WITH e, ordered, latest, valued, has_award, quarantined, "
    "CASE WHEN quarantined OR size(valued) = 0 THEN latest ELSE valued[0] END AS src "
    "SET e.award_ingested = has_award, "
    "e.notice_kind = CASE WHEN has_award THEN 'award' ELSE 'modification' END, "
    "e.notice_count = size(ordered), "
    "e.is_current = true, "
    "e.current_value = CASE WHEN quarantined THEN null "
    "  WHEN size(valued) > 0 THEN valued[0].value_eur END, "
    "e.value_eur = CASE WHEN quarantined THEN null "
    "  WHEN size(valued) > 0 THEN valued[0].value_eur END, "
    "e.value_original = CASE WHEN quarantined THEN null "
    "  WHEN size(valued) > 0 THEN valued[0].value_original ELSE e.value_original END, "
    "e.value_currency = CASE WHEN quarantined THEN null "
    "  WHEN size(valued) > 0 THEN valued[0].value_currency ELSE e.value_currency END, "
    # The value's whole verdict travels with the value, as one group from
    # one notice (`src`: the notice the value comes from, the latest when
    # it is quarantined). The entity used to keep whatever the root award's
    # entity carried when an adopt merge kept its properties — 12
    # hard-flag failures on 2026-09-29 were an older notice's flag next to
    # a newer notice's value. Moving only the flag and the confidence
    # broke the confidence's own formula on 15,004 contracts (its
    # consistency and plausibility factors stayed behind), so every field
    # of the group moves together.
    "e.value_quality_flag = src.value_quality_flag, "
    "e.value_confidence = src.value_confidence, "
    "e.value_confidence_consistency = src.value_confidence_consistency, "
    "e.value_confidence_plausibility = src.value_confidence_plausibility, "
    "e.value_low_confidence = src.value_low_confidence, "
    "e.value_payable_eur = src.value_payable_eur, "
    "e.value_payable_discrepancy = src.value_payable_discrepancy, "
    "e.value_before_eur = src.value_before_eur, "
    "e.value_before_original = src.value_before_original, "
    # The marker follows the canonical notice for the same reason the
    # value does. The mirror of the bug above: an entity kept a
    # quarantine marker an OLDER notice left behind while a newer,
    # healthy notice supplied the value — quarantined and valued at
    # once (214 of the 862 prod violations on 2026-09-23). Deriving
    # both from `latest` keeps the two halves of the value story from
    # coming from different notices.
    "e.value_quarantined = CASE WHEN quarantined THEN true ELSE null END, "
    "e.value_quarantine_reason = CASE WHEN quarantined "
    "  THEN latest.value_quarantine_reason ELSE null END, "
    "e.ted_notice_id = latest.ted_notice_id, "
    "e.canonical_publication_date = latest.publication_date, "
    # The display date is the canonical notice's. It used to be set only
    # by the high-water-guarded entity write, which can never lower it: a
    # date corrected downwards (the FieldsPrivacy repair, 4,767 contracts
    # dated 2027+ on 2026-09-29) or a merge that kept the root award's
    # older date (15,694) stuck.
    "e.publication_date = coalesce(latest.publication_date, e.publication_date), "
    # The contract's history: every notice, oldest first, the current one
    # last, in the order this roll-up decides (chain first, then dates).
    # Parallel arrays (a property cannot hold a list of maps), aligned by
    # index; the :Notice nodes remain the record, this is their summary,
    # rebuilt whole by every roll-up.
    "e.history_notice_ids = [x IN reverse(ordered) | x.ted_notice_id], "
    "e.history_kinds = [x IN reverse(ordered) | coalesce(x.notice_kind, '')], "
    "e.history_dates = [x IN reverse(ordered) | coalesce(x.publication_date, '')], "
    "e.history_versions = [x IN reverse(ordered) | coalesce(x.notice_version, '')] "
    "FOREACH (x IN ordered | SET x.is_current = (x = latest), "
    "x.contract_key = e.contract_key)"
)

def render_contract_chain(p: dict) -> CypherWrite:
    """The contract-chain step for one native notice, applied by the
    sink after the notice, its entity and its NOTICE_OF edge exist
    (see Neo4jSink._apply_contract_chains).

    A modification carries its back-link (BT-1501) in one of two forms;
    the sink resolves it against the graph on write — never against
    TED — so the MODIFIES edge exists from the first event, not from a
    later linking pass. An award resolves the reverse direction too, so
    a late-arriving award picks up modifications already in the graph.
    Every notice of the chain then shares ONE :Contract entity, the
    root award's (its key), and the entity's roll-up fields are
    recomputed from the chain. Replay from seq 0 converges: the
    outcome depends on the chain, not on arrival order.

    Only the notice id travels: the chain step reads the back-link off
    the version-guarded :Notice, never off this (possibly older) emit."""
    return CypherWrite(
        label="_ContractChain",
        primary_key={"ted_notice_id": p["ted_notice_id"]},
        set_props={},
    )


def judge_candidates(records) -> tuple[list[dict], list[dict]]:
    """(links to write, links to refuse) from CHAIN_CANDIDATES_CYPHER
    rows. Each is {m, t, status, reason} — m modifies t."""
    links: dict[tuple[str, str], dict] = {}
    for rec in records:
        notice = rec["notice"]
        pairs = [(s, notice) for s in rec["successors"]]
        if rec["target"] is not None:
            pairs.append((notice, rec["target"]))
        for m, t in pairs:
            verdict = assess_link(m, t)
            status = _STATUS_ON_NOTICE[verdict.status]
            links[(m["nid"], t["nid"])] = {
                "m": m["nid"], "t": t["nid"], "linkable": verdict.linkable,
                "status": status,
                "reason": verdict.reason if status else None,
            }
    accepted = [l for l in links.values() if l["linkable"]]
    refused = [l for l in links.values() if not l["linkable"]]
    return accepted, refused


def link_notices(session, rows: list[dict]) -> None:
    """Step 1 for a batch: gather, judge, write."""
    records = [r.data() for r in session.run(CHAIN_CANDIDATES_CYPHER, rows=rows)]
    accepted, refused = judge_candidates(records)
    if accepted:
        session.run(CHAIN_LINK_CYPHER, links=accepted)
    if refused:
        for l in refused:
            logger.warning("back-link refused: %s -> %s (%s)",
                           l["m"], l["t"], l["reason"])
        session.run(CHAIN_REJECT_CYPHER, links=refused)


def apply_contract_chains(driver, writes: list[CypherWrite]) -> None:
    """Link → adopt → roll up. Link (gather, judge, write) and roll-up
    are per batch; adopt runs per notice (see CHAIN_ADOPT_CYPHER). Each step is
    idempotent, so a redelivered batch converges."""
    if not writes:
        return
    rows = [{"nid": w.primary_key["ted_notice_id"]} for w in writes]
    with driver.session() as session:
        link_notices(session, rows)
        for row in rows:
            session.run(CHAIN_ADOPT_CYPHER, nid=row["nid"])
        session.run(CHAIN_ROLLUP_CYPHER, rows=rows)
