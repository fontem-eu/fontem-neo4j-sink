"""A TED contract's winners are the ones its notices name now.

The AWARDED_TO edges of a TED contract accumulate from every notice of
its chain (the award and its modifications), so an edge outlived the
notice version that named it: a supplier the cleaning stage later
withheld (a placeholder such as "xxx", or the e-form's untouched template
"Preencher" on CP's 117-train award, TED 43688-2026) stayed the
contract's winner. Register contracts reset their party edges on every
publication (register_edges); a TED contract cannot, because its edges
are the union of several notices.

So after a batch, each TED contract one of its notices touched keeps an
AWARDED_TO edge only to a winner some notice of it names (Notice.winner_ids).
"Touched" is the contract the notice hangs off once the batch has landed,
found through NOTICE_OF: a modification emitted under its own contract_key
is moved onto its award's contract by the chain step, and reconciling the
key it was emitted with reached nothing (prod, 2026-12-09: TED 759752-2026
left its award 19273-2026's stale winner in place).

Only when every notice of the contract states its winners in full
(parties_known: a cleaned emit, cypher._render_notice) and at least one
notice exists: a legacy notice that never stated them, or a contract
known only from a legacy key, keeps its edges. Register contracts
(``source`` set) are left to register_edges."""

from __future__ import annotations

_RECONCILE = (
    "UNWIND $ids AS nid "
    "MATCH (:Notice {ted_notice_id: nid})-[:NOTICE_OF]->(k:Contract) "
    "WITH DISTINCT k "
    "WHERE k.source IS NULL "
    "AND NOT EXISTS { MATCH (n:Notice)-[:NOTICE_OF]->(k) WHERE n.parties_known IS NULL } "
    "MATCH (k)-[r:AWARDED_TO]->(w) "
    # Only a winner a notice can name: a node without a gmr_id is never
    # in winner_ids, and must not be dropped for that.
    "WHERE w.gmr_id IS NOT NULL "
    "AND NOT EXISTS { MATCH (n:Notice)-[:NOTICE_OF]->(k) "
    "                   WHERE w.gmr_id IN coalesce(n.winner_ids, []) } "
    "DELETE r "
    "RETURN count(r) AS dropped"
)


def stated_notice_ids(writes) -> list[str]:
    """The ted_notice_id of every notice in a batch that states its winners."""
    return sorted({
        w.primary_key["ted_notice_id"] for w in writes
        if w.label == "Notice" and (w.set_props or {}).get("parties_known")
        and w.primary_key.get("ted_notice_id")
    })


def reconcile(driver, writes) -> int:
    """Drop the AWARDED_TO edges no notice of their contract names any
    more; returns how many were dropped."""
    ids = stated_notice_ids(writes)
    if not ids:
        return 0
    with driver.session() as session:
        record = session.run(_RECONCILE, ids=ids).single()
    return record["dropped"] if record else 0
