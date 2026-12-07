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
Only when every notice of the contract states its winners in full
(parties_known: a cleaned emit, cypher._render_notice) and at least one
notice exists: a legacy notice that never stated them, or a contract
known only from a legacy key, keeps its edges. Register contracts
(``source`` set) are left to register_edges."""

from __future__ import annotations

_RECONCILE = (
    "UNWIND $keys AS key "
    "MATCH (k:Contract {contract_key: key}) "
    "WHERE k.source IS NULL "
    "AND EXISTS { MATCH (:Notice)-[:NOTICE_OF]->(k) } "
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


def stated_contract_keys(writes) -> list[str]:
    """The contract_key of every notice in a batch that states its winners."""
    return sorted({
        w.set_props["contract_key"] for w in writes
        if w.label == "Notice" and (w.set_props or {}).get("parties_known")
        and w.set_props.get("contract_key")
    })


def reconcile(driver, writes) -> int:
    """Drop the AWARDED_TO edges no notice of their contract names any
    more; returns how many were dropped."""
    keys = stated_contract_keys(writes)
    if not keys:
        return 0
    with driver.session() as session:
        record = session.run(_RECONCILE, keys=keys).single()
    return record["dropped"] if record else 0
