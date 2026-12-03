"""A national register's contract restates its parties every time it is
published again (Portugal's BASE re-publishes whole years every week), so
its party edges are the latest publication's, not the union of all of
them: before a batch's edges are written, the party edges of every
register contract in it are removed, and the batch writes them back from
the payload. A supplier the register corrected, or re-keyed (a foreign
firm once filed under the wrong country), no longer stays linked. TED
notices accumulate as before; COVERED_BY and the buyer's AWARDED are not
party edges and are never touched."""

from __future__ import annotations

PARTY_EDGES: tuple[str, ...] = ("AWARDED_TO", "BID_ON", "INVITED_TO", "SUBCONTRACTOR_ON")

_CLEAR = (
    "UNWIND $keys AS k "
    "MATCH (c:Contract {contract_key: k})-[r:" + "|".join(PARTY_EDGES) + "]-() "
    "DELETE r"
)


def register_contract_keys(writes) -> list[str]:
    """The contract_key of every register contract (source set) in a batch."""
    return sorted({
        w.primary_key["contract_key"] for w in writes
        if w.label == "Contract" and "contract_key" in w.primary_key
        and (w.set_props or {}).get("source")
    })


def clear(driver, writes) -> int:
    """Remove the party edges of the batch's register contracts; returns how
    many contracts were cleared."""
    keys = register_contract_keys(writes)
    if keys:
        with driver.session() as session:
            session.run(_CLEAR, keys=keys)
    return len(keys)
