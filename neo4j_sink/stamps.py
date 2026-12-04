"""What an edge says about its endpoints, stamped on them so reads need no
edge test."""

from .register_values import RESTATE


def edge_stamp(rel_type: str) -> str:
    """Cypher appended after a relationship MERGE whose source is bound as
    ``a`` and target as ``b``. COVERED_BY: a register contract (Portugal's
    BASE) duplicating the contract it points at -- ``covered`` keeps it out
    of every aggregate (fontem-api canonical_predicate), so the pair counts
    once, and the contract it points at takes the register's price
    (register_values.py)."""
    if rel_type != "COVERED_BY":
        return ""
    return " SET a.covered = true WITH DISTINCT b AS t " + RESTATE
