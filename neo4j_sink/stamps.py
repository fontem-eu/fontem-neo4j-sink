"""What an edge says about its source node, stamped on that node so reads
need no edge test."""


def source_stamp(rel_type: str) -> str:
    """Cypher appended after a relationship MERGE whose source is bound as
    ``a``. COVERED_BY: a register contract (Portugal's BASE) duplicating the
    contract it points at -- ``covered`` keeps it out of every aggregate
    (fontem-api canonical_predicate), so the pair counts once."""
    return " SET a.covered = true" if rel_type == "COVERED_BY" else ""
