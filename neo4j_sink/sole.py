"""Edges a source has one of: France's info-financière files each unit by one
company, and a corrected issuer link must move the FILED_BY edge, not add a
second one (fontem-api, 2026-12-25: 323 Atland units filed by its subsidiary
SCI Foncière Atland Stains, whose LEI DILA's index gave them).

The EU Transparency Register files each entry under its registrant's own
record (fontem-api, 2026-12-26), where it used to file it under a company of
the registrant's name: the move must take the old edge away.

Systems whose disclosures name several companies (a cohesion project's
beneficiaries) keep every edge.
"""
from __future__ import annotations

#: Systems whose disclosures have one filer: the company the latest upsert
#: names replaces any other.
SOLE_FILER_SYSTEMS = frozenset({"fr-info-financiere", "eu-lobbying"})


def drop_others(rel_type: str, sole: bool) -> str:
    """After a sole edge's MERGE (``_sole``): delete the source's other edges
    of its type. The statement must bind the source as ``s``, the target as ``t``."""
    if not sole:
        return ""
    return f" WITH s, t MATCH (s)-[o:{rel_type}]->(x) WHERE x <> t DELETE o"


def last_sole(rel_items: list) -> list:
    """Of the sole edges a batch gives one source, the last only: one UNWIND
    that MERGEs two and deletes each one's others could plan every MERGE before
    any DELETE, and take both. Items: (src_label, src_key, rel_type, target_iri, props)."""
    def key(item):
        return item[0], tuple(sorted(item[1].items())), item[2]
    last = {key(item): i for i, item in enumerate(rel_items) if item[4].get("_sole")}
    return [item for i, item in enumerate(rel_items)
            if not item[4].get("_sole") or last[key(item)] == i]
