"""RetractRelationship and RetractMintedEntity: a dataset takes back what it
no longer asserts.

AMF's first full prod load (2026-12-09) minted about 500 holders under
misread names ("Par le même courrier, la société …", "Christian Dior2&")
with OWNS edges to the companies they hold. The corrected reading puts the
stakes on properly named nodes; these events take the old ones out.

An edge goes only when its own ``source_dataset`` is the dataset the event
names: another dataset's edge between the same nodes, or one with no
``source_dataset``, stays.

A node goes only once nothing holds it: no relationship left (the dataset
retracts its own edges first, in the same batch or an earlier one) other
than an unreviewed SAME_AS, which goes with it (the consolidator drew it to
a node its loader now takes back; a reviewed one is a person's decision and
keeps the node); no hard identifier (lei, vat, cik, registered_as); and a
``source_dataset``, where the node has one, equal to the event's. Only
Company (and InvestmentFund) and Person nodes can be retracted.

What a guard keeps is counted and logged, never an error: a node another
dataset has since linked to is in use, and stays.
"""
from __future__ import annotations

import logging
from collections import defaultdict
from typing import Callable

from neo4j_sink.writes import CypherWrite

logger = logging.getLogger(__name__)

REL_LABEL = "_RetractRelationship"
ENTITY_LABEL = "_RetractEntity"

#: An entity IRI -> (label expression to MATCH, key property, key value).
Locate = Callable[[str], "tuple[str, str, str]"]

#: The IRI segments whose nodes a dataset may retract.
RETRACTABLE = frozenset({"Company", "Person"})

_HARD_IDS = ("lei", "vat", "cik", "registered_as")


def render_retract_relationship(p: dict) -> CypherWrite:
    """The edge ``src_iri -[predicate]-> dst_iri``, if ``source_dataset`` made it."""
    return CypherWrite(label=REL_LABEL,
                       primary_key={"src_iri": p["src_iri"], "dst_iri": p["dst_iri"],
                                    "predicate": p["predicate"]},
                       set_props={"source_dataset": p["source_dataset"]})


def render_retract_minted_entity(p: dict) -> CypherWrite:
    """The node at ``entity_iri``, once nothing holds it."""
    return CypherWrite(label=ENTITY_LABEL, primary_key={"entity_iri": p["entity_iri"]},
                       set_props={"source_dataset": p["source_dataset"]})


def relationship_cypher(a_match: str, a_field: str, rel_type: str,
                        b_match: str, b_field: str) -> str:
    """Delete each row's edge where its source_dataset is the row's."""
    return (
        "UNWIND $rows AS row "
        f"MATCH (a:{a_match} {{ {a_field}: row.ak }})-[r:{rel_type}]->"
        f"(b:{b_match} {{ {b_field}: row.bk }}) "
        "WHERE r.source_dataset = row.ds "
        "DELETE r "
        "RETURN count(r) AS removed"
    )


def entity_cypher(match: str, field: str) -> str:
    """Delete each row's node where nothing holds it. An unreviewed SAME_AS
    the consolidator drew to it is no hold: the equivalence goes with the
    node (DETACH removes only those, as nothing else can be left)."""
    unset = " AND ".join(f"n.{p} IS NULL" for p in _HARD_IDS)
    return (
        "UNWIND $rows AS row "
        f"MATCH (n:{match} {{ {field}: row.k }}) "
        "WHERE NOT EXISTS { MATCH (n)-[r]-() "
        "  WHERE NOT (type(r) = 'SAME_AS' AND coalesce(r.reviewed, false) = false) } "
        f"  AND {unset} "
        "  AND coalesce(n.source_dataset, row.ds) = row.ds "
        "DETACH DELETE n "
        "RETURN count(n) AS removed"
    )


def _edge_groups(writes: list[CypherWrite], locate: Locate,
                 rel_type_of: Callable[[str], str]) -> dict[tuple, list[dict]]:
    """The retractions by the shape of their MATCH: both ends' label
    expression and key property, and the relationship type."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for w in writes:
        a_match, a_field, ak = locate(w.primary_key["src_iri"])
        b_match, b_field, bk = locate(w.primary_key["dst_iri"])
        rel_type = rel_type_of(w.primary_key["predicate"])
        groups[(a_match, a_field, rel_type, b_match, b_field)].append(
            {"ak": ak, "bk": bk, "ds": w.set_props["source_dataset"]})
    return groups


def apply_relationship_retractions(driver, writes: list[CypherWrite], locate: Locate,
                                   rel_type_of: Callable[[str], str]) -> int:
    """Remove the edges these retractions name; returns how many went."""
    removed = 0
    with driver.session() as session:
        for shape, rows in _edge_groups(writes, locate, rel_type_of).items():
            record = session.run(relationship_cypher(*shape), rows=rows).single()
            removed += record["removed"] if record else 0
    if removed < len(writes):
        logger.info("retract: %d of %d edges not removed (already gone, or asserted "
                    "by another dataset)", len(writes) - removed, len(writes))
    return removed


def _entity_groups(writes: list[CypherWrite], locate: Locate,
                   segment_of: Callable[[str], str]) -> tuple[dict[tuple, list[dict]], int]:
    """The retractions by (label expression, key property); and how many
    name a kind of node that cannot be retracted."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    refused = 0
    for w in writes:
        iri = w.primary_key["entity_iri"]
        if segment_of(iri) not in RETRACTABLE:
            refused += 1
            logger.warning("retract: %s is not a Company or Person; refused", iri)
            continue
        match, field, key = locate(iri)
        groups[(match, field)].append({"k": key, "ds": w.set_props["source_dataset"]})
    return groups, refused


def apply_entity_retractions(driver, writes: list[CypherWrite], locate: Locate,
                             segment_of: Callable[[str], str]) -> int:
    """Remove the nodes these retractions name where nothing holds them;
    returns how many went."""
    groups, refused = _entity_groups(writes, locate, segment_of)
    removed = 0
    with driver.session() as session:
        for (match, field), rows in groups.items():
            record = session.run(entity_cypher(match, field), rows=rows).single()
            removed += record["removed"] if record else 0
    kept = len(writes) - refused - removed
    if kept:
        logger.info("retract: %d of %d entities kept (already gone, still linked, "
                    "holding a hard identifier, or another dataset's)", kept, len(writes))
    return removed
