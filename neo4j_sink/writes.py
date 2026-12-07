"""The one write shape every renderer produces.

Its own module because both cypher.py and identity.py build them, and
having identity import from cypher (which imports identity for the
RENDERERS table) would be a cycle.
"""

from __future__ import annotations

import copy
import logging
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class CypherWrite:  # pylint: disable=too-many-instance-attributes
    # A write is a value bag by design; the guard/always pair is
    # what lets the sink express the Contract entity's high-water
    # semantics without a second write type.
    """One MERGE/SET statement worth of parameters."""
    label: str                  # 'Company', 'SanctionedEntity', 'Filing', …
    primary_key: dict           # {'gmr_id': '…'} or {'entity_id': '…'}
    set_props: dict             # the rest of the entity body
    extra_relationships: "list[tuple[str, str, dict]] | None" = None  # rel_type, target_iri, props
    extra_labels: list[str] | None = None  # secondary labels, e.g. ['Lobbyist']
    # Properties to REMOVE from the node. Needed because SET n += props
    # never deletes: a quarantined contract value that was rendered
    # before the quarantine event must be explicitly cleared.
    clear_props: list[str] | None = None
    # High-water-mark guard: when set, `set_props` may only be applied
    # when row.props.<guard_prop> >= the node's current <guard_prop>
    # (string comparison; ISO dates order correctly). The sink renders
    # a FOREACH-CASE conditional SET instead of a blind `SET n +=`, so
    # replay from seq 0 and out-of-order delivery converge on the same
    # state (the latest notice wins). Guarded writes are never
    # dict-collapsed in a batch — each row applies sequentially with
    # the guard, which IS the sequential per-event semantics.
    guard_prop: str | None = None
    # Props applied unconditionally even on a guarded write (e.g. the
    # award_value stamped by an award notice must survive a later
    # modification having already raised the high-water mark).
    always_props: dict | None = None


def settled(write: CypherWrite) -> CypherWrite:
    """``write`` as the sink applies it. ``always_props`` are the props a
    guarded write sets whatever its guard decides; a write with no guard
    sets everything, so they are simply more ``set_props``. Folded here,
    once, because every unguarded path (batch, bracket, per event) reads
    ``set_props`` only: a register contract's ``is_current`` and
    ``award_value`` (cypher._render_register_contract) never reached the
    graph, and every aggregate left Portugal's BASE contracts out."""
    if write.guard_prop or not write.always_props:
        return write
    folded = copy.copy(write)
    folded.set_props = {**write.set_props, **write.always_props}
    folded.always_props = None
    return folded


def _gapped(value) -> bool:
    return isinstance(value, (list, tuple)) and any(v is None for v in value)


def storable(write: CypherWrite) -> CypherWrite:
    """``write`` as Neo4j can store it. A property list cannot hold a null
    (Neo.ClientError.Statement.TypeError), and one such value fails the
    whole batch, which the consumer then retries forever: on 2026-12-07
    nine 2012-2019 BASE contracts whose modification_values had a gap
    ([null, 32310.0], a modification published without a price) held
    every prod graph write for hours.

    A list with a gap is withheld, not compacted: the register's
    modification_* lists are positional, and dropping the null would pair
    a price with the wrong modification. It is also cleared, so the node
    does not keep an older list this event no longer states -- through
    clear_props on a plain write, as a null in the props on a guarded one
    (the guard decides whether the clear applies, as for every other
    prop). On an edge it is simply not set. The event log keeps it whole."""
    gapped = [k for k, v in {**write.set_props, **(write.always_props or {})}.items()
              if _gapped(v)]
    edges = write.extra_relationships or []
    if not gapped and not any(_gapped(v) for *_, props in edges for v in (props or {}).values()):
        return write
    out = copy.copy(write)
    out.set_props = {k: v for k, v in write.set_props.items() if k not in gapped}
    if write.always_props:
        out.always_props = {k: v for k, v in write.always_props.items() if k not in gapped}
    if write.guard_prop:
        out.set_props.update(dict.fromkeys(gapped, None))
    elif gapped:
        out.clear_props = sorted(set(write.clear_props or ()) | set(gapped))
    if edges:
        out.extra_relationships = [
            (rel, target, {k: v for k, v in props.items() if not _gapped(v)}
             if props and any(map(_gapped, props.values())) else props)
            for rel, target, props in edges]
    logger.warning("withheld a list with a null (Neo4j stores none): %s %s %s",
                   write.label, write.primary_key, gapped or "(edge props)")
    return out


def _merge_clears(cur, w) -> None:
    """Sequential-apply equivalence for clears: a later SET revives a
    field an earlier event cleared, and a later clear removes a field
    an earlier event set."""
    if cur.clear_props:
        cur.clear_props = [f for f in cur.clear_props
                           if f not in w.set_props]
    if w.clear_props:
        cur.clear_props = sorted(
            set(cur.clear_props or []) | set(w.clear_props))
        for f in w.clear_props:
            cur.set_props.pop(f, None)


def collapse_node_writes(nodes: list[CypherWrite]) -> list[CypherWrite]:
    """Merge same-(label, primary_key) writes in arrival (seq)
    order: later set_props win per field, labels union, edges
    concatenate — so the node is MERGEd once with the same result
    a sequential per-event apply would give."""
    collapsed: dict = {}
    order: list = []
    for i, w in enumerate(nodes):
        key = (w.label, tuple(sorted(w.primary_key.items())))
        if w.guard_prop:
            # High-water-guarded writes must apply row-by-row: the
            # in-Cypher guard (not dict merging) decides which
            # notice's props stick, so two same-key writes in one
            # batch stay separate UNWIND rows in arrival order.
            key = (*key, i)
        cur = collapsed.get(key)
        if cur is None:
            collapsed[key] = CypherWrite(
                label=w.label,
                primary_key=dict(w.primary_key),
                set_props=dict(w.set_props),
                extra_relationships=list(w.extra_relationships or []),
                extra_labels=list(w.extra_labels or []),
                clear_props=list(w.clear_props or []) or None,
                guard_prop=w.guard_prop,
                always_props=dict(w.always_props or {}) or None,
            )
            order.append(key)
            continue
        cur.set_props.update(w.set_props)
        _merge_clears(cur, w)
        if w.extra_labels:
            cur.extra_labels = sorted(
                set(cur.extra_labels) | set(w.extra_labels))
        if w.extra_relationships:
            cur.extra_relationships.extend(w.extra_relationships)
    return [collapsed[k] for k in order]
