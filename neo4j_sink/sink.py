"""Neo4j sink — projects events.entity_events into Cypher.

Two write paths mirror the Virtuoso sink:

  1. Inside a Begin/EndGraphReplace bracket: accumulate writes,
     prefix with a `DETACH DELETE` for the matching label, then
     UNWIND-MERGE the new batch. Single Neo4j transaction.

  2. Outside a bracket: per-event MERGE in its own transaction.

The IRI-to-Neo4j-key mapping is parsed from the canonical
fontem-id IRIs (e.g. http://data.fontem.eu/id/Company/<gmr_id>).
"""
from __future__ import annotations

import logging
import re
import os
from collections import defaultdict

from fontem_event_schemas import EventEnvelope
from fontem_events import EventConsumer
from neo4j import GraphDatabase
from neo4j import exceptions as neo4j_exceptions

from . import (register_edges, register_values, retire, retire_register, retract, sole,
               ted_winners, text_derivations, translations)
from .chain import apply_contract_chains
from .cypher import RENDERERS, CypherWrite, label_for_graph
from .stamps import edge_stamp
from .writes import collapse_node_writes, settled, storable
from .parliament import PARLIAMENT_KEYS
from .listing import (RETIRE_LISTING, UNLINK_LISTING, apply_unlinks, retire_listings,
                      unlinks_still_standing)

logger = logging.getLogger(__name__)

#: Labels whose name the sink also stores cleaned (apoc.text.clean): the
#: range index the resolver, the dedup rules and the person search seek on.
#: One list for both write paths -- the per-event MERGE and the batched
#: UNWIND -- so a label added to one cannot be missing from the other.
NAME_CLEAN_LABELS = ("Company", "Authority", "Person")


class Neo4jSink(EventConsumer):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._driver = GraphDatabase.driver(
            os.environ["NEO4J_URI"],
            auth=(
                os.environ.get("NEO4J_USER", "neo4j"),
                os.environ["NEO4J_PASSWORD"],
            ),
        )
        # Bracket state is sink-instance scope, NOT per-handle().
        # A single Begin/EndGraphReplace bracket can span many
        # handle() calls because batch_size caps each fetch.
        self._bracket_writes: dict[str, list[CypherWrite]] = defaultdict(list)
        self._bracket_label: dict[str, str] = {}

    def is_retryable(self, exc: Exception) -> bool:
        """Is this Neo4j being unavailable rather than a bad event?

        EventConsumer skips an event that fails max_attempts times in a
        row. That is right for bad data and wrong for an outage: the
        event log is the only copy, and nothing re-emits a skipped
        event, so a Neo4j restart would silently punch a permanent hole
        in the graph. Exactly that happened to virtuoso_sink on
        2026-09-06, which lost 4,006 events to "Connection refused".

        Everything listed here is a property of the server or the
        connection, never of the payload. A ClientError — a Cypher
        syntax or constraint problem — is NOT retryable: that is the
        poison case the skip exists for.
        """
        return isinstance(exc, (
            neo4j_exceptions.ServiceUnavailable,
            neo4j_exceptions.SessionExpired,
            neo4j_exceptions.TransientError,
        ))

    def handle(self, batch: list[EventEnvelope]) -> None:
        bracket_writes = self._bracket_writes
        bracket_label = self._bracket_label
        # Non-bracketed writes are accumulated and applied in one
        # UNWIND-batched pass per handle() (was a session.run() per
        # event — the per-relationship MATCH+MERGE that pinned the
        # drain to ~33 ev/s while Neo4j sat ~90% idle).
        pending: list[CypherWrite] = []

        for ev in batch:
            if ev.event_type == "BeginGraphReplace":
                graph = ev.payload["graph_iri"]
                label = ev.payload.get("label") or label_for_graph(graph)
                if label is None:
                    raise RuntimeError(
                        f"BeginGraphReplace for {graph} but no label "
                        f"resolvable; cannot bulk-delete safely"
                    )
                bracket_writes[graph] = []
                bracket_label[graph] = label
                logger.info("bracket-begin %s (label %s)", graph, label)
                continue

            if ev.event_type == "EndGraphReplace":
                # Apply pending non-bracketed writes that arrived
                # before this End first — the old per-event path
                # applied them immediately, i.e. before the bracket
                # flush, so a bracket edge targeting one still resolves.
                if pending:
                    self._apply_batch(pending)
                    pending = []
                graph = ev.payload["graph_iri"]
                writes = bracket_writes.pop(graph, None)
                label = bracket_label.pop(graph, None)
                if writes is None:
                    logger.warning(
                        "EndGraphReplace for %s without matching "
                        "Begin; treating as no-op", graph,
                    )
                    continue
                self._flush_bracket(label, writes)
                continue

            renderer = RENDERERS.get(ev.event_type)
            if renderer is None:
                continue
            if ev.op == "delete":
                # Entity deletes are a Virtuoso-side concern (subject
                # drop); rendering a delete's {"iri"} payload here
                # would KeyError on the schema fields. Skip, never
                # poison the drain.
                logger.debug("ignoring delete op for %s", ev.iri)
                continue
            rendered = renderer(ev.payload)
            if rendered is None:
                continue
            # A renderer may return several writes for one event (the
            # Contract/Notice split); each routes by its own label.
            writes = rendered if isinstance(rendered, list) else [rendered]
            self._route_writes(writes, bracket_writes, bracket_label, pending)

        if pending:
            self._apply_batch(pending)

    # ── implementation ────────────────────────────────────

    @classmethod
    def _route_writes(cls, writes, bracket_writes, bracket_label,
                      pending) -> None:
        """Route each write into the open bracket whose label matches
        it, or into the non-bracketed pending batch."""
        for write in (storable(settled(w)) for w in writes):
            target = cls._find_open_bracket(bracket_label, write.label)
            if target is not None:
                bracket_writes[target].append(write)
            else:
                pending.append(write)

    @staticmethod
    def _find_open_bracket(
        labels: dict[str, str],
        target_label: str,
    ) -> str | None:
        # Only a bracket whose label matches. The old "exactly one bracket
        # open -> route everything into it" fallback pulled every write of
        # every other label into a graph replace: on 2026-09-13 the daily
        # sanctions replace swallowed the contract writes of six running
        # loaders, keyed its UNWIND on the first (contract) row's key,
        # DETACH-DELETEd every :SanctionedEntity and then failed the MERGE
        # — prod kept 212 of 5,994 sanctioned entities.
        candidates = [g for g, lbl in labels.items() if lbl == target_label]
        if len(candidates) == 1:
            return candidates[0]
        return None

    # ── Entity kind (:Company vs :InvestmentFund) ─────────────────
    #
    # GLEIF's entity.category is the ONLY authority for the label. It
    # arrives on UpsertCompany as `entity_kind`; the node relabels in
    # place (keeping props + every edge, one identity) both ways:
    #   entity_kind == "FUND"        -> :InvestmentFund
    #   entity_kind present, != FUND -> :Company (reverts a prior FUND)
    #   entity_kind absent           -> label unchanged (EDGAR/other
    #                                   loaders don't assert kind; only
    #                                   GLEIF does — silence, not a guess)
    # UpsertInvestmentFund events still render (old log entries), but no
    # loader emits new ones — the openfigi instrument->entity guess was
    # deleted. The former "UpsertCompany never relabels back" rule is
    # gone: GLEIF category is authoritative, so GENERAL reverts a fund.
    _IFUND_MERGE_CYPHER = (
        "UNWIND $rows AS row "
        "OPTIONAL MATCH (c:Company {gmr_id: row.gmr_id}) "
        "FOREACH (x IN CASE WHEN c IS NULL THEN [] ELSE [c] END | "
        "SET x:InvestmentFund REMOVE x:Company) "
        "WITH row "
        "MERGE (n:InvestmentFund {gmr_id: row.gmr_id}) "
        "SET n += row.props REMOVE n._stub"
    )
    _COMPANY_REFRESH_FUND_CYPHER = (
        "UNWIND $rows AS row "
        "MATCH (f:InvestmentFund {gmr_id: row.gmr_id}) "
        "SET f += row.props REMOVE f._stub"
    )
    _COMPANY_MERGE_NON_FUND_CYPHER = (
        "UNWIND $rows AS row "
        "WITH row WHERE NOT EXISTS { "
        "MATCH (:InvestmentFund {gmr_id: row.gmr_id}) } "
        "MERGE (n:Company {gmr_id: row.gmr_id}) "
        "SET n += row.props REMOVE n._stub"
    )
    # entity_kind present and != FUND: relabel any InvestmentFund node
    # back to :Company in place (reverts an earlier fund labelling once
    # GLEIF states GENERAL), then merge as :Company.
    _COMPANY_REVERT_CYPHER = (
        "UNWIND $rows AS row "
        "OPTIONAL MATCH (f:InvestmentFund {gmr_id: row.gmr_id}) "
        "FOREACH (x IN CASE WHEN f IS NULL THEN [] ELSE [f] END | "
        "SET x:Company REMOVE x:InvestmentFund) "
        "WITH row "
        "MERGE (n:Company {gmr_id: row.gmr_id}) "
        "SET n += row.props REMOVE n._stub"
    )

    # Labels whose _key_field is not a full key on its own — a stub
    # MERGEd on that single field could alias distinct rows. Edges to
    # these keep the old MATCH-only behaviour.
    # A Listing's key is (ticker, venue) and an IRI carries only the
    # ticker: a stub minted from one would be a venue-less node no event
    # keys (fontem-neo4j-sink#281).
    # A LegalAct is written by fontem-api's CELLAR materializer, not by an
    # event, so nothing here would ever turn its stub into a real act.
    _STUB_UNSAFE_LABELS = frozenset({"ExchangeRate", "Listing", "LegalAct"})

    @classmethod
    def _stub_fragment(cls, var: str, label: str, field: str,
                       row_ref: str) -> str:
        """Cypher fragment: create a {_stub: true} placeholder when the
        endpoint doesn't exist yet, so a source-stated edge is never
        silently dropped (#269). The OPTIONAL MATCH uses the label
        disjunction (a relabeled :InvestmentFund must count as present —
        MERGEing :Company blindly would recreate the dual-label bug);
        the stub itself gets the IRI's base label, and the GLEIF
        entity_kind relabel corrects it later if needed. The entity's
        own upsert clears the flag (SET ... REMOVE n._stub)."""
        return (
            f"OPTIONAL MATCH ({var}0:{cls._match_label(label)} "
            f"{{ {field}: {row_ref} }}) "
            f"FOREACH (_ IN CASE WHEN {var}0 IS NULL THEN [1] ELSE [] END | "
            f"MERGE ({var}s:{cls._node_label(label)} "
            f"{{ {field}: {row_ref} }}) "
            f"SET {var}s._stub = true) "
        )

    # IRI segment → Neo4j node label, where they differ. The plain
    # Contract IRI segment must keep resolving to the notice-grain key
    # (ted_notice_id) forever — link_ted_modifications MODIFIES events
    # in the append-only log reference notices as id/Contract/<uuid>.
    # The Contract *entity* of the Contract/Notice model therefore gets
    # its own IRI segment (ContractEntity, keyed by contract_key) that
    # lands on the :Contract label.
    _NODE_LABEL_BY_IRI = {"ContractEntity": "Contract"}

    @classmethod
    def _node_label(cls, label: str) -> str:
        return cls._NODE_LABEL_BY_IRI.get(label, label)

    @classmethod
    def _match_label(cls, label: str) -> str:
        """Label expression for MATCHing an entity by graph identity.
        Corporate gmr_ids can live under :Company or :InvestmentFund
        (relabeled funds keep their gmr_id), so Company-IRI targets
        must match either label or fund edges silently vanish."""
        label = cls._node_label(label)
        return "Company|InvestmentFund" if label == "Company" else label

    @staticmethod
    def _rel_on_create(rel_type: str, direction: str) -> str:
        """ON CREATE side-effects per relationship type. NOTICE_OF
        increments the Contract entity's notice_count exactly when the
        edge is first created: offset commit is not transactional with
        the write, so a redelivered batch re-MERGEs the same edge and
        must not inflate the count."""
        if rel_type != "NOTICE_OF":
            return ""
        contract_var = "s" if direction == "from_target" else "t"
        return (f"ON CREATE SET {contract_var}.notice_count = "
                f"coalesce({contract_var}.notice_count, 0) + 1 ")

    @staticmethod
    def _name_clean_fragment(label: str, has_name: bool) -> str:
        """For Company/Authority/Person writes that include `name`, also
        materialise `name_clean = apoc.text.clean(name)`. This is
        the property the consolidator's resolver + dedup rules now
        look up via a range index — without this fragment they'd
        keep doing the function-on-property full scan that pinned
        each consolidate() to ~10s.

        Returns a Cypher SET fragment to append, or "" if N/A.
        """
        if label not in NAME_CLEAN_LABELS or not has_name:
            return ""
        return ", n.name_clean = apoc.text.clean(row.name)"

    def _flush_bracket(  # pylint: disable=too-many-locals

        self, label: str, writes: list[CypherWrite],
    ) -> None:
        if label in ("_SameAs", "_NotSameAs"):
            self._flush_equivalence_bracket(label, writes)
            return
        # PUT-replace semantics: drop everything with this label,
        # then MERGE the new set in.
        with self._driver.session() as session:
            session.run(
                f"""
                CALL {{ MATCH (n:{label}) DETACH DELETE n }}
                IN TRANSACTIONS OF 1000 ROWS
                """
            )
        # Group by primary-key shape (some labels mix); we expect
        # one shape per label so this is just a defensive bucket.
        if not writes:
            return
        first_keyset = tuple(sorted(writes[0].primary_key.keys()))
        rows = []
        for w in writes:
            row = {**w.primary_key, **w.set_props}
            rows.append(row)

        key_match = ", ".join(
            f"{k}: row.{k}" for k in first_keyset
        )
        set_clause = ", ".join(
            f"n.{k} = row.{k}"
            for k in writes[0].set_props.keys()
        ) or "n.gmr_id = n.gmr_id"  # no-op if no extra fields
        set_clause += self._name_clean_fragment(
            label, "name" in writes[0].set_props,
        )

        common_labels = set(writes[0].extra_labels or [])
        for _w in writes[1:]:
            common_labels &= set(_w.extra_labels or [])
        cypher = (
            f"UNWIND $rows AS row "
            f"MERGE (n:{label} {{ {key_match} }}) "
            f"SET {set_clause} "
            f"REMOVE n._stub"
            + self._label_set_clause(sorted(common_labels))
        )
        with self._driver.session() as session:
            session.run(cypher, rows=rows)

        # Apply extra_relationships separately. For Filing this
        # is the REPORTED edge from Company → Filing.
        for w in writes:
            for rel_type, target_iri, props in (w.extra_relationships or []):
                self._apply_relationship(label, w.primary_key,
                                         rel_type, target_iri, props)

    def _flush_equivalence_bracket(
        self, label: str, writes: list[CypherWrite],
    ) -> None:
        # Equivalences have no PUT-replace semantics; bracketed delivery
        # is just a batching hint. We don't pre-delete — the label in a
        # bracket names a virtual write kind, not a node label, so the
        # usual "DETACH DELETE everything with this label" would match
        # nothing at best and the wrong thing at worst.
        apply = (self._apply_same_as if label == "_SameAs"
                 else self._apply_not_same_as)
        for w in writes:
            apply(w)

    def _apply_batch(self, writes: list[CypherWrite]) -> None:
        """Apply a run of non-bracketed writes in UNWIND-grouped passes
        instead of one session.run() per event. Order within the batch
        is preserved: nodes are MERGEd first (so same-batch edges
        resolve), then their extra-relationships, then typed
        relationships, then SameAs."""
        same_as = [w for w in writes if w.label == "_SameAs"]
        not_same_as = [w for w in writes if w.label == "_NotSameAs"]
        typed_rels = [w for w in writes if w.label == "_Relationship"]
        chains = [w for w in writes if w.label == "_ContractChain"]
        titles = [w for w in writes if w.label == translations.LABEL]
        derived = [w for w in writes if w.label == text_derivations.LABEL]
        retirements = [w for w in writes if w.label == retire.LABEL]
        listing_retirements = [w for w in writes if w.label == RETIRE_LISTING]
        unlinks = unlinks_still_standing(writes)
        nodes = [w for w in writes
                 if w.label not in ("_SameAs", "_NotSameAs", "_Relationship",
                                    "_ContractChain", translations.LABEL,
                                    text_derivations.LABEL, retire.LABEL,
                                    retire_register.LABEL,
                                    retract.REL_LABEL, retract.ENTITY_LABEL,
                                    RETIRE_LISTING, UNLINK_LISTING)]
        rel_items = self._flush_nodes(nodes)
        register_edges.clear(self._driver, nodes)
        # A re-published register contract may restate its price; the
        # contract it covers shows it (register_values).
        register_values.restate_after_batch(self._driver, nodes)
        self._flush_extra_relationships(rel_items)
        # After the NOTICE_OF edges: the chain step needs the notice, its
        # entity and that edge in place.
        self._apply_contract_chains(chains)
        # After the chain step, which may move a notice to another entity:
        # a TED contract keeps the winners and bidders its notices name now.
        dropped = ted_winners.reconcile(self._driver, nodes)
        if dropped:
            logger.info("dropped %d awards and bids no notice names", dropped)
        # TED's own value is settled: does the register's still stand in?
        register_values.restate_for_notices(self._driver, nodes)
        # After the entities and their roll-up: a translation applies only
        # to the title the entity shows once this batch has landed.
        if titles:
            translations.apply_title_translations(self._driver, titles)
        # Likewise a summary or translation of a longer text: it applies to
        # the text the entity holds once this batch has landed.
        if derived:
            text_derivations.apply_text_derivations(self._driver, derived)
        self._flush_typed_relationships(typed_rels)
        # SameAs before NotSameAs: within one batch a retraction must be
        # able to delete an assertion made earlier in the same batch, and
        # applying them the other way round would leave the edge behind.
        for w in same_as:
            self._apply_same_as(w)
        for w in not_same_as:
            self._apply_not_same_as(w)
        # Last: a notice upserted earlier in the batch is retired after it
        # lands, as it would be one event at a time.
        if retirements:
            retire.apply_retirements(self._driver, retirements)
        retire_register.apply_retirements(self._driver, writes)
        # A dataset's retractions after its upserts in the batch.
        self._apply_retractions(writes)
        # After the batch's Listings and their LISTED_AS edges: a ticker
        # retired in the same batch it was listed in ends up inactive, as
        # it would one event at a time.
        if listing_retirements:
            retire_listings(self._driver, listing_retirements)
        # After the batch's LISTED_AS edges: a link made in the batch goes too.
        if unlinks:
            apply_unlinks(self._driver, unlinks)

    _collapse_node_writes = staticmethod(collapse_node_writes)

    def _flush_nodes(self, nodes: list[CypherWrite]) -> list:
        """UNWIND-MERGE node writes grouped by (label, key-shape,
        extra-labels), collapsing same-key writes first. Returns the
        flattened extra-relationship items to flush next."""
        merged = self._collapse_node_writes(nodes)
        self._flush_node_groups(merged)
        rel_items: list = []
        for w in merged:
            for rel_type, target_iri, props in (w.extra_relationships or []):
                rel_items.append(
                    (w.label, w.primary_key, rel_type, target_iri, props))
        return rel_items

    def _flush_node_groups(self, merged: list[CypherWrite]) -> None:
        """One UNWIND-MERGE per (label, key-shape, extra-labels,
        clear-set, guard) bucket."""
        groups: dict = defaultdict(list)
        for w in merged:
            gkey = (w.label,
                    tuple(sorted(w.primary_key.keys())),
                    tuple(w.extra_labels or []),
                    tuple(w.clear_props or []),
                    w.guard_prop)
            groups[gkey].append(w)
        for (label, keyset, extra_labels, clear_props,
             guard_prop), ws in groups.items():
            self._unwind_merge_nodes(label, keyset, list(extra_labels), ws,
                                     clear_props=list(clear_props),
                                     guard_prop=guard_prop)

    def _unwind_merge_nodes(  # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
        self, label, keyset, extra_labels, writes, clear_props=None,
        guard_prop=None,
    ) -> None:
        key_match = ", ".join(f"{k}: row.{k}" for k in keyset)
        rows = []
        for w in writes:
            row = {k: w.primary_key[k] for k in keyset}
            row["props"] = w.set_props
            if guard_prop:
                row["always"] = w.always_props or {}
            rows.append(row)
        if label == "InvestmentFund":
            with self._driver.session() as session:
                session.run(self._IFUND_MERGE_CYPHER, rows=rows)
            return
        if label == "Company":
            # Its statements only SET n += row.props, where a null removes.
            for row in rows if clear_props else ():
                row["props"] = {**row["props"], **dict.fromkeys(clear_props)}
            self._merge_company_rows(rows, extra_labels)
            return
        if guard_prop:
            self._unwind_merge_guarded(label, key_match, rows, guard_prop)
            return
        clear_clause = ""
        if clear_props:
            # SET += never deletes; quarantined values rendered before
            # the quarantine event must be removed explicitly.
            clear_clause = " REMOVE " + ", ".join(
                f"n.{f}" for f in clear_props)
        cypher = (
            f"UNWIND $rows AS row "
            f"MERGE (n:{label} {{ {key_match} }}) "
            f"SET n += row.props"
            f"{clear_clause}"
            # The bracket path always cleared the stub flag; this path
            # never did, so a Contract/Notice minted as a {_stub: true}
            # placeholder by an edge kept the flag after its real event
            # arrived. Clear it here too.
            f" REMOVE n._stub"
        )
        if label in NAME_CLEAN_LABELS:
            # Materialise name_clean for the resolver range index, but
            # only when this row carries a name — rows in one group can
            # now vary since SET uses += row.props.
            cypher += (
                " SET n.name_clean = CASE WHEN row.props.name IS NOT NULL "
                "THEN apoc.text.clean(row.props.name) ELSE n.name_clean END"
            )
        cypher += self._label_set_clause(extra_labels)
        with self._driver.session() as session:
            session.run(cypher, rows=rows)

    def _unwind_merge_guarded(self, label, key_match, rows,
                              guard_prop) -> None:
        """High-water-mark write: `always` props apply unconditionally,
        the display props only when this row's guard value is >= the
        node's (string compare; ISO dates order correctly; absent
        compares as ''). FOREACH-CASE is the conditional-SET idiom —
        MERGE row-by-row keeps sequential semantics inside one UNWIND,
        so replay and out-of-order delivery converge on the latest
        notice."""
        cypher = (
            f"UNWIND $rows AS row "
            f"MERGE (n:{label} {{ {key_match} }}) "
            f"SET n += row.always "
            f"FOREACH (_ IN CASE WHEN "
            f"coalesce(row.props.{guard_prop}, '') >= "
            f"coalesce(n.{guard_prop}, '') THEN [1] ELSE [] END | "
            f"SET n += row.props) "
            f"REMOVE n._stub"
        )
        with self._driver.session() as session:
            session.run(cypher, rows=rows)

    def _merge_company_rows(self, rows, extra_labels) -> None:
        """Merge UpsertCompany rows, partitioned by the GLEIF-stated
        entity_kind so the node lands under the correct label:
          FUND        -> relabel-to-fund (_IFUND_MERGE_CYPHER)
          non-FUND    -> relabel-to-company revert (_COMPANY_REVERT)
          unknown     -> label untouched (refresh both shapes)
        Only GLEIF sets entity_kind, so most rows (EDGAR, TED, etc.)
        fall in the 'unknown' bucket and never move an existing label."""
        funds, reverts, unknown = [], [], []
        for row in rows:
            kind = (row["props"] or {}).get("entity_kind")
            if kind == "FUND":
                funds.append(row)
            elif kind is not None:
                reverts.append(row)
            else:
                unknown.append(row)
        clean = (
            " SET n.name_clean = CASE WHEN row.props.name IS NOT NULL "
            "THEN apoc.text.clean(row.props.name) ELSE n.name_clean END"
        )
        labels = self._label_set_clause(extra_labels)
        with self._driver.session() as session:
            if funds:
                session.run(self._IFUND_MERGE_CYPHER + clean + labels,
                            rows=funds)
            if reverts:
                session.run(self._COMPANY_REVERT_CYPHER + clean + labels,
                            rows=reverts)
            if unknown:
                # label-agnostic refresh: update whichever shape exists,
                # create as :Company only if neither does.
                session.run(self._COMPANY_REFRESH_FUND_CYPHER, rows=unknown)
                session.run(
                    self._COMPANY_MERGE_NON_FUND_CYPHER + clean + labels,
                    rows=unknown)

    def _flush_extra_relationships(  # pylint: disable=too-many-locals
        self, rel_items: list,
    ) -> None:
        """Batch the Company/Authority/Contract extra-relationship edges
        by (src_label, src-key-shape, tgt_label, rel_type, direction)
        into one UNWIND MATCH+MERGE per group."""
        groups: dict = defaultdict(list)
        for src_label, src_key, rel_type, target_iri, props in sole.last_sole(rel_items):
            tgt_label, tgt_key = self._iri_to_label_key(target_iri)
            if (tgt_label == src_label
                    and src_key.get(self._key_field(src_label)) == tgt_key):
                continue
            edge_props = dict(props)
            direction = edge_props.pop("_direction", "from_source")
            gkey = (src_label, tuple(sorted(src_key.keys())), tgt_label, rel_type,
                    direction, edge_props.pop("_sole", False) and direction == "from_source")
            groups[gkey].append((src_key, tgt_key, edge_props))
        for gkey, items in groups.items():
            src_label, src_keyset, tgt_label, rel_type, direction, only = gkey
            src_match = ", ".join(f"{k}: row.{k}" for k in src_keyset)
            tgt_field = self._key_field(tgt_label)
            if direction == "from_target":
                arrow = f"(t)-[r:{rel_type}]->(s)"
            else:
                arrow = f"(s)-[r:{rel_type}]->(t)"
            # The source is the event's own node (MERGEd earlier in
            # this same batch); only the target can be missing.
            stub = ("" if tgt_label in self._STUB_UNSAFE_LABELS
                    else self._stub_fragment(
                        "t", tgt_label, tgt_field, "row.tgt_key")
                    + "WITH s, row ")
            cypher = (
                f"UNWIND $rows AS row "
                f"MATCH (s:{src_label} {{ {src_match} }}) "
                + stub +
                f"MATCH (t:{self._match_label(tgt_label)} "
                f"{{ {tgt_field}: row.tgt_key }}) "
                f"MERGE {arrow} "
                + self._rel_on_create(rel_type, direction)
                + "SET r += row.props"
                + sole.drop_others(rel_type, only)
            )
            rows = [{**src_key, "tgt_key": tgt_key, "props": p}
                    for src_key, tgt_key, p in items]
            with self._driver.session() as session:
                session.run(cypher, rows=rows)

    def _flush_typed_relationships(  # pylint: disable=too-many-locals
        self, writes: list[CypherWrite],
    ) -> None:
        """Batch UpsertRelationship (_Relationship) events by
        (src_label, dst_label, rel_type) into one UNWIND MATCH+MERGE
        per group."""
        groups: dict = defaultdict(list)
        for w in writes:
            a_label, a_key = self._iri_to_label_key(w.primary_key["src_iri"])
            b_label, b_key = self._iri_to_label_key(w.primary_key["dst_iri"])
            if (a_label, a_key) == (b_label, b_key):
                continue
            rel_type = self._predicate_to_rel_type(w.primary_key["predicate"])
            groups[(a_label, b_label, rel_type)].append(
                (a_key, b_key, w.set_props))
        for (a_label, b_label, rel_type), items in groups.items():
            a_field = self._key_field(a_label)
            b_field = self._key_field(b_label)
            # Neither endpoint is guaranteed to exist (both are
            # foreign to the event) — stub whichever is missing.
            stub_a = ("" if a_label in self._STUB_UNSAFE_LABELS
                      else self._stub_fragment("a", a_label, a_field, "row.ak")
                      + "WITH row ")
            stub_b = ("" if b_label in self._STUB_UNSAFE_LABELS
                      else self._stub_fragment("b", b_label, b_field, "row.bk")
                      + "WITH row ")
            cypher = (
                "UNWIND $rows AS row "
                + stub_a + stub_b +
                f"MATCH (a:{self._match_label(a_label)} {{ {a_field}: row.ak }}) "
                f"MATCH (b:{self._match_label(b_label)} {{ {b_field}: row.bk }}) "
                f"MERGE (a)-[r:{rel_type}]->(b) "
                f"SET r += row.props" + edge_stamp(rel_type)
            )
            rows = [{"ak": ak, "bk": bk, "props": props}
                    for ak, bk, props in items]
            with self._driver.session() as session:
                session.run(cypher, rows=rows)

    def _apply_contract_chains(self, writes: list[CypherWrite]) -> None:
        """Link → adopt → roll up (see neo4j_sink.chain)."""
        apply_contract_chains(self._driver, writes)

    def _apply_one(self, w: CypherWrite) -> None:
        """Per-event MERGE for events delivered outside a
        bracket (consolidator outputs, etc.)."""
        if w.label == "_ContractChain":
            self._apply_contract_chains([w])
            return
        if w.label == translations.LABEL:
            translations.apply_title_translations(self._driver, [w])
            return
        if w.label == text_derivations.LABEL:
            text_derivations.apply_text_derivations(self._driver, [w])
            return
        if w.label == "_SameAs":
            self._apply_same_as(w)
            return
        if w.label == "_NotSameAs":
            self._apply_not_same_as(w)
            return
        if w.label == "_Relationship":
            self._apply_typed_relationship(w)
            return

        keyset = tuple(sorted(w.primary_key.keys()))
        key_match = ", ".join(f"{k}: ${k}" for k in keyset)
        set_clause = ", ".join(
            f"n.{k} = ${k}_val" for k in w.set_props.keys()
        )
        # Append the name_clean materialisation when applicable.
        # The fragment uses $name_val (already in params from the
        # set_props loop above) so no extra parameter wiring needed.
        clean_frag = self._name_clean_fragment(
            w.label, "name" in w.set_props,
        )
        if clean_frag:
            # Per-event MERGE uses $param_val style, not row.X — fix
            # the fragment for that case.
            clean_frag = clean_frag.replace("row.name", "$name_val")
            set_clause = (set_clause + clean_frag) if set_clause else clean_frag.lstrip(", ")
        params = {**w.primary_key,
                  **{f"{k}_val": v for k, v in w.set_props.items()}}
        cypher = (
            f"MERGE (n:{w.label} {{ {key_match} }}) "
            + (f"SET {set_clause}" if set_clause else "")
            + ((" REMOVE " + ", ".join(f"n.{f}" for f in w.clear_props))
               if w.clear_props else "")
            + self._label_set_clause(w.extra_labels)
        )
        with self._driver.session() as session:
            session.run(cypher, params)
        for rel_type, target_iri, props in (w.extra_relationships or []):
            self._apply_relationship(w.label, w.primary_key,
                                     rel_type, target_iri, props)

    def _apply_same_as(self, w: CypherWrite) -> None:
        """AssertSameAs -> a :SAME_AS edge between the two nodes.

        `reviewed` is deliberately NOT set. AssertSameAs once meant "the
        consolidator matched these" and this sink stamped reviewed=false
        so the review queue would pick the edge up — which made a guess
        indistinguishable from a conclusion for anything traversing the
        type. Proposals are :SAME_AS_CANDIDATE, written by the
        consolidator and never emitted; a :SAME_AS edge means the
        equivalence was asserted. That distinction is load-bearing now
        that the read path merges entities along this type.

        MATCH-only, no stub creation: :SAME_AS is DERIVED from entities
        the consolidator read out of this graph, so if an endpoint has
        since vanished the assertion is void and dropping it is correct.
        Stubs exist for source-STATED facts (awards, filings, ownership)
        that must never be lost to ingest-order timing.
        """
        a_label, a_key = self._iri_to_label_key(w.primary_key["a_iri"])
        b_label, b_key = self._iri_to_label_key(w.primary_key["b_iri"])
        if not self._same_as_labels_ok(a_label, b_label):
            logger.warning(
                "AssertSameAs across labels (%s vs %s); skipping",
                a_label, b_label,
            )
            return
        if a_key == b_key:
            # A same-as of an entity with itself is a degenerate
            # consolidator proposal; a self-loop trips
            # refs.sameas_no_selfloop and carries no information — and
            # would make an identity-class traversal revisit its start.
            logger.debug("AssertSameAs self-reference (%s/%s); skipping",
                         a_label, a_key)
            return
        with self._driver.session() as session:
            session.run(
                f"MATCH (a:{self._match_label(a_label)}), "
                f"(b:{self._match_label(b_label)}) "
                f"WHERE a.{self._key_field(a_label)} = $ak "
                f"  AND b.{self._key_field(b_label)} = $bk "
                f"MERGE (a)-[r:SAME_AS]->(b) "
                f"SET r += $props, r.origin = 'event'",
                ak=a_key, bk=b_key, props=w.set_props,
            )

    @staticmethod  # Company+Authority: one public body, two sources (gitops#765)
    def _same_as_labels_ok(a_label: str, b_label: str) -> bool:
        return a_label == b_label or {a_label, b_label} == {"Company", "Authority"}

    def _apply_not_same_as(self, w: CypherWrite) -> None:
        """RetractSameAs: record the correction in Neo4j.

        The settled candidate goes and :NOT_SAME_AS stays behind as the
        durable block. Without that block the consolidator's rules —
        which are deterministic — would re-propose the same pair on the
        next sweep, so the correction would silently undo itself.

        The assertion itself is dropped too. It exists in both stores now
        — owl:sameAs in Virtuoso, :SAME_AS here — because the read path
        resolves an identity class by traversing this type, so a
        retracted edge left behind would keep two entities merged on
        every view that follows it.
        """
        a_label, a_key = self._iri_to_label_key(w.primary_key["a_iri"])
        b_label, b_key = self._iri_to_label_key(w.primary_key["b_iri"])
        if not self._same_as_labels_ok(a_label, b_label) or a_key == b_key:
            logger.warning(
                "RetractSameAs across labels or self-referential "
                "(%s/%s vs %s/%s); skipping",
                a_label, a_key, b_label, b_key,
            )
            return
        with self._driver.session() as session:
            session.run(
                f"MATCH (a:{self._match_label(a_label)}), "
                f"(b:{self._match_label(b_label)}) "
                f"WHERE a.{self._key_field(a_label)} = $ak "
                f"  AND b.{self._key_field(b_label)} = $bk "
                # Undirected on both: which side the consolidator
                # treated as the source is arbitrary, and a retraction
                # must find the edge whichever way it was written.
                #
                # The :SAME_AS delete is the half that matters most now
                # that the read path traverses the type to resolve an
                # identity class. Leaving a retracted edge in place would
                # keep merging two entities the reviewer just separated,
                # on every profile and every explorer view.
                f"OPTIONAL MATCH (a)-[c:SAME_AS_CANDIDATE]-(b) DELETE c "
                f"WITH a, b "
                f"OPTIONAL MATCH (a)-[s:SAME_AS]-(b) DELETE s "
                f"WITH a, b "
                f"MERGE (a)-[n:NOT_SAME_AS]->(b) SET n += $props",
                ak=a_key, bk=b_key, props=w.set_props,
            )

    def _apply_typed_relationship(self, w: CypherWrite) -> None:
        """UpsertRelationship → resolve both IRIs to (label, key)
        and MERGE a relationship of the given predicate name. The
        predicate is sanitised (alphanumeric + underscore) and
        UPPER_SNAKE_CASE'd to match Neo4j relationship-type
        conventions."""
        a_label, a_key = self._iri_to_label_key(w.primary_key["src_iri"])
        b_label, b_key = self._iri_to_label_key(w.primary_key["dst_iri"])
        # Never create a self-relationship (e.g. GLEIF self-consolidation,
        # where a company is reported as SUBSIDIARY_OF itself).
        if (a_label, a_key) == (b_label, b_key):
            return
        rel_type = self._predicate_to_rel_type(w.primary_key["predicate"])
        a_field = self._key_field(a_label)
        b_field = self._key_field(b_label)
        stub_a = ("" if a_label in self._STUB_UNSAFE_LABELS
                  else self._stub_fragment("a", a_label, a_field, "$ak")
                  + "WITH 1 AS _a ")
        stub_b = ("" if b_label in self._STUB_UNSAFE_LABELS
                  else self._stub_fragment("b", b_label, b_field, "$bk")
                  + "WITH 1 AS _b ")
        with self._driver.session() as session:
            session.run(
                stub_a + stub_b +
                f"MATCH (a:{self._match_label(a_label)} "
                f"{{ {a_field}: $ak }}) "
                f"MATCH (b:{self._match_label(b_label)} "
                f"{{ {b_field}: $bk }}) "
                f"MERGE (a)-[r:{rel_type}]->(b) "
                f"SET r += $props" + edge_stamp(rel_type),
                ak=a_key, bk=b_key, props=w.set_props,
            )

    @staticmethod
    def _label_set_clause(extra_labels) -> str:
        """Cypher fragment that adds sanitised secondary labels to `n`.
        Labels can't be parameterised, so they're interpolated — hence
        the strict alphanumeric/underscore filter."""
        if not extra_labels:
            return ""
        safe = [re.sub(r"\W", "", lbl) for lbl in extra_labels]
        return "".join(f" SET n:`{lbl}`" for lbl in safe if lbl)

    @staticmethod
    def _predicate_to_rel_type(predicate: str) -> str:
        """Map a fontem ontology predicate to a Neo4j rel-type name.
        ``parentOf`` → ``PARENT_OF``; ``http://.../represents`` → ``REPRESENTS``."""
        # Strip any IRI prefix.
        local = predicate.rsplit("#", 1)[-1].rsplit("/", 1)[-1]
        # camelCase → UPPER_SNAKE_CASE.
        out = []
        for ch in local:
            if ch.isupper() and out and out[-1].islower():
                out.append("_")
            out.append(ch)
        cleaned = "".join(c if c.isalnum() else "_" for c in "".join(out))
        return cleaned.upper().strip("_") or "RELATED_TO"

    def _apply_relationship(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self, src_label: str, src_key: dict,
        rel_type: str, target_iri: str, props: dict,
    ) -> None:
        # All five params carry distinct, non-mergeable meaning:
        # src_label + src_key locate the source node, rel_type names
        # the edge, target_iri identifies the destination, props are
        # edge attributes. A dataclass wrapper just renames the
        # indirection at every call site.
        tgt_label, tgt_key = self._iri_to_label_key(target_iri)
        # Guard against a self-edge (src node == target node).
        if tgt_label == src_label and src_key.get(self._key_field(src_label)) == tgt_key:
            return
        direction = props.pop("_direction", "from_source")
        src_match = ", ".join(f"{k}: ${k}" for k in src_key.keys())
        tgt_field = self._key_field(tgt_label)
        # Stub a missing target + match via the label disjunction (this
        # path previously used the bare label, so fund-relabeled targets
        # were silently missed here too).
        stub = ("" if tgt_label in self._STUB_UNSAFE_LABELS
                else self._stub_fragment(
                    "t", tgt_label, tgt_field, "$tgt_key")
                + "WITH 1 AS _t ")
        arrow = (f"(t)-[r:{rel_type}]->(s)" if direction == "from_target"
                 else f"(s)-[r:{rel_type}]->(t)")
        cypher = (
            stub +
            f"MATCH (s:{src_label} {{ {src_match} }}) "
            f"MATCH (t:{self._match_label(tgt_label)} "
            f"{{ {tgt_field}: $tgt_key }}) "
            f"MERGE {arrow} "
            + self._rel_on_create(rel_type, direction)
            + "SET r += $props"
            + sole.drop_others(rel_type, props.pop("_sole", False) and direction == "from_source")
        )
        with self._driver.session() as session:
            session.run(cypher, **src_key, tgt_key=tgt_key, props=props)

    def _apply_retractions(self, writes: list[CypherWrite]) -> None:
        """RetractRelationship then RetractMintedEntity (neo4j_sink.retract):
        the edges first, so a node they were the last links of can go after
        them."""
        edges = [w for w in writes if w.label == retract.REL_LABEL]
        if edges:
            retract.apply_relationship_retractions(
                self._driver, edges, self._locate, self._predicate_to_rel_type)
        entities = [w for w in writes if w.label == retract.ENTITY_LABEL]
        if entities:
            retract.apply_entity_retractions(
                self._driver, entities, self._locate,
                lambda iri: self._iri_to_label_key(iri)[0])

    @classmethod
    def _locate(cls, iri: str) -> tuple[str, str, str]:
        """An entity IRI as (label expression to MATCH, key property, key)."""
        label, key = cls._iri_to_label_key(iri)
        return cls._match_label(label), cls._key_field(label), key

    @staticmethod
    def _iri_to_label_key(iri: str) -> tuple[str, str]:
        # http://data.fontem.eu/id/<Label>/<key>
        suffix = iri.rsplit("/id/", 1)[-1]
        label, _, key = suffix.partition("/")
        return label, key

    _KEY_FIELD_BY_LABEL = {
        "SanctionedEntity": "entity_id",
        "Sanction": "entity_id",
        "Filing": "filing_iri",
        "Listing": "ticker",
        "Authority": "authority_id",
        # Legacy IRI segment: notices were :Contract nodes keyed by
        # ted_notice_id; old MODIFIES / quarantine events resolve
        # through this forever.
        "Contract": "ted_notice_id",
        # Contract/Notice model: the entity IRI segment (label
        # :Contract via _NODE_LABEL_BY_IRI) keys by contract_key; the
        # :Notice node keeps the notice key.
        "ContractEntity": "contract_key",
        "Notice": "ted_notice_id",
        # Framework agreement (C6): keyed by the establishing procedure,
        # the same value a call-off's UpsertContract carries as
        # framework_id. Unique-constrained by
        # migrations/framework_agreement_constraints_2026_09.py.
        "FrameworkAgreement": "framework_id",
        "Cpv": "code",
        "Nuts": "code",
        "Programme": "code",
        "Fund": "code",
        "Mic": "code",
        "FirdsInstrument": "code",
        # Goods trade (UpsertTradeFlow): the flow's endpoints are taxonomy
        # codes, systems 'country' (ISO alpha-2) and 'hs-code' (CN).
        "Country": "code",
        "HsCode": "code",
        "TradeFlow": "flow_id",
        "TradeTotal": "total_id",
        # Sourced timeline events (conflicts.py): UCDP's conflict_id and
        # the COW territorial change number.
        "ArmedConflict": "conflict_id",
        "TerritorialChange": "change_id",
        **PARLIAMENT_KEYS,
        "Venue": "mic",  # UpsertVenue (venue.py), the ISO 10383 MIC
        # The source catalogue (catalogue.py): a :DataSource by its slug,
        # a :SourceCategory by its id. Unique-constrained by
        # migrations/source_catalogue_constraints_2026_12.py.
        "DataSource": "source_id",
        "SourceCategory": "category_id",
        "ExchangeRate": "date",  # composite key, but date is the discriminator
    }

    @classmethod
    def _key_field(cls, label: str) -> str:
        return cls._KEY_FIELD_BY_LABEL.get(label, "gmr_id")
