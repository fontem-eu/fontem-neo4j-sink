"""Event payload → Cypher MERGE statements.

The Neo4j sink mirrors the Virtuoso sink's renderer registry,
but emits Cypher fragments instead of triples. Each renderer
returns ``(cypher, params)`` — the sink batches multiple events
in one transaction with a list of params.

For the bracket case we batch the same way: accumulate
``(cypher, params)`` between Begin/End and execute as one
``UNWIND $rows AS row`` per node label, plus a `DETACH DELETE`
prelude that wipes anything currently carrying the label.

Per-entity (no bracket) updates fire one MERGE statement each.
"""
from __future__ import annotations

import datetime
from typing import Callable

from fontem_event_schemas.integrity import contract_red_flags

from neo4j_sink.cleaning import (
    CONTRACT_FRAMEWORK_FIELDS,
    call_off_edge,
    render_upsert_framework_agreement,
    withheld_suppliers,
)
from neo4j_sink.identity import (
    render_assert_same_as,
    render_retract_same_as,
)
# Re-exported: CypherWrite lived here until identity.py needed it
# too, and every caller and test imports it from this module.
from neo4j_sink.chain import render_contract_chain
from neo4j_sink import text_derivations
from neo4j_sink.petitions import render_upsert_petition
from neo4j_sink.trade import render_upsert_trade_flow, render_upsert_trade_total
from neo4j_sink.conflicts import (
    render_upsert_armed_conflict, render_upsert_territorial_change)
from neo4j_sink import translations as title_translations
from neo4j_sink.retire import render_retire_contract_notice
from neo4j_sink.writes import CypherWrite


def render_upsert_company(p: dict) -> CypherWrite:
    return CypherWrite(
        label="Company",
        primary_key={"gmr_id": p["gmr_id"]},
        set_props={
            k: p[k] for k in (
                "name", "country", "lei", "vat", "cik",
                "active", "legal_form", "postal_code",
                # GLEIF identity block (verbatim; entity_kind drives the
                # :Company/:InvestmentFund label in the sink merge).
                "entity_kind", "registered_as", "registered_at",
                "jurisdiction", "registration_status",
                "entity_creation_date", "address", "city", "region",
                "hq_address", "hq_city", "hq_region", "hq_country",
                "hq_postal_code", "aliases",
            ) if p.get(k) is not None
        },
    )


def render_upsert_investment_fund(p: dict) -> CypherWrite:
    """Pooled investment vehicle. Shares the Company gmr_id namespace
    (same UUID5 derivation) — the sink's merge layer relabels an
    existing :Company node in place rather than creating a sibling,
    so the entity keeps its identity and every edge."""
    return CypherWrite(
        label="InvestmentFund",
        primary_key={"gmr_id": p["gmr_id"]},
        set_props={
            k: p[k] for k in (
                "name", "country", "lei", "active",
                "legal_form", "fund_type",
            ) if p.get(k) is not None
        },
    )


def render_upsert_sanctioned_entity(p: dict) -> CypherWrite:
    set_props = {
        "eu_reference": p["eu_reference"],
        "name": p.get("name"),
        "aliases": list(p.get("aliases") or ()),
        "nationality": p.get("nationality"),
        "designation_date": p.get("designation_date"),
        "sanction_regime": p.get("sanction_regime"),
        "legal_basis": p.get("legal_basis"),
        "listing_reason": p.get("listing_reason"),
        # person|entity; absent on pre-2026-07-14 events (all entities then)
        "subject_type": p.get("subject_type"),
    }
    return CypherWrite(
        label="SanctionedEntity",
        primary_key={"entity_id": p["entity_id"]},
        set_props={k: v for k, v in set_props.items() if v is not None},
    )


def render_upsert_filing(p: dict) -> "CypherWrite | None":
    """Filing is keyed by (gmr_id, year) per the Neo4j-era schema.
    Source is on the node, not in the key — Filing-EDGAR and
    Filing-ESEF for the same company-year overwrite each other
    here (matches today's behaviour; the de-collision is in
    Virtuoso where the IRI carries source).
    """
    year = int(p["year"])
    # Refuse an implausible fiscal year (botched XBRL period-end like 2039).
    # Mirrors the loader guard so even a queue reprocess of old events can't
    # replay junk years into the graph.
    if not 1990 <= year <= datetime.date.today().year + 1:
        return None
    set_props = {
        "source": p["source"],
        **{k: p[k] for k in (
            "filing_date", "revenue", "gross_profit",
            "operating_income", "net_income", "eps",
            "total_assets", "total_liabilities", "equity",
            "cash_and_equivalents", "cash", "capex",
            "operating_cashflow", "free_cashflow",
            "current_assets", "current_liabilities",
            "shares_outstanding", "long_term_debt",
            "interest_expense", "income_tax_expense",
            "depreciation_amortization", "inventory",
        ) if p.get(k) is not None},
    }
    return CypherWrite(
        label="FinancialYear",
        primary_key={"gmr_id": p["gmr_id"], "year": int(p["year"])},
        set_props=set_props,
        extra_relationships=[
            (
                "REPORTED",
                f"http://data.fontem.eu/id/Company/{p['gmr_id']}",
                {"year": int(p["year"]), "_direction": "from_target"},
            ),
        ],
    )


# A Listing is a symbol on a venue. Keyed by ticker alone, every venue of a
# symbol and every company using it anywhere shared one node, its exchange
# whichever came last: Mota-Engil's EGL sat on ER with no Lisbon venue, and
# Dassault Aviation priced as Ameriprise because AMP on a US venue and
# Amplifon's AMP were one node (fontem-neo4j-sink#281, 2026-11-22).
RETIRE_LISTING = "_RetireListing"


def listing_venue(p: dict) -> str:
    """The venue half of a Listing's key: its MIC, else its exchange code,
    else "" (MERGE cannot match on null).

    A ticker that is the instrument's own ISIN (FIRDS) names the instrument,
    not a symbol on a venue, so it keeps one node across the venues FIRDS
    lists it on: "".
    """
    if p.get("isin") and p["ticker"] == p["isin"]:
        return ""
    return (p.get("mic") or p.get("exchange") or "").strip()


def render_upsert_listing(p: dict) -> CypherWrite:
    """Listing keyed by (ticker, venue); the company owns it through a
    LISTED_AS edge. Downstream price and financial readers join via the
    Listing node, not through a property fan-out on Company.

    A deactivation that names no venue (load_openfigi retiring a suspect
    ticker) is about the company's ticker on every venue: it becomes a
    _RetireListing write on the nodes that exist, rather than a new
    venue-less node it would otherwise create.
    """
    if (p.get("active") is False and not p.get("mic")
            and not p.get("exchange")):
        return CypherWrite(
            label=RETIRE_LISTING,
            primary_key={"ticker": p["ticker"],
                         "company_gmr_id": p["company_gmr_id"]},
            set_props={},
        )
    set_props = {
        k: p[k] for k in (
            "exchange", "currency", "active", "isin", "mic",
            "security_type",
        ) if p.get(k) is not None
    }
    return CypherWrite(
        label="Listing",
        primary_key={"ticker": p["ticker"], "venue": listing_venue(p)},
        set_props=set_props,
        extra_relationships=[
            (
                "LISTED_AS",
                f"http://data.fontem.eu/id/Company/{p['company_gmr_id']}",
                {"_direction": "from_target"},
            ),
        ],
    )


def render_upsert_authority(p: dict) -> CypherWrite:
    set_props = {
        k: p[k] for k in (
            "name", "country", "authority_type", "national_id",
            "url", "postal_code", "city", "nuts",
        ) if p.get(k) is not None
    }
    return CypherWrite(
        label="Authority",
        primary_key={"authority_id": p["authority_id"]},
        set_props=set_props,
    )


def render_translate_authority_name(p: dict) -> "CypherWrite | None":
    """Multilingual name enrichment for an existing :Authority node.

    The translations land as ``name_<lang>`` props (e.g. name_de,
    name_fr) alongside ``name_lang`` (the source language) and
    ``multilingual_updated_at``. The sink applies these via
    ``SET n += props`` — additive, so it neither clobbers the
    authority's other props nor is clobbered by a later
    UpsertAuthority (which only sets `name`, never `name_<lang>`).
    Mirrors the old direct-write ETL's
    ``SET a += row.props, a.name_lang=…, a.multilingual_updated_at=…``.
    """
    translations = p.get("translations") or {}
    if not translations:
        return None
    set_props = {f"name_{lang}": val for lang, val in translations.items() if val}
    if p.get("source_lang"):
        set_props["name_lang"] = p["source_lang"]
    if p.get("translated_at"):
        set_props["multilingual_updated_at"] = p["translated_at"]
    return CypherWrite(
        label="Authority",
        primary_key={"authority_id": p["authority_id"]},
        set_props=set_props,
    )


# Monetary props withheld when a contract value is quarantined. The
# reason decides the blast radius: a published 0 (zero_value) poisons
# only the awarded-value fields — the estimate may be real — while the
# hard-review reasons make every monetary signal suspect.
_QUARANTINE_CLEARS: dict[str, tuple[str, ...]] = {
    "zero_value": ("value_eur", "value_original", "value_currency"),
}
_QUARANTINE_CLEARS_DEFAULT: tuple[str, ...] = (
    "value_eur", "value_original", "value_currency",
    "estimated_value_eur", "value_payable_eur",
    "value_before_eur", "value_before_original",
)

# The awarded-value props a `no_awarded_value` emit withholds. The loader
# blanks value_eur/value_original locally (a stray, often sign-flipped
# figure), but SET n += props never DELETES, so an award value rendered by
# an earlier emit survives unless we clear it explicitly.
_NO_AWARDED_VALUE_CLEARS: tuple[str, ...] = (
    "value_eur", "value_original", "value_currency",
)

# The quarantine marker itself. A non-quarantined re-emit must strip a
# marker an earlier quarantine / backfill event left behind, or the node
# reads as quarantined forever while carrying a healthy value
# (values.quarantined_carries_no_value).
_QUARANTINE_MARKER: tuple[str, ...] = (
    "value_quarantined", "value_quarantine_reason",
)

# Value-quality flags that WITHHOLD or taint the value (the loader
# quarantines these). If one arrives *un*-quarantined — e.g. a scale
# re-score (correct_scale_errors) that dropped the marker — the sink must
# NOT wipe the quarantine marker: that would let a hard-flagged value
# render un-quarantined (values.hard_flags_are_quarantined). Leave the
# marker decision to the loader/backfill in that case.
_HARD_VALUE_FLAGS: frozenset[str] = frozenset({
    "zero_value", "concession_negative",
    "unverified_single_signal", "implausible_magnitude",
})


# Keys a collapse_modifications rollup-only UpsertContract carries. When an
# incoming payload is a subset of these, it is a partial value-rollup update
# (not a full contract emit), so integrity red flags must NOT be recomputed.
_ROLLUP_ONLY_KEYS = {"ted_notice_id", "current_value", "is_current", "contract_key"}


def render_upsert_contract(p: dict) -> "CypherWrite | list[CypherWrite]":
    """Contract events render in one of three shapes:

    1. **Legacy (no contract_key)** — pre-Contract/Notice-model events.
       Notice-grain :Contract keyed by ted_notice_id, byte-identical to
       the historical renderer. The event log is append-only and
       replayable from seq 0, so this shape is frozen forever.
    2. **Rollup partial** (payload keys are a subset of
       _ROLLUP_ONLY_KEYS) — a collapse_modifications value-rollup.
       ``current_value`` is a contract-ENTITY field (the latest restated
       value across the modification chain), so a rollup that carries
       ``contract_key`` restates it on the canonical :Contract entity
       (keyed by contract_key) — NOT on a ted_notice_id-grain :Contract.
       The old notice-grain render duplicated contract_key onto a second
       node, which is fine in the pre-native grouping graph but violates
       contract_contract_key_unique (and re-labels a can-modif notice as
       a :Contract) the instant the graph is native. A rollup that is
       missing contract_key (truly pre-native) keeps the frozen
       notice-grain render for byte-identical replay from seq 0.
    3. **Native Contract/Notice model** (contract_key present + real
       notice fields) — one :Notice node (per-notice provenance), one
       :Contract entity (display fields, high-water-guarded), a
       NOTICE_OF edge, and AWARDED / AWARDED_TO / BID_ON (and, on a
       call-off, CALL_OFF_OF) edges attached to the Contract entity,
       followed by the contract-chain step
       (:func:`neo4j_sink.chain.render_contract_chain`) that links the notice to what it
       modifies, folds every notice of the chain onto the root award's
       entity and maintains is_current / award_ingested /
       current_value. This is the shape project_contracts used to
       build in batch; the sink now writes it natively.

    A contract *modification* (can-modif) is per-notice provenance on an
    existing contract and must NEVER carry the :Contract label — a
    :Contract{notice_type:'can-modif'} makes value aggregates
    double-count the restatement (grain.no_contract_is_a_modification).
    The native path (3) already renders a modification as a :Notice plus
    a high-water-guarded update of the award-keyed :Contract entity (the
    entity itself never gets notice_type). The legacy notice-grain path
    (1/2), however, blindly labelled every event :Contract and copied
    notice_type verbatim, so any keyless can-modif emit — legacy events,
    but also value/scale-correction re-emits of an old payload
    (correct_scale_errors) and modification rollups — regressed a
    modification back onto the :Contract label. Those render as a :Notice
    instead.
    """
    if set(p).issubset(_ROLLUP_ONLY_KEYS):
        # A collapse_modifications value rollup.
        if p.get("contract_key") is not None:
            # Native era: restate current_value on the canonical entity
            # (keyed by contract_key), never a ted_notice_id-grain node.
            return _render_contract_entity_value_rollup(p)
        # Truly pre-native rollup (no contract_key): frozen notice-grain
        # update, byte-identical on replay against the pre-native graph.
        return _render_contract_notice_grain(p)
    if p.get("contract_key") is None:
        if _notice_kind(p) == "modification":
            return _render_notice_grain_modification(p)
        return _render_contract_notice_grain(p)
    return [
        _render_notice(p), _render_contract_entity(p),
        render_contract_chain(p),
    ]


def _notice_kind(p: dict) -> str:
    """award|modification. Producer-stamped when present; otherwise
    derived exactly like project_contracts' relabel phase (eForms
    can-modif => modification)."""
    kind = p.get("notice_kind")
    if kind is not None:
        return kind
    return "modification" if p.get("notice_type") == "can-modif" else "award"


# Per-notice fields (the legacy Contract prop tuple minus the collapse
# rollup fields, which are per-contract in the new model but stay
# renderable on the Notice for rollup replays).
_NOTICE_FIELDS: tuple[str, ...] = (
    # title_lang travels with title: the ISO 639-1 language the notice
    # says its title is in, which the translation enrichment starts from.
    # Denormalised onto the entity like title, never notice-only.
    "title", "title_lang", "publication_date", "value_eur",
    "value_currency", "value_original",
    "value_before_eur", "value_before_original",
    "cpv", "nuts", "language", "country",
    "ted_publication_number",
    "estimated_value_eur", "value_payable_eur",
    "value_confidence", "value_confidence_consistency",
    "value_confidence_plausibility", "value_quality_flag",
    "value_low_confidence", "value_payable_discrepancy",
    "value_quarantined", "value_quarantine_reason",
    "procedure_type", "tenders_received",
    "award_criterion_type", "submission_deadline",
    "is_framework", "eu_funded", "funding_programme",
    "procedure_id", "notice_type", "modifies_publication_number",
    # Identity stamps the parser reads off the notice XML (2026-09,
    # single ingest path): the notice version, the back-link in its
    # versioned-UUID form, and the legacy authority file reference.
    "notice_version", "modifies_notice_id", "legacy_procedure_id",
    # Cleaning stage (data-backlog Part 5, C2/C4): the values exactly as
    # published, next to the platform's reading of them, so a rescaled
    # or withheld figure can be compared with what the buyer wrote and
    # the gateway-watermark census ('2000-01-01' / '0.0') runs from the
    # graph, not a rescan; plus the ids of the rules that fired.
    "award_date_raw", "tender_result_award_date_raw",
    "tender_reference", "notice_language", "eforms_sdk", "value_raw",
    "tenders_received_raw", "cleaning_rules",
    # Framework agreements (C6). Declared in cleaning.py next to the
    # CALL_OFF_OF edge built from the same key — see there for what
    # framework_id is and what may not be read out of it.
    *CONTRACT_FRAMEWORK_FIELDS,
)

# Fields NOT denormalised onto the Contract entity: notice identity
# and modification linkage stay per-notice (project_contracts nulls
# them on the entity for the same reason), and so do the as-published
# strings — what ONE notice printed; the entity keeps the reading.
_NOTICE_ONLY_FIELDS = frozenset({
    "notice_type", "modifies_publication_number",
    "notice_version", "modifies_notice_id",
    "award_date_raw", "tender_result_award_date_raw", "tender_reference",
    "notice_language", "eforms_sdk", "value_raw", "tenders_received_raw",
})

# Edge props carried per parties[] item onto AWARDED_TO / BID_ON.
_PARTY_EDGE_PROPS: tuple[str, ...] = (
    "rank", "is_consortium_member", "tendering_party_id",
    "match_tier", "match_confidence", "match_layer",
)


def _value_clears(p: dict) -> "list[str] | None":
    """Value-quality props to REMOVE from the node for this emit.

    SET n += props never deletes, so any value prop a *later* emit no
    longer stands behind must be cleared explicitly:

    * quarantine  → the withheld monetary fields (per reason);
    * no_awarded_value → the awarded value (a prior, often sign-flipped
      figure the loader has since blanked);
    * a healthy re-score (benign flag, not quarantined) → the stale
      quarantine marker a prior quarantine/backfill event left behind.

    Returns None when the emit carries no value-quality signal at all
    (rollup partial / flag-less legacy event): such an emit is NOT
    authoritative about value state, so it clears nothing.
    """
    if p.get("value_quarantined"):
        reason = p.get("value_quarantine_reason") or ""
        return list(_QUARANTINE_CLEARS.get(reason, _QUARANTINE_CLEARS_DEFAULT))
    flag = p.get("value_quality_flag")
    if flag is None:
        return None
    if flag == "no_awarded_value":
        return list(_NO_AWARDED_VALUE_CLEARS) + list(_QUARANTINE_MARKER)
    if flag in _HARD_VALUE_FLAGS:
        # Hard flag but un-quarantined: don't touch the marker (see
        # _HARD_VALUE_FLAGS).
        return None
    return list(_QUARANTINE_MARKER)


def _contract_clears(p: dict) -> "list[str] | None":
    """All props to REMOVE for this contract emit: the value-quality
    clears plus a bidder count this emit does not stand behind — a
    non-positive one (values.contract_bidder_count_positive), or none at
    all on a cleaned emit (``cleaning_rules`` present, even empty): the
    cleaning stage withholds 999 and money typed into the field
    (2,416,436 on 148462-2026), and an older stored count must go."""
    clears = list(_value_clears(p) or [])
    t = p.get("tenders_received")
    if (t <= 0 if t is not None else "cleaning_rules" in p) and "tenders_received" not in clears:
        clears.append("tenders_received")
    return clears or None


def _value_withheld(clears: "list[str] | None") -> bool:
    """True when this emit clears the awarded value itself (quarantine or
    no_awarded_value) — as opposed to only stripping a stale marker."""
    return bool(clears) and "value_eur" in clears


def notice_parties(p: dict) -> dict:
    """Who THIS notice names as buyer and contractor(s), kept on the
    :Notice itself.

    The AWARDED / AWARDED_TO edges hang off the :Contract entity, which
    every notice of a chain shares — so once notices are on one entity
    the graph no longer says which notice named which buyer. The chain
    step needs exactly that to judge a back-link (see plausibility.py),
    and a wrongly fused entity can only be taken apart again if each
    notice still knows its own parties."""
    winners = [x for x in p.get("parties") or () if x.get("role") == "winner"]
    ids = [x["company_gmr_id"] for x in winners if x.get("company_gmr_id")]
    if p.get("company_gmr_id") and p["company_gmr_id"] not in ids:
        ids.append(p["company_gmr_id"])
    names = [x["name"] for x in winners if x.get("name")]
    out = {}
    if p.get("authority_id"):
        out["buyer_id"] = p["authority_id"]
    if ids:
        out["winner_ids"] = ids
    if names:
        out["winner_names"] = names
    return out


def _render_notice(p: dict) -> CypherWrite:
    """The per-notice provenance node. Carries everything the notice
    published (incl. the recomputed integrity red flags — their inputs
    are per-notice) plus notice_kind + contract_key, and the NOTICE_OF
    edge to its Contract entity. The Contract-entity target IRI uses
    the ContractEntity segment: the plain Contract segment must keep
    resolving by ted_notice_id forever (link_ted_modifications MODIFIES
    events in the log reference notices that way).

    An eForms notice is republished under the same id as version 02,
    03…, and all its versions share this one node. A versioned emit is
    therefore guarded by notice_version ("01".."99", so a string compare
    orders it): an older version never overwrites a newer one, whatever
    order the months are loaded or rescanned in. Measured on prod
    2026-09-27: 376 of the 1,007 multi-version notices held an older
    version, 336 of them their contract's current notice. An emit
    without a version (legacy TED, where each publication has its own
    id) is not a version statement and writes as before; a node without
    one takes any version. Clears fold into the guarded props as nulls,
    as on the entity, so a stale version cannot strip a value either."""
    set_props = {k: p[k] for k in _NOTICE_FIELDS if p.get(k) is not None}
    set_props["notice_kind"] = _notice_kind(p)
    set_props["contract_key"] = p["contract_key"]
    set_props.update(notice_parties(p))
    set_props.update(withheld_suppliers(p))
    set_props.update(contract_red_flags(p))
    clear = _contract_clears(p)
    if clear:
        for k in clear:
            set_props.pop(k, None)
    guard = None
    if p.get("notice_version") is not None:
        guard = "notice_version"
        set_props.update(dict.fromkeys(clear or (), None))
        clear = None
    return CypherWrite(
        label="Notice",
        primary_key={"ted_notice_id": p["ted_notice_id"]},
        set_props=set_props,
        extra_relationships=[(
            "NOTICE_OF",
            f"http://data.fontem.eu/id/ContractEntity/{p['contract_key']}",
            {"_direction": "from_source"},
        )],
        clear_props=clear,
        guard_prop=guard,
    )


def _contract_entity_edges(p: dict) -> "list[tuple[str, str, dict]]":
    """AWARDED / AWARDED_TO from the legacy top-level keys, plus the
    parties[] fan-out: winners get AWARDED_TO (Contract->Company) with
    the party props on the edge; named tenderers (losing bidders named
    on the notice) get BID_ON (Company->Contract). The primary winner
    usually appears both as company_gmr_id and as a parties[] winner —
    same rel type + endpoints, so the MERGEs coalesce onto one edge.
    A call-off adds CALL_OFF_OF (Contract->FrameworkAgreement)."""
    extras: list[tuple[str, str, dict]] = []
    if aid := p.get("authority_id"):
        extras.append((
            "AWARDED",
            f"http://data.fontem.eu/id/Authority/{aid}",
            {"_direction": "from_target"},
        ))
    if cid := p.get("company_gmr_id"):
        edge_props = {"_direction": "from_source"}
        for mk in ("match_tier", "match_confidence", "match_layer"):
            if p.get(mk) is not None:
                edge_props[mk] = p[mk]
        extras.append((
            "AWARDED_TO",
            f"http://data.fontem.eu/id/Company/{cid}",
            edge_props,
        ))
    extras.extend(_party_edge(party) for party in p.get("parties") or [])
    if call_off := call_off_edge(p):
        extras.append(call_off)
    return extras


def _party_edge(party: dict) -> "tuple[str, str, dict]":
    """One parties[] item -> its edge triple. Winners point outward
    (Contract->Company AWARDED_TO); named tenderers point inward
    (Company->Contract BID_ON)."""
    is_winner = party.get("role") == "winner"
    props = {"_direction": "from_source" if is_winner else "from_target"}
    for k in _PARTY_EDGE_PROPS:
        if party.get(k) is not None:
            props[k] = party[k]
    return (
        "AWARDED_TO" if is_winner else "BID_ON",
        f"http://data.fontem.eu/id/Company/{party['company_gmr_id']}",
        props,
    )


def _entity_value_props(p: dict, guarded: dict) -> "float | None":
    """Fold this emit's value/clear props into ``guarded`` and return the
    award value (the figure an award notice stamps as award_value).

    Clears are written as explicit nulls (SET += removes null-valued
    keys), so they apply only when this notice wins the high-water
    comparison. Split out of _render_contract_entity to keep that
    renderer's cognitive complexity in check."""
    clear = _contract_clears(p)
    withheld = _value_withheld(clear)
    if clear:
        for k in clear:
            guarded.pop(k, None)
        guarded.update(dict.fromkeys(clear))
        if withheld:
            guarded["current_value"] = None
    if withheld:
        return None
    value = p.get("value_eur")
    if value is not None or p.get("current_value") is not None:
        current = p.get("current_value", value)
        if current is None:
            current = value
        guarded["current_value"] = current
        guarded["value_eur"] = current
    return value


def _render_contract_entity(p: dict) -> CypherWrite:
    """The one-per-real-contract display entity, keyed by contract_key.

    Display fields are guarded by the canonical_publication_date
    high-water mark: only the latest notice (by publication_date) may
    restate current_value / value_eur and the denormalised display
    fields, so a late-delivered older notice can never regress the
    entity, and replay from seq 0 converges to the same state.
    notice_count is NOT set here — it increments only when a NOTICE_OF
    edge is created (sink-side ON CREATE), never on replay.

    Quarantine clears are folded into the guarded props as explicit
    nulls (`SET n += map` removes null-valued keys), so a quarantine
    only strips the entity's monetary fields when the quarantined
    notice actually is the canonical one."""
    guarded = {
        k: p[k] for k in _NOTICE_FIELDS
        if k not in _NOTICE_ONLY_FIELDS and p.get(k) is not None
    }
    # Canonical-notice identity, denormalised for the read surfaces
    # (TED links etc.) exactly like project_contracts' finalize.
    guarded["ted_notice_id"] = p["ted_notice_id"]
    guarded.update(withheld_suppliers(p))
    guarded.update(contract_red_flags(p))
    if pub := p.get("publication_date"):
        guarded["canonical_publication_date"] = pub
    value = _entity_value_props(p, guarded)
    always: dict = {"is_current": True}
    if _notice_kind(p) == "award" and value is not None:
        always["award_value"] = value
    return CypherWrite(
        label="Contract",
        primary_key={"contract_key": p["contract_key"]},
        set_props=guarded,
        extra_relationships=_contract_entity_edges(p) or None,
        guard_prop="canonical_publication_date",
        always_props=always,
    )


def _render_contract_entity_value_rollup(p: dict) -> CypherWrite:
    """A collapse_modifications value rollup in the native-model era (it
    carries contract_key). current_value is the latest restated value
    across the contract's modification chain — a contract-ENTITY field —
    so it lands on the canonical :Contract keyed by contract_key, never a
    ted_notice_id-grain :Contract. The old notice-grain shape duplicated
    contract_key onto a second node (violating contract_contract_key_unique
    once the graph is native) and re-labelled a can-modif notice as a
    :Contract.

    is_current is the legacy per-notice-node flag; the single entity per
    contract_key is inherently current (is_current=True is stamped by the
    full emit), so it is dropped here. value_eur is left untouched —
    trusted_value_sum reads coalesce(current_value, value_eur), so
    restating current_value alone is sufficient. Unguarded on purpose: the
    rollup is the post-collapse authority on current_value and is emitted
    after the notices it collapses, so last-writer-wins converges on replay."""
    props: dict = {}
    if p.get("current_value") is not None:
        props["current_value"] = p["current_value"]
    return CypherWrite(
        label="Contract",
        primary_key={"contract_key": p["contract_key"]},
        set_props=props,
    )


def _render_notice_grain_modification(p: dict) -> CypherWrite:
    """A can-modif event that arrived without a native contract_key
    (pre-model legacy events, collapse modification rollups, and
    value/scale-correction re-emits of an old payload).

    It is a modification *notice*, so it renders as a :Notice — never a
    :Contract — keyed by ted_notice_id. A keyed modification carrying real
    notice fields takes the native path instead (which builds :Notice +
    NOTICE_OF + the guarded entity update); by the time an event falls
    through to here it has no usable contract_key, so the modification
    lands as an unlinked :Notice. That is still correct per-notice
    provenance and, crucially, is not a :Contract. The aggregatable
    AWARDED / AWARDED_TO edges are deliberately NOT attached (they belong
    on the entity, not the notice — mirrors project_contracts' phase-4
    strip)."""
    set_props = {k: p[k] for k in _NOTICE_FIELDS if p.get(k) is not None}
    set_props["notice_kind"] = "modification"
    set_props.update(withheld_suppliers(p))
    set_props.update(contract_red_flags(p))
    clear = _contract_clears(p)
    if clear:
        for k in clear:
            set_props.pop(k, None)
    return CypherWrite(
        label="Notice",
        primary_key={"ted_notice_id": p["ted_notice_id"]},
        set_props=set_props,
        clear_props=clear,
    )


def _render_contract_notice_grain(p: dict) -> CypherWrite:
    """Contract keyed by ted_notice_id. Two extra_relationships:
    Authority-[:AWARDED]->Contract (from_target), and
    Contract-[:AWARDED_TO]->Company (from_source). Either side
    may be missing; the relationship is only emitted when its key
    is populated."""
    set_props = {
        k: p[k] for k in (
            "title", "publication_date", "value_eur",
            "value_currency", "value_original",
            "value_before_eur", "value_before_original",
            "cpv", "nuts", "language", "country",
            # TED publication-number (e.g. "295342-2026") captured by
            # the ETL via TED's v3 search API. Lets readers build the
            # canonical detail URL without a runtime UUID→pub-num
            # lookup. Null when the notice was queued but not yet
            # published at ETL time — readers fall back to the
            # /api/contracts/<id>/ted-link redirector.
            "ted_publication_number",
            # Value-quality signals from the ETL's confidence scorer.
            # value_low_confidence is the gate DQ / coverage queries use
            # to exclude a contract from default value aggregates while
            # keeping the node; the rest explain and support review.
            "estimated_value_eur", "value_payable_eur",
            "value_confidence", "value_confidence_consistency",
            "value_confidence_plausibility", "value_quality_flag",
            "value_low_confidence", "value_payable_discrepancy",
            "value_quarantined", "value_quarantine_reason",
            # Tender-integrity fields (eForms) — inputs to the SMSB
            # single-bidder / non-open indicators + the DIGIWHIST CRI
            # red flags.
            "procedure_type", "tenders_received",
            "award_criterion_type", "submission_deadline",
            "is_framework", "eu_funded", "funding_programme",
            # eForms procedure id + notice type, and (on modifications)
            # the original award's publication-number. procedure_id is the
            # join key the MODIFIES linking pass uses; notice_type marks
            # can-modif contracts.
            "procedure_id", "notice_type", "modifies_publication_number",
            # Modification-collapse rollup (collapse_modifications ETL pass):
            # current_value = latest restated value for the contract,
            # is_current marks the single canonical node per contract that
            # value aggregations sum over, contract_key is the identity it
            # grouped on. Emitted as partial (rollup-only) UpsertContract
            # updates; SET n += props leaves the rest of the node intact.
            "current_value", "is_current", "contract_key",
        ) if p.get(k) is not None
    }
    # Materialise the shared integrity red flags (single-bidder, non-open,
    # no-call, price-only + CRI-lite count) so they are hot-queryable in
    # the graph rather than recomputed per query. One source of truth
    # (fontem_event_schemas.integrity), shared with the Virtuoso sink + API.
    # A rollup-only partial (collapse_modifications) carries just the
    # canonical/current_value fields; recomputing red flags off it would
    # reset every integrity flag to its default. Only (re)derive flags from
    # a real contract emit that carries the integrity inputs.
    if not set(p).issubset(_ROLLUP_ONLY_KEYS):
        set_props.update(contract_red_flags(p))
    extras: list[tuple[str, str, dict]] = []
    if aid := p.get("authority_id"):
        extras.append((
            "AWARDED",
            f"http://data.fontem.eu/id/Authority/{aid}",
            {"_direction": "from_target"},
        ))
    if cid := p.get("company_gmr_id"):
        # Match provenance rides on the edge, not the Contract node: it
        # describes how THIS award was attributed to THIS company, so
        # exact (lei/vat/cik) and name-based (name_country/fuzzy) edges
        # are distinguishable in queries + the UI. Absent on legacy
        # events, so only set what is present.
        edge_props = {"_direction": "from_source"}
        for mk in ("match_tier", "match_confidence", "match_layer"):
            if p.get(mk) is not None:
                edge_props[mk] = p[mk]
        extras.append((
            "AWARDED_TO",
            f"http://data.fontem.eu/id/Company/{cid}",
            edge_props,
        ))
    # A rollup-only partial (collapse_modifications) carries no
    # value-quality signal and is not authoritative about value state:
    # _contract_clears returns None for it, so its stale-marker / value
    # clears never fire. A full emit (legacy or backfill quarantine)
    # clears what it withholds — a quarantine must not smuggle the very
    # values it withholds back in through set_props.
    clear = _contract_clears(p)
    if clear:
        for k in clear:
            set_props.pop(k, None)
    return CypherWrite(
        label="Contract",
        primary_key={"ted_notice_id": p["ted_notice_id"]},
        set_props=set_props,
        extra_relationships=extras or None,
        clear_props=clear,
    )


def render_upsert_taxonomy_code(p: dict) -> CypherWrite:
    """TaxonomyCode lands as a generic :TaxonomyCode label keyed by
    (system, code). The sink also adds a per-system label via
    SET n:<System> for label-specific queries (e.g. :CPV {code: ...})."""
    label = "TaxonomyCode"
    # Per-system secondary label (e.g. :Cpv, :Nuts, :Programme, :Fund) so
    # relationships and queries can MATCH a node by its system's label, which
    # _KEY_FIELD_BY_LABEL keys by `code`. Without this a relationship targeting
    # http://data.fontem.eu/id/Programme/<code> resolves to a :Programme that
    # never exists.
    sys_camel = p["system"].replace("-", "_").title().replace("_", "")
    set_props = {
        k: p[k] for k in (
            "label", "label_lang", "level", "description",
        ) if p.get(k) is not None
    }
    extras: list[tuple[str, str, dict]] = []
    if parent := p.get("parent_code"):
        # CHILD_OF edge to the parent code in the same system.
        # The sink resolves the parent via system+parent_code.
        parent_iri = f"http://data.fontem.eu/id/{sys_camel}/{parent}"
        extras.append((
            "CHILD_OF", parent_iri, {"_direction": "from_source"},
        ))
    return CypherWrite(
        label=label,
        primary_key={"system": p["system"], "code": p["code"]},
        set_props=set_props,
        extra_relationships=extras or None,
        extra_labels=[sys_camel],
    )


def render_upsert_relationship(p: dict) -> CypherWrite:
    """A typed edge between two existing entity nodes. The sink
    resolves both IRIs to (label, key) and MERGEs the relationship.

    We model this as a virtual ``_Relationship`` write so the sink
    layer (which knows how to parse fontem-id IRIs) can do the
    MATCH/MERGE in one place instead of leaking that into every
    renderer."""
    set_props = {
        k: p[k] for k in ("valid_from", "valid_to") if p.get(k) is not None
    }
    if extra := p.get("properties"):
        set_props.update(extra)
    return CypherWrite(
        label="_Relationship",
        primary_key={
            "src_iri": p["src_iri"],
            "dst_iri": p["dst_iri"],
            "predicate": p["predicate"],
        },
        set_props=set_props,
    )


# Per-system secondary labels promised in render_upsert_disclosure's
# docstring (so dashboards can query :Lobbyist instead of the generic
# :Disclosure). Applied by the sink's MERGE after the node is keyed.
_SYSTEM_LABELS: dict[str, list[str]] = {
    "eu-lobbying": ["Lobbyist"],
    "eu-cohesion": ["CohesionProject"],
}


def _flatten_disclosure_details(details: dict | None) -> dict:
    """Flatten the details bag into detail_<key> props. Nested dicts and
    non-scalar lists are dropped; lists of scalars are kept as Neo4j array
    properties. `programme_code` is a :Programme node reference (linked by
    the caller), not a stored detail."""
    props: dict = {}
    for k, v in (details or {}).items():
        if k == "programme_code" or v is None or isinstance(v, dict):
            continue
        if isinstance(v, list):
            if v and all(isinstance(x, (str, int, float, bool)) for x in v):
                props[f"detail_{k}"] = v
            continue
        props[f"detail_{k}"] = v
    return props


def render_upsert_disclosure(p: dict) -> CypherWrite:
    """Disclosure as a generic :Disclosure label keyed by
    (system, disclosure_id). Per-system label is added by the sink
    (e.g. :Lobbyist for system='eu-lobbying').

    The `details` bag is flattened: any scalar value lands as a
    detail_<key> property. Lists and nested dicts are dropped — if
    a producer needs them they need their own schema event.

    company_gmr_id is optional: when absent (EU lobbying register
    where the registrant is the Lobbyist itself), the FILED_BY edge
    is skipped and the registrant identity rides in details.
    """
    set_props = {
        k: p[k] for k in (
            "company_gmr_id", "disclosure_type", "filed_date",
            # title_lang: the title's language when the source states it.
            "year", "title", "title_lang", "url",
        ) if p.get(k) is not None
    }
    set_props.update(_flatten_disclosure_details(p.get("details")))
    extras: list[tuple[str, str, dict]] = []
    if cid := p.get("company_gmr_id"):
        extras.append((
            "FILED_BY",
            f"http://data.fontem.eu/id/Company/{cid}",
            {"_direction": "from_source"},
        ))
    # Cohesion projects link to their funding :Programme (itself
    # FINANCED_BY a :Fund). The loader passes the stable programme code
    # in details; the Programme/Fund taxonomy nodes are emitted ahead of
    # the disclosure so the MATCH resolves.
    if prog_code := (p.get("details") or {}).get("programme_code"):
        extras.append((
            "UNDER_PROGRAMME",
            f"http://data.fontem.eu/id/Programme/{prog_code}",
            {"_direction": "from_source"},
        ))
    return CypherWrite(
        label="Disclosure",
        primary_key={
            "system": p["system"],
            "disclosure_id": p["disclosure_id"],
        },
        set_props=set_props,
        extra_relationships=extras or None,
        extra_labels=_SYSTEM_LABELS.get(p["system"]),
    )


def render_upsert_exchange_rate(p: dict) -> CypherWrite:
    """ExchangeRate keyed by (base, target, date). Three-part
    composite primary key — the sink layer handles MERGE on it."""
    set_props = {"rate": float(p["rate"])}
    if src := p.get("source"):
        set_props["source"] = src
    return CypherWrite(
        label="ExchangeRate",
        primary_key={
            "base": p["base"],
            "target": p["target"],
            "date": p["date"],
        },
        set_props=set_props,
    )


RENDERERS: dict[str, Callable[[dict], CypherWrite] | None] = {
    "BeginGraphReplace": None,
    "EndGraphReplace": None,
    "UpsertCompany": render_upsert_company,
    "UpsertInvestmentFund": render_upsert_investment_fund,
    "UpsertListing": render_upsert_listing,
    "UpsertPetition": render_upsert_petition,
    "UpsertSanctionedEntity": render_upsert_sanctioned_entity,
    "UpsertFiling": render_upsert_filing,
    "UpsertAuthority": render_upsert_authority,
    "TranslateAuthorityName": render_translate_authority_name,
    "TranslateContractTitle": title_translations.render_translate_contract_title,
    "TranslateDisclosureTitle": title_translations.render_translate_disclosure_title,
    "SummarizePetitionObjectives": text_derivations.render_summarize_petition_objectives,
    "TranslateDisclosureText": text_derivations.render_translate_disclosure_text,
    "SummarizeDisclosureText": text_derivations.render_summarize_disclosure_text,
    "UpsertContract": render_upsert_contract,
    "RetireContractNotice": render_retire_contract_notice,
    "UpsertFrameworkAgreement": render_upsert_framework_agreement,
    "UpsertTaxonomyCode": render_upsert_taxonomy_code,
    "UpsertRelationship": render_upsert_relationship,
    "UpsertDisclosure": render_upsert_disclosure,
    "UpsertExchangeRate": render_upsert_exchange_rate,
    "UpsertTradeFlow": render_upsert_trade_flow,
    "UpsertTradeTotal": render_upsert_trade_total,
    "UpsertArmedConflict": render_upsert_armed_conflict,
    "UpsertTerritorialChange": render_upsert_territorial_change,
    "AssertSameAs": render_assert_same_as,
    "RetractSameAs": render_retract_same_as,
}


# Map graph IRI suffix → Neo4j label for the bulk-delete that
# starts a Begin/End bracket. The convention mirrors the Virtuoso
# named-graph layout.
GRAPH_TO_LABEL: dict[str, str] = {
    "company":   "Company",
    "listing":   "Listing",
    "contract":  "Contract",
    "authority": "Authority",
    "cpv":       "CPV",
    "nuts":      "NUTSRegion",
    "lobbyist":  "Lobbyist",
    "cohesion":  "CohesionProject",
    "sanctions": "SanctionedEntity",
    "financials/edgar": "FinancialYear",
    "financials/esef":  "FinancialYear",
}


def label_for_graph(graph_iri: str) -> str | None:
    """Recognise the Neo4j label that a graph_iri's bracket
    should `DETACH DELETE` before flushing the new batch."""
    for suffix, label in GRAPH_TO_LABEL.items():
        if graph_iri.endswith(f"/graph/{suffix}"):
            return label
    return None
