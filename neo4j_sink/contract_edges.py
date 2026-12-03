"""The edges a :Contract entity carries, TED notice and register contract
alike: AWARDED from the buyer, AWARDED_TO each winner, BID_ON from each
named bidder who did not win, INVITED_TO from each firm invited to tender
and SUBCONTRACTOR_ON from each named subcontractor (a register's), and
CALL_OFF_OF a framework agreement."""

from __future__ import annotations

from neo4j_sink.cleaning import call_off_edge

# Edge props carried per parties[] item onto AWARDED_TO / BID_ON.
_PARTY_EDGE_PROPS: tuple[str, ...] = (
    "rank", "is_consortium_member", "tendering_party_id",
    "match_tier", "match_confidence", "match_layer", "sme",
)

# parties[].role -> (edge type, direction). Only a winner points outward
# (Contract->Company); everyone else points at the contract.
_ROLE_EDGES: dict[str, tuple[str, str]] = {
    "winner": ("AWARDED_TO", "from_source"),
    "named_tenderer": ("BID_ON", "from_target"),
    "invited": ("INVITED_TO", "from_target"),
    "subcontractor": ("SUBCONTRACTOR_ON", "from_target"),
}


def contract_entity_edges(p: dict) -> "list[tuple[str, str, dict]]":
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
    extras.extend(party_edge(party) for party in p.get("parties") or [])
    if call_off := call_off_edge(p):
        extras.append(call_off)
    return extras


def party_edge(party: dict) -> "tuple[str, str, dict]":
    """One parties[] item -> its edge triple (see _ROLE_EDGES)."""
    rel_type, direction = _ROLE_EDGES.get(party.get("role"), _ROLE_EDGES["named_tenderer"])
    props = {"_direction": direction}
    for k in _PARTY_EDGE_PROPS:
        if party.get(k) is not None:
            props[k] = party[k]
    return (rel_type, f"http://data.fontem.eu/id/Company/{party['company_gmr_id']}", props)
