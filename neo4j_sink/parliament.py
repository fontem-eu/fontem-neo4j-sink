"""European Parliament plenary: who spoke, what they said, what was voted.

    (:Speech)-[:SPOKEN_BY]->(:Politician)-[:REPRESENTS]->(:Country)
    (:Speech)-[:MADE_IN]->(:Debate)-[:ABOUT]->(:LegislativeProcedure)
    (:ParliamentVote)-[:ABOUT]->(:LegislativeProcedure)-[:PRODUCED]->(:LegalAct)

Every key is the Parliament's own identifier, or a CELEX number, so no edge
here rests on a name. How each member voted stays on the vote as three lists
of person numbers: a roll call has some 600 voters, and as edges the archive
would be ten million of them, all into a thousand :Politician nodes. Final
votes only (on the whole text, 1.3M edges) are also
(:Politician)-[:VOTED {position}]->(:ParliamentVote), made from these lists by
fontem-api's link_by_keys job, not here.

Its own module for the same reason as conflicts.py: cypher.py is at its size
limit, and these renderers share only the CypherWrite shape.
"""
from __future__ import annotations

from neo4j_sink.trade import country_iri
from neo4j_sink.translations import EU_LANGS
from neo4j_sink.writes import CypherWrite

_ID_BASE = country_iri("").rsplit("Country/", 1)[0]
_FROM_SOURCE = {"_direction": "from_source"}


def _iri(label: str, key: str) -> str:
    return f"{_ID_BASE}{label}/{key}"


def _edges(rel_type: str, label: str, keys) -> list[tuple]:
    return [(rel_type, _iri(label, key), dict(_FROM_SOURCE)) for key in keys or []]


def _titles(p: dict) -> dict:
    """title_<lang> for every official language. Null where this version
    has none, so a title the Parliament withdrew goes from the node too."""
    if (titles := p.get("titles")) is None:
        return {}
    return {f"title_{code}": titles.get(code) for code in EU_LANGS}


def _props(p: dict, fields: tuple[str, ...]) -> dict:
    """The fields as this version has them. One it lacks is set to null:
    reports are revised for months, and what a revision drops must go."""
    return {k: p.get(k) for k in fields}


def _periods(prefix: str, periods: list[dict] | None, fields: tuple[str, ...]) -> dict:
    """Memberships as parallel lists, which is what a node can hold: no maps
    in a property and no nulls in a list, so an open period ends ''."""
    periods = periods or []
    out = {f"{prefix}_{name}s": [m.get(name) or "" for m in periods] for name in fields}
    out[f"{prefix}_starts"] = [m["start_date"] for m in periods]
    out[f"{prefix}_ends"] = [m.get("end_date") or "" for m in periods]
    return out


def render_upsert_politician(p: dict) -> CypherWrite:
    """A speaker or voter in plenary, by the Parliament's person number.
    `group` and `party` are the newest political group and national party,
    with their names; the histories are in group_* and party_*."""
    props = _props(p, ("name", "given_name", "family_name", "is_member", "role", "country"))
    for prefix, field in (("group", "groups"), ("party", "national_parties")):
        memberships = p.get(field) or []
        newest = memberships[-1] if memberships else {}
        props[prefix] = newest.get("code")
        props[f"{prefix}_name"] = newest.get("name")
        props.update(_periods(prefix, memberships, ("code", "name")))
    mandates = p.get("mandates") or []
    props["mandate_terms"] = [m["term"] for m in mandates]
    props.update(_periods("mandate", mandates, ()))
    country = p.get("country")
    return CypherWrite(
        label="Politician",
        primary_key={"person_id": p["person_id"]},
        set_props=props,
        extra_relationships=(
            [("REPRESENTS", country_iri(country), dict(_FROM_SOURCE))] if country else None),
    )


def render_upsert_legislative_procedure(p: dict) -> CypherWrite:
    """A procedure, linked to the acts its dossier produced. An act the
    graph does not hold gets no edge and no placeholder (LegalAct is in the
    sink's _STUB_UNSAFE_LABELS); act_celexes keeps the number."""
    return CypherWrite(
        label="LegislativeProcedure",
        primary_key={"process_id": p["process_id"]},
        set_props={**_props(p, ("label", "procedure_type", "stage", "act_celexes")),
                   **_titles(p)},
        extra_relationships=_edges("PRODUCED", "LegalAct", p.get("act_celexes")) or None,
    )


def render_upsert_debate(p: dict) -> CypherWrite:
    """One plenary agenda item someone spoke under."""
    return CypherWrite(
        label="Debate",
        primary_key={"debate_id": p["debate_id"]},
        set_props={**_props(p, ("sitting_date", "kind", "start_time", "end_time", "report_id")),
                   **_titles(p)},
        extra_relationships=_edges(
            "ABOUT", "LegislativeProcedure", p.get("procedure_ids")) or None,
    )


def render_upsert_speech(p: dict) -> CypherWrite:
    """One contribution. `text` is the original, `text_en` a translation
    unless the speech was made in English, and text_en_origin says so."""
    edges = _edges("SPOKEN_BY", "Politician", [p["speaker_id"]])
    if p.get("debate_id"):
        edges += _edges("MADE_IN", "Debate", [p["debate_id"]])
    return CypherWrite(
        label="Speech",
        primary_key={"speech_id": p["speech_id"]},
        set_props=_props(p, (
            "sitting_date", "kind", "speaker_id", "speaker_name", "speaker_role",
            "speaker_group", "start_time", "end_time", "position", "language",
            "text", "text_en", "text_en_origin", "report_id")),
        extra_relationships=edges,
    )


def render_upsert_parliament_vote(p: dict) -> CypherWrite:
    """One roll-call decision with the person numbers on each side."""
    return CypherWrite(
        label="ParliamentVote",
        primary_key={"vote_id": p["vote_id"]},
        set_props={**_props(p, (
            "sitting_date", "voted_at", "item_id", "subject", "final", "outcome",
            "votes_for", "votes_against", "votes_abstention",
            "voters_for", "voters_against", "voters_abstention",
            "corrected_to_for", "corrected_to_against", "corrected_to_abstention")),
                   **_titles(p)},
        extra_relationships=_edges(
            "ABOUT", "LegislativeProcedure", p.get("procedure_ids")) or None,
    )


#: The property an IRI's last segment matches on, spread into the sink's
#: table. A LegalAct is written by fontem-api's materializer, by CELEX.
PARLIAMENT_KEYS = {
    "Politician": "person_id",
    "LegislativeProcedure": "process_id",
    "Debate": "debate_id",
    "Speech": "speech_id",
    "ParliamentVote": "vote_id",
    "LegalAct": "celex",
}

#: Spread into cypher.RENDERERS.
PARLIAMENT_RENDERERS = {
    "UpsertPolitician": render_upsert_politician,
    "UpsertLegislativeProcedure": render_upsert_legislative_procedure,
    "UpsertDebate": render_upsert_debate,
    "UpsertSpeech": render_upsert_speech,
    "UpsertParliamentVote": render_upsert_parliament_vote,
}
