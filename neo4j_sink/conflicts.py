"""Armed conflicts and territorial changes, the events a country page
marks on its timeline: UpsertArmedConflict -> :ArmedConflict (UCDP/PRIO
Armed Conflict Dataset) and UpsertTerritorialChange -> :TerritorialChange
(Correlates of War Territorial Change data set).

Its own module for the same reason as trade.py: cypher.py is at its size
limit, and these renderers share nothing with the others but the
CypherWrite shape.
"""

from __future__ import annotations

from neo4j_sink.trade import country_iri
from neo4j_sink.writes import CypherWrite

#: A participant's edge type by (side, primary). One type per role, so a
#: government that is a primary party in some years and supports the
#: same side in others keeps both edges instead of one overwriting the
#: other on the MERGE.
_ROLE_EDGE = {
    ("A", True): "ON_SIDE_A", ("B", True): "ON_SIDE_B",
    ("A", False): "SUPPORTS_SIDE_A", ("B", False): "SUPPORTS_SIDE_B",
}

_CONFLICT_PROPS = (
    "conflict_id", "location", "side_a", "side_b", "incompatibility",
    "territory_name", "region", "start_date", "start_precision",
    "years", "intensity_levels", "conflict_types", "side_a_names", "side_b_names",
    "version", "source",
)


def _episode_lists(episodes: list[dict]) -> dict:
    """Episodes as parallel lists, which is what a node can hold: Neo4j
    stores no maps in a property and no nulls in a list, so an ongoing
    episode has end '' and an unknown precision is 0."""
    return {
        "episode_starts": [e["start_date"] for e in episodes],
        "episode_start_precisions": [e["start_precision"] for e in episodes],
        "episode_ends": [e.get("end_date") or "" for e in episodes],
        "episode_end_precisions": [e.get("end_precision") or 0 for e in episodes],
    }


def render_upsert_armed_conflict(p: dict) -> CypherWrite:
    """One UCDP conflict keyed by its conflict_id, every year and episode
    of the release on the node, and one edge per participating government
    and role to its :Country, carrying the party's UCDP name and the
    years it had that role. The event replaces the conflict whole."""
    props = {k: p[k] for k in _CONFLICT_PROPS if p.get(k) is not None}
    props.update(_episode_lists(p["episodes"]))
    edges = []
    for part in p.get("participants") or []:
        edge = {"_direction": "from_source", "name": part["name"],
                "years": part["years"]}
        if part.get("gwno") is not None:
            edge["gwno"] = part["gwno"]
        edges.append((_ROLE_EDGE[(part["side"], part["primary"])],
                      country_iri(part["country"]), edge))
    return CypherWrite(
        label="ArmedConflict",
        primary_key={"conflict_id": p["conflict_id"]},
        set_props=props,
        extra_relationships=edges or None,
    )


def render_upsert_territorial_change(p: dict) -> CypherWrite:
    """One COW territorial change keyed by its change number, linked to
    the gaining and losing :Country where the state has an ISO code."""
    props = {k: v for k, v in p.items() if v is not None}
    edges = [
        (rel, country_iri(p[side]), {"_direction": "from_source"})
        for rel, side in (("GAINED_BY", "gainer"), ("LOST_BY", "loser"))
        if p.get(side)
    ]
    return CypherWrite(
        label="TerritorialChange",
        primary_key={"change_id": p["change_id"]},
        set_props=props,
        extra_relationships=edges or None,
    )
