"""Armed conflicts and territorial changes (conflicts.py): what the
renderers write for UpsertArmedConflict and UpsertTerritorialChange."""
# pylint: disable=protected-access
from neo4j_sink.cypher import (
    render_upsert_armed_conflict,
    render_upsert_territorial_change,
)
from neo4j_sink.sink import Neo4jSink


def _armed_conflict_event(**overrides):
    """UCDP conflict 393 as release 26.1 has it, cut to its 2008 episode."""
    payload = {
        "conflict_id": 393, "location": "Georgia",
        "side_a": "Government of Georgia", "side_b": "Republic of South Ossetia",
        "incompatibility": 1, "territory_name": "South Ossetia", "region": "1",
        "start_date": "1992-05-12", "start_precision": 1,
        "years": [1992, 2004, 2008], "intensity_levels": [1, 1, 1],
        "conflict_types": [3, 3, 4],
        "episodes": [
            {"start_date": "2004-08-19", "start_precision": 3, "end_date": "2004-10-12"},
            {"start_date": "2008-08-12", "start_precision": 2, "end_date": "2008-11-09"},
        ],
        "participants": [
            {"country": "GEO", "side": "A", "primary": True,
             "name": "Government of Georgia", "gwno": 372, "years": [1992, 2004, 2008]},
            {"country": "RUS", "side": "B", "primary": False,
             "name": "Government of Russia (Soviet Union)", "gwno": 365, "years": [2008]},
        ],
        "version": "26.1", "source": "ucdp-prio-acd",
    }
    payload.update(overrides)
    return payload


def test_armed_conflict_is_keyed_by_ucdp_id_with_episodes_as_lists():
    w = render_upsert_armed_conflict(_armed_conflict_event())
    assert w.label == "ArmedConflict"
    assert w.primary_key == {"conflict_id": 393}
    assert w.set_props["years"] == [1992, 2004, 2008]
    assert w.set_props["conflict_types"] == [3, 3, 4]
    assert w.set_props["episode_starts"] == ["2004-08-19", "2008-08-12"]
    assert w.set_props["episode_ends"] == ["2004-10-12", "2008-11-09"]
    assert w.set_props["episode_end_precisions"] == [0, 0]   # no nulls in a list
    assert "episodes" not in w.set_props
    assert "participants" not in w.set_props
    assert Neo4jSink._key_field("ArmedConflict") == "conflict_id"


def test_an_ongoing_episode_has_an_empty_end():
    w = render_upsert_armed_conflict(_armed_conflict_event(
        episodes=[{"start_date": "2022-02-24", "start_precision": 1}]))
    assert w.set_props["episode_ends"] == [""]


def test_armed_conflict_names_each_governments_role_on_its_edge():
    """A supporting government is a participant too, told apart by the
    edge type: Russia supported South Ossetia in 2008."""
    w = render_upsert_armed_conflict(_armed_conflict_event())
    base = "http://data.fontem.eu/id/Country"
    assert w.extra_relationships == [
        ("ON_SIDE_A", f"{base}/GEO", {"_direction": "from_source",
                                      "name": "Government of Georgia",
                                      "years": [1992, 2004, 2008], "gwno": 372}),
        ("SUPPORTS_SIDE_B", f"{base}/RUS", {"_direction": "from_source",
                                            "name": "Government of Russia (Soviet Union)",
                                            "years": [2008], "gwno": 365}),
    ]


def test_a_conflict_between_armed_groups_and_no_government_has_no_edges():
    w = render_upsert_armed_conflict(_armed_conflict_event(participants=[]))
    assert w.extra_relationships is None


def test_territorial_change_links_the_states_that_have_iso_codes():
    w = render_upsert_territorial_change({
        "change_id": 890, "year": 2014, "month": 3, "procedure": 1,
        "gainer": "RUS", "gainer_code": 365, "loser": "UKR", "loser_code": 369,
        "area_km2": 27000.0, "population": 2400000, "whole_unit": True,
        "independence": False, "military_conflict": True, "version": "6"})
    assert w.label == "TerritorialChange"
    assert w.primary_key == {"change_id": 890}
    assert w.set_props["procedure"] == 1
    assert w.set_props["independence"] is False
    base = "http://data.fontem.eu/id/Country"
    assert w.extra_relationships == [
        ("GAINED_BY", f"{base}/RUS", {"_direction": "from_source"}),
        ("LOST_BY", f"{base}/UKR", {"_direction": "from_source"}),
    ]
    yugoslavia = render_upsert_territorial_change({
        "change_id": 1, "year": 1992, "loser_code": 345, "gainer": "SVN",
        "version": "6"})
    assert [e[0] for e in yugoslavia.extra_relationships] == ["GAINED_BY"]
    assert Neo4jSink._key_field("TerritorialChange") == "change_id"


def test_armed_conflict_keeps_each_years_party_names():
    """Side B changes over a long episode; the node keeps each year's, so
    an early year is not read with the newest year's armed group."""
    w = render_upsert_armed_conflict(_armed_conflict_event(
        side_a_names=["Government of Georgia"] * 3,
        side_b_names=["Republic of South Ossetia"] * 3))
    assert w.set_props["side_b_names"] == ["Republic of South Ossetia"] * 3
    assert "side_a_names" not in render_upsert_armed_conflict(_armed_conflict_event()).set_props
