"""European Parliament plenary (parliament.py): what lands in the graph for
politicians, procedures, debates, speeches and roll-call votes."""
# pylint: disable=protected-access
import datetime as dt

import pytest
from fontem_event_schemas import EventEnvelope

from neo4j_sink.cypher import RENDERERS
from neo4j_sink.sink import Neo4jSink
from tests.test_bracket_loss_repro import _make_sink_with_mock_driver

_BASE = "http://data.fontem.eu/id"
_OUT = {"_direction": "from_source"}

KELLER = {
    "person_id": "22858", "name": "Fabienne Keller", "given_name": "Fabienne",
    "family_name": "Keller", "is_member": True, "country": "FRA",
    "mandates": [
        {"term": 9, "country": "FRA", "start_date": "2019-07-02", "end_date": "2024-07-15"},
        {"term": 10, "country": "FRA", "start_date": "2024-07-16"}],
    "groups": [
        {"code": "Renew", "name": "Renew Europe Group", "start_date": "2019-07-02",
         "end_date": "2024-07-15"},
        {"code": "Renew", "name": "Renew Europe Group", "start_date": "2024-07-16"}],
    "national_parties": [
        {"code": "Agir", "name": "Agir - La Droite constructive", "start_date": "2019-07-02",
         "end_date": "2024-07-15"},
        {"code": "Ren", "name": "Renaissance", "start_date": "2024-07-16"}],
}
VIOLENCE_AGAINST_WOMEN = {
    "process_id": "2022-0066", "label": "2022/0066(COD)", "procedure_type": "COD",
    "titles": {"en": "Combating violence against women and domestic violence"},
    "act_celexes": ["32024L1385"],
}
SPEECH = {
    "speech_id": "MTG-PL-2026-11-26-OTH-2017106742773", "sitting_date": "2026-11-26",
    "kind": "speech", "speaker_id": "22858", "speaker_name": "Fabienne Keller",
    "debate_id": "MTG-PL-2026-11-26-PVCRE-ITM-5", "language": "fr",
    "text": "Monsieur le Président, …", "text_en": "Mr President, …",
    "text_en_origin": "machine",
}
VOTE = {
    "vote_id": "MTG-PL-2026-11-26-DEC-201319", "sitting_date": "2026-11-26",
    "outcome": "rejected", "votes_for": 240, "votes_against": 346, "votes_abstention": 9,
    "voters_for": ["257139", "197701"], "voters_against": ["197691"],
    "voters_abstention": ["256969"], "procedure_ids": ["2026-0258"],
}


def _handled(event_type: str, payload: dict) -> list[tuple[str, dict]]:
    """Every Cypher statement the sink runs for one event."""
    sink, calls = _make_sink_with_mock_driver()
    sink.handle([EventEnvelope(
        event_type=event_type, iri="n/a", domain="parliament", op="upsert",
        payload=payload, producer="load_eu_parliament",
        ts=dt.datetime(2026, 12, 13, tzinfo=dt.UTC), seq=1)])
    return calls


@pytest.mark.parametrize("event_type, payload, label, key", [
    ("UpsertPolitician", KELLER, "Politician", "person_id"),
    ("UpsertLegislativeProcedure", VIOLENCE_AGAINST_WOMEN, "LegislativeProcedure", "process_id"),
    ("UpsertDebate", {"debate_id": "MTG-PL-2026-11-25-PVCRE-ITM-14",
                      "sitting_date": "2026-11-25"}, "Debate", "debate_id"),
    ("UpsertSpeech", SPEECH, "Speech", "speech_id"),
    ("UpsertParliamentVote", VOTE, "ParliamentVote", "vote_id"),
])
def test_each_record_is_keyed_by_the_parliaments_identifier(event_type, payload, label, key):
    write = RENDERERS[event_type](payload)
    assert (write.label, write.primary_key) == (label, {key: payload[key]})
    assert Neo4jSink._key_field(label) == key


def test_a_politician_has_the_newest_group_and_the_whole_history():
    write = RENDERERS["UpsertPolitician"](KELLER)
    assert write.set_props["group"] == "Renew"
    assert write.set_props["group_starts"] == ["2019-07-02", "2024-07-16"]
    assert write.set_props["group_ends"] == ["2024-07-15", ""]   # no nulls in a list
    assert write.set_props["mandate_terms"] == [9, 10]
    assert (write.set_props["party"], write.set_props["party_name"]) == ("Ren", "Renaissance")
    assert write.set_props["party_codes"] == ["Agir", "Ren"]
    assert write.set_props["group_name"] == "Renew Europe Group"
    assert write.extra_relationships == [("REPRESENTS", f"{_BASE}/Country/FRA", _OUT)]


def test_a_commissioner_represents_no_country():
    write = RENDERERS["UpsertPolitician"]({
        "person_id": "101463", "name": "Johannes Hahn", "is_member": False,
        "role": "Member of the Commission"})
    assert write.set_props["role"] == "Member of the Commission"
    assert write.set_props["group"] is None
    assert write.set_props["party_name"] is None
    assert write.extra_relationships is None


def test_a_speech_links_its_speaker_and_its_debate():
    write = RENDERERS["UpsertSpeech"](SPEECH)
    assert write.extra_relationships == [
        ("SPOKEN_BY", f"{_BASE}/Politician/22858", _OUT),
        ("MADE_IN", f"{_BASE}/Debate/MTG-PL-2026-11-26-PVCRE-ITM-5", _OUT)]
    assert write.set_props["language"] == "fr"
    assert write.set_props["text_en_origin"] == "machine"


def test_a_revision_clears_what_it_no_longer_has():
    """SET n += props removes a property given as null."""
    revised = {k: v for k, v in SPEECH.items() if k not in ("text_en", "text_en_origin")}
    props = RENDERERS["UpsertSpeech"](revised).set_props
    assert props["text_en"] is None
    assert props["text_en_origin"] is None
    titles = RENDERERS["UpsertLegislativeProcedure"](VIOLENCE_AGAINST_WOMEN).set_props
    assert titles["title_en"].startswith("Combating")
    assert titles["title_fr"] is None


def test_a_procedure_links_the_law_it_produced_without_inventing_one():
    """The act is matched, never stubbed: the graph's acts come from the
    CELLAR materializer, which would not clear a placeholder."""
    edge = next(q for q, _ in _handled("UpsertLegislativeProcedure", VIOLENCE_AGAINST_WOMEN)
                if "[r:PRODUCED]" in q)
    assert "MATCH (t:LegalAct { celex: row.tgt_key })" in edge.replace("{celex", "{ celex")
    assert "_stub" not in edge


def test_a_speech_whose_speaker_has_not_arrived_keeps_its_link():
    edge = next(q for q, _ in _handled("UpsertSpeech", SPEECH) if "[r:SPOKEN_BY]" in q)
    assert "SET ts._stub = true" in edge


def test_a_vote_names_the_voters_on_the_node_and_not_as_edges():
    calls = _handled("UpsertParliamentVote", VOTE)
    write = RENDERERS["UpsertParliamentVote"]({**VOTE, "final": True})
    assert write.set_props["final"] is True
    assert write.set_props["voters_for"] == ["257139", "197701"]
    assert [q for q, _ in calls if "Politician" in q] == []
    assert write.extra_relationships == [
        ("ABOUT", f"{_BASE}/LegislativeProcedure/2026-0258", _OUT)]
