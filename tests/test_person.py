""":Person from UpsertPerson (Zucman Z2, owner's decision of 2026-11-25):
a natural person a national company register names, keyed by gmr_id, and
the register's links from a person to a company."""
# pylint: disable=protected-access
import importlib.util
from pathlib import Path

from neo4j_sink.cypher import RENDERERS
from neo4j_sink.person import render_upsert_person
from neo4j_sink.sink import Neo4jSink

PERSON = {
    "gmr_id": "3f1c1f0e-8a8e-5c55-9b7f-0d6f1b2b7a10", "name": "Mārtiņš Balodis",
    "first_name": "Mārtiņš", "last_name": "Balodis", "aliases": ["Balodis Mārtiņš"],
    "nationality": "LVA", "country": "LVA", "birth_date": "1989-03",
    "id_number": "270389-*****", "source_dataset": "lv_business_register",
    "ftm_id": "lv-00003dc2039bb49acba36b9bcc0b9fe288faf562",
}


def test_person_is_keyed_by_gmr_id_with_every_field():
    w = render_upsert_person(PERSON)
    assert w.label == "Person"
    assert w.primary_key == {"gmr_id": PERSON["gmr_id"]}
    assert w.set_props == {k: v for k, v in PERSON.items() if k != "gmr_id"}


def test_person_drops_what_the_register_did_not_give():
    w = render_upsert_person({"gmr_id": "x", "name": "Pēka Maira", "first_name": None})
    assert w.set_props == {"name": "Pēka Maira"}


def test_upsert_person_is_rendered():
    assert RENDERERS["UpsertPerson"] is render_upsert_person


def test_a_person_iri_is_a_person_by_gmr_id():
    assert Neo4jSink._iri_to_label_key("http://data.fontem.eu/id/Person/abc") == ("Person", "abc")
    assert Neo4jSink._key_field("Person") == "gmr_id"
    assert Neo4jSink._match_label("Person") == "Person"


def test_a_person_directs_and_owns_companies():
    assert Neo4jSink._predicate_to_rel_type("directs") == "DIRECTS"
    assert Neo4jSink._predicate_to_rel_type("owns") == "OWNS"


def test_a_person_s_name_is_cleaned_like_a_company_s():
    assert "name_clean" in Neo4jSink._name_clean_fragment("Person", True)
    assert Neo4jSink._name_clean_fragment("Person", False) == ""


def test_the_migration_makes_gmr_id_unique_on_person():
    path = Path(__file__).resolve().parent.parent / "migrations" / "person_constraints_2026_11.py"
    spec = importlib.util.spec_from_file_location("person_constraints", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    joined = " ".join(mod.STATEMENTS)
    assert "FOR (p:Person) REQUIRE p.gmr_id IS UNIQUE" in joined
    assert "ON (p.name_clean)" in joined


def test_a_batched_person_gets_its_name_cleaned_too():
    """Register loaders emit in batches, which take the UNWIND path: the
    first shared load (2026-11-25) left 5,298 people without name_clean
    because that path listed only Company and Authority."""
    sink = Neo4jSink.__new__(Neo4jSink)
    ran = []

    class _Session:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def run(self, cypher, **_):
            ran.append(cypher)

    class _Driver:
        def session(self):
            return _Session()

    sink._driver = _Driver()
    w = render_upsert_person(PERSON)
    sink._unwind_merge_nodes("Person", ("gmr_id",), [], [w])
    assert "name_clean = CASE WHEN row.props.name IS NOT NULL" in ran[0]
