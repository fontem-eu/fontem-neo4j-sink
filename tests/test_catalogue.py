""":DataSource and :SourceCategory from the source catalogue (owner's
decision of 2026-12-05): each entry is keyed by its slug, a national one
links IN_CATEGORY to its category and COVERS its country."""
# pylint: disable=protected-access
import importlib.util
from pathlib import Path

from neo4j_sink.catalogue import (
    DATA_SOURCE_FIELDS, render_upsert_data_source, render_upsert_source_category)
from neo4j_sink.cypher import RENDERERS
from neo4j_sink.sink import Neo4jSink

SOURCE = {
    "source_id": "lv-company-register", "name": "Register of Enterprises of Latvia",
    "scope": "national", "status": "loaded", "country": "LVA", "theme": "corporate",
    "summary": "Every company, its people and who owns and runs them.",
    "producer": "register_lv", "cronjobs": ["etl-register-lv"],
    "dataset_keys": ["lv_business_register"], "last_loaded_at": "2026-12-05T15:33:18Z",
}


def test_a_data_source_is_keyed_by_its_slug_with_every_field():
    w = render_upsert_data_source(SOURCE)
    assert w.label == "DataSource"
    assert w.primary_key == {"source_id": "lv-company-register"}
    for k, v in SOURCE.items():
        if k != "source_id":
            assert w.set_props[k] == v


def test_a_catalogue_entry_is_the_whole_record_so_a_dropped_field_clears():
    # The catalogue re-emits every entry whole: an issue or note it no longer
    # gives (the source got loaded) must not linger on the node.
    w = render_upsert_data_source({k: SOURCE[k] for k in ("source_id", "name", "scope", "status")})
    assert w.set_props["issue"] is None
    assert w.set_props["status_note"] is None
    assert set(w.set_props) == set(DATA_SOURCE_FIELDS)


def test_a_source_category_is_keyed_by_its_id():
    w = render_upsert_source_category({"category_id": "company_register",
                                       "name": "National company register", "theme": "corporate"})
    assert w.label == "SourceCategory"
    assert w.primary_key == {"category_id": "company_register"}
    assert w.set_props == {"name": "National company register", "description": None,
                           "theme": "corporate"}


def test_both_events_are_rendered():
    assert RENDERERS["UpsertDataSource"] is render_upsert_data_source
    assert RENDERERS["UpsertSourceCategory"] is render_upsert_source_category


def test_catalogue_iris_resolve_by_their_keys():
    assert Neo4jSink._iri_to_label_key("http://data.fontem.eu/id/DataSource/lv-company-register") \
        == ("DataSource", "lv-company-register")
    assert Neo4jSink._key_field("DataSource") == "source_id"
    assert Neo4jSink._key_field("SourceCategory") == "category_id"
    assert Neo4jSink._key_field("Country") == "code"


def test_a_national_source_is_in_a_category_and_covers_a_country():
    assert Neo4jSink._predicate_to_rel_type("inCategory") == "IN_CATEGORY"
    assert Neo4jSink._predicate_to_rel_type("covers") == "COVERS"


def test_the_migration_makes_both_keys_unique():
    path = (Path(__file__).resolve().parent.parent / "migrations"
            / "source_catalogue_constraints_2026_12.py")
    spec = importlib.util.spec_from_file_location("source_catalogue_constraints", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    joined = " ".join(mod.STATEMENTS)
    assert "FOR (s:DataSource) REQUIRE s.source_id IS UNIQUE" in joined
    assert "FOR (c:SourceCategory) REQUIRE c.category_id IS UNIQUE" in joined
