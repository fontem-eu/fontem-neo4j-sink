""":DataSource and :SourceCategory from the source catalogue (the owner's
decision of 2026-12-05): the datasets and data sources the platform uses or
could use, as elements of the graph.

A national source is one country's instance of a category: it links
IN_CATEGORY to its :SourceCategory and COVERS its :Country through ordinary
UpsertRelationship events, which the sink resolves by the key fields below.

Unlike a register's person, a catalogue entry is the whole record every
time: the catalogue job re-emits every entry daily, so a field it no longer
gives (an issue link once the source is loaded, a note that no longer
applies) is cleared rather than left behind on the node.
"""
from __future__ import annotations

from .writes import CypherWrite

#: UpsertDataSource fields the node takes, all but the key (source_id).
DATA_SOURCE_FIELDS = (
    "name", "scope", "status", "status_note", "country", "theme", "summary",
    "publisher", "url", "licence", "access", "update_freq", "producer",
    "cronjobs", "dataset_keys", "issue", "last_loaded_at",
)

#: UpsertSourceCategory fields the node takes, all but the key.
SOURCE_CATEGORY_FIELDS = ("name", "description", "theme")


def render_upsert_data_source(p: dict) -> CypherWrite:
    """One catalogue entry, MERGEd on source_id; every field set, absent
    ones to null (which removes them)."""
    props = {k: p.get(k) for k in DATA_SOURCE_FIELDS}
    for k in ("cronjobs", "dataset_keys"):
        if props[k] is not None:
            props[k] = list(props[k])
    return CypherWrite(label="DataSource", primary_key={"source_id": p["source_id"]},
                       set_props=props)


def render_upsert_source_category(p: dict) -> CypherWrite:
    """A kind of national source, MERGEd on category_id."""
    return CypherWrite(label="SourceCategory", primary_key={"category_id": p["category_id"]},
                       set_props={k: p.get(k) for k in SOURCE_CATEGORY_FIELDS})
