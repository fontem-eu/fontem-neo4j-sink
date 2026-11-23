"""A trading venue (UpsertVenue): one ISO 10383 MIC record, keyed by MIC.

A Listing names its venue by MIC, or by an OpenFIGI exchange code that maps
to one; readers join a Listing to its :Venue through that, so the sink makes
no edge and a venue never waits on its listings or they on it."""
from __future__ import annotations

from .writes import CypherWrite

_FIELDS = (
    "operating_mic", "level", "name", "operator_name", "operator_lei",
    "market_category", "acronym", "country_iso2", "country", "city",
    "website", "status", "created", "updated", "validated", "expires",
    "comments", "source",
)


def render_upsert_venue(p: dict) -> CypherWrite:
    """:Venue {mic}; the record's fields as properties, absent ones left as
    they were."""
    return CypherWrite(
        label="Venue", primary_key={"mic": p["mic"]},
        set_props={k: p[k] for k in _FIELDS if p.get(k) is not None})
