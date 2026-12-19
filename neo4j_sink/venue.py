"""A trading venue (UpsertVenue): one ISO 10383 MIC record, keyed by MIC.

A Listing names its venue by MIC, or by an OpenFIGI exchange code that maps
to one; the sink makes no edge, so a venue never waits on its listings or
they on it. fontem-api's link_by_keys job links a listing that carries a MIC
(TRADED_ON) and a venue to its operator by LEI (OPERATED_BY), daily."""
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


# MapVenueCodes: what OpenFIGI and Yahoo Finance call the venue. Each answer
# is stated every time; one that is null (or an empty code list) clears the
# property, so a mapping that no longer agrees does not linger.
_MAPPING_ANSWERS = ("openfigi_codes", "yahoo_exchange", "yahoo_suffix",
                    "yahoo_home_share", "yahoo_codes")
_MAPPING_COUNTS = ("openfigi_probes", "openfigi_answers", "yahoo_probes",
                   "yahoo_agreeing", "yahoo_home_probes", "mapped_at")


def render_map_venue_codes(p: dict) -> CypherWrite:
    """The venue's OpenFIGI codes and Yahoo exchange and suffix, set where
    answered and cleared where not; the evidence counts beside them."""
    answered = {k: p[k] for k in _MAPPING_ANSWERS if p.get(k) not in (None, [])}
    counts = {k: p[k] for k in _MAPPING_COUNTS if p.get(k) is not None}
    return CypherWrite(
        label="Venue", primary_key={"mic": p["mic"]},
        set_props={**answered, **counts},
        clear_props=[k for k in _MAPPING_ANSWERS if k not in answered] or None)
