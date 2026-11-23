"""A trading venue (UpsertVenue): one ISO 10383 MIC record, keyed by MIC."""
# pylint: disable=redefined-outer-name,unused-import,import-outside-toplevel
from __future__ import annotations

import datetime as dt
import importlib.util

import pytest
from fontem_event_schemas import EventEnvelope

from neo4j_sink.cypher import RENDERERS
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401
from tests.test_listing_rebuild_cli import _Driver

XLIS = {"mic": "XLIS", "operating_mic": "XLIS", "level": "OPRT",
        "name": "EURONEXT - EURONEXT LISBON", "status": "ACTIVE",
        "market_category": "RMKT", "country_iso2": "PT", "country": "PRT",
        "created": "2005-06-27",
        "source": "https://www.iso20022.org/sites/default/files/ISO10383_MIC/ISO10383_MIC.csv"}


def test_a_venue_is_keyed_by_its_mic_and_carries_the_record():
    w = RENDERERS["UpsertVenue"](XLIS)
    assert (w.label, w.primary_key) == ("Venue", {"mic": "XLIS"})
    assert w.set_props == {k: v for k, v in XLIS.items() if k != "mic"}


def test_the_migration_makes_mic_unique():
    spec = importlib.util.spec_from_file_location(
        "venue_constraints", "migrations/venue_constraints_2026_11.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    driver = _Driver()
    module.migrate(driver)
    assert [c for c, _p in driver.runs] == [
        "CREATE CONSTRAINT venue_mic_unique IF NOT EXISTS "
        "FOR (v:Venue) REQUIRE v.mic IS UNIQUE"]


needs_docker = pytest.mark.skipif(not _docker_available(),
                                  reason="needs a reachable Docker daemon")


def _ev(payload, seq):
    return EventEnvelope(
        event_type="UpsertVenue", iri=f"urn:mic:{payload['mic']}", domain="venue",
        op="upsert", payload=payload, producer="load_venues", seq=seq,
        ts=dt.datetime(2026, 11, 23, 9, 0, tzinfo=dt.UTC))


@needs_docker
def test_a_later_record_updates_the_venue_and_keeps_what_it_does_not_name(sink, neo4j):
    _, driver = neo4j
    sink.handle([_ev(XLIS, 1)])
    sink.handle([_ev({"mic": "XLIS", "operating_mic": "XLIS", "level": "OPRT",
                      "name": "EURONEXT - EURONEXT LISBON", "status": "EXPIRED",
                      "expires": "2026-12-01"}, 2)])
    with driver.session() as s:
        rows = [dict(r) for r in s.run(
            "MATCH (v:Venue) RETURN v.mic AS mic, v.status AS status, "
            "v.expires AS expires, v.country AS country")]
    assert rows == [{"mic": "XLIS", "status": "EXPIRED", "expires": "2026-12-01",
                     "country": "PRT"}]
