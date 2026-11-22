"""A Listing is a symbol on a venue (fontem-neo4j-sink#281).

Keyed by ticker alone, every venue of a symbol and every company using it
anywhere shared one node, its exchange whichever came last: Mota-Engil's
EGL sat on ER with no Lisbon venue, and Dassault Aviation priced as
Ameriprise because AMP on a US venue and Amplifon's AMP were one node.
"""
# pylint: disable=redefined-outer-name,unused-import
from __future__ import annotations

import datetime as dt

import pytest
from fontem_event_schemas import EventEnvelope

from neo4j_sink.cypher import render_unlink_listing, render_upsert_listing
from neo4j_sink.listing import RETIRE_LISTING
from neo4j_sink.rebuild_listings import delete_listings, fold, write_listings
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401

MOTA = "9d2d9b38-844e-57dc-b350-30241dab71d0"
AMPLIFON = "a1a1a1a1-0000-5000-8000-000000000001"
AMERIPRISE = "a2a2a2a2-0000-5000-8000-000000000002"
BOUYGUES = "cd4d1c19-4e75-5a8e-8fb8-3b2fdb315b8a"
BIG_YELLOW = "63856f05-5c72-59c4-96c5-621a073319c1"


def _listing(ticker, company, **fields):
    return {"ticker": ticker, "company_gmr_id": company, "active": True, **fields}


def _unlink(ticker, company, **fields):
    return {"ticker": ticker, "company_gmr_id": company,
            "reason": "isin_owned_by_other_lei", **fields}


def _up(*payloads):
    return [("UpsertListing", p) for p in payloads]


# ── The key ──────────────────────────────────────────────────────────────────

def test_the_venue_is_the_mic_else_the_exchange_code():
    assert render_upsert_listing(_listing("EGL", MOTA, exchange="PL")).primary_key == {
        "ticker": "EGL", "venue": "PL"}
    assert render_upsert_listing(
        _listing("EGL", MOTA, exchange="PL", mic="XLIS")).primary_key["venue"] == "XLIS"
    assert render_upsert_listing(_listing("EGL", MOTA)).primary_key["venue"] == ""


def test_an_isin_ticker_keeps_one_node_across_venues():
    """FIRDS lists an instrument per venue with its ISIN as the ticker."""
    isin = "PTMEN0AE0005"
    keys = {tuple(render_upsert_listing(
        _listing(isin, MOTA, isin=isin, mic=mic)).primary_key.items())
        for mic in ("XLIS", "XMAD", "TQEX")}
    assert keys == {(("ticker", isin), ("venue", ""))}


def test_a_deactivation_naming_no_venue_retires_the_ticker():
    """load_openfigi retires a suspect ticker without saying where."""
    w = render_upsert_listing({"ticker": "MOTA.LS", "company_gmr_id": MOTA,
                               "active": False})
    assert w.label == RETIRE_LISTING
    assert w.primary_key == {"ticker": "MOTA.LS", "company_gmr_id": MOTA}


def test_an_unlink_names_the_listing_as_its_upsert_did():
    assert render_unlink_listing(_unlink(
        "B9Y", BOUYGUES, exchange="GR", isin="GB0002869419")).primary_key == {
        "ticker": "B9Y", "venue": "GR", "company_gmr_id": BOUYGUES}
    isin = "GB0002869419"
    assert render_unlink_listing(_unlink(
        isin, BOUYGUES, isin=isin, mic="XLON")).primary_key["venue"] == ""


# ── Folding the log ──────────────────────────────────────────────────────────

def test_fold_applies_events_one_by_one():
    folded = fold(_up(
        _listing("AMP", AMERIPRISE, exchange="US", currency="USD"),
        _listing("AMP", AMPLIFON, exchange="IM", currency="EUR"),
        _listing("EGL", MOTA, exchange="ER"),
        _listing("EGL", MOTA, exchange="PL", isin="PTMEN0AE0005"),
        {"ticker": "EGL", "company_gmr_id": MOTA, "active": False},    # retired
        _listing("EGL", MOTA, exchange="PL"),                           # and back
    ))
    assert list(folded.nodes) == [("AMP", "US"), ("AMP", "IM"), ("EGL", "ER"), ("EGL", "PL")]
    assert folded.nodes[("AMP", "US")]["companies"] == [AMERIPRISE]
    assert folded.nodes[("AMP", "IM")]["props"]["currency"] == "EUR"
    assert folded.nodes[("EGL", "ER")]["props"]["active"] is False
    assert folded.nodes[("EGL", "PL")]["props"]["active"] is True
    assert folded.nodes[("EGL", "PL")]["props"]["isin"] == "PTMEN0AE0005"
    assert folded.summary()["retirements"] == 1
    assert folded.summary()["nodes_shared_by_companies"] == 0


# ── In Neo4j ─────────────────────────────────────────────────────────────────

needs_docker = pytest.mark.skipif(not _docker_available(),
                                  reason="needs a reachable Docker daemon")


def _ev(payload, seq):
    return EventEnvelope(
        event_type="UpsertListing", iri=f"http://data.fontem.eu/id/Listing/{payload['ticker']}",
        domain="listing", op="upsert", payload=payload, producer="load_openfigi",
        ts=dt.datetime(2026, 11, 22, 10, 0, tzinfo=dt.UTC), seq=seq)


def _companies(driver, *gids):
    with driver.session() as s:
        s.run("UNWIND $g AS gid CREATE (:Company {gmr_id: gid})", g=list(gids))


def _listings(driver):
    with driver.session() as s:
        return sorted(
            (r["t"], r["v"], r["gid"], r["active"]) for r in s.run(
                "MATCH (c:Company)-[:LISTED_AS]->(l:Listing) "
                "RETURN l.ticker AS t, l.venue AS v, c.gmr_id AS gid, l.active AS active"))


@needs_docker
def test_a_symbol_on_two_venues_is_two_listings_of_their_own_companies(sink, neo4j):
    _, driver = neo4j
    _companies(driver, AMERIPRISE, AMPLIFON, MOTA)
    sink.handle([_ev(_listing("AMP", AMERIPRISE, exchange="US"), 1),
                 _ev(_listing("AMP", AMPLIFON, exchange="IM"), 2),
                 _ev(_listing("EGL", MOTA, exchange="ER"), 3),
                 _ev(_listing("EGL", MOTA, exchange="PL"), 4)])
    assert _listings(driver) == [
        ("AMP", "IM", AMPLIFON, True), ("AMP", "US", AMERIPRISE, True),
        ("EGL", "ER", MOTA, True), ("EGL", "PL", MOTA, True)]


@needs_docker
def test_a_retirement_deactivates_every_venue_and_creates_nothing(sink, neo4j):
    _, driver = neo4j
    _companies(driver, MOTA, AMPLIFON)
    sink.handle([_ev(_listing("EGL", MOTA, exchange="ER"), 1),
                 _ev(_listing("EGL", MOTA, exchange="PL"), 2),
                 _ev(_listing("EGL", AMPLIFON, exchange="IM"), 3)])
    sink.handle([_ev({"ticker": "EGL", "company_gmr_id": MOTA, "active": False}, 4)])
    assert _listings(driver) == [
        ("EGL", "ER", MOTA, False), ("EGL", "IM", AMPLIFON, True), ("EGL", "PL", MOTA, False)]


@needs_docker
def test_the_rebuild_replaces_ticker_keyed_nodes(neo4j):
    """Today's shape: one AMP node, three companies, the last venue written."""
    _, driver = neo4j
    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n")
        s.run("CREATE (l:Listing {ticker: 'AMP', exchange: 'US'}) "
              "WITH l UNWIND $g AS gid CREATE (:Company {gmr_id: gid})-[:LISTED_AS]->(l)",
              g=[AMERIPRISE, AMPLIFON])
    folded = fold(_up(_listing("AMP", AMERIPRISE, exchange="US"),
                      _listing("AMP", AMPLIFON, exchange="IM")))
    assert delete_listings(driver, pause_s=0) == 1
    assert write_listings(driver, folded, pause_s=0) == 2
    assert _listings(driver) == [("AMP", "IM", AMPLIFON, True), ("AMP", "US", AMERIPRISE, True)]


def test_fold_unlinks_one_company_and_keeps_the_listing_for_the_other():
    folded = fold([
        *_up(_listing("B9Y", BIG_YELLOW, exchange="GR", isin="GB0002869419"),
             _listing("B9Y", BOUYGUES, exchange="GR", isin="GB0002869419")),
        ("UnlinkListing", _unlink("B9Y", BOUYGUES, exchange="GR", isin="GB0002869419")),
    ])
    assert folded.nodes[("B9Y", "GR")]["companies"] == [BIG_YELLOW]
    assert folded.nodes[("B9Y", "GR")]["props"]["active"] is True
    assert folded.summary()["unlinks"] == 1


def test_fold_deactivates_a_listing_its_last_company_is_unlinked_from():
    folded = fold([
        *_up(_listing("COST", BOUYGUES, exchange="UN")),
        ("UnlinkListing", _unlink("COST", BOUYGUES, exchange="UN")),
    ])
    assert folded.nodes[("COST", "UN")] == {"props": {"active": False, "exchange": "UN"},
                                           "companies": []}


def test_fold_relinks_when_the_link_is_upserted_again_after_an_unlink():
    folded = fold([
        *_up(_listing("COST", BOUYGUES, exchange="UN")),
        ("UnlinkListing", _unlink("COST", BOUYGUES, exchange="UN")),
        ("UnlinkListing", _unlink("COST", BOUYGUES, exchange="UN")),   # nothing left to take
        *_up(_listing("COST", BOUYGUES, exchange="UN")),
    ])
    assert folded.nodes[("COST", "UN")]["companies"] == [BOUYGUES]
    assert folded.nodes[("COST", "UN")]["props"]["active"] is True


@needs_docker
def test_an_unlink_takes_one_company_off_and_leaves_the_listing(sink, neo4j):
    _, driver = neo4j
    _companies(driver, BIG_YELLOW, BOUYGUES)
    sink.handle([_ev(_listing("B9Y", BIG_YELLOW, exchange="GR"), 1),
                 _ev(_listing("B9Y", BOUYGUES, exchange="GR"), 2),
                 _ev(_listing("COST", BOUYGUES, exchange="UN"), 3)])
    sink.handle([
        EventEnvelope(event_type="UnlinkListing", iri="http://data.fontem.eu/id/Listing/B9Y",
                      domain="listing", op="upsert", producer="unlink_foreign_listings",
                      payload=_unlink("B9Y", BOUYGUES, exchange="GR"), seq=4,
                      ts=dt.datetime(2026, 11, 22, 10, 0, tzinfo=dt.UTC)),
        EventEnvelope(event_type="UnlinkListing", iri="http://data.fontem.eu/id/Listing/COST",
                      domain="listing", op="upsert", producer="unlink_foreign_listings",
                      payload=_unlink("COST", BOUYGUES, exchange="UN"), seq=5,
                      ts=dt.datetime(2026, 11, 22, 10, 0, tzinfo=dt.UTC))])
    assert _listings(driver) == [("B9Y", "GR", BIG_YELLOW, True)]
    with driver.session() as s:
        cost = s.run("MATCH (l:Listing {ticker: 'COST'}) RETURN l.active AS a").single()
    assert cost["a"] is False
