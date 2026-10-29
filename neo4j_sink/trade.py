"""Goods trade between countries: UpsertTradeFlow -> :TradeFlow, and
UpsertTradeTotal -> :TradeTotal, the same year summed over every product.

Its own module for the same reason as petitions.py: cypher.py is at its
size limit, and this renderer shares nothing with the others but the
CypherWrite shape.
"""

from __future__ import annotations

from neo4j_sink.writes import CypherWrite

#: What a year of trade stores, product aside: the parts of its identity,
#: so queries filter on them through their own indexes, and the months.
_YEAR_PROPS = (
    "reporter", "partner", "flow", "year",
    "value_eur", "quantity_kg",
    "monthly_value_eur", "monthly_quantity_kg", "source",
)


def trade_flow_id(p: dict) -> str:
    """The TradeFlow identity, e.g. ``HUN-RUS-2709-import-2025``. No part
    can contain '-': country codes are letters (alpha-3, or Eurostat's
    two-letter partner codes), CN codes are digits and capitals."""
    return "-".join((p["reporter"], p["partner"], p["product"],
                     p["flow"], str(p["year"])))


def trade_total_id(p: dict) -> str:
    """The TradeTotal identity, e.g. ``DEU-RUS-export-2014``: the flow_id
    without its product, so it cannot collide with one."""
    return "-".join((p["reporter"], p["partner"], p["flow"], str(p["year"])))


def _edges(p: dict, *, product: bool) -> list[tuple]:
    """REPORTED_BY and WITH_PARTNER to the two :Country nodes, and
    OF_PRODUCT to the :HsCode for a flow; all emitted by the producer
    ahead of the flows (UpsertTaxonomyCode, systems 'country' and
    'hs-code')."""
    base = "http://data.fontem.eu/id"
    edges = [
        ("REPORTED_BY", f"{base}/Country/{p['reporter']}",
         {"_direction": "from_source"}),
        ("WITH_PARTNER", f"{base}/Country/{p['partner']}",
         {"_direction": "from_source"}),
    ]
    if product:
        edges.append(("OF_PRODUCT", f"{base}/HsCode/{p['product']}",
                      {"_direction": "from_source"}))
    return edges


def _year_props(p: dict, *extra: str) -> dict:
    return {k: p[k] for k in (*extra, *_YEAR_PROPS) if p.get(k) is not None}


def render_upsert_trade_flow(p: dict) -> CypherWrite:
    """One year of trade for (reporter, partner, product, flow), keyed by
    the flow_id the parts compose, and linked to both countries and the
    product.

    The event carries the whole year, so SET += replaces every month: a
    revision Eurostat publishes for March lands as a re-emit of the year,
    never as a patch to one array slot."""
    return CypherWrite(
        label="TradeFlow",
        primary_key={"flow_id": trade_flow_id(p)},
        set_props=_year_props(p, "product"),
        extra_relationships=_edges(p, product=True),
    )


def render_upsert_trade_total(p: dict) -> CypherWrite:
    """A reporter's trade with one partner in one direction for a year,
    over every product: what a country page and its timeline read instead
    of adding up some 190,000 heading-level flows a year for Germany.
    Shaped like the flow without the product, and replaced whole the
    same way."""
    return CypherWrite(
        label="TradeTotal",
        primary_key={"total_id": trade_total_id(p)},
        set_props=_year_props(p),
        extra_relationships=_edges(p, product=False),
    )


def country_iri(code: str) -> str:
    """The IRI of a :Country as the trade edges target it, for the other
    renderers that link countries (conflicts.py). Taken from _edges so the
    IRI base stays written once: SonarQube counts every http:// literal as
    a security hotspot, though the base is an identifier, never fetched."""
    return _edges({"reporter": code, "partner": code}, product=False)[0][1]
