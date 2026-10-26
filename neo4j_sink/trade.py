"""Goods trade between countries: UpsertTradeFlow -> :TradeFlow.

Its own module for the same reason as petitions.py: cypher.py is at its
size limit, and this renderer shares nothing with the others but the
CypherWrite shape.
"""

from __future__ import annotations

from neo4j_sink.writes import CypherWrite


def trade_flow_id(p: dict) -> str:
    """The TradeFlow identity, e.g. ``HUN-RUS-2709-import-2025``. No part
    can contain '-': country codes are letters (alpha-3, or Eurostat's
    two-letter partner codes), CN codes are digits and capitals."""
    return "-".join((p["reporter"], p["partner"], p["product"],
                     p["flow"], str(p["year"])))


def render_upsert_trade_flow(p: dict) -> CypherWrite:
    """One year of trade for (reporter, partner, product, flow), keyed by
    the flow_id the parts compose. The parts are also stored as
    properties so queries filter on them through their own indexes, and
    linked to the :Country and :HsCode nodes the producer emits ahead of
    the flows (UpsertTaxonomyCode, systems 'country' and 'hs-code').

    The event carries the whole year, so SET += replaces every month: a
    revision Eurostat publishes for March lands as a re-emit of the year,
    never as a patch to one array slot."""
    set_props = {
        k: p[k] for k in (
            "reporter", "partner", "product", "flow", "year",
            "value_eur", "quantity_kg",
            "monthly_value_eur", "monthly_quantity_kg", "source",
        ) if p.get(k) is not None
    }
    base = "http://data.fontem.eu/id"
    return CypherWrite(
        label="TradeFlow",
        primary_key={"flow_id": trade_flow_id(p)},
        set_props=set_props,
        extra_relationships=[
            ("REPORTED_BY", f"{base}/Country/{p['reporter']}",
             {"_direction": "from_source"}),
            ("WITH_PARTNER", f"{base}/Country/{p['partner']}",
             {"_direction": "from_source"}),
            ("OF_PRODUCT", f"{base}/HsCode/{p['product']}",
             {"_direction": "from_source"}),
        ],
    )
