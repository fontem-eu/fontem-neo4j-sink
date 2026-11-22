"""A Listing's key: a symbol on a venue (fontem-neo4j-sink#281).

The renderer is cypher.render_upsert_listing."""
from __future__ import annotations

# A Listing is a symbol on a venue. Keyed by ticker alone, every venue of a
# symbol and every company using it anywhere shared one node, its exchange
# whichever came last: Mota-Engil's EGL sat on ER with no Lisbon venue, and
# Dassault Aviation priced as Ameriprise because AMP on a US venue and
# Amplifon's AMP were one node (fontem-neo4j-sink#281, 2026-11-22).
RETIRE_LISTING = "_RetireListing"


def listing_venue(p: dict) -> str:
    """The venue half of a Listing's key: its MIC, else its exchange code,
    else "" (MERGE cannot match on null).

    A ticker that is the instrument's own ISIN (FIRDS) names the instrument,
    not a symbol on a venue, so it keeps one node across the venues FIRDS
    lists it on: "".
    """
    if p.get("isin") and p["ticker"] == p["isin"]:
        return ""
    return (p.get("mic") or p.get("exchange") or "").strip()
