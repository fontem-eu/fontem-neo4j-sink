"""UpsertListing: a symbol on a venue (fontem-neo4j-sink#281)."""
from __future__ import annotations

from neo4j_sink.writes import CypherWrite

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


def render_upsert_listing(p: dict) -> CypherWrite:
    """Listing keyed by (ticker, venue); the company owns it through a
    LISTED_AS edge. Downstream price and financial readers join via the
    Listing node, not through a property fan-out on Company.

    A deactivation that names no venue (load_openfigi retiring a suspect
    ticker) is about the company's ticker on every venue: it becomes a
    _RetireListing write on the nodes that exist, rather than a new
    venue-less node it would otherwise create.
    """
    if (p.get("active") is False and not p.get("mic")
            and not p.get("exchange")):
        return CypherWrite(
            label=RETIRE_LISTING,
            primary_key={"ticker": p["ticker"],
                         "company_gmr_id": p["company_gmr_id"]},
            set_props={},
        )
    set_props = {
        k: p[k] for k in (
            "exchange", "currency", "active", "isin", "mic",
            "security_type",
        ) if p.get(k) is not None
    }
    return CypherWrite(
        label="Listing",
        primary_key={"ticker": p["ticker"], "venue": listing_venue(p)},
        set_props=set_props,
        extra_relationships=[
            (
                "LISTED_AS",
                f"http://data.fontem.eu/id/Company/{p['company_gmr_id']}",
                {"_direction": "from_target"},
            ),
        ],
    )
