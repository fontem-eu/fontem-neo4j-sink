"""A Listing's key: a symbol on a venue (fontem-neo4j-sink#281).

The renderer is cypher.render_upsert_listing."""
from __future__ import annotations

from .writes import CypherWrite

# A Listing is a symbol on a venue. Keyed by ticker alone, every venue of a
# symbol and every company using it anywhere shared one node, its exchange
# whichever came last: Mota-Engil's EGL sat on ER with no Lisbon venue, and
# Dassault Aviation priced as Ameriprise because AMP on a US venue and
# Amplifon's AMP were one node (fontem-neo4j-sink#281, 2026-11-22).
RETIRE_LISTING = "_RetireListing"
# One company's link to one Listing withdrawn (UnlinkListing): load_openfigi
# listed companies on other issuers' instruments (Bouygues on Big Yellow's
# B9Y) by reading back ISINs the ticker-keyed graph had attached to them.
UNLINK_LISTING = "_UnlinkListing"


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


_RETIRE_CYPHER = (
    "UNWIND $rows AS row "
    "MATCH (:Company|InvestmentFund {gmr_id: row.company_gmr_id})"
    "-[:LISTED_AS]->(l:Listing {ticker: row.ticker}) "
    "SET l.active = false"
)


def retire_listings(driver, writes: list[CypherWrite]) -> None:
    """Deactivate a company's listings of a ticker on every venue. Nothing
    is created: a retirement names no venue to key a node by."""
    rows = [dict(w.primary_key) for w in writes]
    with driver.session() as session:
        session.run(_RETIRE_CYPHER, rows=rows)


def render_unlink_listing(p: dict) -> CypherWrite:
    """Withdraw one company's LISTED_AS edge to the Listing its upsert keyed
    by the same fields. The Listing and other companies' edges stay; a
    Listing no company holds any more is deactivated (apply_unlinks)."""
    return CypherWrite(label=UNLINK_LISTING, set_props={}, primary_key={
        "ticker": p["ticker"], "venue": listing_venue(p),
        "company_gmr_id": p["company_gmr_id"]})


def _listing_link(w: CypherWrite) -> tuple | None:
    """(company, ticker, venue) of the LISTED_AS edge an UpsertListing write
    makes, or None for any other write."""
    if w.label != "Listing" or not w.extra_relationships:
        return None
    target = w.extra_relationships[0][1]
    return (target.rsplit("/", 1)[-1], w.primary_key["ticker"],
            w.primary_key["venue"])


def unlinks_still_standing(writes: list[CypherWrite]) -> list[CypherWrite]:
    """A batch's UnlinkListing writes, less any whose link an UpsertListing
    later in the batch makes again: the sink applies unlinks after every
    node write, and one event at a time that link would stand."""
    out = []
    for i, w in enumerate(writes):
        if w.label != UNLINK_LISTING:
            continue
        link = (w.primary_key["company_gmr_id"], w.primary_key["ticker"],
                w.primary_key["venue"])
        if not any(_listing_link(later) == link for later in writes[i + 1:]):
            out.append(w)
    return out


_UNLINK_CYPHER = (
    "UNWIND $rows AS row "
    "MATCH (:Company|InvestmentFund {gmr_id: row.company_gmr_id})"
    "-[r:LISTED_AS]->(l:Listing {ticker: row.ticker, venue: row.venue}) "
    "DELETE r "
    "WITH DISTINCT l "
    "WHERE NOT EXISTS { (l)<-[:LISTED_AS]-() } "
    "SET l.active = false"
)


def apply_unlinks(driver, writes: list[CypherWrite]) -> None:
    """Withdraw companies' links to Listings; a Listing left with no company
    is deactivated. Nothing is created."""
    rows = [dict(w.primary_key) for w in writes]
    with driver.session() as session:
        session.run(_UNLINK_CYPHER, rows=rows)
