"""Rebuild every :Listing from the event log, keyed by (ticker, venue).

Until fontem-neo4j-sink#281 a Listing was keyed by ticker alone: every venue
of a symbol, and every company using the symbol anywhere, shared one node
whose exchange and mic were whatever was written last, and the node never
recorded its company. Those nodes cannot be split in place. This tool reads
every UpsertListing and UnlinkListing the log holds, folds them in seq order
through the same renderers the sink uses (so the result is what the re-keyed sink would have
built event by event), then replaces the graph's Listings with the result.

Run it with the neo4j-sink PAUSED and the re-keyed sink image ready to go
live after it: a live sink writing ticker-keyed nodes meanwhile would mix
both shapes. Listings are absent from the graph between the delete and the
end of the write (readers see no listings for that while).

    python -m neo4j_sink.rebuild_listings --dry-run
    python -m neo4j_sink.rebuild_listings --write

with the sink's own environment: the events DSN, and Neo4j's URI, user and
secret, as the sink pod has them.

--dry-run reads and folds, prints what the graph would hold, writes nothing.
Deletes and writes go in small batches with a pause between them: bulk
writes have taken prod Neo4j down before.
"""
from __future__ import annotations

import argparse
import logging
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Iterable, Iterator

from .cypher import render_unlink_listing, render_upsert_listing
from .listing import RETIRE_LISTING

logger = logging.getLogger(__name__)

_EVENTS_SQL = (
    "SELECT event_type, payload FROM events.entity_events "
    "WHERE domain = 'listing' "
    "AND event_type IN ('UpsertListing', 'UnlinkListing') "
    "ORDER BY seq"
)

_DELETE_BATCH = (
    "MATCH (l:Listing) WITH l LIMIT $n DETACH DELETE l RETURN count(*) AS deleted"
)

_WRITE_BATCH = (
    "UNWIND $rows AS row "
    "MERGE (l:Listing {ticker: row.ticker, venue: row.venue}) "
    "SET l += row.props "
    "WITH l, row UNWIND row.companies AS gid "
    "MATCH (c:Company|InvestmentFund {gmr_id: gid}) "
    "MERGE (c)-[:LISTED_AS]->(l) "
    "RETURN count(*) AS edges"
)


@dataclass
class Folded:
    """What the event log builds: nodes in first-seen order."""
    nodes: dict = field(default_factory=dict)   # (ticker, venue) -> node
    events: int = 0
    retirements: int = 0
    unlinks: int = 0

    def summary(self) -> dict:
        """Counts for the dry-run report."""
        shared = sum(1 for n in self.nodes.values() if len(n["companies"]) > 1)
        return {
            "events": self.events,
            "retirements": self.retirements,
            "unlinks": self.unlinks,
            "nodes": len(self.nodes),
            "venue_less_nodes": sum(1 for key in self.nodes if key[1] == ""),
            "nodes_shared_by_companies": shared,
            "inactive_nodes": sum(1 for n in self.nodes.values()
                                  if n["props"].get("active") is False),
        }


def fold(events: Iterable[tuple[str, dict]]) -> Folded:
    """Apply (event_type, payload) pairs in order, as the sink would one by
    one: later properties win per field, an UpsertListing adds its LISTED_AS
    edge, an UnlinkListing takes one away (deactivating a node left with no
    company), and a retirement deactivates the company's nodes of that
    ticker that exist at that point."""
    out = Folded()
    keys_of = defaultdict(list)  # (company, ticker) -> [(ticker, venue)]
    for event_type, payload in events:
        out.events += 1
        if event_type == "UnlinkListing":
            out.unlinks += 1
            _unlink(out, keys_of, render_unlink_listing(payload).primary_key)
            continue
        write = render_upsert_listing(payload)
        if write.label == RETIRE_LISTING:
            out.retirements += 1
            pair = (write.primary_key["company_gmr_id"], write.primary_key["ticker"])
            for key in keys_of.get(pair, ()):
                out.nodes[key]["props"]["active"] = False
            continue
        key = (write.primary_key["ticker"], write.primary_key["venue"])
        node = out.nodes.setdefault(key, {"props": {}, "companies": []})
        node["props"].update(write.set_props)
        company = payload["company_gmr_id"]
        if company not in node["companies"]:
            node["companies"].append(company)
            keys_of[(company, key[0])].append(key)
    return out


def _unlink(out: Folded, keys_of: dict, key: dict) -> None:
    """Take one company's edge off a folded node, if it has one."""
    node = out.nodes.get((key["ticker"], key["venue"]))
    company = key["company_gmr_id"]
    if node is None or company not in node["companies"]:
        return
    node["companies"].remove(company)
    keys_of[(company, key["ticker"])].remove((key["ticker"], key["venue"]))
    if not node["companies"]:
        node["props"]["active"] = False


def read_events(dsn: str, fetch: int = 10_000) -> Iterator[tuple[str, dict]]:
    """Every UpsertListing and UnlinkListing as (event_type, payload), in seq
    order, through a server-side cursor so the log is never held in memory
    at once."""
    import psycopg  # pylint: disable=import-outside-toplevel
    with psycopg.connect(dsn) as conn:
        with conn.cursor(name="rebuild_listings") as cur:
            cur.itersize = fetch
            cur.execute(_EVENTS_SQL)
            for event_type, payload in cur:
                yield event_type, payload


def delete_listings(driver, batch: int = 5000, pause_s: float = 0.5,
                    report=logger.info) -> int:
    """DETACH DELETE every :Listing, a batch at a time."""
    total = 0
    while True:
        with driver.session() as session:
            deleted = session.run(_DELETE_BATCH, n=batch).single()["deleted"]
        total += deleted
        if deleted < batch:
            return total
        report("deleted %d listings", total)
        time.sleep(pause_s)


def write_listings(driver, folded: Folded, batch: int = 2000,  # pylint: disable=too-many-arguments
                   pause_s: float = 0.5, report=logger.info) -> int:
    """MERGE the folded nodes and their LISTED_AS edges, in first-seen order
    (readers that take a company's first listing keep getting its oldest).
    A company the graph no longer has gets no edge rather than a stub."""
    rows = [{"ticker": t, "venue": v, "props": n["props"], "companies": n["companies"]}
            for (t, v), n in folded.nodes.items()]
    written = 0
    for start in range(0, len(rows), batch):
        chunk = rows[start:start + batch]
        with driver.session() as session:
            session.run(_WRITE_BATCH, rows=chunk).consume()
        written += len(chunk)
        if written % (batch * 25) == 0:
            report("wrote %d of %d listings", written, len(rows))
        time.sleep(pause_s)
    return written


def say(msg: str, *args) -> None:
    """Progress for whoever runs the CLI (logger-style arguments)."""
    print(msg % args if args else msg, flush=True)


def main(argv: list[str] | None = None) -> None:
    """CLI: --dry-run to report, --write to replace the graph's Listings."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--write", action="store_true")
    parser.add_argument("--batch", type=int, default=2000)
    parser.add_argument("--pause", type=float, default=0.5)
    args = parser.parse_args(argv)

    folded = fold(read_events(os.environ["EVENTS_DATABASE_URL"]))
    say("folded: %s", folded.summary())
    if args.dry_run:
        return

    from neo4j import GraphDatabase  # pylint: disable=import-outside-toplevel
    driver = GraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]))
    try:
        say("deleted %d listings", delete_listings(driver, pause_s=args.pause, report=say))
        written = write_listings(driver, folded, batch=args.batch,
                                 pause_s=args.pause, report=say)
        say("wrote %d listings", written)
    finally:
        driver.close()


if __name__ == "__main__":
    main()
