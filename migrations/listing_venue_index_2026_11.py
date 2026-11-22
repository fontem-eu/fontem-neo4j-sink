"""Neo4j index for :Listing keyed by (ticker, venue) (fontem-neo4j-sink#281).

The sink MERGEs a Listing on (ticker, venue) and the LISTED_AS edge MATCHes
it the same way. The existing `listing_ticker` index stays: readers look
listings up by ticker, and dq-assert's critical_indexes_present requires it.

Idempotent (CREATE ... IF NOT EXISTS). Run it before rebuild_listings and
the re-keyed sink go live:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/listing_venue_index_2026_11.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE INDEX listing_ticker_venue IF NOT EXISTS "
    "FOR (l:Listing) ON (l.ticker, l.venue)",
)


def migrate(driver) -> None:
    """Apply the statements."""
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt)
    logger.info("listing venue index migration complete")


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    driver = GraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_USER", "neo4j"),
              os.environ["NEO4J_PASSWORD"]),
    )
    try:
        migrate(driver)
    finally:
        driver.close()


if __name__ == "__main__":
    main()
