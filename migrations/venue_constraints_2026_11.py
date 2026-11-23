"""Neo4j schema for :Venue (UpsertVenue, the ISO 10383 MIC list).

  mic   the venue's MIC; the uniqueness constraint is also the index the
        sink's MERGE seeks on and the one readers join a Listing's mic to

Idempotent (CREATE ... IF NOT EXISTS). Run it BEFORE the first UpsertVenue
is emitted:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/venue_constraints_2026_11.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE CONSTRAINT venue_mic_unique IF NOT EXISTS "
    "FOR (v:Venue) REQUIRE v.mic IS UNIQUE",
)


def migrate(driver) -> None:
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt)
    logger.info("venue constraint migration complete")


def main() -> None:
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
