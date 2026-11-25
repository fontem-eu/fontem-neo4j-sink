"""Neo4j schema for :Person (UpsertPerson: people national company
registers name -- Zucman Z2, the owner's decision of 2026-11-25).

  gmr_id      the uniqueness constraint is also the index the sink's MERGE
              seeks on, and the one a relationship's Person IRI resolves by
  name_clean  apoc.text.clean(name), materialised by the sink as for
              :Company / :Authority: what a person lookup by name reads

Idempotent (CREATE ... IF NOT EXISTS). Run it BEFORE the first UpsertPerson
is emitted:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/person_constraints_2026_11.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE CONSTRAINT person_gmr_id_unique IF NOT EXISTS "
    "FOR (p:Person) REQUIRE p.gmr_id IS UNIQUE",
    "CREATE INDEX person_name_clean IF NOT EXISTS "
    "FOR (p:Person) ON (p.name_clean)",
)


def migrate(driver) -> None:
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt)
    logger.info("person constraint migration complete")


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
