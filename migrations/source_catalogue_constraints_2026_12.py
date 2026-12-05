"""Neo4j schema for the source catalogue (the owner's decision of
2026-12-05): :DataSource keyed by source_id, :SourceCategory by category_id.

The uniqueness constraints are also the indexes the sink's MERGE seeks on,
and the ones an IN_CATEGORY / COVERS relationship's IRI resolves by.

Idempotent (CREATE ... IF NOT EXISTS). Run it BEFORE the first catalogue
event is applied:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/source_catalogue_constraints_2026_12.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE CONSTRAINT data_source_id_unique IF NOT EXISTS "
    "FOR (s:DataSource) REQUIRE s.source_id IS UNIQUE",
    "CREATE CONSTRAINT source_category_id_unique IF NOT EXISTS "
    "FOR (c:SourceCategory) REQUIRE c.category_id IS UNIQUE",
)


def migrate(driver) -> None:
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt)
    logger.info("source catalogue constraint migration complete")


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
