"""Neo4j schema for the sourced timeline events: :ArmedConflict (UCDP/PRIO
Armed Conflict Dataset, UpsertArmedConflict) and :TerritorialChange
(Correlates of War Territorial Change, UpsertTerritorialChange).

A few hundred conflicts and under a thousand changes, MERGEd on their
source identifiers; a country's events are read through its edges, which
start at the Country.code index of trade_flow_indexes_2026_10.py.

  conflict_id   UCDP's conflict ID; the uniqueness constraint is also the
                index the MERGE seeks on
  change_id     the COW territorial change number, likewise

Idempotent (CREATE ... IF NOT EXISTS). Run it BEFORE the first
UpsertArmedConflict or UpsertTerritorialChange is emitted:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/conflict_constraints_2026_10.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE CONSTRAINT armed_conflict_conflict_id_unique IF NOT EXISTS "
    "FOR (c:ArmedConflict) REQUIRE c.conflict_id IS UNIQUE",
    "CREATE CONSTRAINT territorial_change_change_id_unique IF NOT EXISTS "
    "FOR (t:TerritorialChange) REQUIRE t.change_id IS UNIQUE",
)


def migrate(driver) -> None:
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt)
    logger.info("conflict constraint migration complete")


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
