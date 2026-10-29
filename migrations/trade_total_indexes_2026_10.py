"""Neo4j schema for :TradeTotal, a year of trade between two countries in
one direction over every product (UpsertTradeTotal).

About 600,000 nodes for 1988 on, MERGEd on total_id; the edges reuse the
Country.code index of trade_flow_indexes_2026_10.py.

  total_id          identity of the node; the uniqueness constraint is
                    also the index the MERGE seeks on
  reporter, partner what fontem-api's country pages filter on: a member
                    state's totals (reporter) and the mirror of anyone
                    else's (partner); a country has a few thousand to
                    twenty thousand totals over all years, so one
                    property each is enough

Idempotent (CREATE ... IF NOT EXISTS). Run it BEFORE the first
UpsertTradeTotal is emitted:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/trade_total_indexes_2026_10.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE CONSTRAINT trade_total_total_id_unique IF NOT EXISTS "
    "FOR (t:TradeTotal) REQUIRE t.total_id IS UNIQUE",
    "CREATE INDEX trade_total_reporter IF NOT EXISTS "
    "FOR (t:TradeTotal) ON (t.reporter)",
    "CREATE INDEX trade_total_partner IF NOT EXISTS "
    "FOR (t:TradeTotal) ON (t.partner)",
)


def migrate(driver) -> None:
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt)
    logger.info("trade total index migration complete")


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
