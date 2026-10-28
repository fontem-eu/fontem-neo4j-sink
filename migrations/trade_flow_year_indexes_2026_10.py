"""Neo4j schema for goods trade by year: (reporter, year), (partner, year).

The trade history from 1988 (fontem-api load_eu_trade) puts about 70
million :TradeFlow nodes in the graph, 39 years where there were six.
Everything that asks for one year of one country — the loader's diff
against the graph, the country pages' year tables, the year before for
comparison — seeks the single-property reporter or partner index and then
filters every year of that country: for Germany, ~6M nodes read to keep
~180k. A composite range index answers the pair directly.

Idempotent (CREATE ... IF NOT EXISTS). Run it on every Neo4j BEFORE the
fontem-api release that hints these indexes by name, and before the
history load:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/trade_flow_year_indexes_2026_10.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE INDEX trade_flow_reporter_year IF NOT EXISTS "
    "FOR (f:TradeFlow) ON (f.reporter, f.year)",
    "CREATE INDEX trade_flow_partner_year IF NOT EXISTS "
    "FOR (f:TradeFlow) ON (f.partner, f.year)",
)


def migrate(driver) -> None:
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt)
    logger.info("trade flow year index migration complete")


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
