"""Neo4j schema for goods trade: :TradeFlow, :Country, :HsCode.

A year of Eurostat Comext at heading level is about 2.6 million
:TradeFlow nodes, each MERGEd on flow_id and linked by three edges whose
targets are MATCHed on code. Without these, every one of those MERGEs
and MATCHes is a label scan: a backfill would not finish.

  flow_id           identity of the node; the uniqueness constraint is
                    also the index the MERGE seeks on
  Country.code      target of REPORTED_BY and WITH_PARTNER
  HsCode.code       target of OF_PRODUCT
  product, partner, reporter
                    what readers filter on ("crude oil from Russia",
                    "what Hungary imports")

Idempotent (CREATE ... IF NOT EXISTS). Run it BEFORE the first
UpsertTradeFlow is emitted:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/trade_flow_indexes_2026_10.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE CONSTRAINT trade_flow_flow_id_unique IF NOT EXISTS "
    "FOR (f:TradeFlow) REQUIRE f.flow_id IS UNIQUE",
    "CREATE INDEX country_code IF NOT EXISTS FOR (c:Country) ON (c.code)",
    "CREATE INDEX hs_code_code IF NOT EXISTS FOR (h:HsCode) ON (h.code)",
    "CREATE INDEX trade_flow_product IF NOT EXISTS "
    "FOR (f:TradeFlow) ON (f.product)",
    "CREATE INDEX trade_flow_partner IF NOT EXISTS "
    "FOR (f:TradeFlow) ON (f.partner)",
    "CREATE INDEX trade_flow_reporter IF NOT EXISTS "
    "FOR (f:TradeFlow) ON (f.reporter)",
)


def migrate(driver) -> None:
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt)
    logger.info("trade flow index migration complete")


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
