"""Neo4j index for :Listing by ISIN (fontem-api load_info_financiere, gitops#896).

France's regulated information names its issuer by LEI and ISIN; an issuer
without an LEI is found through the listing that carries its ISIN. Listings
were indexed by ticker only, so each ISIN look-up scanned all 973,883 of
them (prod, 2026-12-16: a batch of 2,500 hit the 90 s transaction limit).

Idempotent (CREATE ... IF NOT EXISTS). Run it in an environment before
load_info_financiere's graph step:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/listing_isin_index_2026_12.py
"""
from __future__ import annotations

import os

from neo4j import GraphDatabase


STATEMENTS: tuple[str, ...] = (
    "CREATE INDEX listing_isin IF NOT EXISTS FOR (l:Listing) ON (l.isin)",
)


def migrate(driver) -> None:
    """Apply the statements."""
    with driver.session() as session:
        for stmt in STATEMENTS:
            print(f"applying: {stmt}", flush=True)
            session.run(stmt)
    print("listing isin index migration complete", flush=True)


def main() -> None:
    """CLI entry point."""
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
