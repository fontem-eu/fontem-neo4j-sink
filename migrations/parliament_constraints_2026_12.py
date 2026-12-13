"""Neo4j schema for European Parliament plenary data: :Politician,
:LegislativeProcedure, :Debate, :Speech and :ParliamentVote.

Each is MERGEd on the Parliament's own identifier; the uniqueness
constraint is also the index the MERGE, and every edge to the node, seeks
on. The archive since July 2021 is some 85,000 speeches, so without these a
speech's edges would scan the label. The two sitting_date indexes serve
"what was said / voted since".

Idempotent (CREATE ... IF NOT EXISTS). Run it BEFORE the first Upsert*
event of src/etl/load_eu_parliament.py is emitted:

    NEO4J_URI=bolt://... NEO4J_PASSWORD=... \\
        python migrations/parliament_constraints_2026_12.py
"""
from __future__ import annotations

import logging
import os

from neo4j import GraphDatabase

logger = logging.getLogger(__name__)

STATEMENTS: tuple[str, ...] = (
    "CREATE CONSTRAINT politician_person_id_unique IF NOT EXISTS "
    "FOR (n:Politician) REQUIRE n.person_id IS UNIQUE",
    "CREATE CONSTRAINT legislative_procedure_process_id_unique IF NOT EXISTS "
    "FOR (n:LegislativeProcedure) REQUIRE n.process_id IS UNIQUE",
    "CREATE CONSTRAINT debate_debate_id_unique IF NOT EXISTS "
    "FOR (n:Debate) REQUIRE n.debate_id IS UNIQUE",
    "CREATE CONSTRAINT speech_speech_id_unique IF NOT EXISTS "
    "FOR (n:Speech) REQUIRE n.speech_id IS UNIQUE",
    "CREATE CONSTRAINT parliament_vote_vote_id_unique IF NOT EXISTS "
    "FOR (n:ParliamentVote) REQUIRE n.vote_id IS UNIQUE",
    "CREATE INDEX speech_sitting_date IF NOT EXISTS "
    "FOR (n:Speech) ON (n.sitting_date)",
    "CREATE INDEX parliament_vote_sitting_date IF NOT EXISTS "
    "FOR (n:ParliamentVote) ON (n.sitting_date)",
)


def migrate(driver) -> None:
    """Apply every statement, one transaction each."""
    with driver.session() as session:
        for stmt in STATEMENTS:
            logger.info("applying: %s", stmt)
            session.run(stmt).consume()
    logger.info("parliament constraint migration complete")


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
