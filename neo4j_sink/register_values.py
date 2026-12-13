"""The register's value, stamped on the TED contract it covers.

A contract Portugal's register (BASE) publishes may also be a TED award:
the BASE contract points at it, ``(base)-[:COVERED_BY]->(ted)``, and only
the TED contract is counted (``covered`` on the BASE side, see stamps.py).
Where the two state the contract's price, the register's is the one
shown -- on the contract page and in every list and total (fontem-api
``_value_quality``). So the TED contract carries the register's figures:

    register_value_eur       sum of the covering contracts' value_eur
                             (the price they were signed at)
    register_current_value   sum of coalesce(current_value, value_eur)
                             (the price after their last modification)

A sum because one TED award can cover several register contracts (one
per lot, or one per winner of a framework). Absent when no covering
contract states a price, so readers fall back to TED's own value.

France's DECP stands in only where TED has no value it trusts. It carries
no procedure id, so the lots of one award are not always all linked, and
the sum over the linked ones would understate the award; BASE names the
procedure and covers it whole. A register price marked low-confidence is
never carried over.

Both are restated whenever a COVERED_BY is written (stamps.py), after
every batch that re-publishes a covering register contract (its price
may have changed), and after every batch that holds a notice of the TED
contract: once TED has a value it trusts, DECP's no longer stands in, and
when it loses it DECP's does (143 awards re-read on 2026-12-12 and 13 kept
the price they should have dropped).

Backfill, for COVERED_BY edges written before the stamp existed. Run it
where the sink runs (NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD):

    python -m neo4j_sink.register_values            # count, write nothing
    python -m neo4j_sink.register_values --apply
"""
from __future__ import annotations

import argparse
import logging
import os
import time

from .register_edges import register_contract_keys

logger = logging.getLogger(__name__)

# Restates the figures on ``t`` (a covered contract) from every contract
# covering it. An aggregate subquery per t, so a t reached from several
# rows is still summed over all its edges.
RESTATE = (
    "CALL (t) { "
    "  OPTIONAL MATCH (t)<-[:COVERED_BY]-(s:Contract) "
    "  WHERE NOT coalesce(s.value_low_confidence, false) "
    "    AND (coalesce(s.source, '') <> 'decp-fr' OR t.value_eur IS NULL "
    "         OR coalesce(t.value_low_confidence, false)) "
    "  WITH s.value_eur AS v, coalesce(s.current_value, s.value_eur) AS c "
    "  RETURN CASE WHEN count(v) > 0 THEN sum(v) END AS signed, "
    "         CASE WHEN count(c) > 0 THEN sum(c) END AS latest "
    "} "
    "SET t.register_value_eur = signed, t.register_current_value = latest"
)

_COVERED_BY_BATCH = (
    "UNWIND $keys AS k "
    "MATCH (:Contract {contract_key: k})-[:COVERED_BY]->(t:Contract) "
    "WITH DISTINCT t " + RESTATE
)

# The contract a notice hangs off once the batch has landed (the chain step
# may have moved it), as in ted_winners.
_NOTICES_BATCH = (
    "UNWIND $ids AS id "
    "MATCH (:Notice {ted_notice_id: id})-[:NOTICE_OF]->(t:Contract) "
    "WHERE EXISTS { (t)<-[:COVERED_BY]-(:Contract) } "
    "WITH DISTINCT t " + RESTATE
)

# Paged from the edges (the relationship-type index), not a scan of every
# contract.
_PAGE = (
    "MATCH (:Contract)-[:COVERED_BY]->(t:Contract) "
    "WITH DISTINCT t WHERE elementId(t) > $after "
    "WITH t ORDER BY elementId(t) LIMIT $limit "
    "WITH collect(t) AS page "
    "CALL (page) { UNWIND page AS t " + RESTATE + " } "
    "RETURN size(page) AS n, "
    "       CASE WHEN size(page) = 0 THEN null ELSE elementId(last(page)) END AS last"
)

_COUNT = "MATCH (:Contract)-[:COVERED_BY]->(t:Contract) RETURN count(DISTINCT t) AS n"


def restate_after_batch(driver, writes) -> int:
    """After a batch's nodes are written: restate the figures on every
    contract covered by a register contract in the batch. Returns how many
    register contracts the batch held (0: nothing was run)."""
    keys = register_contract_keys(writes)
    if keys:
        with driver.session() as session:
            session.run(_COVERED_BY_BATCH, keys=keys)
    return len(keys)


def restate_for_notices(driver, writes) -> int:
    """After a batch's chains are applied: restate the figures on every
    covered contract one of its notices belongs to. Returns how many notices
    the batch held (0: nothing was run)."""
    ids = sorted({w.primary_key["ted_notice_id"] for w in writes
                  if w.label == "Notice" and w.primary_key.get("ted_notice_id")})
    if ids:
        with driver.session() as session:
            session.run(_NOTICES_BATCH, ids=ids)
    return len(ids)


def backfill(driver, *, apply: bool, batch: int = 500, pause_s: float = 0.2) -> int:
    """Restate the figures on every covered contract, ``batch`` at a time.
    Without ``apply`` only counts them. Returns how many were (or would be)
    restated."""
    with driver.session() as session:
        if not apply:
            return session.run(_COUNT).single()["n"]
        done, after = 0, ""
        while True:
            row = session.run(_PAGE, after=after, limit=batch).single()
            if not row["n"]:
                return done
            done += row["n"]
            after = row["last"]
            logger.info("restated %d covered contracts", done)
            time.sleep(pause_s)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point (module doc)."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    parser.add_argument("--apply", action="store_true", help="write; default: count only")
    parser.add_argument("--batch", type=int, default=500)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    from neo4j import GraphDatabase  # pylint: disable=import-outside-toplevel
    driver = GraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]))
    try:
        n = backfill(driver, apply=args.apply, batch=args.batch)
    finally:
        driver.close()
    logger.info("%s %d covered contracts", "restated" if args.apply else "would restate", n)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
