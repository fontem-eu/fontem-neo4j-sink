"""Take back the flags of procedures that say nothing about competition.

Until fontem-event-schemas 0.37.1 an "other single-stage procedure" was
flagged "no call for bids" and "non-open" (issue #80 there). New events drop
the flags; this corrects what earlier ones left on contracts and notices, the
way ``contract_red_flags`` gives them: both unknown, and the count made of
the flags that remain.

Paged by key, as a scan of every contract outlasts prod's 90 s limit. Run it
where the sink runs (NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD):

    python -m neo4j_sink.procedure_flags            # count, write nothing
    python -m neo4j_sink.procedure_flags --apply
"""
from __future__ import annotations

import argparse
import logging
import os
import time

from fontem_event_schemas.integrity import UNCLASSIFIED_PROCEDURES

logger = logging.getLogger(__name__)

#: Label -> the indexed key it is paged by.
KEYS = {"Contract": "contract_key", "Notice": "ted_notice_id"}

_PAGE = (
    "MATCH (n:{label}) WHERE n.{key} > $after WITH n ORDER BY n.{key} LIMIT $limit "
    "WITH collect(n) AS page "
    "CALL (page) {{ UNWIND page AS n WITH n WHERE n.procedure_type IN $unclassified "
    "AND (n.is_no_call IS NOT NULL OR n.is_non_open IS NOT NULL) {write} "
    "RETURN count(n) AS hits }} "
    "RETURN size(page) AS seen, hits, "
    "CASE WHEN size(page) = 0 THEN null ELSE last(page).{key} END AS last"
)

_WRITE = (
    "SET n.is_no_call = null, n.is_non_open = null, n.integrity_red_flags = "
    "CASE WHEN n.is_single_bidder IS NULL AND n.is_price_only IS NULL THEN null "
    "ELSE CASE WHEN n.is_single_bidder THEN 1 ELSE 0 END "
    "+ CASE WHEN n.is_price_only THEN 1 ELSE 0 END END"
)


def correct(driver, label: str, *, apply: bool, batch: int = 20000, pause_s: float = 0.05) -> int:
    """Correct every ``label`` node that needs it; without ``apply`` only
    count them. Returns how many."""
    query = _PAGE.format(label=label, key=KEYS[label], write=_WRITE if apply else "")
    total, seen, after = 0, 0, ""
    with driver.session() as session:
        while True:
            row = session.run(query, after=after, limit=batch,
                              unclassified=sorted(UNCLASSIFIED_PROCEDURES)).single()
            if not row["seen"]:
                return total
            total, seen, after = total + row["hits"], seen + row["seen"], row["last"]
            if seen % (batch * 25) == 0:
                logger.info("%s: %d read, %d flagged", label, seen, total)
            time.sleep(pause_s)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point (module doc)."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    parser.add_argument("--apply", action="store_true", help="write; default: count only")
    parser.add_argument("--batch", type=int, default=20000)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    from neo4j import GraphDatabase  # pylint: disable=import-outside-toplevel
    driver = GraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ["NEO4J_USER"], os.environ["NEO4J_PASSWORD"]),
    )
    try:
        for label in KEYS:
            n = correct(driver, label, apply=args.apply, batch=args.batch)
            logger.info("%s: %d %s", label, n, "corrected" if args.apply else "to correct")
    finally:
        driver.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
