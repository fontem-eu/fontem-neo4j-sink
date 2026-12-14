"""RetireContractNotice: take a duplicate notice out of the graph.

The July 2026 backfill emitted pre-eForms notices under their Official
Journal reference ("2019/S 200-484950"), the September rescan the same
notices under their publication number ("484950-2019"), and each became a
:Notice with a :Contract of its own. Every total counted both.

The retired :Notice goes, and its :Contract with it once no notice is left
pointing at it: a contract that still has another notice is left as it is.
A contract whose current notice is the retired one but which has no
:Notice at all goes too.
Buyers and suppliers stay; only their edges to the retired contract go.

A contract that keeps another notice is put together again from what it
keeps (chain.CHAIN_ROLLUP_CYPHER, ted_winners): 4,869 contracts showed as
their current notice a modification's copy under an unpadded number
("92074-2023", held again as "092074-2023", fontem-api#812), and a copy
that never stated its suppliers kept every old one in place.

A retirement applies only while the id it names as staying is in the
graph, as a notice or as a contract's current notice. One that names
nothing is refused and logged, so a wrong event cannot remove the only
copy of a contract.
"""
from __future__ import annotations

import logging

from neo4j_sink import ted_winners
from neo4j_sink.chain import CHAIN_ROLLUP_CYPHER
from neo4j_sink.writes import CypherWrite

logger = logging.getLogger(__name__)

LABEL = "_RetireNotice"

# The notices, where what they name as staying is in the graph; then each
# contract they belonged to, or whose current notice they were, that no
# notice points at any more. The second kind is what replaying the 2011-2013
# backfill events builds: they carry no contract_key, so the sink makes a
# bare :Contract with no :Notice (prod's copies got theirs outside the log).
_RETIRE_NOTICES = (
    "UNWIND $rows AS row "
    "WITH row WHERE row.kept <> row.nid "
    "  AND (EXISTS { MATCH (:Notice {ted_notice_id: row.kept}) } "
    "       OR EXISTS { MATCH (:Contract {ted_notice_id: row.kept}) }) "
    "OPTIONAL MATCH (n:Notice {ted_notice_id: row.nid}) "
    "OPTIONAL MATCH (n)-[:NOTICE_OF]->(home:Contract) "
    "OPTIONAL MATCH (own:Contract {ted_notice_id: row.nid}) "
    "WITH n, [c IN collect(home) + collect(own) | elementId(c)] AS homes "
    "DETACH DELETE n "
    "RETURN count(n) AS notices, "
    "       reduce(acc = [], h IN collect(homes) | acc + h) AS homes"
)
_RETIRE_EMPTY_CONTRACTS = (
    "UNWIND $homes AS home "
    "MATCH (ct:Contract) WHERE elementId(ct) = home "
    "  AND NOT EXISTS { MATCH (:Notice)-[:NOTICE_OF]->(ct) } "
    "DETACH DELETE ct "
    "RETURN count(*) AS contracts"
)
# One notice of each contract that stays: it stands for the contract.
_KEPT_NOTICES = (
    "UNWIND $homes AS home "
    "MATCH (n:Notice)-[:NOTICE_OF]->(ct:Contract) WHERE elementId(ct) = home "
    "RETURN home, min(n.ted_notice_id) AS nid"
)


def _retire(tx, rows: list[dict]) -> tuple[int, int, list[str]]:
    """(notices removed, contracts removed, one notice of each contract that
    lost a notice and stays)."""
    record = tx.run(_RETIRE_NOTICES, rows=rows).single()
    notices, homes = (record["notices"], record["homes"]) if record else (0, [])
    if not homes:
        return notices, 0, []
    homes = sorted(set(homes))
    kept = sorted({r["nid"] for r in tx.run(_KEPT_NOTICES, homes=homes)})
    record = tx.run(_RETIRE_EMPTY_CONTRACTS, homes=homes).single()
    if kept:
        tx.run(CHAIN_ROLLUP_CYPHER, rows=[{"nid": nid} for nid in kept])
    return notices, record["contracts"] if record else 0, kept


def render_retire_contract_notice(p: dict) -> CypherWrite:
    """Retire the notice ``ted_notice_id``, held again as ``superseded_by``."""
    return CypherWrite(label=LABEL, primary_key={"ted_notice_id": p["ted_notice_id"]},
                       set_props={"superseded_by": p["superseded_by"]})


def apply_retirements(driver, writes: list[CypherWrite]) -> tuple[int, int]:
    """Apply a batch of retirements; returns (notices, contracts) removed."""
    rows = [{"nid": w.primary_key["ted_notice_id"], "kept": w.set_props["superseded_by"]}
            for w in writes]
    with driver.session() as session:
        notices, contracts, kept = session.execute_write(_retire, rows)
    ted_winners.drop_unnamed(driver, kept)
    if notices < len(rows):
        logger.info("retire: %d of %d notices not removed (already gone, or what "
                    "they name as staying is not in the graph)", len(rows) - notices, len(rows))
    return notices, contracts
