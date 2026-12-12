"""RetireRegisterContract: take a national register's contract out of the graph.

France's DECP is fed by some seventy platforms that number one contract
differently. Its loader ties the records of one contract together, and a
later publication can tie two it had taken for two contracts: the copy goes
(``merged_copy``), the contract it names as staying is already there or
lands in the same batch. A contract the register withdrew goes too
(``no_longer_published``).

Only a contract of the register named goes (``source``), never a TED one,
and a copy only while what it names as staying is in the graph: a wrong
event cannot remove the only copy. A contract it covered (``COVERED_BY``)
gets its register figures restated without it; buyers and suppliers stay.
"""
from __future__ import annotations

import logging

from neo4j_sink.register_values import RESTATE
from neo4j_sink.writes import CypherWrite

logger = logging.getLogger(__name__)

LABEL = "_RetireRegisterContract"

_RETIRE = (
    "UNWIND $rows AS row "
    "MATCH (c:Contract {contract_key: row.key}) "
    "WHERE c.source = row.source AND (row.kept IS NULL OR (row.kept <> row.key "
    "  AND EXISTS { MATCH (:Contract {contract_key: row.kept}) })) "
    "OPTIONAL MATCH (c)-[:COVERED_BY]->(t:Contract) "
    "WITH c, collect(t.contract_key) AS covered "
    "DETACH DELETE c "
    "RETURN count(*) AS contracts, "
    "       reduce(acc = [], k IN collect(covered) | acc + k) AS covered"
)
_RESTATE = "UNWIND $keys AS k MATCH (t:Contract {contract_key: k}) WITH DISTINCT t " + RESTATE


def render_retire_register_contract(p: dict) -> CypherWrite:
    """Retire ``contract_key`` of the register ``source``."""
    return CypherWrite(label=LABEL, primary_key={"contract_key": p["contract_key"]},
                       set_props={"source": p["source"], "kept": p.get("superseded_by")})


def _retire(tx, rows: list[dict]) -> int:
    record = tx.run(_RETIRE, rows=rows).single()
    if not record:
        return 0
    if record["covered"]:
        tx.run(_RESTATE, keys=sorted(set(record["covered"])))
    return record["contracts"]


def apply_retirements(driver, writes: list[CypherWrite]) -> int:
    """Apply the retirements of a batch; returns how many contracts went."""
    rows = [{"key": w.primary_key["contract_key"], **w.set_props}
            for w in writes if w.label == LABEL]
    if not rows:
        return 0
    with driver.session() as session:
        contracts = session.execute_write(_retire, rows)
    if contracts < len(rows):
        logger.info("retire: %d of %d register contracts not removed (already gone, another "
                    "source's, or what stays is not in the graph)",
                    len(rows) - contracts, len(rows))
    return contracts
