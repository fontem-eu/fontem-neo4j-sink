"""A TED contract's winners follow its notices, against a real Neo4j
(ted_winners). Unit tests: test_ted_winners.py."""

# pylint: disable=redefined-outer-name,unused-import
from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401
from tests.test_register_contract_detail import needs_docker

_KEY = "proc:T-1"
_CLEANED = {"cleaning_rules": []}


def _notice(seq, notice_id, winner, kind="award", date="2026-03-01", **extra):
    p = {"ted_notice_id": notice_id, "contract_key": _KEY, "notice_kind": kind,
         "title": "Aquisição de 117 veículos", "publication_date": date, "value_eur": 1000.0,
         "country": "PRT", "authority_id": "auth-cp", "company_gmr_id": winner}
    p.update(extra)
    return _ev("UpsertContract", p, seq)


def _winners(driver):
    with driver.session() as s:
        return sorted(r["w"] for r in s.run(
            "MATCH (:Contract {contract_key: $k})-[:AWARDED_TO]->(c) RETURN c.gmr_id AS w", k=_KEY))


@needs_docker
def test_a_winner_the_notice_now_withholds_loses_the_contract(sink, neo4j):
    _, driver = neo4j
    sink.handle([_notice(1, "n-1", "co-xxx")])          # loaded before the cleaning stage
    assert _winners(driver) == ["co-xxx"]
    sink.handle([_notice(2, "n-1", None, cleaning_rules=["generic.name_is_placeholder"],
                         suppliers_withheld=[{"name_raw": "xxx", "role": "winner",
                                              "reason": "generic.name_is_placeholder"}])])
    assert _winners(driver) == []
    with driver.session() as s:
        n = s.run("MATCH (n:Notice {ted_notice_id: 'n-1'}) RETURN n").single()["n"]
    assert n.get("winner_ids") is None and n["parties_known"] is True
    assert n["suppliers_withheld_names"] == ["xxx"]


@needs_docker
def test_a_contract_keeps_every_winner_any_of_its_notices_names(sink, neo4j):
    _, driver = neo4j
    sink.handle([_notice(1, "n-a", "co-1", **_CLEANED),
                 _notice(2, "n-m", "co-2", kind="modification", date="2026-05-01", **_CLEANED)])
    assert _winners(driver) == ["co-1", "co-2"]
    sink.handle([_notice(3, "n-a", "co-3", **_CLEANED)])  # the award restated with another winner
    assert _winners(driver) == ["co-2", "co-3"]


@needs_docker
def test_a_notice_that_never_stated_its_winners_keeps_them_all(sink, neo4j):
    _, driver = neo4j
    sink.handle([_notice(1, "n-a", "co-old"),
                 _notice(2, "n-m", "co-new", kind="modification", date="2026-05-01", **_CLEANED)])
    assert _winners(driver) == ["co-new", "co-old"]
