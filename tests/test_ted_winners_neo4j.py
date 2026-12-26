"""A TED contract's winners follow its notices, against a real Neo4j
(ted_winners). Unit tests: test_ted_winners.py."""

# pylint: disable=redefined-outer-name,unused-import
from tests.test_bracket_loss_repro import _ev
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401
from tests.test_register_contract_detail_neo4j import needs_docker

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
    assert n.get("winner_ids") is None
    assert n["parties_known"] is True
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


def _bidders(driver):
    with driver.session() as s:
        return sorted(r["b"] for r in s.run(
            "MATCH (:Contract {contract_key: $k})<-[:BID_ON]-(c) RETURN c.gmr_id AS b", k=_KEY))


def _bid(*companies):
    return {"parties": [{"company_gmr_id": c, "name": c, "role": "named_tenderer"}
                        for c in companies]}


@needs_docker
def test_a_bid_moves_with_the_bidder_the_notice_names_now(sink, neo4j):
    """Prod, 2026-12-14 (TED 145511-2026): resent, ASCENT's bid stood on the
    namesake it was once attached to and on its own record."""
    _, driver = neo4j
    sink.handle([_notice(1, "n-1", "co-w", **_CLEANED, **_bid("co-namesake", "co-b"))])
    assert _bidders(driver) == ["co-b", "co-namesake"]
    sink.handle([_notice(2, "n-1", "co-w", **_CLEANED, **_bid("co-own", "co-b"))])
    assert _bidders(driver) == ["co-b", "co-own"]
    assert _winners(driver) == ["co-w"]


@needs_docker
def test_bids_stay_while_a_notice_of_the_contract_says_nothing_of_them(sink, neo4j):
    _, driver = neo4j
    sink.handle([_notice(1, "n-a", "co-w", **_bid("co-1")),
                 _notice(2, "n-m", "co-w", kind="modification", date="2026-05-01", **_CLEANED)])
    assert _bidders(driver) == ["co-1"]


def _entity_winners(driver, notice_id):
    with driver.session() as s:
        return sorted(r["w"] for r in s.run(
            "MATCH (:Notice {ted_notice_id: $n})-[:NOTICE_OF]->(k:Contract)-[:AWARDED_TO]->(c) "
            "RETURN c.gmr_id AS w", n=notice_id))


@needs_docker
def test_a_modification_keyed_elsewhere_reconciles_the_contract_it_joined(sink, neo4j):
    """Prod, 2026-12-09 (TED 19273-2026 and its modification 759752-2026):
    the modification is emitted under its own contract_key, and the chain
    step moves it onto the award's contract. When the modification is the
    last notice of the contract to state its winners, the reconcile must
    run on the contract it now hangs off, not on the key it was emitted
    with, or the award's stale winner (a duplicate node of the company
    both notices name) outlives the rescan."""
    _, driver = neo4j
    award = {"ted_notice_id": "A", "ted_publication_number": "100-2026", "contract_key": "P1",
             "procedure_id": "P1", "notice_kind": "award", "notice_type": "can-standard",
             "notice_version": "01", "publication_date": "2026-01-13", "value_eur": 1000.0,
             "title": "Odbiór odpadów", "authority_id": "auth-1", "country": "POL"}
    mod = {"ted_notice_id": "M", "ted_publication_number": "200-2026", "contract_key": "P2",
           "procedure_id": None, "notice_kind": "modification", "notice_type": "can-modif",
           "notice_version": "02", "modifies_publication_number": "100-2026",
           "publication_date": "2026-11-02", "value_eur": 1200.0, "authority_id": "auth-1",
           "country": "POL", "company_gmr_id": "co-1"}
    # Before the cleaning stage: the award named the twin (a name match).
    sink.handle([_ev("UpsertContract", dict(award, company_gmr_id="co-twin"), 1),
                 _ev("UpsertContract", mod, 2)])
    assert _entity_winners(driver, "A") == ["co-1", "co-twin"]
    assert _entity_winners(driver, "M") == ["co-1", "co-twin"]   # one contract
    # The rescan: the award first, while the modification has not stated its
    # winners yet, so the contract cannot be reconciled...
    sink.handle([_ev("UpsertContract", dict(award, company_gmr_id="co-1", **_CLEANED), 3)])
    assert _entity_winners(driver, "A") == ["co-1", "co-twin"]
    # ...then the modification, the last of its notices to state them.
    sink.handle([_ev("UpsertContract", dict(mod, **_CLEANED), 4)])
    assert _entity_winners(driver, "A") == ["co-1"]
