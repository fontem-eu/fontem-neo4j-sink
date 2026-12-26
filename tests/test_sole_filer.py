"""A disclosure of a system whose units have one filer (France's
info-financière) keeps the company its latest upsert names: a corrected
issuer link moves the FILED_BY edge instead of adding a second one.

Systems whose disclosures name several companies (cohesion projects and
their beneficiaries) keep every edge.

Needs Docker, like test_retract; the renderer and the mock-driver checks
run anywhere.
"""
# pylint: disable=redefined-outer-name,unused-import
from __future__ import annotations

import pytest

from neo4j_sink.cypher import render_upsert_disclosure
from tests.test_bracket_loss_repro import _ev, _make_sink_with_mock_driver
from tests.test_contract_chain_replay import neo4j, sink, _docker_available  # noqa: F401

INFOFIN = "fr-info-financiere"
SCI, ATLAND = "sci-fonciere-atland-stains", "atland"

needs_docker = pytest.mark.skipif(not _docker_available(),
                                  reason="needs a reachable Docker daemon")


def _disclosure(system, company, seq, did="141/595532_20250909"):
    return _ev("UpsertDisclosure", {"system": system, "disclosure_id": did,
                                    "company_gmr_id": company, "disclosure_type": "ACTDIV",
                                    "details": {}}, seq)


def _company(gid, seq):
    return _ev("UpsertCompany", {"gmr_id": gid, "name": gid.upper(), "country": "FRA"}, seq)


def _filers(driver) -> list[str]:
    with driver.session() as s:
        return sorted(r["c"] for r in s.run(
            "MATCH (:Disclosure)-[:FILED_BY]->(c:Company) RETURN c.gmr_id AS c"))


def test_an_info_financiere_unit_has_one_filer():
    w = render_upsert_disclosure({"system": INFOFIN, "disclosure_id": "141/1",
                                  "company_gmr_id": ATLAND})
    assert w.extra_relationships == [
        ("FILED_BY", f"http://data.fontem.eu/id/Company/{ATLAND}",
         {"_direction": "from_source", "_sole": True})]


def test_a_lobbying_entry_has_one_filer():
    """Its registrant's own record: the company the old loader matched by name
    goes when the entry moves under the record."""
    w = render_upsert_disclosure({"system": "eu-lobbying", "disclosure_id": "763743132433-49",
                                  "company_gmr_id": "84ee98a1-87b9-58f5-b993-9c133101553e"})
    assert w.extra_relationships[0][2]["_sole"] is True


def test_other_systems_may_name_several_filers():
    w = render_upsert_disclosure({"system": "eu-cohesion", "disclosure_id": "p1",
                                  "company_gmr_id": ATLAND})
    assert "_sole" not in w.extra_relationships[0][2]


def test_a_sole_edge_takes_the_others_of_its_type_away():
    sink, calls = _make_sink_with_mock_driver()
    sink._apply_relationship(  # pylint: disable=protected-access
        "Disclosure", {"system": INFOFIN, "disclosure_id": "141/1"}, "FILED_BY",
        f"http://data.fontem.eu/id/Company/{ATLAND}", {"_sole": True})
    query = " ".join(q for q, _ in calls)
    assert "MERGE" in query
    assert "DELETE" in query
    assert all("_sole" not in str(params) for _, params in calls)


def test_an_edge_that_is_not_sole_deletes_nothing():
    sink, calls = _make_sink_with_mock_driver()
    sink._apply_relationship(  # pylint: disable=protected-access
        "Disclosure", {"system": "eu-cohesion", "disclosure_id": "p1"}, "FILED_BY",
        f"http://data.fontem.eu/id/Company/{ATLAND}", {})
    assert not any("DELETE" in q for q, _ in calls)


@needs_docker
def test_a_corrected_issuer_moves_the_edge(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(SCI, 1), _company(ATLAND, 2), _disclosure(INFOFIN, SCI, 3)])
    sink.handle([_disclosure(INFOFIN, ATLAND, 4)])
    assert _filers(driver) == [ATLAND]


@needs_docker
def test_one_batch_naming_two_filers_keeps_the_last(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(SCI, 1), _company(ATLAND, 2), _disclosure(INFOFIN, SCI, 3),
                 _disclosure(INFOFIN, ATLAND, 4)])
    assert _filers(driver) == [ATLAND]


@needs_docker
def test_the_same_filer_again_keeps_its_edge(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(ATLAND, 1), _disclosure(INFOFIN, ATLAND, 2)])
    sink.handle([_disclosure(INFOFIN, ATLAND, 3)])
    assert _filers(driver) == [ATLAND]


@needs_docker
def test_a_cohesion_project_keeps_both_beneficiaries(sink, neo4j):
    _, driver = neo4j
    sink.handle([_company(SCI, 1), _company(ATLAND, 2), _disclosure("eu-cohesion", SCI, 3, "p1")])
    sink.handle([_disclosure("eu-cohesion", ATLAND, 4, "p1")])
    assert _filers(driver) == [ATLAND, SCI]
