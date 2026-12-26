"""The native contract chain against a real Neo4j: one entity per
contract whichever order the notices arrive in, and replay converges.

Needs Docker (testcontainers); the CI python runner has none, so the
module skips there. Locally:

    TESTCONTAINERS_RYUK_DISABLED=true python3 -m pytest tests/test_contract_chain_replay.py

The scenarios are the four failure classes measured on prod on
2026-09-12 (gitops/docs/roadmap/contract-modifications-single-path.md):
award then modification, modification before its award, a modification
of a pre-eForms award keyed by publication number, and the split that
the old archive path produced (award keyed by its notice UUID, later
re-stamped with its procedure id).
"""
# pylint: disable=redefined-outer-name,protected-access
from __future__ import annotations

import os
import shutil
import subprocess
import time
from unittest import mock

import pytest

from neo4j_sink import chain as chain_mod
from tests.test_bracket_loss_repro import _ev

testcontainers_neo4j = pytest.importorskip("testcontainers.neo4j")


def _docker_available() -> bool:
    if not shutil.which("docker"):
        return False
    try:
        return subprocess.run(["docker", "info"], capture_output=True,
                              check=False, timeout=20).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


pytestmark = pytest.mark.skipif(not _docker_available(),
                                reason="needs a reachable Docker daemon")

# Pinned by digest: `5-community` floats, so the same test could run a
# different Neo4j from one week to the next (Docker Hub re-pushes the
# tag). This is the image fontem-shared runs.
# renovate: datasource=docker depName=neo4j
_DEFAULT_IMAGE = (
    "neo4j:5.26.30-community"
    "@sha256:22ec5cd05a8cbb372fc4bed5e384c30bc75fd92504c72be4462039761b105f61"
)
_IMAGE = os.environ.get("NEO4J_TEST_IMAGE", _DEFAULT_IMAGE)

_SCHEMA = (
    "CREATE CONSTRAINT contract_contract_key_unique IF NOT EXISTS "
    "FOR (c:Contract) REQUIRE c.contract_key IS UNIQUE",
    "CREATE CONSTRAINT notice_ted_notice_id_unique IF NOT EXISTS "
    "FOR (n:Notice) REQUIRE n.ted_notice_id IS UNIQUE",
    "CREATE INDEX notice_ted_publication_number IF NOT EXISTS "
    "FOR (n:Notice) ON (n.ted_publication_number)",
    "CREATE INDEX notice_modifies_publication_number IF NOT EXISTS "
    "FOR (n:Notice) ON (n.modifies_publication_number)",
    "CREATE INDEX notice_modifies_notice_id IF NOT EXISTS "
    "FOR (n:Notice) ON (n.modifies_notice_id)",
    "CREATE CONSTRAINT framework_agreement_framework_id_unique IF NOT EXISTS "
    "FOR (f:FrameworkAgreement) REQUIRE f.framework_id IS UNIQUE",
    "CREATE INDEX contract_framework_id IF NOT EXISTS "
    "FOR (c:Contract) ON (c.framework_id)",
)


@pytest.fixture(scope="module")
def neo4j():
    os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")
    container = testcontainers_neo4j.Neo4jContainer(_IMAGE, password="testpass")
    container.with_env("NEO4J_PLUGINS", '["apoc"]')
    with container:
        driver = container.get_driver()
        deadline = time.time() + 120
        while True:  # APOC is loaded a moment after bolt comes up
            try:
                with driver.session() as s:
                    s.run("RETURN apoc.version()").single()
                break
            except Exception:  # pylint: disable=broad-except
                if time.time() > deadline:
                    raise
                time.sleep(2)
        with driver.session() as s:
            for stmt in _SCHEMA:
                s.run(stmt)
        yield container.get_connection_url(), driver
        driver.close()


@pytest.fixture
def sink(neo4j):
    uri, driver = neo4j
    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n")
    env = {
        "NEO4J_URI": uri, "NEO4J_USER": "neo4j", "NEO4J_PASSWORD": "testpass",
        "EVENT_CONSUMER_NAME": "neo4j_sink_test",
        "EVENTS_DATABASE_URL": "postgres://stub/stub",
    }
    with mock.patch.dict("os.environ", env):
        from neo4j_sink.sink import Neo4jSink  # pylint: disable=import-outside-toplevel
        from fontem_events.consumer import ConsumerConfig  # pylint: disable=import-outside-toplevel
        instance = Neo4jSink(ConsumerConfig(
            name="neo4j_sink_test", dsn="postgres://stub/stub",
            metrics_port=None,
        ))
    yield instance
    instance._driver.close()


# ── notices ───────────────────────────────────────────────────────


def _award(**extra):
    p = {
        "ted_notice_id": "A", "ted_publication_number": "100-2026",
        "contract_key": "P1", "procedure_id": "P1",
        "notice_kind": "award", "notice_type": "can-standard",
        "notice_version": "01",
        "publication_date": "2026-01-10", "value_eur": 1000.0,
        "title": "Bridge works", "authority_id": "auth-1",
        "company_gmr_id": "co-1", "tenders_received": 3,
        "procedure_type": "open",
    }
    p.update(extra)
    return p


def _mod(nid, **extra):
    p = {
        "ted_notice_id": nid, "contract_key": "P1", "procedure_id": "P1",
        "notice_kind": "modification", "notice_type": "can-modif",
        "notice_version": "01", "authority_id": "auth-1",
        "company_gmr_id": "co-1",
    }
    p.update(extra)
    return p


M1 = _mod("M1", ted_publication_number="200-2026", modifies_notice_id="A",
          publication_date="2026-03-01", value_eur=1500.0)
M2 = _mod("M2", ted_publication_number="300-2026",
          modifies_publication_number="200-2026",
          publication_date="2026-05-01", value_eur=1800.0)


def _events(*payloads, start=1):
    return [_ev("UpsertContract", p, seq) for seq, p in enumerate(payloads, start)]


def _state(driver) -> dict:
    """Everything the chain invariants are about, in one comparable dict."""
    with driver.session() as s:
        entities = {
            r["key"]: dict(r) for r in s.run(
                "MATCH (e:Contract) RETURN e.contract_key AS key, "
                "e.notice_count AS notice_count, e.award_ingested AS award_ingested, "
                "e.notice_kind AS notice_kind, e.current_value AS current_value, "
                "e.value_eur AS value_eur, e.award_value AS award_value, "
                "e.is_current AS is_current, e.ted_notice_id AS latest, "
                "e.canonical_publication_date AS canonical_publication_date "
                "ORDER BY key")
        }
        notices = {
            r["nid"]: dict(r) for r in s.run(
                "MATCH (n:Notice) OPTIONAL MATCH (n)-[:NOTICE_OF]->(e:Contract) "
                "RETURN n.ted_notice_id AS nid, n.is_current AS is_current, "
                "n.contract_key AS contract_key, "
                "collect(e.contract_key) AS entities ORDER BY nid")
        }
        modifies = sorted(
            (r["a"], r["b"]) for r in s.run(
                "MATCH (a:Notice)-[:MODIFIES]->(b:Notice) "
                "RETURN a.ted_notice_id AS a, b.ted_notice_id AS b")
        )
        edges = sorted(
            (r["t"], r["k"], r["o"]) for r in s.run(
                "MATCH (e:Contract)-[r]-(o) WHERE NOT o:Notice "
                "RETURN type(r) AS t, e.contract_key AS k, "
                "coalesce(o.authority_id, o.gmr_id) AS o")
        )
    return {"entities": entities, "notices": notices,
            "modifies": modifies, "edges": edges}


def _assert_one_chain(state, key, latest, current_value, award_ingested=True):
    assert list(state["entities"]) == [key], state["entities"]
    e = state["entities"][key]
    assert e["award_ingested"] is award_ingested
    assert e["notice_kind"] == ("award" if award_ingested else "modification")
    assert e["is_current"] is True
    assert e["latest"] == latest
    assert e["current_value"] == current_value
    assert e["value_eur"] == current_value
    assert e["notice_count"] == len(state["notices"])
    for nid, n in state["notices"].items():
        assert n["entities"] == [key], (nid, n)
        assert n["contract_key"] == key, (nid, n)
        assert n["is_current"] is (nid == latest), (nid, n)


# ── scenarios ─────────────────────────────────────────────────────


def test_award_then_two_modifications(sink, neo4j):
    _, driver = neo4j
    sink.handle(_events(_award(), M1, M2))
    state = _state(driver)
    _assert_one_chain(state, "P1", latest="M2", current_value=1800.0)
    assert state["modifies"] == [("M1", "A"), ("M2", "M1")]
    assert state["entities"]["P1"]["award_value"] == 1000.0
    assert state["entities"]["P1"]["canonical_publication_date"] == "2026-05-01"
    # the award's edges are on the entity exactly once
    assert state["edges"] == [("AWARDED", "P1", "auth-1"),
                              ("AWARDED_TO", "P1", "co-1")]


def test_modifications_before_their_award_converge_to_the_same_state(sink, neo4j):
    """A late award: the reverse back-link resolution links M1 to it,
    and the end state equals the forward-order one."""
    _, driver = neo4j
    sink.handle(_events(M2, M1))
    before = _state(driver)
    _assert_one_chain(before, "P1", latest="M2", current_value=1800.0,
                      award_ingested=False)
    assert before["modifies"] == [("M2", "M1")]
    sink.handle(_events(_award(), start=3))
    after = _state(driver)
    _assert_one_chain(after, "P1", latest="M2", current_value=1800.0)
    assert after["modifies"] == [("M1", "A"), ("M2", "M1")]
    assert after["entities"]["P1"]["award_value"] == 1000.0


def test_modification_of_a_legacy_award_adopts_its_entity(sink, neo4j):
    """The 540529-2026 case: an eForms modification (keyed by its
    procedure id) of a 2020 award keyed by publication number. The
    modification's own entity is folded into the award's; the graph
    ends with one contract, keyed as the root award is."""
    _, driver = neo4j
    legacy = _award(ted_notice_id="549184-2020", ted_publication_number="549184-2020",
                    contract_key="549184-2020", procedure_id=None,
                    notice_version=None, publication_date="2020-11-13",
                    value_eur=100.0)
    legacy.pop("procedure_id")
    legacy.pop("notice_version")
    eforms_mod = _mod("E1", contract_key="AFC0", procedure_id="AFC0",
                      ted_publication_number="540529-2026",
                      modifies_publication_number="549184-2020",
                      publication_date="2026-08-20", value_eur=235.0)
    sink.handle(_events(legacy, eforms_mod))
    state = _state(driver)
    _assert_one_chain(state, "549184-2020", latest="E1", current_value=235.0)
    assert state["modifies"] == [("E1", "549184-2020")]
    # ...and it holds in the other order too (award backfilled later)
    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n")
    sink.handle(_events(eforms_mod, legacy))
    _assert_one_chain(_state(driver), "549184-2020", latest="E1",
                      current_value=235.0)


LEGACY_AWARD = _award(ted_notice_id="047807-2023", ted_publication_number="047807-2023",
                      contract_key="047807-2023", procedure_id=None, notice_version=None,
                      publication_date="2023-01-20")
UNPADDED_MOD = _mod("M9", ted_publication_number="91002-2024", contract_key="P9",
                    procedure_id="P9", modifies_publication_number="47807-2023",
                    publication_date="2024-02-14", value_eur=1500.0)


@pytest.mark.parametrize("order", [(LEGACY_AWARD, UNPADDED_MOD), (UNPADDED_MOD, LEGACY_AWARD)])
def test_a_back_link_without_the_leading_zeros_finds_its_award(sink, neo4j, order):
    """7,079 modifications in prod stood apart from the award they name
    (2026-12-14): "47807-2023" is the notice stored as "047807-2023"."""
    _, driver = neo4j
    sink.handle(_events(*order))
    state = _state(driver)
    _assert_one_chain(state, "047807-2023", "M9", 1500.0)
    assert state["modifies"] == [("M9", "047807-2023")]


def test_a_padded_back_link_finds_an_unpadded_notice_and_supersedes_it(sink, neo4j):
    """The same day: the back-link alone says which is the later one."""
    _, driver = neo4j
    award = _award(ted_notice_id="Z", ted_publication_number="91002-2024",
                   publication_date="2024-02-14")
    mod = _mod("B", modifies_publication_number="091002-2024", publication_date="2024-02-14",
               value_eur=1500.0)
    sink.handle(_events(award, mod))
    _assert_one_chain(_state(driver), "P1", "B", 1500.0)


def test_a_number_of_seven_digits_has_one_form():
    from neo4j_sink.publication_number import forms  # pylint: disable=import-outside-toplevel
    assert "size(ltrim(x, '0')) < 11" in forms("x")


def test_split_award_is_repaired_by_restamping(sink, neo4j):
    """The old archive path keyed an award by its notice UUID; the
    modification (search path) by procedure id: two contracts. The
    modification first adopts the award's entity as it stands; when the
    award is re-ingested with its procedure id (P6), the chain moves to
    the newly stamped key and the UUID entity disappears with no edge
    lost."""
    _, driver = neo4j
    unstamped = _award(contract_key="A")
    unstamped.pop("procedure_id")
    sink.handle(_events(unstamped, M1))
    mid = _state(driver)
    _assert_one_chain(mid, "A", latest="M1", current_value=1500.0)
    sink.handle(_events(_award(), start=3))
    after = _state(driver)
    _assert_one_chain(after, "P1", latest="M1", current_value=1500.0)
    assert after["edges"] == [("AWARDED", "P1", "auth-1"),
                              ("AWARDED_TO", "P1", "co-1")]


def test_modification_only_contract_is_flagged(sink, neo4j):
    """Award never ingested (pre-eForms, placeholder back-link...): the
    entity exists, counts once, and says it has no award."""
    _, driver = neo4j
    sink.handle(_events(M1))
    state = _state(driver)
    _assert_one_chain(state, "P1", latest="M1", current_value=1500.0,
                      award_ingested=False)
    assert state["modifies"] == []


def test_replay_converges(sink, neo4j):
    _, driver = neo4j
    events = _events(_award(), M1, M2)
    sink.handle(events)
    first = _state(driver)
    sink.handle(events)
    sink.handle(_events(M2, _award(), M1))
    assert _state(driver) == first


def test_wrong_back_link_never_merges_two_contracts(sink, neo4j):
    """The hazard found in prod on 2026-09-13: a modification keyed by
    its own procedure whose back-link names ANOTHER contract's award.
    Both contracts keep their entities (the modification links to the
    award it named, and the split meter reports it); the other
    contract's award, modifications and edges stay where they were."""
    _, driver = neo4j
    award_a = _award()  # P1
    award_b = _award(ted_notice_id="B", ted_publication_number="900-2026",
                     contract_key="P2", procedure_id="P2",
                     publication_date="2026-02-01", value_eur=5000.0,
                     company_gmr_id="co-2")
    mod_b = _mod("MB", contract_key="P2", procedure_id="P2",
                 modifies_notice_id="B", publication_date="2026-04-01",
                 value_eur=5500.0, company_gmr_id="co-2")
    stray = _mod("MX", contract_key="P2", procedure_id="P2",
                 modifies_notice_id="A",  # names contract A's award by mistake
                 publication_date="2026-05-01", value_eur=6000.0,
                 company_gmr_id="co-2")
    sink.handle(_events(award_a, award_b, mod_b, stray))
    state = _state(driver)
    assert sorted(state["entities"]) == ["P1", "P2"]
    assert state["modifies"] == [("MB", "B"), ("MX", "A")]
    assert state["notices"]["B"]["entities"] == ["P2"]
    assert state["notices"]["MB"]["entities"] == ["P2"]
    assert state["notices"]["MX"]["entities"] == ["P2"]
    assert state["entities"]["P1"]["notice_count"] == 1
    assert state["entities"]["P2"]["notice_count"] == 3
    assert state["entities"]["P2"]["current_value"] == 6000.0
    # the same events, all in one batch or replayed, converge the same way
    sink.handle(_events(stray, award_a, mod_b, award_b))
    assert _state(driver) == state


# ── adoption: only an explicit disagreement keeps entities apart ──


def _framework():
    """A Spanish framework in lots (639879-2023 on prod): lot awards
    published in the pre-eForms format, a later lot award in eForms
    under the procedure the eForms era gave it, and an eForms
    modification of the first naming it by number."""
    legacy = _award(ted_notice_id="639879-2023", ted_publication_number="639879-2023",
                    contract_key="639879-2023", procedure_id=None, notice_version=None,
                    publication_date="2023-10-23", value_eur=64520.25,
                    legacy_procedure_id="SE/18/23")
    lot = _award(ted_notice_id="LOT", ted_publication_number="695224-2023",
                 contract_key="FD58", procedure_id="FD58",
                 publication_date="2023-11-16", value_eur=10200.0)
    mod = _mod("MOD", ted_publication_number="400000-2024", contract_key="FD58",
               procedure_id="FD58", modifies_publication_number="639879-2023",
               publication_date="2024-07-09", value_eur=70000.0)
    return legacy, lot, mod


def test_a_silent_award_of_the_procedure_does_not_split_the_contract(sink, neo4j):
    """The eForms lot award names nothing: it does not disagree with
    the 2023 award, so its procedure's entity folds into the chain and
    every notice hangs off exactly one entity, whatever the order."""
    _, driver = neo4j
    legacy, lot, mod = _framework()
    for order in ((legacy, lot, mod), (mod, lot, legacy), (lot, mod, legacy),
                  (legacy, mod, lot)):
        with driver.session() as s:
            s.run("MATCH (n) DETACH DELETE n")
        sink.handle(_events(*order))
        state = _state(driver)
        assert list(state["entities"]) == ["639879-2023"], order
        assert {n: v["entities"] for n, v in state["notices"].items()} == {
            "639879-2023": ["639879-2023"], "LOT": ["639879-2023"],
            "MOD": ["639879-2023"]}, order
        assert state["modifies"] == [("MOD", "639879-2023")]
        assert state["entities"]["639879-2023"]["notice_count"] == 3


def test_a_re_emit_does_not_hang_the_notice_off_two_entities(sink, neo4j):
    """What grew grain.notice_belongs_to_one_contract on prod: every
    re-emit MERGEs NOTICE_OF to the notice's own key again."""
    _, driver = neo4j
    legacy, lot, mod = _framework()
    sink.handle(_events(legacy, lot, mod))
    sink.handle(_events(mod, lot, start=4))
    with driver.session() as s:
        dual = s.run("MATCH (x:Notice) WHERE COUNT { (x)-[:NOTICE_OF]->() } > 1 "
                     "RETURN count(x) AS n").single()["n"]
    assert dual == 0
    assert list(_state(driver)["entities"]) == ["639879-2023"]


def test_a_doubtful_link_does_not_fold_in_a_procedure_with_its_own_award(sink, neo4j):
    """Nothing carries over from the 2023 award to the modification (the
    link step marks it doubtful) and the procedure holds an award of its
    own: that is not enough to fuse the two."""
    _, driver = neo4j
    legacy, lot, mod = _framework()
    mod.update(authority_id="someone-else", company_gmr_id="another-firm",
               title="Ersatzneubau Sporthalle Illingen")
    lot.update(authority_id="someone-else", company_gmr_id="another-firm")
    sink.handle(_events(legacy, lot, mod))
    state = _state(driver)
    assert sorted(state["entities"]) == ["639879-2023", "FD58"]
    assert state["notices"]["MOD"]["entities"] == ["FD58"]
    assert state["notices"]["LOT"]["entities"] == ["FD58"]


def test_two_entities_under_the_root_key_fold_into_one(sink, neo4j):
    """A graph without contract_contract_key_unique (fontem-shared) can
    hold the root's key twice. The adopt step must pick one root entity
    and fold the other in, not merge each into the other and then read
    the one it deleted ("Node not found")."""
    _, driver = neo4j
    legacy, lot, mod = _framework()
    sink.handle(_events(legacy, lot, mod))
    with driver.session() as s:
        s.run("DROP CONSTRAINT contract_contract_key_unique IF EXISTS")
    try:
        with driver.session() as s:
            s.run("CREATE (d:Contract {contract_key: '639879-2023'}) WITH d "
                  "MATCH (n:Notice) WHERE n.ted_notice_id IN ['639879-2023', 'MOD'] "
                  "MERGE (n)-[:NOTICE_OF]->(d)")
        sink.handle(_events(mod, start=4))
        with driver.session() as s:
            n = s.run("MATCH (c:Contract {contract_key: '639879-2023'}) "
                      "RETURN count(c) AS n").single()["n"]
        assert n == 1
        state = _state(driver)
        assert state["notices"]["MOD"]["entities"] == ["639879-2023"]
        assert state["notices"]["639879-2023"]["entities"] == ["639879-2023"]
    finally:
        with driver.session() as s:
            s.run("MATCH (n) DETACH DELETE n")
            s.run("CREATE CONSTRAINT contract_contract_key_unique IF NOT EXISTS "
                  "FOR (c:Contract) REQUIRE c.contract_key IS UNIQUE")


# ── the contract's history and its display fields ─────────────────


def _entity(driver, key):
    with driver.session() as s:
        return s.run("MATCH (e:Contract {contract_key: $k}) RETURN e.history_notice_ids AS ids, "
                     "e.history_kinds AS kinds, e.history_dates AS dates, "
                     "e.history_versions AS versions, e.publication_date AS pub, "
                     "e.canonical_publication_date AS canon, e.value_quality_flag AS flag, "
                     "e.value_eur AS value, e.ted_notice_id AS latest", k=key).single().data()


def test_the_contract_carries_its_history_oldest_first(sink, neo4j):
    """Every notice, in the order the roll-up decides, the current one
    last — whatever order the notices arrived in."""
    _, driver = neo4j
    for order in ((_award(), M1, M2), (M2, _award(), M1)):
        with driver.session() as s:
            s.run("MATCH (n) DETACH DELETE n")
        sink.handle(_events(*order))
        e = _entity(driver, "P1")
        assert e["ids"] == ["A", "M1", "M2"]
        assert e["kinds"] == ["award", "modification", "modification"]
        assert e["dates"] == ["2026-01-10", "2026-03-01", "2026-05-01"]
        assert e["versions"] == ["01", "01", "01"]
        assert (e["latest"], e["pub"], e["canon"]) == ("M2", "2026-05-01", "2026-05-01")


def test_a_corrected_earlier_date_reaches_the_contract(sink, neo4j):
    """The FieldsPrivacy repair: the notice was dated 2034, the re-emit
    says 2024. The guarded display write cannot lower the date; the
    roll-up takes it from the canonical notice."""
    _, driver = neo4j
    sink.handle(_events(_award(publication_date="2034-01-10")))
    assert _entity(driver, "P1")["pub"] == "2034-01-10"
    sink.handle(_events(_award(), start=2))
    e = _entity(driver, "P1")
    assert (e["pub"], e["canon"], e["dates"]) == ("2026-01-10", "2026-01-10", ["2026-01-10"])


def test_the_whole_value_verdict_comes_from_one_notice(sink, neo4j):
    """values.confidence_formula: the confidence and the two factors it
    is the product of must come from the same notice. The prod case is a
    roll-up on its own (rollup --all) over an entity whose properties an
    adopt merge kept from the root award."""
    _, driver = neo4j
    mod = dict(M1, value_confidence=0.24, value_confidence_consistency=0.4,
               value_confidence_plausibility=0.6, value_low_confidence=True)
    sink.handle(_events(_award(), mod))
    with driver.session() as s:     # what the merge left: the root award's verdict
        s.run("MATCH (e:Contract {contract_key: 'P1'}) SET e.value_confidence = 0.9, "
              "e.value_confidence_consistency = 0.9, e.value_confidence_plausibility = 1.0, "
              "e.value_low_confidence = false")
        s.run(chain_mod.CHAIN_ROLLUP_CYPHER, rows=[{"nid": "M1"}])
        e = s.run("MATCH (e:Contract {contract_key: 'P1'}) RETURN e.value_confidence AS c, "
                  "e.value_confidence_consistency AS k, e.value_confidence_plausibility AS p, "
                  "e.value_low_confidence AS low").single().data()
    assert (e["c"], e["k"], e["p"], e["low"]) == (0.24, 0.4, 0.6, True)


def test_a_notice_on_two_contracts_counts_for_one(sink, neo4j):
    """A notice the adopt step cannot merge away hangs off two contracts;
    it is the current notice (and the value) of only one of them: the
    contract under its own key. Before, both took it and aggregates
    counted its value twice."""
    _, driver = neo4j
    other = _award(ted_notice_id="B", ted_publication_number="300-2026",
                   contract_key="P2", procedure_id="P2", publication_date="2026-02-01",
                   value_eur=50.0)
    sink.handle(_events(_award(), M1, other))
    with driver.session() as s:     # M1 (procedure P1) also hangs off P2
        s.run("MATCH (m:Notice {ted_notice_id: 'M1'}), (e:Contract {contract_key: 'P2'}) "
              "MERGE (m)-[:NOTICE_OF]->(e)")
        s.run(chain_mod.CHAIN_ROLLUP_CYPHER, rows=[{"nid": "M1"}])
        rows = s.run("MATCH (e:Contract) RETURN e.contract_key AS k, e.ted_notice_id AS latest, "
                     "e.current_value AS v, e.history_notice_ids AS ids ORDER BY k").data()
        current = s.run("MATCH (m:Notice {ted_notice_id: 'M1'}) RETURN m.is_current AS c, "
                        "m.contract_key AS k").single().data()
    assert rows == [
        {"k": "P1", "latest": "M1", "v": 1500.0, "ids": ["A", "M1"]},
        {"k": "P2", "latest": "B", "v": 50.0, "ids": ["B"]},
    ]
    assert current == {"c": True, "k": "P1"}


def test_the_value_verdict_comes_with_the_value(sink, neo4j):
    """A merge that kept an older notice's flag next to a newer notice's
    value: the roll-up takes flag and value from the same notice."""
    _, driver = neo4j
    sink.handle(_events(_award(), M1))
    with driver.session() as s:
        s.run("MATCH (e:Contract {contract_key: 'P1'}) SET e.value_quality_flag = 'zero_value'")
    sink.handle(_events(M1, start=3))
    e = _entity(driver, "P1")
    assert (e["value"], e["flag"]) == (1500.0, None)


# ── a back-link is judged before it may link ──────────────────────


def _german_award():
    return _award(ted_notice_id="DE-A", ted_publication_number="375716-2020",
                  contract_key="375716-2020", publication_date="2020-08-10",
                  title="VP 71, Bauleistungen ESTW Angersdorf", country="DEU",
                  authority_id="db-netz", company_gmr_id="glass", value_eur=9000.0,
                  procedure_id=None, notice_version=None)


def _german_mod(nid="DE-M", pub="37303-2022"):
    return _mod(nid, ted_publication_number=pub, contract_key="375716-2020",
                modifies_publication_number="375716-2020", procedure_id=None,
                publication_date="2022-01-20", country="DEU", value_eur=9500.0,
                title="VP 71, Bauleistungen ESTW Angersdorf Nachtrag",
                authority_id="db-netz", company_gmr_id="glass")


def _bulgarian_award():
    return _award(ted_notice_id="BG-A", ted_publication_number="260030-2022",
                  contract_key="BGPROC", procedure_id="BGPROC", country="BGR",
                  publication_date="2022-05-16", value_eur=50.0,
                  title="Абонаментно сервизно обслужване на асансьори",
                  authority_id="unwe", company_gmr_id="alfalift")


def _bulgarian_mod_with_the_typo():
    """81781-2024: says it modifies 37303-2022 — a DB Netz notice."""
    return _mod("BG-M", ted_publication_number="81781-2024", country="BGR",
                contract_key="BGPROC", procedure_id="BGPROC",
                modifies_publication_number="37303-2022",
                publication_date="2024-02-08", value_eur=60.0,
                title="Абонаментно сервизно обслужване на асансьори",
                authority_id="unwe", company_gmr_id="alfalift")


def _assert_two_separate_contracts(state):
    assert sorted(state["entities"]) == ["375716-2020", "BGPROC"]
    assert state["modifies"] == [("DE-M", "DE-A")]
    by_entity = {nid: n["entities"] for nid, n in state["notices"].items()}
    assert by_entity == {"DE-A": ["375716-2020"], "DE-M": ["375716-2020"],
                         "BG-A": ["BGPROC"], "BG-M": ["BGPROC"]}
    assert state["edges"] == [
        ("AWARDED", "375716-2020", "db-netz"), ("AWARDED", "BGPROC", "unwe"),
        ("AWARDED_TO", "375716-2020", "glass"), ("AWARDED_TO", "BGPROC", "alfalift"),
    ]
    assert state["entities"]["375716-2020"]["current_value"] == 9500.0
    assert state["entities"]["BGPROC"]["current_value"] == 60.0


def test_a_typo_in_a_back_link_does_not_fuse_two_contracts(sink, neo4j):
    _, driver = neo4j
    sink.handle(_events(_german_award(), _german_mod(), _bulgarian_award(),
                        _bulgarian_mod_with_the_typo()))
    _assert_two_separate_contracts(_state(driver))
    with driver.session() as s:
        row = s.run("MATCH (n:Notice {ted_notice_id: 'BG-M'}) RETURN "
                    "n.back_link_status AS status, n.back_link_reason AS reason, "
                    "n.buyer_id AS buyer, n.winner_ids AS winners").single()
    assert row["status"] == "rejected"
    assert "BGR is not DEU" in row["reason"]
    assert row["buyer"] == "unwe"
    assert row["winners"] == ["alfalift"]


def test_the_typo_is_refused_in_the_reverse_direction_too(sink, neo4j):
    """The wrong target arrives LAST, so the link is proposed by the
    reverse lookup (notices whose back-link names the new notice)."""
    _, driver = neo4j
    sink.handle(_events(_bulgarian_award(), _bulgarian_mod_with_the_typo(),
                        _german_award()))
    sink.handle(_events(_german_mod(), start=4))
    _assert_two_separate_contracts(_state(driver))


def test_a_refused_link_removes_the_edge_an_older_sink_wrote(sink, neo4j):
    _, driver = neo4j
    sink.handle(_events(_german_award(), _german_mod(), _bulgarian_award()))
    with driver.session() as s:
        s.run("MERGE (n:Notice {ted_notice_id: 'BG-M'}) WITH n "
              "MATCH (t:Notice {ted_notice_id: 'DE-M'}) MERGE (n)-[:MODIFIES]->(t)")
    sink.handle(_events(_bulgarian_mod_with_the_typo(), start=4))
    assert _state(driver)["modifies"] == [("DE-M", "DE-A")]


def test_nothing_in_common_in_one_country_links_but_is_marked(sink, neo4j):
    _, driver = neo4j
    award = _german_award()
    mod = _german_mod()
    mod.update(authority_id="another-authority", company_gmr_id="another-firm",
               title="Ersatzneubau Sporthalle Illingen")
    sink.handle(_events(award, mod))
    state = _state(driver)
    assert state["modifies"] == [("DE-M", "DE-A")]
    with driver.session() as s:
        status = s.run("MATCH (n:Notice {ted_notice_id: 'DE-M'}) "
                       "RETURN n.back_link_status AS s").single()["s"]
    assert status == "doubtful"


def test_an_ordinary_link_carries_no_marker(sink, neo4j):
    _, driver = neo4j
    sink.handle(_events(_award(), M1))
    with driver.session() as s:
        row = s.run("MATCH (n:Notice {ted_notice_id: 'M1'}) RETURN "
                    "n.back_link_status AS s, n.back_link_reason AS r").single()
    assert row["s"] is None
    assert row["r"] is None


# ── chronology: versions and same-day notices ─────────────────────


def _notice(driver, nid):
    with driver.session() as s:
        return s.run(
            "MATCH (n:Notice { ted_notice_id: $nid }) RETURN n.notice_version AS v, "
            "n.value_eur AS value, n.title AS title, n.publication_date AS date",
            nid=nid).single().data()


def _reset(driver):
    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n")


def test_an_older_version_never_overwrites_a_newer_one(sink, neo4j):
    """The rescan case (prod 2026-09-27: 376 notices held an older
    version). v02 lands first, then a rescan of an earlier month
    re-emits v01: the notice and its contract keep v02, exactly as when
    the versions arrive in publication order."""
    _, driver = neo4j
    v2 = _award(notice_version="02", publication_date="2026-02-01",
                value_eur=1200.0, title="Bridge works (corrected)")
    newest = {"v": "02", "value": 1200.0, "title": "Bridge works (corrected)",
              "date": "2026-02-01"}
    sink.handle(_events(v2, _award()))
    _assert_one_chain(_state(driver), "P1", latest="A", current_value=1200.0)
    assert _notice(driver, "A") == newest
    _reset(driver)
    sink.handle(_events(_award(), v2))
    _assert_one_chain(_state(driver), "P1", latest="A", current_value=1200.0)
    assert _notice(driver, "A") == newest


def test_a_stale_version_cannot_restore_a_corrected_back_link(sink, neo4j):
    """The chain step reads the back-link off the guarded node: M1's v02
    corrected its back-link from M0 to A, and a later re-emit of v01
    must not link M1 to M0 again."""
    _, driver = neo4j
    m0 = _mod("M0", ted_publication_number="150-2026", modifies_notice_id="A",
              publication_date="2026-02-01", value_eur=1100.0)
    m1_v1 = _mod("M1", ted_publication_number="200-2026", modifies_notice_id="M0",
                 publication_date="2026-03-01", value_eur=1500.0)
    m1_v2 = dict(m1_v1, notice_version="02", modifies_notice_id="A",
                 publication_date="2026-03-05")
    sink.handle(_events(_award(), m0, m1_v2, m1_v1))
    state = _state(driver)
    assert state["modifies"] == [("M0", "A"), ("M1", "A")]
    assert _notice(driver, "M1")["v"] == "02"


def test_a_same_day_modification_is_current_whatever_the_ids(sink, neo4j):
    """eForms ids are random UUIDs, so on a shared publication date the
    id says nothing. The modification names the award, so it is the
    latest — in either arrival order, and with ids either way round."""
    _, driver = neo4j
    for award_id, mod_id in (("A", "Z"), ("Z", "A")):
        award = _award(ted_notice_id=award_id, publication_date="2026-03-01")
        mod = _mod(mod_id, ted_publication_number="200-2026",
                   modifies_notice_id=award_id, publication_date="2026-03-01",
                   value_eur=1500.0)
        for order in ((award, mod), (mod, award)):
            _reset(driver)
            sink.handle(_events(*order))
            _assert_one_chain(_state(driver), "P1", latest=mod_id,
                              current_value=1500.0)


def test_an_award_republished_after_its_modification_stays_superseded(sink, neo4j):
    """A corrected award (v02) published after a modification restates
    the award, not the contract's current total: the modification it is
    named by stays the latest."""
    _, driver = neo4j
    v2 = _award(notice_version="02", publication_date="2026-04-01",
                value_eur=1050.0)
    sink.handle(_events(_award(), M1, v2))
    _assert_one_chain(_state(driver), "P1", latest="M1", current_value=1500.0)
    assert _notice(driver, "A")["v"] == "02"
