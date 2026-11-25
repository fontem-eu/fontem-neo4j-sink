"""A contract from a national register (Portugal's BASE): one :Contract keyed
by contract_key, no :Notice, no chain, the same edges a TED contract gets."""
from neo4j_sink.cypher import render_upsert_contract


def _base(**extra):
    payload = {
        "source": "base-pt", "source_id": "11486932", "contract_key": "base-pt:11486932",
        "source_procedure_id": "7256/2025", "title": "Exploração da Lavandaria",
        "value_eur": 236343.29, "signed_date": "2025-06-05", "decision_date": "2025-05-20",
        "publication_date": "2025-06-09", "procedure_type": "open",
        "procedure_type_raw": "Concurso público", "base_price_eur": 250000.0,
        "contract_type": "Aquisição de serviços", "cpv": "98310000", "country": "PRT",
        "tenders_received": 2, "authority_id": "auth-1",
        "parties": [
            {"company_gmr_id": "co-win", "name": "Lavandarias Exemplo, Lda", "role": "winner"},
            {"company_gmr_id": "co-lost", "name": "Outra, Lda", "role": "named_tenderer"},
        ],
    }
    payload.update(extra)
    return payload


def test_one_contract_entity_keyed_by_its_register_key():
    write = render_upsert_contract(_base())
    assert not isinstance(write, list)  # no :Notice, no chain step
    assert write.label == "Contract"
    assert write.primary_key == {"contract_key": "base-pt:11486932"}
    props = write.set_props
    assert props["source"] == "base-pt" and props["source_id"] == "11486932"
    assert props["source_procedure_id"] == "7256/2025"
    assert props["signed_date"] == "2025-06-05" and props["base_price_eur"] == 250000.0
    assert props["current_value"] == 236343.29
    assert write.always_props == {"is_current": True, "award_value": 236343.29}
    assert "ted_notice_id" not in props


def test_buyer_winner_and_losing_bidder_edges():
    rels = render_upsert_contract(_base()).extra_relationships
    edges = {(t, iri.rsplit("/", 1)[1]) for t, iri, _ in rels}
    assert edges == {("AWARDED", "auth-1"), ("AWARDED_TO", "co-win"), ("BID_ON", "co-lost")}


def test_without_a_value_nothing_is_stamped_as_spend():
    write = render_upsert_contract(_base(value_eur=None))
    assert "current_value" not in write.set_props
    assert write.always_props == {"is_current": True}


def test_a_ted_payload_with_source_ted_takes_the_notice_path():
    payload = {"source": "ted", "ted_notice_id": "uuid-1", "contract_key": "proc:P-1",
               "notice_kind": "award", "title": "x", "publication_date": "2026-03-01"}
    rendered = render_upsert_contract(payload)
    assert isinstance(rendered, list) and rendered[0].label == "Notice"


def test_a_natural_person_keeps_the_private_name_beside_the_label():
    from neo4j_sink.cypher import render_upsert_company  # pylint: disable=import-outside-toplevel
    write = render_upsert_company({
        "gmr_id": "p-1", "name": "Pessoa singular", "country": "PRT",
        "entity_kind": "NATURAL_PERSON", "private_name": "Filomena Guimarães Ferreira"})
    assert write.label == "Company"
    assert write.set_props["name"] == "Pessoa singular"
    assert write.set_props["private_name"] == "Filomena Guimarães Ferreira"
