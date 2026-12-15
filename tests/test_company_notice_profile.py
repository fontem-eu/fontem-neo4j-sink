"""What tender notices say of a company record (event-schemas 0.42.0)."""
from neo4j_sink.cypher import render_upsert_company


def test_a_notice_profile_is_written_and_its_empty_fields_cleared():
    w = render_upsert_company({
        "gmr_id": "abc", "notice_postal_codes": ["94523", "31000"], "notice_cities": ["Rungis"],
        "notice_size": "large", "notice_listed": False, "notice_websites": None,
        "notice_email_domains": None,
    })
    assert w.set_props["notice_postal_codes"] == ["94523", "31000"]
    assert w.set_props["notice_listed"] is False
    assert {"notice_websites", "notice_email_domains"} <= set(w.clear_props)
    assert "notice_nuts" not in (w.clear_props or [])  # absent says nothing
