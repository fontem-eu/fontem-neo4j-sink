"""FinancialYear takes the wider ESEF set and the tagged parent chain
(event-schemas 0.33.0)."""
from neo4j_sink.cypher import FILING_FIELDS, render_upsert_filing


def test_a_filing_carries_dividends_by_recipient_and_the_tagged_parent():
    """The wider ESEF set reaches the FinancialYear (event-schemas 0.33.0)."""
    w = render_upsert_filing({
        "gmr_id": "a", "year": 2024, "source": "esef", "currency": "EUR",
        "dividends_paid_owners": 6.492e9, "dividends_paid_nci": 5.56e8,
        "parent_name": "Christian Dior", "ultimate_parent_name": "Agache SCA",
        "not_a_filing_field": 1,
    })
    assert w.set_props["dividends_paid_nci"] == 5.56e8
    assert (w.set_props["parent_name"], w.set_props["ultimate_parent_name"]) == (
        "Christian Dior", "Agache SCA")
    assert "not_a_filing_field" not in w.set_props


def test_every_wider_field_is_rendered():
    """Dividends by recipient, NCI and the parent names are on the list."""
    for field in ("dividends_paid_owners", "dividends_paid_nci", "noncontrolling_interests",
                  "income_taxes_paid", "parent_name", "ultimate_parent_name"):
        assert field in FILING_FIELDS
