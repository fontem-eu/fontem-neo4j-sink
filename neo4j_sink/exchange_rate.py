"""ExchangeRate (UpsertExchangeRate): one currency rate on one day."""
from __future__ import annotations

from .writes import CypherWrite


def render_upsert_exchange_rate(p: dict) -> CypherWrite:
    """ExchangeRate keyed by (base, target, date). Three-part
    composite primary key — the sink layer handles MERGE on it."""
    set_props = {"rate": float(p["rate"])}
    if src := p.get("source"):
        set_props["source"] = src
    return CypherWrite(
        label="ExchangeRate",
        primary_key={
            "base": p["base"],
            "target": p["target"],
            "date": p["date"],
        },
        set_props=set_props,
    )
