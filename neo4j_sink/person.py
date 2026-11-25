""":Person from UpsertPerson: a natural person a national company register
names (Zucman Z2, the owner's decision of 2026-11-25)."""
from __future__ import annotations

from .writes import CypherWrite

#: UpsertPerson fields the node takes, all but the key (gmr_id).
_PERSON_FIELDS = ("name", "first_name", "last_name", "aliases", "nationality",
                  "country", "birth_date", "id_number", "source_dataset", "ftm_id")


def render_upsert_person(p: dict) -> CypherWrite:
    """A natural person a national company register names (Zucman Z2, the
    owner's decision of 2026-11-25), MERGEd on gmr_id. Only what the
    register gave is set: a later export that omits a field leaves the
    stored value alone rather than blanking it."""
    set_props = {k: p.get(k) for k in _PERSON_FIELDS}
    if set_props.get("aliases") is not None:
        set_props["aliases"] = list(set_props["aliases"])
    return CypherWrite(
        label="Person",
        primary_key={"gmr_id": p["gmr_id"]},
        set_props={k: v for k, v in set_props.items() if v is not None},
    )
