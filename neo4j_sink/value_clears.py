"""What a contract emit removes from the node.

SET n += props never deletes, so a value an emit no longer stands behind
-- withheld by a quarantine, blanked for want of an awarded value, or a
stale quarantine marker -- must be cleared explicitly. These rules decide
which props go; the renderers in cypher.py apply them.
"""
from __future__ import annotations


# Monetary props withheld when a contract value is quarantined. The
# reason decides the blast radius: a published 0 (zero_value) poisons
# only the awarded-value fields — the estimate may be real — while the
# hard-review reasons make every monetary signal suspect.
_QUARANTINE_CLEARS: dict[str, tuple[str, ...]] = {
    "zero_value": ("value_eur", "value_original", "value_currency"),
}
_QUARANTINE_CLEARS_DEFAULT: tuple[str, ...] = (
    "value_eur", "value_original", "value_currency",
    "estimated_value_eur", "value_payable_eur",
    "value_before_eur", "value_before_original",
)

# The awarded-value props a `no_awarded_value` emit withholds. The loader
# blanks value_eur/value_original locally (a stray, often sign-flipped
# figure), but SET n += props never DELETES, so an award value rendered by
# an earlier emit survives unless we clear it explicitly.
_NO_AWARDED_VALUE_CLEARS: tuple[str, ...] = (
    "value_eur", "value_original", "value_currency",
)

# The quarantine marker itself. A non-quarantined re-emit must strip a
# marker an earlier quarantine / backfill event left behind, or the node
# reads as quarantined forever while carrying a healthy value
# (values.quarantined_carries_no_value).
_QUARANTINE_MARKER: tuple[str, ...] = (
    "value_quarantined", "value_quarantine_reason",
)

# Value-quality flags that WITHHOLD or taint the value (the loader
# quarantines these). If one arrives *un*-quarantined — e.g. a scale
# re-score (correct_scale_errors) that dropped the marker — the sink must
# NOT wipe the quarantine marker: that would let a hard-flagged value
# render un-quarantined (values.hard_flags_are_quarantined). Leave the
# marker decision to the loader/backfill in that case.
_HARD_VALUE_FLAGS: frozenset[str] = frozenset({
    "zero_value", "concession_negative",
    "unverified_single_signal", "implausible_magnitude",
})


def value_clears(p: dict) -> "list[str] | None":
    """Value-quality props to REMOVE from the node for this emit.

    SET n += props never deletes, so any value prop a *later* emit no
    longer stands behind must be cleared explicitly:

    * quarantine  → the withheld monetary fields (per reason);
    * no_awarded_value → the awarded value (a prior, often sign-flipped
      figure the loader has since blanked);
    * a healthy re-score (benign flag, not quarantined) → the stale
      quarantine marker a prior quarantine/backfill event left behind.

    Returns None when the emit carries no value-quality signal at all
    (rollup partial / flag-less legacy event): such an emit is NOT
    authoritative about value state, so it clears nothing.
    """
    if p.get("value_quarantined"):
        reason = p.get("value_quarantine_reason") or ""
        return list(_QUARANTINE_CLEARS.get(reason, _QUARANTINE_CLEARS_DEFAULT))
    flag = p.get("value_quality_flag")
    if flag is None:
        return None
    if flag == "no_awarded_value":
        return list(_NO_AWARDED_VALUE_CLEARS) + list(_QUARANTINE_MARKER)
    if flag in _HARD_VALUE_FLAGS:
        # Hard flag but un-quarantined: don't touch the marker (see
        # _HARD_VALUE_FLAGS).
        return None
    return list(_QUARANTINE_MARKER)


def value_withheld(clears: "list[str] | None") -> bool:
    """True when this emit clears the awarded value itself (quarantine or
    no_awarded_value) — as opposed to only stripping a stale marker."""
    return bool(clears) and "value_eur" in clears


# The bidder count and the flag read from it. A count the loader comes to
# see as filler (EDF's 99) is gone from the record, and must leave the graph.
_REGISTER_TENDERS: tuple[str, ...] = ("tenders_received", "is_single_bidder")

# A register record's value marks. The record is restated whole, so a mark
# it no longer carries is gone (a price corrected from 0, say).
_REGISTER_VALUE_MARKS: tuple[str, ...] = (
    "value_quality_flag", "value_low_confidence", *_QUARANTINE_MARKER)


def register_value_clears(p: dict) -> list[str]:
    """What a register contract's emit removes. A withheld value (the loader
    withholds a negative or zero price, and the award value of a contract
    the register names no winner for) goes with every figure derived from
    it -- current_value and award_value too, which trusted_value_sum and
    the covered contract's register price read -- and any value mark or
    bidder count the record no longer carries goes as well."""
    clear = list(value_clears(p) or [])
    if value_withheld(clear):
        clear += ["current_value", "award_value"]
    if p.get("tenders_received") is None:
        clear += _REGISTER_TENDERS
    return clear + [k for k in _REGISTER_VALUE_MARKS if p.get(k) is None and k not in clear]
