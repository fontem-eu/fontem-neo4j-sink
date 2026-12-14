"""One TED publication number, written with and without leading zeros.

Notices from before eForms carry "047807-2023" (six digits), later ones
"47807-2023", and buyers type either into a back-link. Compared as texts,
7,079 modifications in prod (2026-12-14) named an award the graph held and
were not linked to it: each stood as a contract of its own.

The numbers stay stored as published. These are the Cypher expressions that
compare them.
"""
from __future__ import annotations

#: "NNNNNN-YYYY", the padded form. A number of seven digits is longer and
#: has one form.
_PADDED_LENGTH = 11


def plain(expression: str) -> str:
    """The number without its leading zeros: equal for both forms."""
    return f"ltrim({expression}, '0')"


def forms(expression: str) -> str:
    """Both forms as a list, for an indexed ``IN``; null for null."""
    bare = plain(expression)
    return (f"[{bare}, CASE WHEN size({bare}) < {_PADDED_LENGTH} "
            f"THEN right('000000' + {bare}, {_PADDED_LENGTH}) ELSE {bare} END]")
