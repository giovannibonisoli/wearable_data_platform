"""
Italian fiscal code (codice fiscale) helpers.

The same normalization is applied when an admin adds a user and when the
value arrives from the IdP, so that the two always compare equal.
"""

import re
from typing import Optional

# SPID sends the fiscal code as "TINIT-<code>".
_SPID_PREFIX = "TINIT-"

# 16 characters; digit positions may hold the omocodia letters LMNPQRSTUV.
_PATTERN = re.compile(
    r"^[A-Z]{6}[0-9LMNPQRSTUV]{2}[A-Z][0-9LMNPQRSTUV]{2}[A-Z][0-9LMNPQRSTUV]{3}[A-Z]$"
)

_ODD_VALUES = {
    **dict(zip("0123456789", [1, 0, 5, 7, 9, 13, 15, 17, 19, 21])),
    **dict(zip("ABCDEFGHIJKLMNOPQRSTUVWXYZ",
               [1, 0, 5, 7, 9, 13, 15, 17, 19, 21, 2, 4, 18, 20, 11, 3, 6, 8, 12, 14,
                16, 10, 22, 25, 24, 23])),
}
_EVEN_VALUES = {
    **{str(i): i for i in range(10)},
    **{chr(ord("A") + i): i for i in range(26)},
}


def normalize_fiscal_code(value: Optional[str]) -> Optional[str]:
    """Uppercase, drop whitespace and the SPID "TINIT-" prefix. None if empty."""
    if not value:
        return None
    code = "".join(value.split()).upper()
    if code.startswith(_SPID_PREFIX):
        code = code[len(_SPID_PREFIX):]
    return code or None


def is_valid_fiscal_code(code: Optional[str]) -> bool:
    """Check format and control character of an already normalized code."""
    if not code or not _PATTERN.match(code):
        return False
    total = 0
    for i, ch in enumerate[str](code[:15]):
        # Positions are 1-based in the specification: index 0 is "odd".
        total += _ODD_VALUES[ch] if i % 2 == 0 else _EVEN_VALUES[ch]
    return chr(ord("A") + total % 26) == code[15]


def mask_fiscal_code(code: Optional[str]) -> str:
    """Show only the first 6 and the last character, for lists in the UI."""
    if not code:
        return "—"
    if len(code) < 8:
        return "*" * len(code)
    return code[:6] + "*" * (len(code) - 7) + code[-1]
