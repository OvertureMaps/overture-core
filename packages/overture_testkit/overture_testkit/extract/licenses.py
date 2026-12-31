"""The licensing guard: only openly licensed data leaves an extraction unflagged.

Every extraction records an SPDX licence. Data under a licence outside
``OPEN_LICENSES`` may not be redistributable, so extracting it needs an
explicit acknowledgement, which is recorded in ``litmus.json``. Such a
fixture must stay out of public repositories.

A compound SPDX expression (``ODbL-1.0 AND CDLA-Permissive-2.0``) is open only
when every licence in it is.
"""

from __future__ import annotations

import re

from overture_testkit.errors import ExtractError

OPEN_LICENSES = frozenset(
    {
        "Apache-2.0",
        "CC-BY-4.0",
        "CC-BY-SA-4.0",
        "CC0-1.0",
        "CDLA-Permissive-1.0",
        "CDLA-Permissive-2.0",
        "MIT",
        "ODC-By-1.0",
        "ODbL-1.0",
        "PDDL-1.0",
    }
)
"""SPDX identifiers of open licences whose data may be committed to a public
repository, with the attribution and share-alike terms they carry."""

_OPERATORS = {"AND", "OR", "WITH"}
_TOKEN = re.compile(r"[A-Za-z0-9.+:-]+")


def license_terms(expression: str) -> list[str]:
    """The licence identifiers in an SPDX expression.

    Args:
        expression: An SPDX identifier or expression.

    Returns:
        The identifiers, without operators or parentheses.

    Raises:
        ExtractError: If the expression is empty or has unexpected characters.
    """
    text = expression.strip()
    if not text:
        raise ExtractError("license: is required (an SPDX identifier such as CC0-1.0)")
    stripped = text.replace("(", " ").replace(")", " ")
    tokens = stripped.split()
    if not all(_TOKEN.fullmatch(token) for token in tokens):
        raise ExtractError(
            f"license {expression!r}: is not an SPDX identifier or expression"
        )
    terms = [token for token in tokens if token.upper() not in _OPERATORS]
    if not terms:
        raise ExtractError(f"license {expression!r}: names no licence")
    return terms


def is_open_license(expression: str) -> bool:
    """Whether every licence in an SPDX expression is on the open allowlist.

    Args:
        expression: An SPDX identifier or expression.

    Returns:
        ``True`` when the data may go into a public repository.
    """
    allowed = {name.lower() for name in OPEN_LICENSES}
    return all(term.lower() in allowed for term in license_terms(expression))


def check_license(expression: str, *, acknowledged: bool) -> bool:
    """Apply the licensing guard.

    Args:
        expression: The data's SPDX licence.
        acknowledged: Whether the user acknowledged that the data may not be
            redistributable and must stay out of public repositories.

    Returns:
        ``True`` when the licence is outside the open allowlist (and was
        acknowledged).

    Raises:
        ExtractError: If the licence is invalid, or restricted and not
            acknowledged.
    """
    if is_open_license(expression):
        return False
    if not acknowledged:
        allowed = ", ".join(sorted(OPEN_LICENSES))
        raise ExtractError(
            f"license {expression!r} is not on the open allowlist ({allowed}), so "
            "the data may not be redistributable. Fixtures must not put such data "
            "in a public repository. If this fixture stays private, pass "
            "--accept-restricted-license to record that acknowledgement."
        )
    return True
