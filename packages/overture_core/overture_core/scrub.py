"""Secret redaction for text and run configuration that gets republished.

Task logs, job output, run configuration, and agent prose can end up in chat,
issue trackers, or stored JSON. Scrub them at collection and again at the
posting boundary. Scrubbing is idempotent.
"""

from __future__ import annotations

import re

REDACTED = "[REDACTED]"

_SECRET_KEY = (
    r"(?:aws_secret_access_key|secret_?access_?key|aws_session_token|"
    r"passw(?:or)?d|secret(?:_key)?|token|api_?key|private_key|credentials?)"
)

# A quoted string runs to its closing quote, or to end of input when it is
# unterminated (a truncated log). A trailing lone backslash is part of it.
_QUOTED = r"(?:\"(?:\\[\s\S]?|[^\"\\])*(?:\"|\Z)|'(?:\\[\s\S]?|[^'\\])*(?:'|\Z))"

# A value is a quoted string (backslash escapes allowed), a flat array of
# scalars, or an unquoted word. An unquoted value can't start with `{` or `[`,
# so a nested object or array of objects is left for its own keys to match.
_KV_VALUE = (
    rf"(?:{_QUOTED}|\[(?:{_QUOTED}|[^\[\]{{}}\"'])*\]|[^\s{{\[,}}\]][^\s,}}\]]*)"
)

# Order matters: PEM and bearer blocks run before key/value, which would
# otherwise consume their markers.
_SECRET_PATTERNS = [
    # PEM private keys. An unterminated block (tail cut mid-key) redacts to
    # the end of the text.
    re.compile(
        r"-----BEGIN[^\n]*PRIVATE KEY-----[\s\S]*?(?:-----END[^\n]*PRIVATE KEY-----|\Z)"
    ),
    re.compile(r"(?i)bearer[ \t]+[a-zA-Z0-9\-._~+/]+=*"),  # Authorization bearer tokens
    re.compile(
        r"(?:AKIA|ASIA)[0-9A-Z]{16}"
    ),  # AWS access key ID (long-lived or temporary)
    re.compile(r"ghp_[a-zA-Z0-9]{36}"),  # GitHub PATs
    re.compile(r"ghs_[a-zA-Z0-9]{36}"),  # GitHub App tokens
    re.compile(r"github_pat_[a-zA-Z0-9_]{22,}"),  # GitHub fine-grained PATs
    # user:password in a URL, e.g. https://aws:<token>@host/...
    re.compile(r"(?<=://)[^\s/@:]+:[^\s/@]+(?=@)"),
    # key=value / key: value, including JSON-style quoted keys and values:
    # password=hunter2, "token": "abc", 'api_key': 'x'
    re.compile(rf"(?i)[\"']?{_SECRET_KEY}[\"']?[ \t]*[=:][ \t]*{_KV_VALUE}"),
]

# Configuration keys whose value is a secret whatever it looks like.
_SECRET_KEY_NAME_RE = re.compile(rf"(?i){_SECRET_KEY}")


def scrub_logs(text: str | None) -> str | None:
    """Remove tokens, secrets, and obvious PII from log text."""
    if not text:
        return text
    result = text
    for pattern in _SECRET_PATTERNS:
        result = pattern.sub(REDACTED, result)
    return result


def scrub_lines(lines: list[str]) -> list[str]:
    """Scrub log lines as one text so multi-line secrets (PEM blocks) are caught."""
    if not lines:
        return lines
    scrubbed = scrub_logs("\n".join(lines))
    if scrubbed is None:
        return []
    return scrubbed.split("\n")


def scrub_config(value: object) -> object:
    """Recursively redact a run configuration or params structure.

    Values under secret-looking keys (``db_password``, ``api_token``) are
    replaced whole. Every other string is run through `scrub_logs`.
    """
    if isinstance(value, dict):
        return {
            str(key): REDACTED
            if _SECRET_KEY_NAME_RE.search(str(key))
            else scrub_config(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [scrub_config(item) for item in value]
    if isinstance(value, str):
        return scrub_logs(value)
    return value
