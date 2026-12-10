"""Secret redaction for text and run configuration that gets republished.

Task logs, job output, run configuration, and agent prose can end up in chat,
issue trackers, or stored JSON. Scrub them at collection and again at the
posting boundary. Scrubbing is idempotent.

This is best-effort pattern matching. It catches known token formats and
common key names, and misses anything else. Don't use it as the primary
defense for public output: keep secrets out of logs and posts at the source.
"""

from __future__ import annotations

import re

REDACTED = "[REDACTED]"

_SECRET_KEY = (
    r"(?:authorization|(?:aws[-_]?)?secret[-_]?access[-_]?key|"
    r"aws[-_]?session[-_]?token|passw(?:or)?d|secret[-_]?key|secret|token|"
    r"api[-_]?key|private[-_]?key|credentials?)"
)

# A quoted string runs to its closing quote, or to end of input when it is
# unterminated (a truncated log). Each character is matched by exactly one
# alternative, so the match is linear. A lone backslash at end of input is
# part of the string.
_QUOTED = r"(?:\"(?:\\[\s\S]|[^\"\\])*(?:\"|\\?\Z)|'(?:\\[\s\S]|[^'\\])*(?:'|\\?\Z))"

# A scalar value: a quoted string, a Basic or Bearer credential, or an unquoted
# word. Objects and arrays are handled by `_redact_containers`.
_KV_VALUE = (
    rf"(?:{_QUOTED}|(?i:basic|bearer)[ \t]+[^\s,}}\]\"']+|[^\s{{\[,}}\]][^\s,}}\]]*)"
)

# Bare `Bearer <token>` anywhere in text (#214): a token need not follow a
# key (`Authorization:`) to leak — e.g. `ERROR: Bearer eyJ… rejected`. The
# old tf-data-platform copy redacted both forms. Scheme word is kept so the
# log line stays readable; only the credential is replaced. The follower
# must look token-shaped (length + digit/separator/JWT dots) so prose like
# "the bearer of results is fine" passes through untouched.
_BARE_BEARER_RE = re.compile(r"(?i)\b(Bearer[ \t]+)([A-Za-z0-9\-._~+/]{8,}={0,2})")


def _looks_like_token(candidate: str) -> bool:
    return any(ch.isdigit() for ch in candidate) or any(
        ch in ".-_+/=" for ch in candidate
    )

# Order matters: PEM and bearer blocks run before key/value, which would
# otherwise consume their markers.
_SECRET_PATTERNS = [
    # PEM private keys. An unterminated block (tail cut mid-key) redacts to
    # the end of the text.
    re.compile(
        r"-----BEGIN[^\n]*PRIVATE KEY-----[\s\S]*?(?:-----END[^\n]*PRIVATE KEY-----|\Z)"
    ),
    re.compile(
        r"(?:AKIA|ASIA)[0-9A-Z]{16}"
    ),  # AWS access key ID (long-lived or temporary)
    re.compile(
        r"gh[pousr]_[a-zA-Z0-9]{36,}"
    ),  # GitHub PATs, OAuth, app and refresh tokens
    re.compile(r"github_pat_[a-zA-Z0-9_]{22,}"),  # GitHub fine-grained PATs
    # user:password in a URL, e.g. https://aws:<token>@host/...
    re.compile(r"(?<=://)[^\s/@:]+:[^\s/@]+(?=@)"),
]

# A secret key whose value is an object or array. The bracket after the
# separator is found in Python so the whole container is redacted at any depth.
_SECRET_CONTAINER_RE = re.compile(
    rf"(?i)[\"']?{_SECRET_KEY}[\"']?[ \t]*[=:][ \t]*(?=[\[{{])"
)

# key=value / key: value, including JSON-style quoted keys and values:
# password=hunter2, "token": "abc", 'api_key': 'x'
_SECRET_KV_RE = re.compile(rf"(?i)[\"']?{_SECRET_KEY}[\"']?[ \t]*[=:][ \t]*{_KV_VALUE}")

# Configuration keys whose value is a secret whatever it looks like.
_SECRET_KEY_NAME_RE = re.compile(rf"(?i){_SECRET_KEY}")


def _container_end(text: str, start: int) -> int:
    """Return the index just past the object or array opening at *start*.

    Quoted strings are skipped, so brackets inside them don't count. An
    unclosed container runs to end of input.
    """
    depth = 0
    quote: str | None = None
    i = start
    while i < len(text):
        char = text[i]
        if quote is not None:
            if char == "\\":
                i += 2
                continue
            if char == quote:
                quote = None
        elif char in "\"'":
            quote = char
        elif char in "[{":
            depth += 1
        elif char in "]}":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return len(text)


def _redact_containers(text: str) -> str:
    """Redact the object or array under each secret key, keeping the key."""
    parts: list[str] = []
    pos = 0
    for match in _SECRET_CONTAINER_RE.finditer(text):
        if match.start() < pos:
            continue
        end = _container_end(text, match.end())
        parts.append(text[pos : match.end()])
        parts.append(REDACTED)
        pos = end
    parts.append(text[pos:])
    return "".join(parts)


def scrub_logs(text: str | None) -> str | None:
    """Remove tokens, secrets, and obvious PII from log text."""
    if not text:
        return text
    result = text
    for pattern in _SECRET_PATTERNS:
        result = pattern.sub(REDACTED, result)
    result = _BARE_BEARER_RE.sub(
        lambda m: f"{m.group(1)}{REDACTED}" if _looks_like_token(m.group(2)) else m.group(0),
        result,
    )
    result = _redact_containers(result)
    return _SECRET_KV_RE.sub(REDACTED, result)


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
