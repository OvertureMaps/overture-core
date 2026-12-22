"""Slack Block Kit builders.

Pure dict builders with no Slack client dependency. Each builder clips its
text to the Slack limit for that block, so a long ``dag_id``, a chatty verdict
or a big DAG conf can never get a post rejected (text is truncated, never
dropped). Limits per https://docs.slack.dev/reference/block-kit/blocks.
"""

from __future__ import annotations

from typing import Any

Block = dict[str, Any]

HEADER_MAX_CHARS = 150
SECTION_MAX_CHARS = 3000
FIELD_MAX_CHARS = 2000
FIELDS_PER_SECTION = 10
CONTEXT_MAX_CHARS = 2000
CONTEXT_MAX_ELEMENTS = 10
BUTTON_TEXT_MAX_CHARS = 75
URL_MAX_CHARS = 3000
ACTIONS_MAX_ELEMENTS = 25
TABLE_MAX_ROWS = 100
TABLE_MAX_CHARS = 10_000
# Cells of the "… N more not shown" row, with room for a six-digit count.
_TABLE_OMITTED_CHARS = len("…") + len("999999 more not shown")

COLOR_GREEN = "good"
COLOR_AMBER = "warning"
COLOR_GREY = "#808080"

_ELLIPSIS = " …"


def clip(text: str, limit: int) -> str:
    """``text`` cut to ``limit`` characters (ellipsis included) when longer."""
    if len(text) <= limit:
        return text
    return text[: limit - len(_ELLIPSIS)].rstrip() + _ELLIPSIS


def escape(text: str) -> str:
    """Neutralise Slack's mrkdwn control characters in untrusted text.

    ``&``, ``<`` and ``>`` are how mrkdwn spells entities, links and user
    mentions, so a log line or verdict containing ``<foo>`` or ``&amp;``
    must be escaped before it is embedded (code spans do not protect it).
    Rich-text table cells are plain text and need no escaping.
    """
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def mrkdwn(text: str, limit: int = SECTION_MAX_CHARS) -> dict[str, str]:
    """Build a ``mrkdwn`` text object, clipped to *limit* characters.

    The text is not escaped; pass untrusted text through `escape` first.
    """
    return {"type": "mrkdwn", "text": clip(text, limit)}


def plain_text(text: str, limit: int) -> dict[str, Any]:
    """Build a ``plain_text`` object with emoji enabled, clipped to *limit* characters."""
    return {"type": "plain_text", "text": clip(text, limit), "emoji": True}


def header(text: str) -> Block:
    """Large bold title line; plain text only (no links or code spans)."""
    return {"type": "header", "text": plain_text(text, HEADER_MAX_CHARS)}


def section(text: str, accessory: Block | None = None) -> Block:
    """Build a mrkdwn section block, optionally with an *accessory* element beside it."""
    block: Block = {"type": "section", "text": mrkdwn(text)}
    if accessory:
        block["accessory"] = accessory
    return block


def fields(pairs: list[tuple[str, str]]) -> list[Block]:
    """Two-column grid of ``*label*\\nvalue`` cells, 10 per section block."""
    cells = [mrkdwn(f"*{label}*\n{value}", FIELD_MAX_CHARS) for label, value in pairs]
    return [
        {"type": "section", "fields": cells[i : i + FIELDS_PER_SECTION]}
        for i in range(0, len(cells), FIELDS_PER_SECTION)
    ]


def context(*texts: str) -> Block:
    """Small grey footnote line(s)."""
    return {
        "type": "context",
        "elements": [
            mrkdwn(text, CONTEXT_MAX_CHARS) for text in texts[:CONTEXT_MAX_ELEMENTS]
        ],
    }


def divider() -> Block:
    """Build a horizontal rule that separates blocks."""
    return {"type": "divider"}


def button(text: str, url: str) -> Block:
    """Link button; opens ``url`` without needing app interactivity.

    Raises ``ValueError`` instead of silently clipping an overlong URL:
    a clipped URL can point to a different resource or lose signed query
    parameters.
    """
    if len(url) > URL_MAX_CHARS:
        raise ValueError(
            f"Slack button URL exceeds the {URL_MAX_CHARS}-character limit"
        )
    return {
        "type": "button",
        "text": plain_text(text, BUTTON_TEXT_MAX_CHARS),
        "url": url,
    }


def actions(*buttons: Block) -> Block:
    """Row of buttons. ``action_id`` must be unique within the block."""
    return {
        "type": "actions",
        "elements": [
            {**element, "action_id": f"link_{index}"}
            for index, element in enumerate(buttons[:ACTIONS_MAX_ELEMENTS])
        ],
    }


def code_block(text: str) -> Block:
    """Preformatted block (log excerpts); keeps the whole block under the limit."""
    return section(f"```{clip(text, SECTION_MAX_CHARS - 6)}```")


def attachment(color: str, *blocks: Block) -> dict[str, Any]:
    """``blocks`` beside a colored sidebar, for ``chat_postMessage(attachments=[...])``.

    ``color`` is a hex code or one of Slack's names, e.g. ``COLOR_GREEN``.
    """
    return {"color": color, "blocks": list(blocks)}


def kv_table(items: dict[str, Any]) -> Block:
    """Two-column Parameter / Value table block."""

    def cell(text: str, bold: bool = False) -> Block:
        style: dict[str, Any] = {"style": {"bold": True}} if bold else {}
        return {
            "type": "rich_text",
            "elements": [
                {
                    "type": "rich_text_section",
                    "elements": [{"type": "text", "text": text, **style}],
                }
            ],
        }

    header_row = [cell("Parameter", bold=True), cell("Value", bold=True)]
    pairs = [(str(key), str(value)) for key, value in items.items()]
    if _table_fits(pairs):
        kept, omitted = pairs, 0
    else:
        kept, omitted = _table_head(pairs)
    rows = [header_row]
    rows.extend([cell(key), cell(value)] for key, value in kept)
    if omitted:
        rows.append([cell("…"), cell(f"{omitted} more not shown")])
    return {"type": "table", "rows": rows}


def _table_fits(pairs: list[tuple[str, str]]) -> bool:
    chars = len("ParameterValue") + sum(len(k) + len(v) for k, v in pairs)
    return len(pairs) < TABLE_MAX_ROWS and chars <= TABLE_MAX_CHARS


def _table_head(pairs: list[tuple[str, str]]) -> tuple[list[tuple[str, str]], int]:
    """Leading pairs that leave room for the header and the omitted-rows row."""
    kept: list[tuple[str, str]] = []
    chars = len("ParameterValue") + _TABLE_OMITTED_CHARS
    for key, value in pairs:
        chars += len(key) + len(value)
        if len(kept) + 2 >= TABLE_MAX_ROWS or chars > TABLE_MAX_CHARS:
            break
        kept.append((key, value))
    return kept, len(pairs) - len(kept)


def all_text(blocks: list[Block]) -> list[str]:
    """Every human-visible string in ``blocks`` (plus button URLs); for tests
    and fallback text."""
    out: list[str] = []
    for block in blocks:
        if text := (block.get("text") or {}).get("text"):
            out.append(text)
        for field in block.get("fields") or []:
            out.append(field["text"])
        for element in block.get("elements") or []:
            if element.get("type") == "button":
                out.append(element["text"]["text"])
                out.append(element["url"])
            elif text := element.get("text"):
                out.append(text)
        if accessory := block.get("accessory"):
            if accessory.get("type") == "button":
                out.append(accessory["text"]["text"])
                out.append(accessory["url"])
        for row in block.get("rows") or []:
            for cell in row:
                for rich in cell.get("elements") or []:
                    out.extend(e.get("text", "") for e in rich.get("elements") or [])
    return out
