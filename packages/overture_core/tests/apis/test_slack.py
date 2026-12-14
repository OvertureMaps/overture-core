"""Block Kit builders."""

import pytest

from overture_core.apis import slack as sb


class TestClipping:
    def test_clip_is_identity_when_short(self) -> None:
        assert sb.clip("abc", 10) == "abc"

    def test_escape_neutralises_mrkdwn_control_chars(self) -> None:
        assert sb.escape("a <b> & c") == "a &lt;b&gt; &amp; c"
        assert sb.escape("plain") == "plain"

    def test_clip_keeps_ellipsis_within_limit(self) -> None:
        out = sb.clip("x" * 500, 20)
        assert len(out) == 20
        assert out.endswith(" …")

    def test_header_is_plain_text_clipped_to_150(self) -> None:
        block = sb.header("h" * 400)
        assert block["type"] == "header"
        assert block["text"]["type"] == "plain_text"
        assert block["text"]["emoji"] is True
        assert len(block["text"]["text"]) == sb.HEADER_MAX_CHARS

    def test_section_clipped_to_3000(self) -> None:
        assert len(sb.section("s" * 5000)["text"]["text"]) == sb.SECTION_MAX_CHARS

    def test_code_block_including_fence_fits_section_limit(self) -> None:
        text = sb.code_block("l" * 10_000)["text"]["text"]
        assert text.startswith("```") and text.endswith("```")
        assert len(text) <= sb.SECTION_MAX_CHARS

    def test_button_text_clipped_but_url_preserved(self) -> None:
        block = sb.button("b" * 100, "https://x/" + "u" * 100)
        assert len(block["text"]["text"]) == sb.BUTTON_TEXT_MAX_CHARS
        assert block["url"] == "https://x/" + "u" * 100

    def test_overlong_button_url_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="Slack button URL exceeds"):
            sb.button("Open", "https://x/" + "u" * sb.URL_MAX_CHARS)

    def test_button_url_at_limit_is_preserved(self) -> None:
        url = "u" * sb.URL_MAX_CHARS
        assert sb.button("Open", url)["url"] == url

    def test_context_clips_each_element_and_element_count(self) -> None:
        block = sb.context(*["c" * 3000] * 15)
        assert len(block["elements"]) == sb.CONTEXT_MAX_ELEMENTS
        assert all(len(e["text"]) == sb.CONTEXT_MAX_CHARS for e in block["elements"])


class TestLayout:
    def test_fields_chunks_ten_per_section(self) -> None:
        blocks = sb.fields([(f"k{i}", f"v{i}") for i in range(23)])
        assert [len(b["fields"]) for b in blocks] == [10, 10, 3]
        assert blocks[0]["fields"][0] == {"type": "mrkdwn", "text": "*k0*\nv0"}

    def test_fields_empty(self) -> None:
        assert sb.fields([]) == []

    def test_section_accessory(self) -> None:
        block = sb.section("t", accessory=sb.button("Open", "https://x"))
        assert block["accessory"]["type"] == "button"
        assert "accessory" not in sb.section("t")

    def test_actions_assigns_unique_action_ids(self) -> None:
        block = sb.actions(sb.button("a", "https://a"), sb.button("b", "https://b"))
        assert [e["action_id"] for e in block["elements"]] == ["link_0", "link_1"]

    def test_actions_caps_element_count(self) -> None:
        buttons = [sb.button(str(i), "https://x") for i in range(40)]
        assert len(sb.actions(*buttons)["elements"]) == sb.ACTIONS_MAX_ELEMENTS

    def test_attachment_wraps_blocks_with_sidebar_color(self) -> None:
        assert sb.attachment(sb.COLOR_AMBER, sb.section("a"), sb.divider()) == {
            "color": "warning",
            "blocks": [sb.section("a"), sb.divider()],
        }

    def test_kv_table_has_bold_header_row(self) -> None:
        table = sb.kv_table({"region": "us", "dry_run": False})
        assert table["type"] == "table"
        header, *rows = table["rows"]
        assert header[0]["elements"][0]["elements"][0] == {
            "type": "text",
            "text": "Parameter",
            "style": {"bold": True},
        }
        assert [[c["elements"][0]["elements"][0]["text"] for c in r] for r in rows] == [
            ["region", "us"],
            ["dry_run", "False"],
        ]

    def test_kv_table_caps_rows_and_notes_the_rest(self) -> None:
        table = sb.kv_table({f"k{i}": "v" for i in range(150)})
        rows = table["rows"]
        assert len(rows) == sb.TABLE_MAX_ROWS
        last = [c["elements"][0]["elements"][0]["text"] for c in rows[-1]]
        assert last == ["…", "52 more not shown"]

    def test_kv_table_keeps_exactly_the_max_rows(self) -> None:
        table = sb.kv_table({f"k{i}": "v" for i in range(sb.TABLE_MAX_ROWS - 1)})
        assert len(table["rows"]) == sb.TABLE_MAX_ROWS
        assert "more not shown" not in "".join(sb.all_text([table]))

    def test_kv_table_caps_total_characters(self) -> None:
        table = sb.kv_table({f"k{i}": "x" * 1000 for i in range(20)})
        assert sum(len(text) for text in sb.all_text([table])) <= sb.TABLE_MAX_CHARS
        assert "more not shown" in "".join(sb.all_text([table]))


class TestAllText:
    def test_flattens_every_block_kind(self) -> None:
        blocks = [
            sb.header("H"),
            *sb.fields([("L", "V")]),
            sb.section("S", accessory=sb.button("Acc", "https://acc")),
            sb.context("C1", "C2"),
            sb.actions(sb.button("Btn", "https://btn")),
            sb.kv_table({"k": "v"}),
            sb.divider(),
        ]
        assert sb.all_text(blocks) == [
            "H",
            "*L*\nV",
            "S",
            "Acc",
            "https://acc",
            "C1",
            "C2",
            "Btn",
            "https://btn",
            "Parameter",
            "Value",
            "k",
            "v",
        ]
