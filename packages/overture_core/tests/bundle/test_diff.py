"""Tests for overture_core.bundle.diff."""

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

from overture_core.apis import slack as sb
from overture_core.bundle.base import Bundle
from overture_core.bundle.diff import (
    MAX_SLACK_FINDINGS,
    SLACK_NOTE_MAX_CHARS,
    SLACK_SECTION_LIMIT,
    VERDICT_SEVERITIES,
    BundleDiff,
    slack_section_blocks,
)

NO_BASELINE = {"data_uri": None, "baseline_kind": None}


def _resolve(
    prev: str | None = "s3://prod/theme_stage/theme=buildings/run=A",
    **overrides: Any,
) -> BundleDiff:
    kwargs: dict[str, Any] = {
        "new_bundle_uri": "s3://prod/theme_stage/theme=buildings/run=B/",
        "prev_bundle_uri": prev,
        "reports_root_uri": "s3://scratch/bundle_diffs",
        "fallback_output_key": "20260827T000000",
        "source_dag_id": "some_dag",
    }
    kwargs.update(overrides)
    return BundleDiff.resolve(**kwargs)


def test_verdict_severities_are_ordered_low_to_high() -> None:
    assert VERDICT_SEVERITIES == ("ok", "notable", "critical")


class TestResolve:
    def test_manual_baseline(self) -> None:
        diff = _resolve()
        assert diff.baseline_kind == "manual"
        assert diff.prev_base_uri == "s3://prod/theme_stage/theme=buildings/run=A"
        assert diff.new_base_uri == "s3://prod/theme_stage/theme=buildings/run=B"

    def test_output_keyed_by_version_partitions(self) -> None:
        diff = _resolve()
        assert (
            diff.lineage_uri == "s3://scratch/bundle_diffs/theme_stage/theme=buildings"
        )
        assert diff.output_uri == f"{diff.lineage_uri}/run=B"

    def test_bucket_root_preserves_empty_root_segment_by_default(self) -> None:
        diff = _resolve(new_bundle_uri="s3://prod/theme=places/run=B")
        assert diff.lineage_uri == "s3://scratch/bundle_diffs//theme=places"

    def test_bucket_root_omits_empty_segment_with_bucket_opt_in(self) -> None:
        diff = _resolve(
            new_bundle_uri="s3://prod/theme=places/run=B",
            include_source_bucket=True,
        )
        assert diff.lineage_uri == (
            "s3://scratch/bundle_diffs/bucket=prod/theme=places"
        )

    def test_source_bucket_can_be_added_to_lineage(self) -> None:
        diff = _resolve(include_source_bucket=True)
        assert (
            diff.lineage_uri
            == "s3://scratch/bundle_diffs/theme_stage/bucket=prod/theme=buildings"
        )

    def test_purpose_and_model_split_lineage_identity(self) -> None:
        scratch_a = _resolve(
            new_bundle_uri="s3://prod/scratch/purpose=a/run=A",
            prev_bundle_uri="s3://prod/scratch/purpose=a/run=old",
        )
        scratch_b = _resolve(
            new_bundle_uri="s3://prod/scratch/purpose=b/run=A",
            prev_bundle_uri="s3://prod/scratch/purpose=b/run=old",
        )
        model_a = _resolve(
            new_bundle_uri="s3://prod/models/model=a/run=A",
            prev_bundle_uri="s3://prod/models/model=a/run=old",
        )
        model_b = _resolve(
            new_bundle_uri="s3://prod/models/model=b/run=A",
            prev_bundle_uri="s3://prod/models/model=b/run=old",
        )
        assert scratch_a.lineage_uri != scratch_b.lineage_uri
        assert model_a.lineage_uri != model_b.lineage_uri
        assert "purpose=a" in scratch_a.lineage_uri
        assert "purpose=b" in scratch_b.lineage_uri
        assert "model=a" in model_a.lineage_uri
        assert "model=b" in model_b.lineage_uri

    def test_source_buckets_do_not_share_lineage(self) -> None:
        prod = _resolve(
            new_bundle_uri="s3://prod/theme_stage/theme=buildings/run=B",
            prev_bundle_uri="s3://prod/theme_stage/theme=buildings/run=A",
            include_source_bucket=True,
        )
        dev = _resolve(
            new_bundle_uri="s3://dev/theme_stage/theme=buildings/run=B",
            prev_bundle_uri="s3://dev/theme_stage/theme=buildings/run=A",
            include_source_bucket=True,
        )
        assert prod.lineage_uri != dev.lineage_uri
        assert "bucket=prod" in prod.lineage_uri
        assert "bucket=dev" in dev.lineage_uri

    def test_literal_query_and_fragment_characters_remain_in_lineage(self) -> None:
        diff = _resolve(
            new_bundle_uri="s3://prod/theme_stage/theme=a?b/run=c#d",
            prev_bundle_uri="s3://prod/theme_stage/theme=a?b/run=c#a",
        )
        assert "theme=a?b" in diff.lineage_uri
        assert diff.output_uri.endswith("/run=c#d")

    def test_partitionless_uri_falls_back_to_run_ts(self) -> None:
        diff = _resolve(new_bundle_uri="s3://prod/some/prefix")
        assert diff.output_uri.endswith("/20260827T000000")

    def test_auto_baseline_resolves_previous_partition(self) -> None:
        with patch.object(
            Bundle,
            "find_previous_partition",
            return_value={
                "data_uri": "s3://prod/theme_stage/theme=buildings/run=A/data",
                "baseline_kind": "previous",
            },
        ):
            diff = _resolve(prev="auto")
        assert diff.prev_base_uri == "s3://prod/theme_stage/theme=buildings/run=A"
        assert diff.baseline_kind == "previous"

    def test_auto_baseline_none_found(self) -> None:
        with patch.object(Bundle, "find_previous_partition", return_value=NO_BASELINE):
            diff = _resolve(prev=None)
        assert diff.prev_base_uri is None
        assert diff.baseline_kind == "none"

    @pytest.mark.parametrize(
        ("new_uri", "baseline_uri"),
        [
            (
                "s3://prod/scratch/purpose=a/run=B",
                "s3://prod/scratch/purpose=a/run=A",
            ),
            (
                "s3://prod/model_cache/models/model=a/run=B",
                "s3://prod/model_cache/models/model=a/run=A",
            ),
        ],
    )
    def test_identity_auto_baseline_searches_only_run(
        self, new_uri: str, baseline_uri: str
    ) -> None:
        with patch.object(
            Bundle,
            "find_previous_partition",
            return_value={
                "data_uri": f"{baseline_uri}/data",
                "baseline_kind": "previous",
            },
        ) as find_previous:
            diff = _resolve(new_bundle_uri=new_uri, prev="auto")
        find_previous.assert_called_once_with(partition_key="run")
        assert diff.prev_base_uri == baseline_uri
        assert diff.baseline_kind == "previous"

    @pytest.mark.parametrize(
        "new_uri",
        [
            "s3://prod/scratch/purpose=a/run=B",
            "s3://prod/model_cache/models/model=a/run=B",
        ],
    )
    def test_identity_auto_baseline_none_for_first_run(self, new_uri: str) -> None:
        with patch.object(
            Bundle,
            "find_previous_partition",
            return_value=NO_BASELINE,
        ) as find_previous:
            diff = _resolve(new_bundle_uri=new_uri, prev="auto")
        find_previous.assert_called_once_with(partition_key="run")
        assert diff.prev_base_uri is None
        assert diff.baseline_kind == "none"

    def test_rejects_non_s3_uri(self) -> None:
        with pytest.raises(ValueError, match="must be an s3:// URI"):
            _resolve(new_bundle_uri="/local/path")

    def test_rejects_non_s3_manual_baseline(self) -> None:
        with pytest.raises(ValueError, match="prev_bundle_uri must be an s3://"):
            _resolve(prev="/local/baseline")

    def test_rejects_non_s3_reports_root(self) -> None:
        with pytest.raises(ValueError, match="reports_root_uri must be an s3://"):
            _resolve(reports_root_uri="scratch/bundle_diffs")


class TestRoundTrip:
    def test_dict_round_trip(self) -> None:
        diff = _resolve()
        assert BundleDiff.from_dict(diff.to_dict()) == diff

    def test_from_dict_ignores_unknown_keys(self) -> None:
        resolved = _resolve().to_dict() | {"legacy_key": "x"}
        assert BundleDiff.from_dict(resolved).new_base_uri.startswith("s3://")

    def test_from_dict_preserves_old_resolved_report_paths(self) -> None:
        old = {
            "new_base_uri": "s3://prod/theme_stage/theme=buildings/run=B",
            "prev_base_uri": "s3://prod/theme_stage/theme=buildings/run=A",
            "baseline_kind": "manual",
            "lineage_uri": "s3://scratch/bundle_diffs/theme_stage/theme=buildings",
            "output_uri": (
                "s3://scratch/bundle_diffs/theme_stage/theme=buildings/run=B"
            ),
            "source_dag_id": "some_dag",
        }
        diff = BundleDiff.from_dict(old)
        assert diff.lineage_uri == old["lineage_uri"]
        assert diff.output_uri == old["output_uri"]

    def test_agent_command(self) -> None:
        cmd = _resolve().agent_command()
        assert cmd[0] == "bundle-diff"
        assert cmd[cmd.index("--new-uri") + 1].endswith("run=B")
        assert cmd[cmd.index("--baseline-kind") + 1] == "manual"
        assert cmd[cmd.index("--source-dag") + 1] == "some_dag"

    def test_agent_command_empty_prev(self) -> None:
        with patch.object(Bundle, "find_previous_partition", return_value=NO_BASELINE):
            cmd = _resolve(prev="auto").agent_command()
        assert cmd[cmd.index("--prev-uri") + 1] == ""


def _s3_returning(payload: bytes) -> MagicMock:
    client = MagicMock()
    client.get_object.return_value = {"Body": MagicMock(read=lambda: payload)}
    return client


class TestLoadVerdict:
    def _load(self, verdict: Any) -> dict[str, Any]:
        with patch(
            "boto3.client", return_value=_s3_returning(json.dumps(verdict).encode())
        ):
            return _resolve().load_verdict()

    def test_valid_verdict(self) -> None:
        verdict = {
            "severity": "ok",
            "summary": "no changes",
            "findings": [],
            "stats": {"total_count": 5},
        }
        assert self._load(verdict) == verdict

    def test_invalid_severity(self) -> None:
        with pytest.raises(ValueError, match="invalid severity"):
            self._load({"severity": "meh", "summary": "x", "findings": []})

    def test_missing_verdict_file(self) -> None:
        client = MagicMock()
        client.get_object.side_effect = ClientError(
            {"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject"
        )
        with patch("boto3.client", return_value=client):
            with pytest.raises(FileNotFoundError, match="verdict.json not found"):
                _resolve().load_verdict()

    def test_missing_summary(self) -> None:
        with pytest.raises(ValueError, match="missing 'summary'"):
            self._load({"severity": "ok", "findings": []})

    def test_summary_must_be_a_string(self) -> None:
        with pytest.raises(ValueError, match="missing 'summary'"):
            self._load({"severity": "ok", "summary": ["x"], "findings": []})

    def test_verdict_must_be_an_object(self) -> None:
        with pytest.raises(ValueError, match="must be a JSON object"):
            self._load([])

    def test_findings_must_be_list(self) -> None:
        with pytest.raises(ValueError, match="'findings' must be objects"):
            self._load({"severity": "ok", "summary": "x", "findings": "oops"})

    def test_findings_must_have_valid_severity(self) -> None:
        with pytest.raises(ValueError, match="'findings' must be objects"):
            self._load(
                {
                    "severity": "ok",
                    "summary": "x",
                    "findings": [{"check": "c", "severity": "meh"}],
                }
            )

    def test_verdict_severity_must_cover_findings(self) -> None:
        with pytest.raises(ValueError, match="lower than a finding severity"):
            self._load(
                {
                    "severity": "ok",
                    "summary": "x",
                    "findings": [{"check": "c", "severity": "critical"}],
                    "stats": {"total_count": 1},
                }
            )

    def test_stats_must_have_integer_total_count(self) -> None:
        with pytest.raises(ValueError, match="'stats' must be an object"):
            self._load(
                {
                    "severity": "ok",
                    "summary": "x",
                    "findings": [],
                    "stats": {"total_count": "5"},
                }
            )


class TestPublishReportToBundle:
    def test_copies_report_next_to_success_marker(self) -> None:
        client = MagicMock()
        with patch("boto3.client", return_value=client):
            dst = _resolve().publish_report_to_bundle()

        assert dst == (
            "s3://prod/theme_stage/theme=buildings/run=B/bundle_diff_report.md"
        )
        kwargs = client.copy_object.call_args.kwargs
        assert kwargs["CopySource"] == {
            "Bucket": "scratch",
            "Key": "bundle_diffs/theme_stage/theme=buildings/run=B/report.md",
        }
        assert kwargs["Bucket"] == "prod"
        assert (
            kwargs["Key"] == "theme_stage/theme=buildings/run=B/bundle_diff_report.md"
        )

    def test_access_denied_skips(self) -> None:
        client = MagicMock()
        client.copy_object.side_effect = ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "no"}}, "CopyObject"
        )
        with patch("boto3.client", return_value=client):
            assert _resolve().publish_report_to_bundle() is None

    def test_other_client_errors_raise(self) -> None:
        client = MagicMock()
        client.copy_object.side_effect = ClientError(
            {"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "CopyObject"
        )
        with patch("boto3.client", return_value=client):
            with pytest.raises(ClientError, match="NoSuchKey"):
                _resolve().publish_report_to_bundle()


class TestReportReplyFile:
    VERDICT = {"severity": "notable"}

    def test_returns_report_for_thread_upload(self) -> None:
        with patch("boto3.client", return_value=_s3_returning(b"# Report")):
            reply = _resolve().report_reply_file(self.VERDICT)
        assert reply == {
            "filename": "report.md",
            "content": "# Report",
            "title": "Bundle diff report — NOTABLE",
        }

    def test_missing_report_returns_none(self) -> None:
        client = MagicMock()
        client.get_object.side_effect = ClientError(
            {"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject"
        )
        with patch("boto3.client", return_value=client):
            assert _resolve().report_reply_file(self.VERDICT) is None

    def test_fetch_failure_returns_none(self) -> None:
        client = MagicMock()
        client.get_object.side_effect = RuntimeError("boom")
        with patch("boto3.client", return_value=client):
            assert _resolve().report_reply_file(self.VERDICT) is None


def _blocks_of(blocks: list[sb.Block], block_type: str) -> list[sb.Block]:
    return [block for block in blocks if block["type"] == block_type]


def _notes(blocks: list[sb.Block]) -> list[str]:
    """Bullet lines of the "Summary notes" sections (possibly split)."""
    lines: list[str] = []
    for block in blocks:
        if block["type"] != "section":
            if lines:
                break
            continue
        text = str(block["text"]["text"])
        if text.startswith("*Summary notes*"):
            lines = text.split("\n")[1:]
        elif lines:
            lines.extend(text.split("\n"))
    if not lines:
        raise AssertionError("no Summary notes section")
    return lines


class TestSlackBlocks:
    VERDICT: dict[str, Any] = {
        "severity": "notable",
        "summary": "counts shifted",
        "findings": [
            {
                "check": "counts.buildings",
                "headline": "buildings/building net count -1%",
                "detail": "down 1%, fully attributed to ML sources",
                "severity": "notable",
            },
            {"check": "counts.places", "detail": "flat", "severity": "info"},
        ],
        "run_meta": {"cost_usd": 1.32, "num_turns": 34, "duration_ms": 360000},
    }

    def test_header_and_partitions(self) -> None:
        blocks = _resolve().slack_blocks(self.VERDICT, watchers_user_group=None)
        assert blocks[0] == sb.header("🟡 Theme_stage bundle diff: NOTABLE")
        assert blocks[1]["text"]["text"] == "*Theme:* buildings\n*Run:* B"

    def test_notes_use_headline_only(self) -> None:
        notes = _notes(_resolve().slack_blocks(self.VERDICT, watchers_user_group=None))
        assert notes == ["• buildings/building net count -1%"]
        text = "\n".join(
            sb.all_text(_resolve().slack_blocks(self.VERDICT, watchers_user_group=None))
        )
        assert "counts shifted" not in text
        assert "attributed" not in text
        assert "counts.places" not in text

    def test_notes_fall_back_to_clipped_detail(self) -> None:
        finding = {"check": "c", "detail": "x" * 500, "severity": "notable"}
        notes = _notes(
            _resolve().slack_blocks(
                self.VERDICT | {"findings": [finding]}, watchers_user_group=None
            )
        )
        assert len(notes) == 1
        assert len(notes[0]) == len("• ") + SLACK_NOTE_MAX_CHARS
        assert notes[0].endswith("…")

    def test_notes_escape_mrkdwn(self) -> None:
        finding = {"headline": "a < b & <!channel>", "severity": "notable"}
        notes = _notes(
            _resolve().slack_blocks(
                self.VERDICT | {"findings": [finding]}, watchers_user_group=None
            )
        )
        assert notes == ["• a &lt; b &amp; &lt;!channel&gt;"]

    def test_non_string_headline_falls_back_to_detail(self) -> None:
        finding = {
            "headline": ["Count dropped 50%"],
            "detail": "count dropped",
            "severity": "notable",
        }
        notes = _notes(
            _resolve().slack_blocks(
                self.VERDICT | {"findings": [finding]}, watchers_user_group=None
            )
        )
        assert notes == ["• count dropped"]

    def test_textless_findings_fall_back_to_summary(self) -> None:
        finding = {"check": "c", "headline": "  ", "severity": "critical"}
        verdict = self.VERDICT | {"severity": "critical", "findings": [finding]}
        assert _notes(_resolve().slack_blocks(verdict, watchers_user_group=None)) == [
            "counts shifted"
        ]

    def test_partition_values_are_escaped(self) -> None:
        diff = _resolve(new_bundle_uri="s3://prod/theme_stage/theme=<!channel>/run=B")
        meta = diff.slack_blocks(self.VERDICT, watchers_user_group=None)[1]["text"][
            "text"
        ]
        assert meta == "*Theme:* &lt;!channel&gt;\n*Run:* B"

    def test_escaped_notes_split_across_sections(self) -> None:
        headline = "<" * SLACK_NOTE_MAX_CHARS
        findings = [
            {"check": f"c{i}", "headline": headline, "severity": "notable"}
            for i in range(MAX_SLACK_FINDINGS)
        ]
        blocks = _resolve().slack_blocks(
            self.VERDICT | {"findings": findings}, watchers_user_group=None
        )
        assert all(
            len(block["text"]["text"]) <= SLACK_SECTION_LIMIT
            for block in _blocks_of(blocks, "section")
        )
        expected = "• " + "&lt;" * SLACK_NOTE_MAX_CHARS
        assert _notes(blocks) == [expected] * MAX_SLACK_FINDINGS

    def test_summary_fallback_when_no_notable_findings(self) -> None:
        verdict = self.VERDICT | {"severity": "ok", "findings": []}
        assert _notes(_resolve().slack_blocks(verdict, watchers_user_group=None)) == [
            "counts shifted"
        ]

    def test_link_buttons(self) -> None:
        (actions,) = _blocks_of(
            _resolve().slack_blocks(self.VERDICT, watchers_user_group=None), "actions"
        )
        labels = [button["text"]["text"] for button in actions["elements"]]
        assert labels == ["View Bundle", "View Baseline (manual)", "View Report"]
        urls = [button["url"] for button in actions["elements"]]
        assert all(url.startswith("https://") for url in urls)
        assert "run%3DB" in urls[0] and "run%3DA" in urls[1]
        assert "/s3/object/" in urls[2] and urls[2].endswith("report.md")

    def test_overlong_literal_key_skips_all_unusable_buttons(self) -> None:
        long_theme = "x" * 3000 + "?literal"
        diff = _resolve(
            new_bundle_uri=f"s3://prod/theme_stage/theme={long_theme}/run=B",
            prev_bundle_uri="s3://prod/theme_stage/theme=short/run=A",
        )
        with patch(
            "overture_core.cloud.aws.core.get_region",
            return_value="us-west-2",
        ):
            blocks = diff.slack_blocks(
                self.VERDICT,
                watchers_user_group=None,
            )
        actions = _blocks_of(blocks, "actions")
        assert len(actions) == 1
        assert [button["text"]["text"] for button in actions[0]["elements"]] == [
            "View Baseline (manual)"
        ]

    def test_overlong_key_with_no_baseline_omits_actions_block(self) -> None:
        long_theme = "x" * 3000 + "?literal"
        with patch.object(Bundle, "find_previous_partition", return_value=NO_BASELINE):
            diff = _resolve(
                new_bundle_uri=f"s3://prod/theme_stage/theme={long_theme}/run=B",
                prev_bundle_uri="auto",
            )
        with patch(
            "overture_core.cloud.aws.core.get_region",
            return_value="us-west-2",
        ):
            blocks = diff.slack_blocks(
                self.VERDICT,
                watchers_user_group=None,
            )
        assert not _blocks_of(blocks, "actions")

    def test_no_baseline_button_when_prev_missing(self) -> None:
        with patch.object(Bundle, "find_previous_partition", return_value=NO_BASELINE):
            blocks = _resolve(prev="auto").slack_blocks(
                self.VERDICT, watchers_user_group=None
            )
        (actions,) = _blocks_of(blocks, "actions")
        labels = [button["text"]["text"] for button in actions["elements"]]
        assert labels == ["View Bundle", "View Report"]

    def test_cost_footer(self) -> None:
        blocks = _resolve().slack_blocks(self.VERDICT, watchers_user_group=None)
        assert blocks[-1] == sb.context("~$1.32 · 34 turns · 6.0 min")

    def test_footer_notes_report_in_thread(self) -> None:
        blocks = _resolve().slack_blocks(
            self.VERDICT, report_in_thread=True, watchers_user_group=None
        )
        assert blocks[-1]["elements"][0]["text"].endswith(
            " · full report in thread :thread:"
        )

    def test_no_footer_without_run_meta(self) -> None:
        verdict = {k: v for k, v in self.VERDICT.items() if k != "run_meta"}
        assert not _blocks_of(
            _resolve().slack_blocks(verdict, watchers_user_group=None), "context"
        )

    def test_critical_mentions_watchers(self) -> None:
        blocks = _resolve().slack_blocks(
            self.VERDICT | {"severity": "critical"}, watchers_user_group="S0WATCHERS"
        )
        assert "CRITICAL" in blocks[0]["text"]["text"]
        assert blocks[1]["text"]["text"].endswith("*CC:* <!subteam^S0WATCHERS>")

    def test_critical_without_group_has_no_mention(self) -> None:
        blocks = _resolve().slack_blocks(
            self.VERDICT | {"severity": "critical"}, watchers_user_group=None
        )
        assert "subteam" not in "\n".join(sb.all_text(blocks))

    def test_notable_has_no_mention(self) -> None:
        blocks = _resolve().slack_blocks(self.VERDICT, watchers_user_group="S0WATCHERS")
        assert "subteam" not in "\n".join(sb.all_text(blocks))

    def test_findings_capped(self) -> None:
        findings = [
            {"check": f"c{i}", "headline": "x", "severity": "notable"}
            for i in range(40)
        ]
        notes = _notes(
            _resolve().slack_blocks(
                self.VERDICT | {"findings": findings}, watchers_user_group=None
            )
        )
        assert len([note for note in notes if note.startswith("•")]) == (
            MAX_SLACK_FINDINGS
        )
        assert "plus 25 more findings" in notes[-1]

    def test_unparseable_bundle_uri_uses_generic_title(self) -> None:
        diff = _resolve()
        diff.new_base_uri = "s3://prod/theme=a/oops/run=B"
        blocks = diff.slack_blocks(self.VERDICT, watchers_user_group=None)
        assert blocks[0] == sb.header("🟡 Bundle diff: NOTABLE")
        assert blocks[1]["type"] == "section"
        assert blocks[1]["text"]["text"].startswith("*Summary notes*")


class TestSlackSectionBlocks:
    def test_single_block_under_limit(self) -> None:
        blocks = slack_section_blocks(["header", "line", "Report: <url|uri>"])
        assert len(blocks) == 1
        assert blocks[0]["text"]["text"] == "header\nline\nReport: <url|uri>"

    def test_splits_and_keeps_header_and_report_link(self) -> None:
        lines = ["header"] + [f"• finding {i} " + "x" * 400 for i in range(20)]
        lines.append("Report: <url|uri>")
        blocks = slack_section_blocks(lines)
        assert len(blocks) > 1
        assert all(
            len(block["text"]["text"]) <= SLACK_SECTION_LIMIT for block in blocks
        )
        assert blocks[0]["text"]["text"].startswith("header")
        assert blocks[-1]["text"]["text"].endswith("Report: <url|uri>")
        # No line is lost across the split.
        rejoined = "\n".join(block["text"]["text"] for block in blocks)
        assert rejoined == "\n".join(lines)

    def test_overlong_single_line_truncated(self) -> None:
        blocks = slack_section_blocks(["y" * (SLACK_SECTION_LIMIT * 2)])
        assert len(blocks) == 1
        text = blocks[0]["text"]["text"]
        assert len(text) <= SLACK_SECTION_LIMIT
        assert text.endswith("…")


class TestFailureLines:
    def test_with_resolved(self) -> None:
        lines = BundleDiff.failure_lines(
            _resolve().to_dict(), "utility_bundle_diff_dag", "manual__1"
        )
        assert "FAILED" in lines[0]
        assert "run=B" in lines[1]
        assert "manual__1" in lines[2]

    def test_without_resolved(self) -> None:
        lines = BundleDiff.failure_lines(None, "utility_bundle_diff_dag", "manual__1")
        assert "New bundle: `unknown`" in lines[1]
