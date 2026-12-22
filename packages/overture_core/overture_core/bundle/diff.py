"""Business logic for bundle diff monitoring.

A *bundle diff* compares a newly finalized bundle against a baseline
(normally its previous version) with an AI agent and posts a verdict to
Slack. This module owns the logic: baseline resolution, report store
layout, the agent container command line, verdict validation, and Slack
message formatting, so an orchestrator only has to schedule the steps.
"""

import json
import logging
from dataclasses import asdict, dataclass, fields
from typing import Any, Self

import boto3
from botocore.exceptions import ClientError

from overture_core.apis import slack as sb
from overture_core.bundle.base import Bundle
from overture_core.bundle.components import DIFF_REPORT
from overture_core.cloud.aws.object import (
    console_url,
    get_object_bytes,
    parse_s3_uri,
)

logger = logging.getLogger(__name__)

# Filename of the report copy placed in the bundle root, next to the
# ``success`` marker. Fixed name: re-diffing a bundle replaces it.
BUNDLE_REPORT_FILENAME = DIFF_REPORT.name
# Partition keys that identify a bundle lineage; version-like keys
# (run, schema, version, release) are stripped so diff history accumulates
# across releases for the same identity. Purpose and model are identities,
# not versions, so they separate ScratchBundle and ModelBundle histories.
IDENTITY_PARTITION_KEYS = (
    "theme",
    "provider",
    "resource",
    "purpose",
    "model",
)

VERDICT_SEVERITIES = ("ok", "notable", "critical")
SEVERITY_EMOJI = {"ok": "✅", "notable": "🟡", "critical": "🔴"}

# Slack limits a section block's text to 3,000 characters and a message to
# 50 blocks; a Slack post that fails is easy to swallow, so an oversized
# message would silently vanish.
SLACK_SECTION_LIMIT = sb.SECTION_MAX_CHARS
# Cap findings shown in Slack; the full list is always in report.md.
MAX_SLACK_FINDINGS = 15
SLACK_NOTE_MAX_CHARS = 150

Verdict = dict[str, Any]


def slack_section_blocks(lines: list[str]) -> list[sb.Block]:
    """Pack mrkdwn lines into section blocks within Slack's 3,000-char limit.

    Lines are never split mid-line; a chunk that would overflow starts a new
    block instead, and a single overlong line is truncated. Every line is
    kept, so the first and last lines always survive.
    """
    blocks: list[sb.Block] = []
    chunk: list[str] = []
    for line in lines:
        line = sb.clip(line, SLACK_SECTION_LIMIT)
        if chunk and len("\n".join(chunk + [line])) > SLACK_SECTION_LIMIT:
            blocks.append(sb.section("\n".join(chunk)))
            chunk = []
        chunk.append(line)
    if chunk:
        blocks.append(sb.section("\n".join(chunk)))
    return blocks


def _lineage_path(
    root_uri: str,
    partitions: dict[str, str],
    *,
    include_source_bucket: bool = False,
) -> str:
    """Lineage key for the report store: bundle root + identity partitions."""
    source_bucket, root_key = parse_s3_uri(root_uri)
    if include_source_bucket:
        segments = [root_key.strip("/")] if root_key.strip("/") else []
        segments.append(f"bucket={source_bucket}")
    else:
        segments = [root_key.strip("/")]
    segments += [
        f"{k}={v}" for k, v in partitions.items() if k in IDENTITY_PARTITION_KEYS
    ]
    return "/".join(segments)


@dataclass
class BundleDiff:
    """One bundle diff run: the new bundle, its baseline, and its report store.

    Create with `resolve()` from run parameters, or rehydrate from a
    serialized dict with `from_dict()`.
    """

    new_base_uri: str
    prev_base_uri: str | None
    baseline_kind: str
    lineage_uri: str
    output_uri: str
    source_dag_id: str

    @classmethod
    def resolve(
        cls,
        new_bundle_uri: str,
        prev_bundle_uri: str | None,
        reports_root_uri: str,
        fallback_output_key: str,
        source_dag_id: str,
        *,
        include_source_bucket: bool = False,
    ) -> Self:
        """Resolve the baseline bundle and the report output location.

        prev_bundle_uri may be an explicit baseline URI, or "auto"/empty to
        resolve the most recent successful previous version from the new
        bundle's partition scheme. reports_root_uri is the report store root
        (an s3:// URI supplied by the caller); lineage prefixes nest under it.
        Set include_source_bucket=True when one reports root is shared across
        environments or source buckets. The default preserves the existing
        report lineage layout for callers that already isolate reports by
        environment.
        """
        new_base_uri = new_bundle_uri.rstrip("/")
        if not new_base_uri.startswith("s3://"):
            raise ValueError(
                f"new_bundle_uri must be an s3:// URI, got: {new_base_uri}"
            )
        if not reports_root_uri.startswith("s3://"):
            raise ValueError(
                f"reports_root_uri must be an s3:// URI, got: {reports_root_uri}"
            )

        bundle = Bundle.from_base_uri(new_base_uri)
        partitions = bundle.partitions

        prev_param = (prev_bundle_uri or "auto").strip()
        if prev_param and prev_param != "auto":
            if not prev_param.startswith("s3://"):
                raise ValueError(
                    f"prev_bundle_uri must be an s3:// URI or 'auto', got: {prev_param}"
                )
            prev_base_uri: str | None = prev_param.rstrip("/")
            baseline_kind = "manual"
        else:
            prev_base_uri = None
            baseline_kind = "none"
            # Innermost key first (e.g. previous run under the same schema),
            # widening outward (e.g. latest run under the previous schema).
            for key in reversed(
                [k for k in partitions if k not in IDENTITY_PARTITION_KEYS]
            ):
                result = bundle.find_previous_partition(partition_key=key)
                if result["data_uri"]:
                    prev_base_uri = result["data_uri"].removesuffix("/data")
                    baseline_kind = result["baseline_kind"] or "previous"
                    break

        lineage = _lineage_path(
            bundle.root_uri,
            partitions,
            include_source_bucket=include_source_bucket,
        )
        lineage_uri = f"{reports_root_uri.rstrip('/')}/{lineage}"

        # Key the output by the bundle's version-like partitions (run/version/…)
        # rather than the run timestamp: re-diffing the same bundle
        # overwrites its previous report in place instead of duplicating it in
        # the lineage history. Falls back to fallback_output_key (the run
        # timestamp) for partitionless URIs.
        version_key = "_".join(
            f"{k}={v}"
            for k, v in partitions.items()
            if k not in IDENTITY_PARTITION_KEYS
        )

        return cls(
            new_base_uri=new_base_uri,
            prev_base_uri=prev_base_uri,
            baseline_kind=baseline_kind,
            lineage_uri=lineage_uri,
            output_uri=f"{lineage_uri}/{version_key or fallback_output_key}",
            source_dag_id=source_dag_id,
        )

    def to_dict(self) -> dict[str, Any]:
        """Serializable representation; inverse of `from_dict()`."""
        return asdict(self)

    @classmethod
    def from_dict(cls, resolved: dict[str, Any]) -> Self:
        """Rebuild an instance from `to_dict` output, ignoring unknown keys."""
        names = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in resolved.items() if k in names})

    def agent_command(self) -> list[str]:
        """CLI command (task + args) for the overture-agent-runner container."""
        return [
            "bundle-diff",
            "--new-uri",
            self.new_base_uri,
            "--prev-uri",
            self.prev_base_uri or "",
            "--baseline-kind",
            self.baseline_kind,
            "--lineage-uri",
            self.lineage_uri,
            "--output-uri",
            self.output_uri,
            "--source-dag",
            self.source_dag_id,
        ]

    def load_verdict(self) -> Verdict:
        """Load verdict.json from the report store and enforce the contract."""
        bucket, prefix = parse_s3_uri(self.output_uri)
        body = get_object_bytes(bucket, f"{prefix}/verdict.json")
        if body is None:
            raise FileNotFoundError(f"verdict.json not found under {self.output_uri}")
        verdict: Verdict = json.loads(body)
        if not isinstance(verdict, dict):
            raise ValueError("verdict.json must be a JSON object")

        severity = verdict.get("severity")
        if severity not in VERDICT_SEVERITIES:
            raise ValueError(f"verdict.json has invalid severity: {severity!r}")
        summary = verdict.get("summary")
        if not isinstance(summary, str) or not summary.strip():
            raise ValueError("verdict.json is missing 'summary'")
        findings = verdict.get("findings")
        if not isinstance(findings, list) or not all(
            isinstance(finding, dict) and finding.get("severity") in VERDICT_SEVERITIES
            for finding in findings
        ):
            raise ValueError(
                "verdict.json 'findings' must be objects with valid severities"
            )
        severity_rank = {value: rank for rank, value in enumerate(VERDICT_SEVERITIES)}
        if any(
            severity_rank[finding["severity"]] > severity_rank[severity]
            for finding in findings
        ):
            raise ValueError("verdict.json severity is lower than a finding severity")
        # stats feeds lineage history (variance/drift baselines), not the
        # Slack post.
        stats = verdict.get("stats")
        if not isinstance(stats, dict) or not isinstance(stats.get("total_count"), int):
            raise ValueError(
                "verdict.json 'stats' must be an object with integer total_count"
            )
        return verdict

    def publish_report_to_bundle(self) -> str | None:
        """Copy report.md from the report store into the bundle root.

        Lands next to the bundle's ``success`` marker under a fixed name
        (`BUNDLE_REPORT_FILENAME`), so re-diffing the same bundle replaces
        the previous copy. Returns the destination URI, or None when the
        bundle bucket is not writable: expected when diffing another
        environment's bundle (e.g. a prod bundle from dev), so AccessDenied
        skips with a log line instead of failing the run.
        """
        src_bucket, src_prefix = parse_s3_uri(self.output_uri)
        dst_bucket, dst_prefix = parse_s3_uri(self.new_base_uri)
        dst_key = f"{dst_prefix}/{BUNDLE_REPORT_FILENAME}"
        try:
            boto3.client("s3").copy_object(
                CopySource={"Bucket": src_bucket, "Key": f"{src_prefix}/report.md"},
                Bucket=dst_bucket,
                Key=dst_key,
                ContentType="text/markdown",
                MetadataDirective="REPLACE",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "AccessDenied":
                logger.warning(
                    "no write access to s3://%s/%s; skipping bundle report copy "
                    "(expected when diffing another environment's bundle)",
                    dst_bucket,
                    dst_key,
                )
                return None
            raise
        dst_uri = f"s3://{dst_bucket}/{dst_key}"
        logger.info("published diff report to %s", dst_uri)
        return dst_uri

    def _slack_title_and_partitions(self) -> tuple[str, dict[str, str]]:
        """Message title and partitions, derived from the bundle URI rather
        than stored fields so serialized dicts from old in-flight runs can't
        skew them."""
        try:
            bundle = Bundle.from_base_uri(self.new_base_uri)
        except ValueError:
            return "Bundle diff", {}
        bundle_type = bundle.root_uri.rstrip("/").rsplit("/", 1)[-1]
        title = f"{bundle_type.capitalize()} bundle diff" if bundle_type else ""
        return title or "Bundle diff", dict(bundle.partitions)

    @staticmethod
    def _slack_notes(verdict: Verdict) -> list[str]:
        """One brief bullet per notable/critical finding, else the summary."""

        def note_text(finding: dict[str, Any]) -> str:
            # Validation doesn't type-check these agent-written fields, so
            # skip non-strings rather than let them break the Slack post.
            for key in ("headline", "detail"):
                value = finding.get(key)
                if isinstance(value, str) and value.strip():
                    return value
            return ""

        texts = [
            note_text(finding)
            for finding in verdict.get("findings", [])
            if finding.get("severity") in ("notable", "critical")
        ]
        # A finding with no usable text is skipped, so the summary fallback
        # below still explains the alert.
        notes = [
            "• " + sb.escape(sb.clip(text, SLACK_NOTE_MAX_CHARS))
            for text in texts
            if text
        ]
        if len(notes) > MAX_SLACK_FINDINGS:
            extra = len(notes) - MAX_SLACK_FINDINGS
            notes = notes[:MAX_SLACK_FINDINGS]
            notes.append(f"_… plus {extra} more findings — see the full report._")
        # Fall back to the summary when there are no findings (e.g. an OK
        # run) so the message is never content-free.
        return notes or [sb.escape(verdict["summary"])]

    def slack_blocks(
        self,
        verdict: Verdict,
        report_in_thread: bool = False,
        *,
        watchers_user_group: str | None,
    ) -> list[sb.Block]:
        """Block Kit message for a completed diff.

        Header with severity, the bundle's partitions (and a CC mention of
        `watchers_user_group`, a Slack user group ID, on critical), brief
        summary notes, link buttons to the bundle, baseline and report, and a
        cost footer. Findings are capped at `MAX_SLACK_FINDINGS` and each note
        at `SLACK_NOTE_MAX_CHARS`; report.md always has the full detail.
        """
        severity = verdict["severity"]
        emoji = SEVERITY_EMOJI.get(severity, "❓")
        title, partitions = self._slack_title_and_partitions()
        blocks = [sb.header(f"{emoji} {title}: {severity.upper()}")]

        meta = [
            f"*{sb.escape(key.capitalize())}:* {sb.escape(value)}"
            for key, value in partitions.items()
        ]
        if severity == "critical" and watchers_user_group:
            meta.append(f"*CC:* <!subteam^{watchers_user_group}>")
        if meta:
            blocks.append(sb.section("\n".join(meta)))

        # Escaping can grow notes past one section's limit; pack them into
        # as many sections as needed so no retained finding is clipped.
        blocks.extend(
            slack_section_blocks(["*Summary notes*", *self._slack_notes(verdict)])
        )

        button_candidates = [
            ("View Bundle", console_url(self.new_base_uri)),
        ]
        if self.prev_base_uri:
            button_candidates.append(
                (
                    f"View Baseline ({self.baseline_kind})",
                    console_url(self.prev_base_uri),
                )
            )
        button_candidates.append(
            (
                "View Report",
                console_url(self.output_uri + "/report.md", is_object=True),
            )
        )
        buttons: list[sb.Block] = []
        for text, url in button_candidates:
            try:
                buttons.append(sb.button(text, url))
            except ValueError as exc:
                logger.warning("skipping overlong Slack button %r: %s", text, exc)
        if buttons:
            blocks.append(sb.actions(*buttons))

        footer: list[str] = []
        run_meta = verdict.get("run_meta") or {}
        if run_meta.get("cost_usd") is not None:
            footer.append(f"~${run_meta['cost_usd']:.2f}")
            if run_meta.get("num_turns"):
                footer.append(f"{run_meta['num_turns']} turns")
            if run_meta.get("duration_ms"):
                footer.append(f"{run_meta['duration_ms'] / 60000:.1f} min")
        if report_in_thread:
            footer.append("full report in thread :thread:")
        if footer:
            blocks.append(sb.context(" · ".join(footer)))
        return blocks

    def report_reply_file(self, verdict: Verdict) -> dict[str, str] | None:
        """Fetch report.md for an in-thread Slack upload, so the full report
        is readable without S3 access. Best-effort: any failure logs a
        warning and returns None so it never blocks the verdict message."""
        try:
            bucket, prefix = parse_s3_uri(self.output_uri)
            body = get_object_bytes(bucket, f"{prefix}/report.md")
            if body is None:
                logger.warning("report.md not found under %s", self.output_uri)
                return None
            return {
                "filename": "report.md",
                "content": body.decode(),
                "title": f"Bundle diff report — {verdict['severity'].upper()}",
            }
        except Exception as exc:  # noqa: BLE001
            logger.warning("could not fetch report.md for Slack upload: %s", exc)
            return None

    @staticmethod
    def failure_lines(
        resolved: dict[str, Any] | None, dag_id: str, run_id: str
    ) -> list[str]:
        """Slack lines for a diff run that errored before producing a verdict."""
        new_uri = resolved["new_base_uri"] if resolved else "unknown"
        return [
            "⚠️ *Bundle diff FAILED* — the diff run itself errored; "
            "no verdict was produced.",
            f"New bundle: `{new_uri}`",
            f"See Airflow logs for `{dag_id}` run `{run_id}`.",
        ]
