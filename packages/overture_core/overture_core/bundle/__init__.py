"""Lifecycle and S3 layout for pipeline-managed bundles.

A bundle is data, metadata and a `success` marker under Hive-style partitions,
with tooling for status, registry, retention, diffs, freshness and publication
records. Storage is a pluggable `BundleStore`. The caller supplies bucket and
namespace choices, the metadata writer, and any provenance.
"""
