"""Unit tests for the Iceberg table registry and resolver.

``_EXPECTED`` holds the identifiers callers built before each table was registered,
one row per table, for the production namespace and a developer namespace.
"""

import pytest

from overture_core.iceberg.tables import (
    USER_PREFIX_ENV,
    TableRef,
    TableSpec,
    _parse_registry,
    registered_table_names,
    table_ref,
    user_prefix,
    user_table_ref,
)

_DEV = "guthadam"

_VALID_ENTRY = """
[tables.t]
catalog = "s3tables_catalog"
database = "db"
table = "t"
dev_prefix = "none"
"""

# name, params, production identifier, developer identifier
_EXPECTED = [
    (
        "embeddings",
        {},
        "s3tables_catalog.embeddings.places",
        "s3tables_catalog.embeddings.guthadam_places",
    ),
    (
        "website_resolve_cache",
        {},
        "s3tables_catalog.website_resolve.website_resolve_cache",
        "s3tables_catalog.website_resolve.guthadam_website_resolve_cache",
    ),
    (
        "category_candidates",
        {},
        "s3tables_catalog.category_matching.candidate_mappings",
        "s3tables_catalog.category_matching.guthadam_candidate_mappings",
    ),
    (
        "osm_history",
        {},
        "s3tables_catalog.osm.planet_history",
        "s3tables_catalog.osm.guthadam_planet_history",
    ),
    (
        "takedowns",
        {"theme": "places"},
        "s3tables_catalog.takedowns.places",
        "s3tables_catalog.takedowns.guthadam_places",
    ),
    (
        "entity_violations",
        {},
        "s3tables_catalog.violations.entity_violations",
        "s3tables_catalog.violations.guthadam_entity_violations",
    ),
    (
        "entity_fast_forward",
        {},
        "s3tables_catalog.violations.entity_fast_forward",
        "s3tables_catalog.violations.guthadam_entity_fast_forward",
    ),
    (
        "geocode_cache",
        {},
        "s3tables_catalog.geocoder.geocode_cache",
        "s3tables_catalog.geocoder.geocode_cache",
    ),
    (
        "geocode_cache_v2",
        {},
        "s3tables_catalog.geocoder.geocode_cache_v2",
        "s3tables_catalog.geocoder.geocode_cache_v2",
    ),
    (
        "geocode_request",
        {},
        "s3tables_catalog.geocoder.requests",
        "s3tables_catalog.geocoder.requests",
    ),
    (
        "pipeline_metrics",
        {"environment": "prod"},
        "s3tables_catalog.pipeline_metrics.prod_pipeline_metrics",
        "s3tables_catalog.pipeline_metrics.prod_pipeline_metrics",
    ),
    (
        "corpus",
        {"theme": "places", "table_type": "place"},
        "iceberg_catalog.corpus_places.place",
        "iceberg_catalog.guthadam_corpus_places.place",
    ),
]


def test_every_registered_table_has_an_expected_row():
    assert sorted(name for name, *_ in _EXPECTED) == sorted(registered_table_names())


@pytest.mark.parametrize(("name", "params", "prod", "dev"), _EXPECTED)
def test_resolves_to_the_legacy_identifier(name, params, prod, dev):
    assert table_ref(name, **params).qualified == prod
    assert table_ref(name, _DEV, **params).qualified == dev


def test_athena_form_drops_the_catalog():
    assert table_ref("entity_violations", _DEV).athena == (
        "violations.guthadam_entity_violations"
    )


def test_unknown_table_lists_registered_names():
    with pytest.raises(ValueError, match="Unknown Iceberg table 'nope'.*corpus"):
        table_ref("nope")


@pytest.mark.parametrize(
    ("name", "params"),
    [("takedowns", {}), ("embeddings", {"theme": "places"})],
)
def test_params_must_match_placeholders(name, params):
    with pytest.raises(ValueError, match="takes"):
        table_ref(name, **params)


@pytest.mark.parametrize(
    ("namespace", "params", "label"),
    [
        ("dev.user", {}, "namespace"),
        ("dev-user", {}, "namespace"),
        ("", {"theme": "places.v2", "table_type": "place"}, "theme"),
    ],
)
def test_rejects_non_identifier_inputs(namespace, params, label):
    name = "corpus" if params else "embeddings"
    with pytest.raises(ValueError, match=f"{label} .* letters, digits and underscores"):
        table_ref(name, namespace, **params)


def test_table_ref_is_frozen():
    with pytest.raises(AttributeError):
        table_ref("embeddings").table = "other"  # ty: ignore[invalid-assignment]


class TestTableSpec:
    def test_placeholders_span_database_and_table(self):
        spec = TableSpec("t", "iceberg_catalog", "corpus_{theme}", "{kind}", "none")
        assert spec.placeholders == {"theme", "kind"}

    def test_osm_history_spec_preserves_full_schema(self):
        from overture_core.iceberg.tables import table_spec

        spec = table_spec("osm_history")
        assert tuple(field["name"] for field in spec.fields) == (
            "id",
            "type",
            "version",
            "visible",
            "timestamp",
            "changeset",
            "uid",
            "user",
            "tags",
            "lat",
            "lon",
            "refs",
            "members",
            "is_latest",
            "is_last_visible",
            "latest_ts",
            "geometry",
        )
        assert spec.partition_by == ("type", "bucket(128, id)")
        assert dict(spec.properties) == {
            "vacuum_max_snapshot_age_seconds": "2592000",
            "format": "parquet",
            "write_compression": "zstd",
            "write.distribution-mode": "hash",
        }
        tags = next(field for field in spec.fields if field["name"] == "tags")
        assert (tags["key_type"], tags["value_type"]) == ("string", "string")
        refs = next(field for field in spec.fields if field["name"] == "refs")
        assert refs["element_type"] == "long"
        members = next(field for field in spec.fields if field["name"] == "members")
        assert tuple(field["name"] for field in members["fields"]) == (
            "type",
            "ref",
            "role",
        )

    def test_pipeline_metrics_spec_matches_the_live_table(self):
        from overture_core.iceberg.tables import table_spec

        spec = table_spec("pipeline_metrics")
        assert [(f["name"], f["type"], f["nullable"]) for f in spec.fields] == [
            ("metric_id", "string", True),
            ("stage", "string", True),
            ("value", "double", True),
            ("timestamp", "timestamp", True),
            ("snapshot", "string", True),
            ("theme", "string", True),
            ("type", "string", True),
            ("location_id", "string", True),
            ("primary_partition", "string", True),
            ("sub_partition", "string", True),
            ("metadata", "string", True),
            ("baseline_snapshot", "string", True),
        ]
        assert spec.partition_by == ("stage", "metric_id", "snapshot")

    def test_table_spec_returns_mutable_field_copy(self):
        from overture_core.iceberg.tables import table_spec

        first = table_spec("entity_violations")
        first.fields[0]["name"] = "changed"
        second = table_spec("entity_violations")
        assert second.fields[0]["name"] == "dataset"

        first.fields[-1]["fields"][0]["name"] = "changed_nested"
        third = table_spec("entity_violations")
        assert third.fields[-1]["fields"][0]["name"] == "dataset"

        first.fields[-1]["fields"][0]["name"] = "changed_nested"
        third = table_spec("entity_violations")
        assert third.fields[-1]["fields"][0]["name"] == "dataset"


def test_table_ref_value_object():
    ref = TableRef("s3tables_catalog", "db", "t")
    assert ref.qualified == "s3tables_catalog.db.t"
    assert ref.athena == "db.t"


class TestParseRegistry:
    def test_parses_a_valid_entry(self):
        assert _parse_registry(_VALID_ENTRY)["t"] == TableSpec(
            "t", "s3tables_catalog", "db", "t", "none"
        )

    def test_parses_schema_metadata_without_table_specific_logic(self):
        text = """
[tables.future_table]
catalog = "s3tables_catalog"
database = "future"
table = "items"
dev_prefix = "table"
fields = [
    { name = "id", type = "string", nullable = false },
    { name = "payload", type = "struct", nullable = true, fields = [
        { name = "count", type = "integer", nullable = true },
    ] },
]
partition_by = ["bucket(16, id)"]
properties = { format = "parquet", write_compression = "zstd" }
"""
        spec = _parse_registry(text)["future_table"]
        assert spec.fields == (
            {"name": "id", "type": "string", "nullable": False},
            {
                "name": "payload",
                "type": "struct",
                "nullable": True,
                "fields": ({"name": "count", "type": "integer", "nullable": True},),
            },
        )
        assert spec.partition_by == ("bucket(16, id)",)
        assert spec.properties == (
            ("format", "parquet"),
            ("write_compression", "zstd"),
        )

    @pytest.mark.parametrize(
        ("text", "message"),
        [
            ("", r"no \[tables\] table"),
            ("tables = 1", r"no \[tables\] table"),
            ("[tables]\nt = 1", r"'t': expected a table, got int"),
            (
                _VALID_ENTRY.replace('catalog = "s3tables_catalog"\n', ""),
                r"'t': missing keys \['catalog'\], unknown keys \[\]",
            ),
            (
                _VALID_ENTRY.replace("dev_prefix", "dev_prefx"),
                r"'t': missing keys \['dev_prefix'\], unknown keys \['dev_prefx'\]",
            ),
            (_VALID_ENTRY.replace('"db"', "5"), r"'t': database and table must be str"),
            (
                _VALID_ENTRY.replace("s3tables_catalog", "other"),
                r"'t': unknown catalog 'other'",
            ),
            (
                _VALID_ENTRY.replace('"none"', '"schema"'),
                r"'t': unknown dev_prefix 'schema'",
            ),
        ],
    )
    def test_rejects_a_malformed_registry(self, text, message):
        with pytest.raises(ValueError, match=message):
            _parse_registry(text)


class TestUserPrefix:
    def test_unset_is_empty(self, monkeypatch):
        monkeypatch.delenv(USER_PREFIX_ENV, raising=False)
        assert user_prefix() == ""

    def test_empty_is_empty(self, monkeypatch):
        monkeypatch.setenv(USER_PREFIX_ENV, "")
        assert user_prefix() == ""

    def test_returns_the_value(self, monkeypatch):
        monkeypatch.setenv(USER_PREFIX_ENV, _DEV)
        assert user_prefix() == _DEV

    def test_env_var_name(self):
        assert USER_PREFIX_ENV == "OVERTURE_USER_PREFIX"

    @pytest.mark.parametrize("value", ["jane-doe", "dev.user", "a b"])
    def test_rejects_non_identifier(self, monkeypatch, value):
        monkeypatch.setenv(USER_PREFIX_ENV, value)
        with pytest.raises(ValueError, match="OVERTURE_USER_PREFIX"):
            user_prefix()


class TestUserTableRef:
    @pytest.mark.parametrize(
        ("name", "params"),
        [
            ("embeddings", {}),
            ("corpus", {"theme": "places", "table_type": "place"}),
            ("geocode_cache", {}),
        ],
        ids=["table", "database", "none"],
    )
    @pytest.mark.parametrize("prefix", ["", _DEV])
    def test_matches_table_ref(self, monkeypatch, name, params, prefix):
        monkeypatch.setenv(USER_PREFIX_ENV, prefix)
        assert user_table_ref(name, **params) == table_ref(name, prefix, **params)

    def test_unset_resolves_prod(self, monkeypatch):
        monkeypatch.delenv(USER_PREFIX_ENV, raising=False)
        assert user_table_ref("embeddings") == table_ref("embeddings")

    def test_applies_the_prefix(self, monkeypatch):
        monkeypatch.setenv(USER_PREFIX_ENV, _DEV)
        assert user_table_ref("embeddings").table == f"{_DEV}_places"

    def test_table_ref_ignores_the_environment(self, monkeypatch):
        monkeypatch.setenv(USER_PREFIX_ENV, _DEV)
        assert table_ref("embeddings").table == "places"

    def test_bad_prefix_fails(self, monkeypatch):
        monkeypatch.setenv(USER_PREFIX_ENV, "jane-doe")
        with pytest.raises(ValueError, match="OVERTURE_USER_PREFIX"):
            user_table_ref("embeddings")

    def test_params_are_still_validated(self, monkeypatch):
        monkeypatch.setenv(USER_PREFIX_ENV, _DEV)
        with pytest.raises(ValueError, match="takes"):
            user_table_ref("embeddings", theme="places")
        with pytest.raises(ValueError, match="theme .* letters"):
            user_table_ref("corpus", theme="a.b", table_type="place")
