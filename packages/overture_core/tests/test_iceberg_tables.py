"""Unit tests for the Iceberg table registry and resolver.

``_EXPECTED`` holds the identifiers tf-data-platform's ``airflow/dags/src/iceberg.py``
getters returned before they moved here, one row per getter, for the production
namespace and a developer namespace.
"""

import pytest

from overture_core.iceberg.tables import (
    TableRef,
    TableSpec,
    registered_table_names,
    table_ref,
)

_DEV = "guthadam"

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


def test_table_ref_is_frozen():
    with pytest.raises(AttributeError):
        table_ref("embeddings").table = "other"  # ty: ignore[invalid-assignment]


class TestTableSpec:
    def test_rejects_unknown_catalog(self):
        with pytest.raises(ValueError, match="unknown catalog"):
            TableSpec("t", "other_catalog", "db", "t", "table")  # ty: ignore[invalid-argument-type]

    def test_rejects_unknown_dev_prefix(self):
        with pytest.raises(ValueError, match="unknown dev_prefix"):
            TableSpec("t", "s3tables_catalog", "db", "t", "schema")  # ty: ignore[invalid-argument-type]

    def test_placeholders_span_database_and_table(self):
        spec = TableSpec("t", "iceberg_catalog", "corpus_{theme}", "{kind}", "none")
        assert spec.placeholders == {"theme", "kind"}


def test_table_ref_value_object():
    ref = TableRef("s3tables_catalog", "db", "t")
    assert ref.qualified == "s3tables_catalog.db.t"
    assert ref.athena == "db.t"
