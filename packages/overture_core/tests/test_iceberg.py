"""Unit tests for the Iceberg catalog identity types, ``render_catalog`` and the
pyiceberg table loader.

The catalog identity types are exercised through the enums, ``CatalogSpec``,
``CatalogBinding`` validation in its ``__post_init__``, and the full
platform x kind rendering matrix. The loader tests patch
``pyiceberg.catalog.load_catalog``, so no catalog is contacted.
"""

from unittest import mock

import pytest
from pyiceberg.exceptions import NoSuchTableError

import overture_core.iceberg.catalog as iceberg
from overture_core.iceberg.tables import table_ref
from overture_core.iceberg import (
    ICEBERG_CATALOG,
    ICEBERG_CATALOG_SPEC,
    ICEBERG_SPARK_EXTENSIONS,
    S3TABLES_CATALOG_ALIAS,
    S3TABLES_CATALOG_SPEC,
    CatalogBinding,
    CatalogKind,
    CatalogSpec,
    Platform,
    get_current_snapshot_id,
    load_iceberg_table,
    MissingTags,
    resolve_tags,
    render_catalog,
)


class TestEnums:
    def test_platform_members(self):
        assert {p.name for p in Platform} == {"GLUE", "WHEROBOTS"}

    def test_catalog_kind_members(self):
        assert {k.name for k in CatalogKind} == {"GLUE_DATA_CATALOG", "S3_TABLES"}


class TestCatalogSpec:
    def test_iceberg_catalog_spec(self):
        assert ICEBERG_CATALOG_SPEC.alias == ICEBERG_CATALOG
        assert ICEBERG_CATALOG_SPEC.kind is CatalogKind.GLUE_DATA_CATALOG
        assert ICEBERG_CATALOG_SPEC.is_default is True

    def test_s3tables_catalog_spec(self):
        assert S3TABLES_CATALOG_SPEC.alias == S3TABLES_CATALOG_ALIAS
        assert S3TABLES_CATALOG_SPEC.kind is CatalogKind.S3_TABLES
        assert S3TABLES_CATALOG_SPEC.is_default is False

    def test_is_frozen(self):
        with pytest.raises(AttributeError):
            ICEBERG_CATALOG_SPEC.alias = "other"  # ty: ignore[invalid-assignment]


class TestCatalogBinding:
    def test_glue_catalog_binding_needs_no_bucket(self):
        binding = CatalogBinding(spec=ICEBERG_CATALOG_SPEC)
        assert binding.bucket is None
        assert binding.bucket_var is None

    def test_s3tables_binding_with_bucket(self):
        binding = CatalogBinding(spec=S3TABLES_CATALOG_SPEC, bucket="my-bucket")
        assert binding.bucket == "my-bucket"

    def test_s3tables_binding_with_bucket_var(self):
        binding = CatalogBinding(
            spec=S3TABLES_CATALOG_SPEC, bucket_var="managed_bucket_iceberg"
        )
        assert binding.bucket_var == "managed_bucket_iceberg"

    def test_s3tables_binding_requires_bucket_or_bucket_var(self):
        with pytest.raises(ValueError, match="requires a"):
            CatalogBinding(spec=S3TABLES_CATALOG_SPEC)

    def test_bucket_and_bucket_var_mutually_exclusive(self):
        with pytest.raises(ValueError, match="not both"):
            CatalogBinding(
                spec=S3TABLES_CATALOG_SPEC, bucket="a-bucket", bucket_var="a-var"
            )

    def test_is_frozen(self):
        binding = CatalogBinding(spec=ICEBERG_CATALOG_SPEC)
        with pytest.raises(AttributeError):
            binding.bucket = "other"  # ty: ignore[invalid-assignment]


class TestCatalogSpecEquality:
    def test_specs_with_same_fields_are_equal(self):
        assert CatalogSpec("iceberg_catalog", CatalogKind.GLUE_DATA_CATALOG, True) == (
            ICEBERG_CATALOG_SPEC
        )


_REGION = "us-west-2"
_ACCOUNT = "123456789012"

_GLUE_SPEC = CatalogSpec(
    "iceberg_catalog", CatalogKind.GLUE_DATA_CATALOG, is_default=True
)
_S3TABLES_SPEC = CatalogSpec("s3tables_catalog", CatalogKind.S3_TABLES)


@pytest.fixture
def _aws_ctx():
    with (
        mock.patch.object(iceberg, "get_aws_region", return_value=_REGION),
        mock.patch.object(iceberg, "get_current_aws_account_id", return_value=_ACCOUNT),
    ):
        yield


@pytest.fixture
def s3tables_config(_aws_ctx):
    return render_catalog(
        S3TABLES_CATALOG_SPEC,
        Platform.GLUE,
        bucket="{{ var.value.managed_bucket_iceberg }}",
    )


def _key(suffix: str) -> str:
    return f"spark.sql.catalog.{S3TABLES_CATALOG_ALIAS}.{suffix}"


class TestRenderCatalogS3TablesRest:
    def test_rest_catalog_wiring(self, s3tables_config):
        assert (
            s3tables_config[f"spark.sql.catalog.{S3TABLES_CATALOG_ALIAS}"]
            == "org.apache.iceberg.spark.SparkCatalog"
        )
        assert (
            s3tables_config[_key("catalog-impl")]
            == "org.apache.iceberg.rest.RESTCatalog"
        )
        assert (
            s3tables_config[_key("uri")]
            == f"https://s3tables.{_REGION}.amazonaws.com/iceberg"
        )
        assert (
            s3tables_config[_key("warehouse")]
            == f"arn:aws:s3tables:{_REGION}:{_ACCOUNT}:bucket/"
            "{{ var.value.managed_bucket_iceberg }}"
        )

    def test_sigv4_signing_for_s3tables(self, s3tables_config):
        assert s3tables_config[_key("rest.sigv4-enabled")] == "true"
        assert s3tables_config[_key("rest.signing-name")] == "s3tables"
        assert s3tables_config[_key("rest.signing-region")] == _REGION

    def test_includes_iceberg_sql_extensions(self, s3tables_config):
        # Required so the bucket(...) partition transform DDL parses; also
        # keeps Sedona's spatial SQL extensions registered.
        assert s3tables_config["spark.sql.extensions"] == ICEBERG_SPARK_EXTENSIONS
        assert (
            "IcebergSparkSessionExtensions" in s3tables_config["spark.sql.extensions"]
        )

    def test_uses_s3_file_io(self, s3tables_config):
        assert s3tables_config[_key("io-impl")] == "org.apache.iceberg.aws.s3.S3FileIO"

    def test_rest_metrics_reporting_disabled(self, s3tables_config):
        # The S3 Tables REST endpoint has no metrics endpoint; must be opt-out.
        assert s3tables_config[_key("rest-metrics-reporting-enabled")] == "false"

    def test_http_connection_pool_sized(self, s3tables_config):
        assert s3tables_config[_key("http-client.apache.max-connections")] == 3000


class TestRenderCatalogMatrix:
    """Full platform x kind matrix for the single declarative renderer."""

    def test_render_glue_data_catalog_on_glue(self, _aws_ctx):
        cfg = render_catalog(_GLUE_SPEC, Platform.GLUE)
        assert (
            cfg["spark.sql.catalog.iceberg_catalog"]
            == "org.apache.iceberg.spark.SparkCatalog"
        )
        assert (
            cfg["spark.sql.catalog.iceberg_catalog.catalog-impl"]
            == "org.apache.iceberg.rest.RESTCatalog"
        )
        assert cfg["spark.sql.catalog.iceberg_catalog.rest.signing-name"] == "glue"
        assert cfg["spark.sql.catalog.iceberg_catalog.warehouse"] == _ACCOUNT
        assert cfg["spark.sql.defaultCatalog"] == "iceberg_catalog"

    def test_render_s3tables_on_glue(self, _aws_ctx):
        cfg = render_catalog(
            _S3TABLES_SPEC, Platform.GLUE, bucket="overture-managed-iceberg-dev"
        )
        assert (
            cfg["spark.sql.catalog.s3tables_catalog.catalog-impl"]
            == "org.apache.iceberg.rest.RESTCatalog"
        )
        assert cfg["spark.sql.catalog.s3tables_catalog.rest.signing-name"] == "s3tables"
        assert str(cfg["spark.sql.catalog.s3tables_catalog.warehouse"]).startswith(
            "arn:aws:s3tables:"
        )
        assert str(cfg["spark.sql.catalog.s3tables_catalog.warehouse"]).endswith(
            "bucket/overture-managed-iceberg-dev"
        )
        # Secondary catalog must NOT set defaultCatalog or it clobbers the
        # primary on merge.
        assert "spark.sql.defaultCatalog" not in cfg

    def test_render_glue_data_catalog_on_wherobots(self, _aws_ctx):
        cfg = render_catalog(
            _GLUE_SPEC,
            Platform.WHEROBOTS,
            warehouse_path="s3://overture-managed-violations-dev/",
        )
        assert (
            cfg["spark.sql.catalog.iceberg_catalog"]
            == "org.apache.iceberg.spark.SparkCatalog"
        )
        assert (
            cfg["spark.sql.catalog.iceberg_catalog.catalog-impl"]
            == "org.apache.iceberg.aws.glue.GlueCatalog"
        )
        assert (
            cfg["spark.sql.catalog.iceberg_catalog.warehouse"]
            == "s3://overture-managed-violations-dev/"
        )
        assert cfg["spark.sql.defaultCatalog"] == "iceberg_catalog"

    def test_render_s3tables_on_wherobots_federates_glue_id(self, _aws_ctx):
        cfg = render_catalog(
            _S3TABLES_SPEC, Platform.WHEROBOTS, bucket="overture-managed-iceberg-dev"
        )
        assert (
            cfg["spark.sql.catalog.s3tables_catalog.catalog-impl"]
            == "org.apache.iceberg.aws.glue.GlueCatalog"
        )
        # The critical federation routing: glue.id points at the S3 Tables
        # bucket.
        assert (
            cfg["spark.sql.catalog.s3tables_catalog.glue.id"]
            == f"{_ACCOUNT}:s3tablescatalog/overture-managed-iceberg-dev"
        )
        assert "spark.sql.defaultCatalog" not in cfg

    def test_render_s3tables_requires_bucket(self, _aws_ctx):
        with pytest.raises(ValueError, match="bucket is required"):
            render_catalog(_S3TABLES_SPEC, Platform.GLUE)

    def test_render_wherobots_glue_requires_warehouse_path(self, _aws_ctx):
        with pytest.raises(ValueError, match="warehouse_path is required"):
            render_catalog(_GLUE_SPEC, Platform.WHEROBOTS)

    def test_render_uses_explicit_account_and_region_overrides(self):
        # No _aws_ctx: proves the overrides bypass the AWS lookups entirely.
        cfg = render_catalog(
            _GLUE_SPEC,
            Platform.GLUE,
            aws_account_id="999999999999",
            aws_region="eu-west-1",
        )
        assert cfg["spark.sql.catalog.iceberg_catalog.warehouse"] == "999999999999"
        assert (
            cfg["spark.sql.catalog.iceberg_catalog.uri"]
            == "https://glue.eu-west-1.amazonaws.com/iceberg"
        )


@pytest.fixture
def fake_pyiceberg():
    """The patched ``pyiceberg.catalog.load_catalog``, returning a mock catalog."""
    with mock.patch("pyiceberg.catalog.load_catalog") as load_catalog:
        yield load_catalog


class TestLoadIcebergTable:
    def test_loads_s3tables_table_without_spark_only_options(
        self, _aws_ctx, fake_pyiceberg
    ):
        table = load_iceberg_table(
            "s3tables_catalog.geocoder.geocode_cache", bucket="a-bucket"
        )

        name, options = (
            fake_pyiceberg.call_args.args[0],
            fake_pyiceberg.call_args.kwargs,
        )
        assert name == "s3tables_catalog"
        assert (
            options["warehouse"]
            == f"arn:aws:s3tables:{_REGION}:{_ACCOUNT}:bucket/a-bucket"
        )
        assert options["rest.signing-name"] == "s3tables"
        assert not {"catalog-impl", "io-impl"} & options.keys()
        catalog = fake_pyiceberg.return_value
        catalog.load_table.assert_called_once_with("geocoder.geocode_cache")
        assert table is catalog.load_table.return_value

    def test_s3tables_requires_bucket(self, _aws_ctx, fake_pyiceberg):
        with pytest.raises(ValueError, match="bucket is required"):
            load_iceberg_table("s3tables_catalog.geocoder.geocode_cache")

    def test_loads_glue_data_catalog_table(self, _aws_ctx, fake_pyiceberg):
        load_iceberg_table("iceberg_catalog.corpus_places.place")

        assert fake_pyiceberg.call_args.args[0] == "iceberg_catalog"
        assert fake_pyiceberg.call_args.kwargs["warehouse"] == _ACCOUNT
        assert fake_pyiceberg.call_args.kwargs["rest.signing-region"] == _REGION

    def test_glue_binding_signs_with_its_own_region(self, _aws_ctx, fake_pyiceberg):
        binding = CatalogBinding(
            spec=CatalogSpec("prod_glue", CatalogKind.GLUE_DATA_CATALOG),
            aws_account_id="999999999999",
            aws_region="eu-west-1",
        )

        load_iceberg_table("prod_glue.corpus_places.place", catalog_bindings=[binding])

        options = fake_pyiceberg.call_args.kwargs
        assert options["uri"] == "https://glue.eu-west-1.amazonaws.com/iceberg"
        assert options["rest.signing-region"] == "eu-west-1"

    def test_missing_table_returns_none(self, _aws_ctx, fake_pyiceberg):
        fake_pyiceberg.return_value.load_table.side_effect = NoSuchTableError("gone")
        assert load_iceberg_table("iceberg_catalog.corpus_places.place") is None

    def test_unsupported_catalog(self, _aws_ctx, fake_pyiceberg):
        with pytest.raises(ValueError, match="Unsupported Iceberg catalog: other"):
            load_iceberg_table("other.db.t")

    def test_binding_with_bucket_and_account(self, _aws_ctx, fake_pyiceberg):
        binding = CatalogBinding(
            spec=CatalogSpec("prod_s3tables", CatalogKind.S3_TABLES),
            bucket="prod-bucket",
            aws_account_id="999999999999",
            aws_region="eu-west-1",
        )

        load_iceberg_table(
            "prod_s3tables.osm.planet_history", catalog_bindings=[binding]
        )

        warehouse = fake_pyiceberg.call_args.kwargs["warehouse"]
        assert warehouse == "arn:aws:s3tables:eu-west-1:999999999999:bucket/prod-bucket"

    def test_binding_bucket_var_uses_resolver(self, _aws_ctx, fake_pyiceberg):
        binding = CatalogBinding(
            spec=CatalogSpec("prod_s3tables", CatalogKind.S3_TABLES),
            bucket_var="prod_bucket",
        )
        resolve = mock.Mock(return_value="resolved-bucket")

        load_iceberg_table(
            "prod_s3tables.osm.planet_history",
            catalog_bindings=[binding],
            resolve_bucket_var=resolve,
        )

        resolve.assert_called_once_with("prod_bucket")
        assert fake_pyiceberg.call_args.kwargs["warehouse"].endswith("/resolved-bucket")

    def test_binding_bucket_var_requires_resolver(self, _aws_ctx, fake_pyiceberg):
        binding = CatalogBinding(
            spec=CatalogSpec("prod_s3tables", CatalogKind.S3_TABLES),
            bucket_var="prod_bucket",
        )
        with pytest.raises(ValueError, match="resolve_bucket_var is required"):
            load_iceberg_table(
                "prod_s3tables.osm.planet_history", catalog_bindings=[binding]
            )


class TestGetCurrentSnapshotId:
    @pytest.fixture
    def table(self):
        with mock.patch.object(iceberg, "load_iceberg_table") as load:
            yield load.return_value

    def test_current_snapshot(self, table):
        table.current_snapshot.return_value.snapshot_id = 42
        assert get_current_snapshot_id("iceberg_catalog.db.t") == "42"

    def test_branch_snapshot(self, table):
        table.snapshot_by_name.return_value.snapshot_id = 7
        assert get_current_snapshot_id("iceberg_catalog.db.t", branch="ds-1") == "7"
        table.snapshot_by_name.assert_called_once_with("ds-1")

    def test_no_snapshot(self, table):
        table.current_snapshot.return_value = None
        assert get_current_snapshot_id("iceberg_catalog.db.t") is None

    def test_missing_table(self):
        with mock.patch.object(iceberg, "load_iceberg_table", return_value=None):
            assert get_current_snapshot_id("iceberg_catalog.db.t") is None

    def test_forwards_load_arguments(self):
        with mock.patch.object(
            iceberg, "load_iceberg_table", return_value=None
        ) as load:
            get_current_snapshot_id("s3tables_catalog.db.t", bucket="b")
        load.assert_called_once_with(
            "s3tables_catalog.db.t",
            bucket="b",
            catalog_bindings=(),
            resolve_bucket_var=None,
        )


class TestLoadIcebergTableIdentifier:
    @pytest.mark.parametrize("identifier", ["a.b", "a.b.c.d", "table"])
    def test_rejects_identifiers_that_are_not_three_parts(
        self, _aws_ctx, fake_pyiceberg, identifier
    ):
        with pytest.raises(ValueError, match="Expected catalog.database.table"):
            load_iceberg_table(identifier)

    def test_accepts_a_table_ref(self, _aws_ctx, fake_pyiceberg):
        ref = table_ref("geocode_cache")

        load_iceberg_table(ref, bucket="a-bucket")

        fake_pyiceberg.return_value.load_table.assert_called_once_with(
            "geocoder.geocode_cache"
        )


def _tagged_table(**snapshot_ids: int):
    table = mock.Mock()
    table.refs.return_value = {
        tag.replace("_", "-"): mock.Mock(snapshot_id=snapshot_id)
        for tag, snapshot_id in snapshot_ids.items()
    }
    return table


class TestResolveTags:
    def test_maps_tags_to_snapshot_ids(self):
        table = _tagged_table(ds_1=1, ds_2=2)
        assert resolve_tags(table, ["ds-2", "ds-1"]) == {"ds-2": "2", "ds-1": "1"}

    def test_reports_missing_tags_and_the_newest_present(self):
        table = _tagged_table(ds_1=1, ds_2=2, ds_3=3, ds_4=4)
        with pytest.raises(MissingTags) as excinfo:
            resolve_tags(table, ["ds-6", "ds-5"], prefix="ds-")
        assert excinfo.value.missing == ["ds-5", "ds-6"]
        assert excinfo.value.present == ["ds-2", "ds-3", "ds-4"]

    def test_prefix_narrows_the_present_list(self):
        table = _tagged_table(ds_1=1, release_1=2)
        with pytest.raises(MissingTags) as excinfo:
            resolve_tags(table, ["ds-9"], prefix="ds-")
        assert excinfo.value.present == ["ds-1"]
