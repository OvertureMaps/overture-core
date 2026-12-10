"""Unit tests for the SQL-string UUID generators.

`TestSparkDialectMatchesPython` is the "cheap CI" check: it runs the
generated Spark-dialect SQL against DuckDB (no JVM required) and asserts it
reproduces `generate_uuid3`/`generate_uuid5`'s output exactly. DuckDB's
`md5()`/`sha1()` return lowercase hex strings directly, matching documented
Spark semantics, so it is a fast, dependency-light stand-in for a real Spark
session; genuine Spark/Trino syntax is exercised separately in CI, in the
engine-specific integration job.
"""

import uuid
from uuid import UUID

import duckdb
import pytest

from overture_core.uuids import generate_uuid3, generate_uuid5
from overture_core.uuids_sql import (
    generate_uuid3_sql,
    generate_uuid4_sql,
    generate_uuid5_sql,
)

NAMESPACE_DNS = UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
NAMES = ["example.com", "overture maps", "", "unicode-\u00e9\u00e8-name"]

# Reference outputs computed with Java 17 `UUID.nameUUIDFromBytes(s.getBytes(UTF_8))`.
JAVA_NAME_UUID_FROM_BYTES = [
    ("example.com", "5ababd60-3b22-3803-82dd-8d83498e5172"),
    ("overture maps", "62958b76-02cb-3504-81e6-88d889eaf523"),
    ("", "d41d8cd9-8f00-3204-a980-0998ecf8427e"),
    ("unicode-\u00e9\u00e8-name", "b6920bcc-8ccd-31f4-bdd0-6422cad032a2"),
    ("country#true#true#div-1#div-2#None#", "9e4e72cd-a7d2-3f0b-8218-9931b9d527d3"),
]


class TestGenerateUuid3Sql:
    """Structural checks on the generated SQL, no engine required."""

    def test_returns_str(self):
        assert isinstance(generate_uuid3_sql(NAMESPACE_DNS, "name"), str)

    def test_defaults_to_spark(self):
        assert generate_uuid3_sql(NAMESPACE_DNS, "name") == generate_uuid3_sql(
            NAMESPACE_DNS, "name", engine="spark"
        )

    def test_spark_uses_md5_unhex_encode(self):
        sql = generate_uuid3_sql(NAMESPACE_DNS, "name", engine="spark")
        assert "md5(" in sql
        assert "unhex(" in sql
        assert "encode(name, 'UTF-8')" in sql

    def test_trino_uses_md5_from_hex_to_utf8(self):
        sql = generate_uuid3_sql(NAMESPACE_DNS, "name", engine="trino")
        assert "to_hex(md5(" in sql
        assert "from_hex(" in sql
        assert "to_utf8(name)" in sql

    def test_spark_without_namespace_omits_unhex(self):
        sql = generate_uuid3_sql(None, "name", engine="spark")
        assert "lower(md5(encode(name, 'UTF-8')))" in sql
        assert "unhex(" not in sql
        assert "||" not in sql

    def test_trino_without_namespace_omits_from_hex(self):
        sql = generate_uuid3_sql(None, "name", engine="trino")
        assert "lower(to_hex(md5(to_utf8(name))))" in sql
        assert "from_hex(" not in sql
        assert "concat(from_hex(" not in sql

    def test_embeds_namespace_as_hex_literal(self):
        sql = generate_uuid3_sql(NAMESPACE_DNS, "name", engine="spark")
        assert NAMESPACE_DNS.hex in sql

    def test_embeds_name_sql_verbatim(self):
        sql = generate_uuid3_sql(NAMESPACE_DNS, "concat(a, b)", engine="spark")
        assert "concat(a, b)" in sql

    def test_unsupported_engine_raises(self):
        with pytest.raises(ValueError, match="Unsupported engine"):
            generate_uuid3_sql(NAMESPACE_DNS, "name", engine="postgres")


class TestGenerateUuid5Sql:
    """Structural checks on the generated SQL, no engine required."""

    def test_spark_uses_sha1_unhex_encode(self):
        sql = generate_uuid5_sql(NAMESPACE_DNS, "name", engine="spark")
        assert "sha1(" in sql
        assert "unhex(" in sql
        assert "encode(name, 'UTF-8')" in sql

    def test_trino_uses_sha1_from_hex_to_utf8(self):
        sql = generate_uuid5_sql(NAMESPACE_DNS, "name", engine="trino")
        assert "to_hex(sha1(" in sql
        assert "from_hex(" in sql
        assert "to_utf8(name)" in sql

    def test_differs_from_uuid3_sql(self):
        assert generate_uuid3_sql(NAMESPACE_DNS, "name") != generate_uuid5_sql(
            NAMESPACE_DNS, "name"
        )

    def test_unsupported_engine_raises(self):
        with pytest.raises(ValueError, match="Unsupported engine"):
            generate_uuid5_sql(NAMESPACE_DNS, "name", engine="postgres")


class TestGenerateUuid4Sql:
    """generate_uuid4_sql just wraps each engine's native uuid() builtin."""

    def test_spark_is_bare_uuid_call(self):
        assert generate_uuid4_sql(engine="spark") == "uuid()"

    def test_trino_casts_uuid_to_varchar(self):
        assert generate_uuid4_sql(engine="trino") == "cast(uuid() as varchar)"

    def test_unsupported_engine_raises(self):
        with pytest.raises(ValueError, match="Unsupported engine"):
            generate_uuid4_sql(engine="postgres")


class TestSparkDialectMatchesPython:
    """Executes the generated Spark-dialect SQL against DuckDB.

    DuckDB's single-argument `encode(string)` differs from Spark's two-arg
    `encode(string, charset)`; the charset argument is stripped before
    execution here since this test targets digest-construction parity, not
    the literal generated SQL text (the real Spark syntax is exercised by
    the engine-specific CI job).
    """

    @pytest.fixture(scope="class")
    @classmethod
    def con(cls):
        return duckdb.connect()

    @pytest.mark.parametrize("name", NAMES)
    def test_uuid3_sql_matches_generate_uuid3(self, con, name):
        expected = generate_uuid3(NAMESPACE_DNS, name)
        sql = generate_uuid3_sql(NAMESPACE_DNS, "name_col", engine="spark").replace(
            ", 'UTF-8')", ")"
        )
        got = con.execute(
            f"select {sql} from (select ? as name_col)", [name]
        ).fetchone()[0]
        assert got == expected

    @pytest.mark.parametrize("name", NAMES)
    def test_uuid5_sql_matches_generate_uuid5(self, con, name):
        expected = generate_uuid5(NAMESPACE_DNS, name)
        sql = generate_uuid5_sql(NAMESPACE_DNS, "name_col", engine="spark").replace(
            ", 'UTF-8')", ")"
        )
        got = con.execute(
            f"select {sql} from (select ? as name_col)", [name]
        ).fetchone()[0]
        assert got == expected

    def test_other_namespace_still_matches(self, con):
        namespace = uuid.UUID("3d6a33ba-1abe-4aaa-abcd-5aa7ccb6ca42")
        expected = generate_uuid3(namespace, "example.com")
        sql = generate_uuid3_sql(namespace, "name_col", engine="spark").replace(
            ", 'UTF-8')", ")"
        )
        got = con.execute(
            f"select {sql} from (select ? as name_col)", ["example.com"]
        ).fetchone()[0]
        assert got == expected

    @pytest.mark.parametrize(("name", "expected"), JAVA_NAME_UUID_FROM_BYTES)
    def test_uuid3_sql_without_namespace_spark_matches_java(self, con, name, expected):
        sql = generate_uuid3_sql(None, "name_col", engine="spark").replace(
            ", 'UTF-8')", ")"
        )
        got = con.execute(
            f"select {sql} from (select ? as name_col)", [name]
        ).fetchone()[0]
        assert got == expected

    @pytest.mark.parametrize(("name", "expected"), JAVA_NAME_UUID_FROM_BYTES)
    def test_uuid3_sql_without_namespace_trino_matches_java(self, con, name, expected):
        # DuckDB's md5(BLOB) returns hex directly, whereas Trino returns varbinary
        # and wraps it in to_hex(). Translate the digest call to verify the full
        # Trino SQL expression produces the same UUID bytes as Java's
        # UUID.nameUUIDFromBytes; unmodified Trino SQL runs in test_uuids_sql_engines.py.
        sql = generate_uuid3_sql(None, "name_col", engine="trino").replace(
            "to_hex(md5(to_utf8(name_col)))", "md5(encode(name_col))"
        )
        got = con.execute(
            f"select {sql} from (select ? as name_col)", [name]
        ).fetchone()[0]
        assert got == expected
