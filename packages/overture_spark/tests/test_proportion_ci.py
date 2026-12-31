"""Parity of overture_spark.proportion_ci with the core helper."""

import pytest
from overture_core.proportion_ci import wilson_interval as core_wilson_interval

from overture_spark.proportion_ci import wilson_interval

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

pytestmark = [
    pytest.mark.spark,
    pytest.mark.skipif(
        pyspark is None, reason="pyspark not installed; requires the sql-spark extra"
    ),
]


@pytest.fixture(scope="module")
def spark():
    from overture_spark import getSparkSedonaSession

    session = getSparkSedonaSession(
        extra_spark_conf={
            "spark.driver.bindAddress": "127.0.0.1",
            "spark.driver.host": "127.0.0.1",
        }
    )
    yield session
    session.stop()


@pytest.mark.parametrize("z", [1.96, 2.576])
def test_matches_core_helper(spark, z):
    counts = [(80, 100), (1, 3), (999, 1000), (0, 100), (100, 100), (0, 0)]
    df = spark.createDataFrame(counts, "m long, n long")

    rows = df.select("m", "n", wilson_interval("m", df["n"], z).alias("ci")).collect()

    assert len(rows) == len(counts)
    for row in rows:
        expected = core_wilson_interval(row.m, row.n, z)
        assert row.ci.asDict() == pytest.approx(expected._asdict())
        # The bounds at p = 0 and p = 1 are exact, not approximately so.
        if row.m == 0 and row.n:
            assert row.ci.ci_low == 0.0
        if row.m == row.n and row.n:
            assert row.ci.ci_high == 1.0


def test_fractional_counts_match_core_helper(spark):
    df = spark.createDataFrame([(12.5, 37.25)], "m double, n double")

    row = df.select(wilson_interval("m", "n").alias("ci")).collect()[0]

    expected = core_wilson_interval(12.5, 37.25)
    assert row.ci.asDict() == pytest.approx(expected._asdict())


def test_negative_z_raises(spark):
    with pytest.raises(ValueError, match="need z >= 0"):
        wilson_interval("m", "n", z=-1.96)


def test_null_count_gives_null_values(spark):
    df = spark.createDataFrame([(None, 10), (1, None)], "m long, n long")

    rows = df.select(wilson_interval("m", "n").alias("ci")).collect()

    assert [tuple(row.ci) for row in rows] == [(None,) * 4] * 2


@pytest.mark.parametrize(
    # The last pair is equal once cast to double.
    "m, n",
    [(5, 3), (-1, 3), (0, -1), (2**53 + 1, 2**53)],
)
def test_successes_out_of_range_raises(spark, m, n):
    df = spark.createDataFrame([(m, n)], "m long, n long")

    with pytest.raises(Exception, match="need 0 <= successes <= n"):
        df.select(wilson_interval("m", "n")).collect()
