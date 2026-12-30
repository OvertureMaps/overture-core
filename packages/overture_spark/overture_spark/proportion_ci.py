"""Spark Column form of ``overture_core.proportion_ci``.

Native expressions, so Spark computes the interval without a Python UDF.
``tests/test_proportion_ci.py`` holds the results equal to the core helper's.
"""

from typing import TYPE_CHECKING

from overture_core.proportion_ci import Z_95, ProportionCI

if TYPE_CHECKING:
    from pyspark.sql import Column


def wilson_interval(
    successes: "str | Column", n: "str | Column", z: float = Z_95
) -> "Column":
    """Build the rate, standard error, and Wilson score interval of each row.

    Args:
        successes: Column or column name with the number of successful draws.
        n: Column or column name with the total number of draws.
        z: Critical value used for the interval. Defaults to the 95% value.

    Returns:
        Struct column with the double fields of ``ProportionCI``: ``rate``,
        ``se``, ``ci_low`` and ``ci_high``. All four are NULL when ``n`` is
        zero or either count is NULL.

    Raises:
        pyspark.errors.PySparkException: When an action evaluates a row with
            negative counts or ``successes`` above ``n``.
    """
    from pyspark.sql import functions as F

    m = F.col(successes) if isinstance(successes, str) else successes
    total = F.col(n) if isinstance(n, str) else n
    # Doubles keep total * total from overflowing a long.
    m, total = m.cast("double"), total.cast("double")

    p = m / total
    z2 = z * z
    denom = 1 + z2 / total
    center = (p + z2 / (2 * total)) / denom
    half = z * F.sqrt(p * (1 - p) / total + z2 / (4 * total * total)) / denom
    values = (
        p,
        F.sqrt(p * (1 - p) / total),
        F.when(m == 0, 0.0).otherwise(F.greatest(F.lit(0.0), center - half)),
        F.when(m == total, 1.0).otherwise(F.least(F.lit(1.0), center + half)),
    )

    invalid = (total < 0) | (m < 0) | (m > total)
    # greatest and least skip NULLs, so a NULL count has to be excluded here.
    defined = (total > 0) & F.isnotnull(m)
    error = F.raise_error(
        F.format_string("need 0 <= successes <= n, got successes=%s, n=%s", m, total)
    )
    return F.when(invalid, error).otherwise(
        F.struct(
            *(
                F.when(defined, value).alias(name)
                for name, value in zip(ProportionCI._fields, values, strict=True)
            )
        )
    )
