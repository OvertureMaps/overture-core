"""Standard error and Wilson score interval for a simple-random-sample proportion."""

import math
from typing import NamedTuple

Z_95 = 1.96


class ProportionCI(NamedTuple):
    """Wilson score interval values for a sampled proportion.

    Attributes:
        rate: Observed success proportion.
        se: Standard error of the observed proportion.
        ci_low: Lower Wilson interval bound.
        ci_high: Upper Wilson interval bound.
    """

    rate: float | None
    se: float | None
    ci_low: float | None
    ci_high: float | None


def wilson_interval(successes: float, n: float, z: float = Z_95) -> ProportionCI:
    """Calculate the rate, standard error, and Wilson score interval.

    All values are None when n is zero. The interval stays within [0, 1], and
    the lower bound at p = 0 and the upper bound at p = 1 are exact to avoid
    floating-point overshoot.

    Args:
        successes: Number of successful draws. May be fractional, such as a
            weighted rate times an effective sample size.
        n: Total number of draws, or an effective sample size.
        z: Critical value used for the interval. Defaults to the 95% value.

    Returns:
        Observed rate, standard error, lower bound, and upper bound.

    Raises:
        ValueError: If the counts are negative or not finite, successes exceeds
            n, or z is negative.
    """
    # A negative z would swap the bounds. `not >=` also rejects NaN.
    if not z >= 0:
        raise ValueError(f"need z >= 0, got z={z}")
    if not 0 <= successes <= n < math.inf:
        raise ValueError(f"need 0 <= successes <= n, got successes={successes}, n={n}")
    if n == 0:
        return ProportionCI(None, None, None, None)
    p = successes / n
    se = math.sqrt(p * (1 - p) / n)
    z2 = z * z
    denom = 1 + z2 / n
    center = (p + z2 / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z2 / (4 * n * n)) / denom
    low = 0.0 if successes == 0 else max(0.0, center - half)
    high = 1.0 if successes == n else min(1.0, center + half)
    return ProportionCI(p, se, low, high)
