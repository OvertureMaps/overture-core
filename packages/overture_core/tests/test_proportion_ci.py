"""Tests for overture_core.proportion_ci."""

import math

import pytest

from overture_core.proportion_ci import wilson_interval


def _direct(m: float, n: float, z: float = 1.96) -> tuple[float, float, float, float]:
    """Textbook SE and Wilson score interval, written out independently."""
    p = m / n
    se = math.sqrt(p * (1 - p) / n)
    center = (m + z**2 / 2) / (n + z**2)
    half = z * math.sqrt(n) / (n + z**2) * math.sqrt(p * (1 - p) + z**2 / (4 * n))
    return p, se, center - half, center + half


@pytest.mark.parametrize(
    "m, n", [(80, 100), (1, 3), (50, 100), (999, 1000), (12.5, 37.25)]
)
def test_wilson_matches_direct_formula(m: float, n: float) -> None:
    assert tuple(wilson_interval(m, n)) == pytest.approx(_direct(m, n))


def test_custom_z() -> None:
    assert tuple(wilson_interval(80, 100, z=2.576)) == pytest.approx(
        _direct(80, 100, 2.576)
    )


def test_n_zero_is_null() -> None:
    assert tuple(wilson_interval(0, 0)) == (None, None, None, None)


def test_p_zero() -> None:
    ci = wilson_interval(0, 100)
    assert ci.rate == 0.0
    assert ci.se == 0.0
    assert ci.ci_low == 0.0
    assert ci.ci_high == pytest.approx(1.96**2 / (100 + 1.96**2))


def test_p_one() -> None:
    ci = wilson_interval(100, 100)
    assert ci.rate == 1.0
    assert ci.se == 0.0
    assert ci.ci_low == pytest.approx(100 / (100 + 1.96**2))
    assert ci.ci_high == 1.0


@pytest.mark.parametrize("z", [-1.96, float("nan")])
def test_negative_z_raises(z: float) -> None:
    with pytest.raises(ValueError, match="need z >= 0"):
        wilson_interval(80, 100, z=z)


@pytest.mark.parametrize(
    "m, n",
    [
        (5, 3),
        (-1, 3),
        (1, 0),
        (-1, 0),
        (0, -1),
        (math.nan, 3),
        (1, math.nan),
        (1, math.inf),
    ],
)
def test_successes_out_of_range_raises(m: float, n: float) -> None:
    with pytest.raises(ValueError):
        wilson_interval(m, n)
