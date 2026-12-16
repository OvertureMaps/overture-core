"""Generic Python string helpers."""

from typing import overload


@overload
def parse_csv_list(value: str, *, drop_empty: bool = False) -> list[str]: ...


@overload
def parse_csv_list(value: object, *, drop_empty: bool = False) -> object: ...


def parse_csv_list(
    value: str | object, *, drop_empty: bool = False
) -> object | list[str]:
    """Split a comma-separated string or pass through a pre-parsed value.

    Args:
        value: A comma-separated string or an already parsed value.
        drop_empty: Whether blank segments are omitted from the result.

    Returns:
        A list for string input, or the original pre-parsed value unchanged.
    """
    if isinstance(value, str):
        parts = (item.strip().strip("'\"") for item in value.split(","))
        return [item for item in parts if item] if drop_empty else list(parts)
    return value
