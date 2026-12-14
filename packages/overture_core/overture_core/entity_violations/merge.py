"""Engine-neutral Violation Store merge helpers."""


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
        parts = (v.strip().strip("'\"") for v in value.split(","))
        return [v for v in parts if v] if drop_empty else list(parts)
    return value
