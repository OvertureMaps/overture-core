"""The area an extraction selects, its buffer, and how rows are tested against it.

The area is a ``test_area`` string, validated by ``overture_core.test_area``:
a bbox ``min_lon,min_lat,max_lon,max_lat`` or a ``POLYGON`` / ``MULTIPOLYGON``
WKT in lon/lat. An optional buffer, in degrees, grows it: a bbox stays a box,
expanded on every side, and a WKT polygon is buffered with shapely.

Selection happens in two steps. The engine filters on the bbox column, a
struct with ``xmin``, ``xmax``, ``ymin`` and ``ymax`` as in Overture data, so
Parquet statistics prune row groups. Then each row's geometry (WKB or WKT) is
tested against the buffered area: valid geometries must intersect it, invalid
ones are kept when their envelope does, as in ``overture_spark.test_area``,
and rows with a null or empty geometry are kept on the bbox test alone. A
value that is neither WKB nor WKT fails the extraction rather than being
copied unchecked.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import shapely
from overture_core.test_area import area_polygon_wkt, is_wkt_area, parse_area_envelope
from shapely.errors import ShapelyError
from shapely.geometry.base import BaseGeometry

from overture_testkit.errors import ExtractError

if TYPE_CHECKING:
    import pyarrow as pa

BBOX_FIELDS = ("xmin", "xmax", "ymin", "ymax")
"""Fields of an Overture ``bbox`` struct."""


def quote_identifier(name: str) -> str:
    """Quote a column name for DuckDB and Athena (Trino) SQL."""
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value: object) -> str:
    """Render a string, integer or boolean as a SQL literal.

    Args:
        value: The value.

    Returns:
        The literal.

    Raises:
        ExtractError: For any other type.
    """
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise ExtractError(
        f"cannot match on {value!r}: closure values must be strings, integers or booleans"
    )


@dataclass(frozen=True)
class ExtractArea:
    """A validated area, grown by a buffer.

    Attributes:
        area: The area as given.
        buffer_degrees: The buffer, in degrees.
        geometry: The buffered area.
    """

    area: str
    buffer_degrees: float
    geometry: BaseGeometry

    @classmethod
    def parse(cls, area: str, buffer_degrees: float = 0.0) -> ExtractArea:
        """Validate an area and apply its buffer.

        Args:
            area: A bbox or a ``POLYGON`` / ``MULTIPOLYGON`` WKT.
            buffer_degrees: How far to grow the area, in degrees.

        Returns:
            The buffered area.

        Raises:
            ExtractError: If the area is empty or invalid, or the buffer is
                negative or not finite.
        """
        if not area or not area.strip():
            raise ExtractError(
                "area: is required (a bbox or a POLYGON/MULTIPOLYGON WKT)"
            )
        if not (buffer_degrees >= 0 and buffer_degrees != float("inf")):
            raise ExtractError(
                f"buffer: must be a finite number of degrees >= 0, got {buffer_degrees!r}"
            )
        try:
            min_lon, min_lat, max_lon, max_lat = parse_area_envelope(area)
            wkt = area_polygon_wkt(area)
        except ValueError as exc:
            raise ExtractError(f"area: {exc}") from exc
        if is_wkt_area(area):
            geometry = shapely.from_wkt(wkt)
            if buffer_degrees:
                geometry = geometry.buffer(buffer_degrees)
        else:
            geometry = shapely.box(
                min_lon - buffer_degrees,
                min_lat - buffer_degrees,
                max_lon + buffer_degrees,
                max_lat + buffer_degrees,
            )
        return cls(area.strip(), float(buffer_degrees), geometry)

    @property
    def envelope(self) -> tuple[float, float, float, float]:
        """The buffered area's ``(min_lon, min_lat, max_lon, max_lat)``."""
        min_lon, min_lat, max_lon, max_lat = (float(v) for v in self.geometry.bounds)
        return min_lon, min_lat, max_lon, max_lat

    @property
    def wkt(self) -> str:
        """The buffered area as WKT, at full precision."""
        return str(shapely.to_wkt(self.geometry, rounding_precision=-1))

    def bbox_predicate(self, column: str) -> str:
        """SQL that keeps rows whose bbox struct overlaps the buffered area.

        Args:
            column: The bbox struct column.

        Returns:
            A predicate for DuckDB and Athena.
        """
        min_lon, min_lat, max_lon, max_lat = self.envelope
        name = quote_identifier(column)
        return (
            f"{name}.{quote_identifier('xmin')} <= {max_lon!r} AND "
            f"{name}.{quote_identifier('xmax')} >= {min_lon!r} AND "
            f"{name}.{quote_identifier('ymin')} <= {max_lat!r} AND "
            f"{name}.{quote_identifier('ymax')} >= {min_lat!r}"
        )

    def keep_mask(self, values: list[object], *, has_bbox: bool) -> list[bool]:
        """Which geometries are in the buffered area.

        Args:
            values: WKB bytes, WKT strings or ``None``, one per row.
            has_bbox: Whether the rows already passed the bbox test, so a row
                with a null or empty geometry is kept.

        Returns:
            One flag per row.

        Raises:
            ExtractError: If a value is neither WKB nor WKT.
        """
        area = self.geometry
        shapely.prepare(area)
        keep: list[bool] = []
        for value in values:
            geometry = _read_geometry(value)
            if geometry is None:
                keep.append(has_bbox)
            elif geometry.is_valid:
                keep.append(bool(area.intersects(geometry)))
            else:
                keep.append(bool(area.intersects(shapely.box(*geometry.bounds))))
        return keep

    def filter(
        self, table: pa.Table, *, geometry_column: str | None, has_bbox: bool
    ) -> pa.Table:
        """Keep the rows whose geometry is in the buffered area.

        Args:
            table: Rows that passed the bbox test, if there is a bbox column.
            geometry_column: The geometry column, or ``None`` to keep every row.
            has_bbox: Whether the rows passed the bbox test.

        Returns:
            The kept rows.
        """
        import pyarrow as pa

        if geometry_column is None:
            return table
        mask = self.keep_mask(
            table.column(geometry_column).to_pylist(), has_bbox=has_bbox
        )
        return table.filter(pa.array(mask, type=pa.bool_()))


def _preview(value: object) -> str:
    text = repr(value)
    return text if len(text) <= 60 else text[:57] + "..."


def _read_geometry(value: object) -> BaseGeometry | None:
    if value is None:
        return None
    geometry: object = None
    try:
        if isinstance(value, (bytes, bytearray, memoryview)):
            geometry = shapely.from_wkb(bytes(value))
        elif isinstance(value, str):
            geometry = shapely.from_wkt(value)
    except (ShapelyError, ValueError) as exc:
        raise ExtractError(
            f"a geometry value is neither WKB nor WKT ({exc}): {_preview(value)}; "
            "name the right column with --geometry-column"
        ) from exc
    if not isinstance(geometry, BaseGeometry):
        raise ExtractError(
            f"a geometry value is neither WKB nor WKT: {_preview(value)}"
        )
    return None if geometry.is_empty else geometry
