"""Small Overture-shaped Parquet sources for extraction tests."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import shapely

BBOX = pa.struct(
    [
        ("xmin", pa.float32()),
        ("xmax", pa.float32()),
        ("ymin", pa.float32()),
        ("ymax", pa.float32()),
    ]
)
GEO = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {
        "geometry": {
            "encoding": "WKB",
            "geometry_types": [],
            "bbox": [-180.0, -90.0, 180.0, 90.0],
            "covering": {
                "bbox": {
                    "xmin": ["bbox", "xmin"],
                    "ymin": ["bbox", "ymin"],
                    "xmax": ["bbox", "xmax"],
                    "ymax": ["bbox", "ymax"],
                }
            },
        }
    },
}
VERSION = "2026-12-01"
RUN = "20261201T000000"


def _bbox(geometry: shapely.Geometry) -> dict[str, float]:
    xmin, ymin, xmax, ymax = geometry.bounds
    return {"xmin": xmin, "xmax": xmax, "ymin": ymin, "ymax": ymax}


def _table(
    rows: list[dict[str, object]], fields: list[tuple[str, pa.DataType]]
) -> pa.Table:
    schema = pa.schema(fields, metadata={b"geo": json.dumps(GEO).encode()})
    return pa.Table.from_pylist(rows, schema=schema)


def places(points: list[tuple[str, float, float]]) -> pa.Table:
    """Places at ``(id, lon, lat)``."""
    rows = []
    for place_id, lon, lat in points:
        point = shapely.Point(lon, lat)
        rows.append(
            {
                "id": place_id,
                "version": 1,
                "bbox": _bbox(point),
                "geometry": shapely.to_wkb(point),
                "names": {"primary": f"place {place_id}"},
                "confidence": 0.5,
            }
        )
    return _table(
        rows,
        [
            ("id", pa.string()),
            ("version", pa.int32()),
            ("bbox", BBOX),
            ("geometry", pa.binary()),
            ("names", pa.struct([("primary", pa.string())])),
            ("confidence", pa.float64()),
        ],
    )


def segments(lines: list[tuple[str, list[tuple[float, float]], list[str]]]) -> pa.Table:
    """Segments ``(id, coordinates, connector ids)``."""
    rows = []
    for segment_id, coordinates, connector_ids in lines:
        line = shapely.LineString(coordinates)
        rows.append(
            {
                "id": segment_id,
                "bbox": _bbox(line),
                "geometry": shapely.to_wkb(line),
                "connectors": [
                    {"connector_id": c, "at": float(i)}
                    for i, c in enumerate(connector_ids)
                ],
            }
        )
    return _table(
        rows,
        [
            ("id", pa.string()),
            ("bbox", BBOX),
            ("geometry", pa.binary()),
            (
                "connectors",
                pa.list_(
                    pa.struct([("connector_id", pa.string()), ("at", pa.float64())])
                ),
            ),
        ],
    )


def connectors(points: list[tuple[str, float, float]]) -> pa.Table:
    """Connectors at ``(id, lon, lat)``."""
    rows = [
        {
            "id": connector_id,
            "bbox": _bbox(shapely.Point(lon, lat)),
            "geometry": shapely.to_wkb(shapely.Point(lon, lat)),
        }
        for connector_id, lon, lat in points
    ]
    return _table(
        rows, [("id", pa.string()), ("bbox", BBOX), ("geometry", pa.binary())]
    )


def write_files(directory: Path, table: pa.Table, files: int = 1) -> list[Path]:
    """Split rows across ``files`` Parquet files, plus a Spark ``_SUCCESS`` marker."""
    directory.mkdir(parents=True, exist_ok=True)
    paths = []
    size = -(-table.num_rows // files) if table.num_rows else 0
    for index in range(files):
        path = directory / f"part-{index:05d}-abc.c000.zstd.parquet"
        pq.write_table(table.slice(index * size, size), path, row_group_size=2)
        paths.append(path)
    (directory / "_SUCCESS").write_text("")
    return paths


def bundle(
    root: Path,
    datasets: dict[str, pa.Table],
    *,
    version: str = VERSION,
    run: str = RUN,
    metadata: bool = True,
    files: int = 1,
) -> Path:
    """An Overture-style bundle; returns its ``data`` directory."""
    run_dir = root / f"version={version}" / f"run={run}"
    for relative, table in datasets.items():
        write_files(run_dir / "data" / relative, table, files=files)
    if metadata:
        (run_dir / "metadata.json").write_text(
            json.dumps({"status": "success", "run": run})
        )
        (run_dir / "success").write_text("")
    return run_dir / "data"


PLACES = [
    ("p1", 10.10, 20.10),
    ("p2", 10.20, 20.20),
    ("p3", 10.90, 20.90),
    ("p4", 11.50, 21.50),
    ("p5", 10.55, 20.55),
]
"""Places: p1, p2, p5 and p3 are inside 10,20,11,21; p4 is outside."""
