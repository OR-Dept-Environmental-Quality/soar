"""Build district boundaries as ordered points for the Power BI district report."""

from __future__ import annotations

import math

import geopandas as gpd
import pandas as pd
from shapely.geometry import LineString
from shapely.ops import transform

COLUMNS = ["district_key", "part", "point_order", "latitude", "longitude"]
MIN_PART_SHARE = 0.001  # leaves out offshore rocks and slivers
TOLERANCE_KM = 0.025
MAX_GAP_SHARE = 1 / 400  # longest gap between points, as a share of the boundary
LAT0, LON0 = 44.0, -120.5
KM_LAT = 111.13
KM_LON = 111.32 * math.cos(math.radians(LAT0))


def _to_km(lon, lat, z=None):
    return (lon - LON0) * KM_LON, (lat - LAT0) * KM_LAT


def _rings(geometry):
    parts = sorted(getattr(geometry, "geoms", [geometry]), key=lambda p: -p.area)
    for part in parts:
        if part.area >= MIN_PART_SHARE * geometry.area:
            yield part.exterior.simplify(TOLERANCE_KM)
            for hole in part.interiors:
                yield hole.simplify(TOLERANCE_KM)


def build_outline(house_path, senate_path):
    rows = []
    for path, prefix, count in ((house_path, "H", 60), (senate_path, "S", 30)):
        layer = gpd.read_file(path).to_crs("EPSG:4326")
        keys = prefix + layer["GEOID"].str[-2:]
        expected = {f"{prefix}{n:02}" for n in range(1, count + 1)}
        if len(layer) != count or set(keys) != expected:
            raise ValueError(
                f"{path} does not hold districts {prefix}01-{prefix}{count}"
            )
        for key, geometry in zip(keys, layer.geometry):
            lines = list(_rings(transform(_to_km, geometry)))
            gap = sum(line.length for line in lines) * MAX_GAP_SHARE
            for part, line in enumerate(lines, 1):
                points = LineString(line.coords).segmentize(gap).coords
                rows.extend(
                    (
                        key,
                        part,
                        order,
                        round(y / KM_LAT + LAT0, 5),
                        round(x / KM_LON + LON0, 5),
                    )
                    for order, (x, y) in enumerate(points, 1)
                )
    return pd.DataFrame(sorted(rows), columns=COLUMNS)
