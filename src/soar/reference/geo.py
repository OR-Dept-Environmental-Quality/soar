"""Geographic loading and reference geometry output."""

from __future__ import annotations

from pathlib import Path

import geopandas as gpd
from pyproj import CRS

from soar.paths import OPS_DIR

REFERENCE_CRS = "EPSG:2992"


def load_layers(files: dict) -> tuple:
    expected = CRS.from_epsg(2992)
    if CRS.from_wkt((Path(OPS_DIR) / "dimRegions.prj").read_text()) != expected:
        raise ValueError("ops/dimRegions.prj does not match EPSG:2992")
    layers = []
    for kind, prefix in (("sldl", "H"), ("sldu", "S"), ("tract", None)):
        layer = gpd.read_file(files[kind]).to_crs(expected)
        if layer.crs != expected:
            raise ValueError(f"{kind} is not EPSG:2992")
        if prefix:
            layer["district_key"] = prefix + layer["GEOID"].str[-2:]
            layer = layer.sort_values("district_key").reset_index(drop=True)
        else:
            layer["tract_geoid"] = layer["GEOID"]
            layer = layer.sort_values("tract_geoid").reset_index(drop=True)
        layers.append(layer)
    return tuple(layers)


def write_geometry(root: Path, house, senate, tracts) -> None:
    root.mkdir(parents=True, exist_ok=True)
    gpkg = root / "reference.gpkg"
    if gpkg.exists():
        gpkg.unlink()
    for name, layer, key in (
        ("district_house", house, "district_key"),
        ("district_senate", senate, "district_key"),
        ("tract", tracts, "tract_geoid"),
    ):
        data = layer[[key, "geometry"]]
        data.to_file(gpkg, layer=name, driver="GPKG")
        simplified = data.to_crs("EPSG:4326").copy()
        simplified.geometry = simplified.geometry.simplify(
            0.0001, preserve_topology=True
        )
        path = root / f"{name}.geojson"
        simplified.to_file(path, driver="GeoJSON")
        print(f"{path.name}: {path.stat().st_size} bytes")
