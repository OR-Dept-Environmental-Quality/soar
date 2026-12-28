"""Assign permitted facilities to legislative districts."""

from __future__ import annotations

import logging

import geopandas as gpd
import pandas as pd

from soar import config

logger = logging.getLogger(__name__)


def run_consolidation():
    gpkg = config.INPUT_ROOT / "raw" / "reference" / "geo" / "reference.gpkg"
    # Maintained by hand, not built by SOAR, so it is read from the input root.
    path = config.INPUT_ROOT / "staged" / "dim_point_sources" / "dim_points.xlsx"
    if not gpkg.is_file():
        print("skipped: reference.gpkg not found, run soar run reference")
        return
    if not path.is_file():
        print(f"skipped: {path} not found")
        return
    facilities = pd.read_excel(path, dtype={"Source #": str})
    required = {"Source #", "Lat", "Long"}
    if not required.issubset(facilities.columns):
        raise ValueError(
            f"dim_points is missing columns: {sorted(required - set(facilities.columns))}"
        )
    number = facilities["Source #"].str.strip()
    if number.isna().any() or number.eq("").any() or number.duplicated().any():
        raise ValueError("dim_points Source # must be nonempty and unique")
    lat = pd.to_numeric(facilities["Lat"], errors="coerce").fillna(0)
    lon = pd.to_numeric(facilities["Long"], errors="coerce").fillna(0)
    located = (lat != 0) & (lon != 0)
    result = pd.DataFrame({"source_number": number[located]})
    points = gpd.GeoDataFrame(
        result.copy(),
        geometry=gpd.points_from_xy(lon[located], lat[located]),
        crs="EPSG:4326",
    ).to_crs("EPSG:2992")
    for layer_name, column in (
        ("district_house", "house_district_key"),
        ("district_senate", "senate_district_key"),
    ):
        layer = gpd.read_file(gpkg, layer=layer_name)
        if layer.crs is None or layer.crs.to_epsg() != 2992:
            raise ValueError(f"Invalid CRS for reference layer {layer_name}")
        joined = gpd.sjoin(
            points,
            layer[["district_key", "geometry"]],
            how="left",
            predicate="intersects",
        )
        joined = joined.sort_values(["source_number", "district_key"])
        mapped = joined.drop_duplicates("source_number").set_index("source_number")
        result[column] = result["source_number"].map(mapped["district_key"]).fillna("")
    unmatched = result[["house_district_key", "senate_district_key"]].eq("").any(axis=1)
    for source in result.loc[unmatched, "source_number"]:
        logger.warning("Facility %s is outside a House or Senate district", source)
    output = config.ROOT / "staged" / "dim_geography"
    output.mkdir(parents=True, exist_ok=True)
    result.sort_values("source_number").to_csv(
        output / "bridge_point_source_district.csv", index=False, lineterminator="\n"
    )
    print(
        f"Facilities: {(~unmatched).sum()} assigned, {(~located).sum()} without a location, "
        f"{unmatched.sum()} outside a district"
    )
