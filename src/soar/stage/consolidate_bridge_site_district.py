"""Assign monitoring sites to legislative districts and census tracts."""

from __future__ import annotations

import logging

import geopandas as gpd
import pandas as pd

from soar import config

logger = logging.getLogger(__name__)


def run_consolidation():
    gpkg = config.INPUT_ROOT / "raw" / "reference" / "geo" / "reference.gpkg"
    if not gpkg.is_file():
        print("skipped: reference.gpkg not found, run soar run reference")
        return
    path = config.ROOT / "staged" / "dim_sites" / "dim_sites.csv"
    sites = pd.read_csv(path, dtype={"site_code": str})
    required = {"site_code", "latitude", "longitude", "datum"}
    if not required.issubset(sites.columns):
        raise ValueError(
            f"dim_sites is missing columns: {sorted(required - set(sites.columns))}"
        )
    if sites.site_code.isna().any() or sites.site_code.duplicated().any():
        raise ValueError("dim_sites site_code must be nonempty and unique")
    invalid_datum = ~sites.datum.fillna("").astype(str).str.upper().str.replace(
        " ", "", regex=False
    ).isin(["WGS84", "WGS1984"])
    for code in sites.loc[invalid_datum, "site_code"]:
        logger.warning(
            "Site %s has a blank or non-WGS84 datum; treating as WGS84", code
        )
    lat = pd.to_numeric(sites.latitude, errors="coerce")
    lon = pd.to_numeric(sites.longitude, errors="coerce")
    result = pd.DataFrame({"site_code": sites.site_code})
    for col in ("house_district_key", "senate_district_key", "tract_geoid"):
        result[col] = ""
    has_coordinates = lat.notna() & lon.notna()
    result["match_status"] = "no_coordinates"
    result.loc[has_coordinates, "match_status"] = "outside_oregon"
    valid = has_coordinates & lat.between(-90, 90) & lon.between(-180, 180)
    points = gpd.GeoDataFrame(
        {"site_code": sites.loc[valid, "site_code"]},
        geometry=gpd.points_from_xy(lon[valid], lat[valid]),
        crs="EPSG:4326",
    ).to_crs("EPSG:2992")
    for layer_name, key, column in (
        ("district_house", "district_key", "house_district_key"),
        ("district_senate", "district_key", "senate_district_key"),
        ("tract", "tract_geoid", "tract_geoid"),
    ):
        layer = gpd.read_file(gpkg, layer=layer_name)
        if layer.crs is None or layer.crs.to_epsg() != 2992:
            raise ValueError(f"Invalid CRS for reference layer {layer_name}")
        joined = gpd.sjoin(
            points, layer[[key, "geometry"]], how="left", predicate="intersects"
        )
        joined = joined.sort_values(["site_code", key]).drop_duplicates("site_code")
        mapped = joined.set_index("site_code")[key]
        result[column] = result.site_code.map(mapped).fillna("")
    assigned = (
        result[["house_district_key", "senate_district_key", "tract_geoid"]] != ""
    )
    matched = assigned.all(axis=1)
    incomplete = assigned.any(axis=1) & ~matched
    if incomplete.any():
        raise ValueError(
            "Sites matched only some reference layers: "
            + ", ".join(result.loc[incomplete, "site_code"])
        )
    result.loc[matched, "match_status"] = "matched"
    result.loc[
        ~matched, ["house_district_key", "senate_district_key", "tract_geoid"]
    ] = ""
    output = config.ROOT / "staged" / "dim_geography"
    output.mkdir(parents=True, exist_ok=True)
    result.sort_values("site_code").to_csv(
        output / "bridge_site_district.csv", index=False, lineterminator="\n"
    )
    print(f"Site match counts: {result.match_status.value_counts().to_dict()}")
