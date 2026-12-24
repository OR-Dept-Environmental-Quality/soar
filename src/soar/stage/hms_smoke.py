"""Spatial HMS smoke observations and descriptive DV companion summaries."""

from __future__ import annotations

import logging
from datetime import timedelta, timezone

import geopandas as gpd
import pandas as pd

from soar.utils import normalize_site_codes

logger = logging.getLogger(__name__)
SMOKE_COLUMNS = ["site_code", "date_local", "smoke_level"]
DV_SMOKE_COLUMNS = [
    "site_code",
    "year",
    "hms_smoke_days",
    "pm25_days",
    "hms_known_days",
    "hms_unknown_days",
    "hms_coverage_complete",
]
DENSITY_RANK = {"Light": 1, "Medium": 2, "Heavy": 3}


def monitor_points(sites: pd.DataFrame) -> gpd.GeoDataFrame:
    """Transform documented site coordinates to WGS84; never guess a datum."""
    sites = sites.copy()
    sites["site_code"] = normalize_site_codes(sites["site_code"])
    if sites["site_code"].isna().any() or sites["site_code"].duplicated().any():
        raise ValueError("HMS site identifiers must be nonempty and unique")
    latitude = pd.to_numeric(sites["latitude"], errors="raise")
    longitude = pd.to_numeric(sites["longitude"], errors="raise")
    datum = sites["datum"].fillna("").str.upper().str.replace(" ", "", regex=False)
    supported = {"WGS84": 4326, "WGS1984": 4326, "NAD83": 4269, "NAD27": 4267}
    valid = (
        latitude.between(-90, 90)
        & longitude.between(-180, 180)
        & datum.isin(supported)
    )
    if not valid.all():
        logger.warning(
            "HMS coverage is unknown for sites without valid coordinates/datum: %s",
            sites.loc[~valid, "site_code"].tolist(),
        )
    frames = []
    for name, epsg in supported.items():
        selected = valid & datum.eq(name)
        if selected.any():
            frames.append(
                gpd.GeoDataFrame(
                    sites.loc[selected, ["site_code"]],
                    geometry=gpd.points_from_xy(
                        longitude[selected], latitude[selected]
                    ),
                    crs=f"EPSG:{epsg}",
                ).to_crs("EPSG:4326")
            )
    if not frames:
        raise ValueError("No sites have documented coordinates for HMS matching")
    return gpd.GeoDataFrame(pd.concat(frames, ignore_index=True), crs="EPSG:4326")


def polygon_smoke_days(
    polygons: gpd.GeoDataFrame, points: gpd.GeoDataFrame
) -> pd.DataFrame:
    """Use UTC observation intervals in fixed UTC-08 local-standard days."""
    if polygons.crs is None or points.crs is None:
        raise ValueError("HMS polygons and site points require a documented CRS")
    if polygons.empty:
        return pd.DataFrame(columns=SMOKE_COLUMNS)
    if not polygons["Density"].isin(DENSITY_RANK).all():
        raise ValueError("Unknown HMS smoke density")
    polygons = polygons[["Start", "End", "Density", "geometry"]].to_crs(points.crs)
    if polygons.geometry.isna().any() or polygons.geometry.is_empty.any():
        raise ValueError("HMS contains missing or empty polygon geometry")
    invalid = ~polygons.geometry.is_valid
    if invalid.any():
        logger.warning(
            "Repairing %d invalid HMS polygon geometries with make_valid",
            int(invalid.sum()),
        )
        polygons.loc[invalid, "geometry"] = polygons.loc[invalid, "geometry"].make_valid()
        if not polygons.geometry.is_valid.all() or polygons.geometry.is_empty.any():
            raise ValueError("HMS polygon geometry repair failed")
    start = pd.to_datetime(
        polygons["Start"], format="%Y%j %H%M", errors="raise", utc=True
    )
    end = pd.to_datetime(
        polygons["End"], format="%Y%j %H%M", errors="raise", utc=True
    )
    if end.lt(start).any():
        raise ValueError("HMS observation ends before it starts")
    local = timezone(timedelta(hours=-8))
    polygons = polygons.assign(
        _first=start.dt.tz_convert(local).dt.tz_localize(None).dt.normalize(),
        _last=end.dt.tz_convert(local).dt.tz_localize(None).dt.normalize(),
    )
    matched = gpd.sjoin(points, polygons, how="inner", predicate="intersects")
    if matched.empty:
        return pd.DataFrame(columns=SMOKE_COLUMNS)
    matched["date_local"] = [
        pd.date_range(first, last)
        for first, last in zip(matched["_first"], matched["_last"])
    ]
    result = pd.DataFrame(matched.explode("date_local"))
    result["date_local"] = pd.to_datetime(result["date_local"]).dt.strftime("%Y-%m-%d")
    result["smoke_level"] = result["Density"]
    result["_rank"] = result["smoke_level"].map(DENSITY_RANK)
    return (
        result.sort_values(["site_code", "date_local", "_rank"])
        .drop_duplicates(["site_code", "date_local"], keep="last")[SMOKE_COLUMNS]
        .reset_index(drop=True)
    )


def summarize_dv_smoke(dv: pd.DataFrame, aqi: pd.DataFrame) -> pd.DataFrame:
    """Count observed HMS overlap on PM2.5 AQI days, not DV-creditable samples."""
    keys = dv[["site_code", "year"]].copy()
    keys["site_code"] = normalize_site_codes(keys["site_code"])
    keys["year"] = pd.to_numeric(keys["year"], errors="raise").astype("Int64")
    if keys.isna().any().any() or keys.duplicated().any():
        raise ValueError("DV smoke summary requires unique, nonempty site/year keys")
    daily = aqi[["site_code", "date_local", "pm25_aqi", "hms_smoke_tag"]].copy()
    daily["site_code"] = normalize_site_codes(daily["site_code"])
    daily["date_local"] = pd.to_datetime(daily["date_local"], errors="raise")
    if daily[["site_code", "date_local"]].isna().any().any():
        raise ValueError("AQI smoke summary has missing site/date keys")
    if daily.duplicated(["site_code", "date_local"]).any():
        raise ValueError("AQI smoke summary has duplicate site/date keys")
    daily = daily[pd.to_numeric(daily["pm25_aqi"], errors="raise").notna()].copy()
    daily["year"] = daily["date_local"].dt.year
    tags = daily["hms_smoke_tag"].astype("boolean")
    daily["_smoke"] = tags.fillna(False)
    daily["_known"] = tags.notna()
    grouped = daily.groupby(["site_code", "year"], as_index=False).agg(
        hms_smoke_days=("_smoke", "sum"),
        pm25_days=("_known", "size"),
        hms_known_days=("_known", "sum"),
    )
    result = keys.merge(grouped, on=["site_code", "year"], how="left", validate="one_to_one")
    for column in ["hms_smoke_days", "pm25_days", "hms_known_days"]:
        result[column] = result[column].fillna(0).astype("Int64")
    result["hms_unknown_days"] = result["pm25_days"] - result["hms_known_days"]
    result["hms_smoke_days"] = result["hms_smoke_days"].where(result["hms_known_days"].gt(0))
    result["hms_coverage_complete"] = result["pm25_days"].gt(0) & result["hms_unknown_days"].eq(0)
    return result[DV_SMOKE_COLUMNS]
