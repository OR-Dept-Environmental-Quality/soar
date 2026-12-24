"""HMS temporal/spatial matching and descriptive DV smoke summaries."""

import geopandas as gpd
import pandas as pd
from shapely.geometry import Point, Polygon, box

from soar.stage.hms_smoke import monitor_points, polygon_smoke_days, summarize_dv_smoke


def test_hms_uses_local_standard_days_and_highest_overlapping_density():
    points = monitor_points(pd.DataFrame({
        "site_code": ["410510080.0"],
        "latitude": [45.0],
        "longitude": [-123.0],
        "datum": ["WGS84"],
    }))
    polygons = gpd.GeoDataFrame({
        "Start": ["2026153 0000", "2026153 0300"],
        "End": ["2026153 1200", "2026153 0500"],
        "Density": ["Light", "Heavy"],
    }, geometry=[box(-124, 44, -122, 46)] * 2, crs="EPSG:4326")

    result = polygon_smoke_days(polygons, points)

    assert result.to_dict("records") == [
        {"site_code": "410510080", "date_local": "2026-06-01", "smoke_level": "Heavy"},
        {"site_code": "410510080", "date_local": "2026-06-02", "smoke_level": "Light"},
    ]


def test_hms_transforms_known_datums_and_does_not_guess_unknown(caplog):
    sites = pd.DataFrame({
        "site_code": ["410510080", "410510081", "410510082"],
        "latitude": [45.0] * 3,
        "longitude": [-123.0] * 3,
        "datum": ["WGS84", "NAD83", None],
    })

    result = monitor_points(sites)

    assert result.site_code.tolist() == ["410510080", "410510081"]
    assert result.crs.to_epsg() == 4326
    assert "410510082" in caplog.text
    assert "unknown" in caplog.text


def test_invalid_noaa_polygon_is_repaired_with_an_explicit_warning(caplog):
    points = gpd.GeoDataFrame(
        {"site_code": ["410510080"]},
        geometry=[Point(1, 0.5)],
        crs="EPSG:4326",
    )
    polygons = gpd.GeoDataFrame({
        "Start": ["2026153 1600"],
        "End": ["2026153 1800"],
        "Density": ["Light"],
    }, geometry=[Polygon([(0, 0), (2, 2), (0, 2), (2, 0), (0, 0)])], crs="EPSG:4326")

    result = polygon_smoke_days(polygons, points)

    assert result.smoke_level.tolist() == ["Light"]
    assert "Repairing 1 invalid HMS polygon" in caplog.text
    assert not polygons.geometry.is_valid.any()


def test_dv_smoke_summary_retains_keys_and_never_treats_unknown_as_zero():
    dv = pd.DataFrame({
        "site_code": ["410510080", "410510081", "410510082"],
        "year": [2026] * 3,
        "dv_annual_3yr_ugm3": [6.0, 7.0, 8.0],
    })
    original = dv.copy(deep=True)
    aqi = pd.DataFrame({
        "site_code": ["410510080"] * 3 + ["410510081"],
        "date_local": ["2026-06-01", "2026-06-02", "2026-06-03", "2026-06-01"],
        "pm25_aqi": [10] * 4,
        "hms_smoke_tag": pd.Series([True, False, pd.NA, pd.NA], dtype="boolean"),
    })

    result = summarize_dv_smoke(dv, aqi).set_index("site_code")

    assert result.loc["410510080", "hms_smoke_days"] == 1
    assert result.loc[["410510081", "410510082"], "hms_smoke_days"].isna().all()
    assert result.hms_known_days.tolist() == [2, 0, 0]
    assert result.hms_unknown_days.tolist() == [1, 1, 0]
    assert not result.hms_coverage_complete.any()
    pd.testing.assert_frame_equal(dv, original)
