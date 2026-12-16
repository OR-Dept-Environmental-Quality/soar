import geopandas as gpd
import pandas as pd
from shapely.geometry import box

from soar import config
from soar.pipelines.aqs import run_staging_all
from soar.stage.consolidate_bridge_site_district import run_consolidation


def test_site_bridge_retains_unmatched_and_logs_datum(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(config, "INPUT_ROOT", tmp_path)
    monkeypatch.setattr(config, "ROOT", tmp_path)
    geo = tmp_path / "raw" / "reference" / "geo"
    geo.mkdir(parents=True)
    gpkg = geo / "reference.gpkg"
    polygon = gpd.GeoDataFrame(
        {"district_key": ["H01"], "tract_geoid": ["41001000100"]},
        geometry=[box(-124, 44, -122, 46)],
        crs="EPSG:4326",
    ).to_crs("EPSG:2992")
    polygon[["district_key", "geometry"]].to_file(
        gpkg, layer="district_house", driver="GPKG"
    )
    polygon["district_key"] = "S01"
    polygon[["district_key", "geometry"]].to_file(
        gpkg, layer="district_senate", driver="GPKG"
    )
    polygon[["tract_geoid", "geometry"]].to_file(gpkg, layer="tract", driver="GPKG")
    stage = tmp_path / "staged" / "dim_sites"
    stage.mkdir(parents=True)
    pd.DataFrame(
        [
            ["001", 45, -123, "WGS84"],
            ["002", None, None, "WGS84"],
            ["003", 0, 0, "WGS84"],
            ["004", 45.1, -123, "NAD83"],
        ],
        columns=["site_code", "latitude", "longitude", "datum"],
    ).to_csv(stage / "dim_sites.csv", index=False)
    run_consolidation()
    result = pd.read_csv(
        tmp_path / "staged" / "dim_geography" / "bridge_site_district.csv",
        dtype=str,
        keep_default_na=False,
    ).set_index("site_code")
    assert result.loc["001", "house_district_key"] == "H01"
    assert result.loc["001", "senate_district_key"] == "S01"
    assert result.loc["001", "tract_geoid"] == "41001000100"
    assert result.loc["002", "match_status"] == "no_coordinates"
    assert result.loc["003", "match_status"] == "outside_oregon"
    assert result.loc["004", "match_status"] == "matched"
    assert "004" in caplog.text
    pd.DataFrame(
        [["005", 45, -123, "WGS84"]],
        columns=["site_code", "latitude", "longitude", "datum"],
    ).to_csv(stage / "dim_sites.csv", index=False)
    run_consolidation()
    updated = pd.read_csv(
        tmp_path / "staged" / "dim_geography" / "bridge_site_district.csv",
        dtype=str,
    )
    assert updated.site_code.tolist() == ["005"]


def test_missing_reference_geometry_skips_without_creating_output(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setattr(config, "INPUT_ROOT", tmp_path)
    monkeypatch.setattr(config, "ROOT", tmp_path)
    run_consolidation()
    assert "skipped: reference.gpkg not found" in capsys.readouterr().out
    assert not (tmp_path / "staged").exists()


def test_staging_runs_site_bridge_immediately_after_dim_sites(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ROOT", tmp_path)
    calls = []
    for name in (
        "run_toxics_annual",
        "run_toxics_sample",
        "run_criteria_daily",
        "run_dim_sites",
        "run_site_bridge",
        "run_dim_pollutant",
        "run_pm25_hourly",
        "run_ozone_hourly",
        "run_ozone_dv",
        "run_pm25_dv",
    ):
        monkeypatch.setattr(run_staging_all, name, lambda name=name: calls.append(name))
    assert run_staging_all.run_all_staging()
    assert calls.index("run_site_bridge") == calls.index("run_dim_sites") + 1
