import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import box

from soar import config
from soar.pipelines.aqs import run_staging_all
from soar.stage.consolidate_bridge_point_source_district import run_consolidation


@pytest.fixture
def roots(tmp_path, monkeypatch):
    source, output = tmp_path / "input", tmp_path / "output"
    monkeypatch.setattr(config, "INPUT_ROOT", source)
    monkeypatch.setattr(config, "ROOT", output)
    geo = source / "raw" / "reference" / "geo"
    geo.mkdir(parents=True)
    for layer, key in (("district_house", "H01"), ("district_senate", "S01")):
        gpd.GeoDataFrame(
            {"district_key": [key]},
            geometry=[box(-124, 44, -122, 46)],
            crs="EPSG:4326",
        ).to_crs("EPSG:2992").to_file(
            geo / "reference.gpkg", layer=layer, driver="GPKG"
        )
    (source / "staged" / "dim_point_sources").mkdir(parents=True)
    return source, output


def _workbook(source, rows):
    pd.DataFrame(rows, columns=["Source #", "Lat", "Long"]).to_excel(
        source / "staged" / "dim_point_sources" / "dim_points.xlsx", index=False
    )


def test_facility_bridge_keeps_unmatched_and_drops_unlocated(roots, caplog):
    source, output = roots
    _workbook(source, [["26-0002", 45, -123], ["01-0001", 45, -110], ["37-0003", 0, 0]])
    run_consolidation()
    result = pd.read_csv(
        output / "staged" / "dim_geography" / "bridge_point_source_district.csv",
        dtype=str,
        keep_default_na=False,
    )
    assert result.to_numpy().tolist() == [
        ["01-0001", "", ""],
        ["26-0002", "H01", "S01"],
    ]
    assert "01-0001" in caplog.text


def test_facility_bridge_rejects_duplicate_source_numbers(roots):
    source, output = roots
    _workbook(source, [["26-0002", 45, -123], ["26-0002", 45, -123]])
    with pytest.raises(ValueError, match="unique"):
        run_consolidation()
    assert not (output / "staged").exists()


def test_missing_workbook_skips(roots, capsys):
    _, output = roots
    run_consolidation()
    assert "skipped" in capsys.readouterr().out
    assert not (output / "staged").exists()


def test_staging_reports_a_failed_facility_bridge(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ROOT", tmp_path)
    for name in dir(run_staging_all):
        if name.startswith("run_") and name != "run_all_staging":
            monkeypatch.setattr(run_staging_all, name, lambda: None)

    def fail():
        raise RuntimeError("bad workbook")

    monkeypatch.setattr(run_staging_all, "run_point_source_bridge", fail)
    assert run_staging_all.run_all_staging() is False
