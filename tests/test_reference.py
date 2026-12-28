import json
from datetime import date

import geopandas as gpd
import pandas as pd
import pytest
import requests
from shapely.geometry import box

from soar import config
from soar.pipelines.reference import run_reference
from soar.reference import build, checks, sources
from soar.settings import Settings


@pytest.fixture
def reference_fixture(tmp_path):
    shapes = gpd.GeoDataFrame(
        {
            "tract_geoid": ["41001000100", "41001000200"],
            "COUNTYFP": ["001", "001"],
            "ALAND": [100, 100],
            "AWATER": [0, 0],
        },
        geometry=[box(0, 0, 10, 10), box(10, 0, 20, 10)],
        crs="EPSG:2992",
    )
    districts = gpd.GeoDataFrame(
        {
            "district_key": ["H01", "H02"],
            "GEOID": ["41001", "41002"],
            "ALAND": [100, 100],
        },
        geometry=[box(0, 0, 10, 10), box(10, 0, 20, 10)],
        crs="EPSG:2992",
    )
    senate = districts.copy()
    senate["district_key"] = ["S01", "S02"]
    population = tmp_path / "population.json"
    population.write_text(
        json.dumps(
            [
                ["NAME", "P1_001N", "state", "county", "tract"],
                ["Census Tract 1, Baker County, Oregon", "10", "41", "001", "000100"],
                ["Census Tract 2, Baker County, Oregon", "0", "41", "001", "000200"],
            ]
        )
    )
    for name, column in (("house", "sldl26"), ("senate", "sldu26")):
        (tmp_path / f"{name}.csv").write_text(
            f"county,tract,{column},pop20,afact\n"
            "description,description,description,description,description\n"
            "41001,0001.00,001,10,1.0000\n"
        )
    return shapes, districts, senate, population


def test_build_crosswalk_preserves_keys_and_centroid_fallback(
    tmp_path, reference_fixture
):
    tracts, house, senate, population = reference_fixture
    table = build.build_tracts(tracts, population)
    bridge = build.build_bridge(
        {"house": tmp_path / "house.csv", "senate": tmp_path / "senate.csv"},
        table,
        tracts,
        house,
        senate,
    )
    assert table.tract_geoid.tolist() == ["41001000100", "41001000200"]
    fallback = bridge[bridge.tract_geoid == "41001000200"]
    assert set(fallback.district_key) == {"H02", "S02"}
    assert fallback.share_basis.tolist() == ["centroid", "centroid"]
    assert fallback.population_2020.tolist() == [0, 0]
    assert fallback.population_share.tolist() == [1, 1]


def test_geocorr_requires_manual_inputs_before_download(tmp_path, monkeypatch):
    def no_network(*args, **kwargs):
        raise AssertionError("Unexpected network access")

    monkeypatch.setattr(sources.requests, "get", no_network)
    monkeypatch.setattr(sources, "OPS_DIR", tmp_path / "empty")
    with pytest.raises(FileNotFoundError, match="Missing Geocorr"):
        sources.prepare_sources(tmp_path)


def test_geocorr_inputs_in_ops_are_copied_without_modification(tmp_path, monkeypatch):
    ops = tmp_path / "ops"
    ops.mkdir()
    (ops / "geocorr_lower.csv").write_text("county,tract,sldl26\n41001,0001.00,001\n")
    (ops / "geocorr_upper.csv").write_text("county,tract,sldu26\n41001,0001.00,001\n")
    monkeypatch.setattr(sources, "OPS_DIR", ops)
    dest = tmp_path / "reference"
    house = dest / "house.csv"
    senate = dest / "senate.csv"
    sources._copy_geocorr_from_ops(house, senate)
    assert house.read_bytes() == (ops / "geocorr_lower.csv").read_bytes()
    assert senate.read_bytes() == (ops / "geocorr_upper.csv").read_bytes()


def test_district_keys_and_population_totals(reference_fixture):
    _, house, senate, _ = reference_fixture
    bridge = pd.DataFrame({"district_key": ["H01", "S01"], "population_2020": [10, 10]})
    districts = build.build_districts(house, senate, bridge).set_index("district_key")
    assert districts.loc["H01", "senate_district_key"] == "S01"
    assert districts.loc["H02", "senate_district_key"] == "S01"
    assert districts.loc["S01", "population"] == 10


def test_invalid_census_response_is_not_saved(tmp_path, monkeypatch):
    class Response:
        ok = True
        content = b"<html>Missing Key</html>"

        def json(self):
            raise requests.exceptions.JSONDecodeError("Invalid", "", 0)

    monkeypatch.setattr(sources.requests, "get", lambda *args, **kwargs: Response())
    target = tmp_path / "population.json"
    with pytest.raises(ValueError, match="CENSUS_API_KEY"):
        sources._download(sources.POPULATION_URL, target)
    assert not target.exists()


def test_reference_does_not_write_to_shared_input_without_publish(
    tmp_path, monkeypatch
):
    shared = tmp_path / "shared"
    output = tmp_path / "output"
    shared.mkdir()
    output.mkdir()
    settings = Settings(
        shared, output, shared, date(2005, 1, 1), date(2020, 1, 1), False
    )
    monkeypatch.setattr(run_reference, "current", lambda: settings)
    monkeypatch.setattr(config, "INPUT_ROOT", shared)
    with pytest.raises(PermissionError, match="shared root"):
        run_reference.run(offline=True)
    assert list(shared.iterdir()) == []


def test_validation_failure_precedes_geometry_and_csv_writes(tmp_path, monkeypatch):
    settings = Settings(
        tmp_path, tmp_path, None, date(2005, 1, 1), date(2020, 1, 1), False
    )
    monkeypatch.setattr(run_reference, "current", lambda: settings)
    monkeypatch.setattr(config, "INPUT_ROOT", tmp_path)
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_reference.sources, "prepare_sources", lambda *a, **k: {"population": None}
    )
    monkeypatch.setattr(run_reference.geo, "load_layers", lambda _: (None, None, None))
    monkeypatch.setattr(run_reference.build, "build_tracts", lambda *a: None)
    monkeypatch.setattr(run_reference.build, "build_bridge", lambda *a: None)
    monkeypatch.setattr(run_reference.build, "build_districts", lambda *a: None)

    def fail(*args):
        raise ValueError("Reference check failed")

    monkeypatch.setattr(run_reference.checks, "validate_reference", fail)
    with pytest.raises(ValueError, match="Reference check failed"):
        run_reference.run(offline=True)
    assert not (tmp_path / "raw").exists()
    assert not (tmp_path / "staged").exists()


def test_offline_reference_output_is_repeatable(
    tmp_path, monkeypatch, reference_fixture
):
    shapes, house, senate, population = reference_fixture
    settings = Settings(
        tmp_path, tmp_path, None, date(2005, 1, 1), date(2020, 1, 1), False
    )
    monkeypatch.setattr(run_reference, "current", lambda: settings)
    monkeypatch.setattr(config, "INPUT_ROOT", tmp_path)
    monkeypatch.setattr(config, "ROOT", tmp_path)
    files = {
        "house": tmp_path / "house.csv",
        "senate": tmp_path / "senate.csv",
        "population": population,
        "outline_house": None,
        "outline_senate": None,
    }
    monkeypatch.setattr(run_reference.sources, "prepare_sources", lambda *a, **k: files)
    monkeypatch.setattr(
        run_reference.geo, "load_layers", lambda _: (house, senate, shapes)
    )
    monkeypatch.setattr(run_reference.checks, "validate_reference", lambda *a: None)
    points = pd.DataFrame({"district_key": ["H01"], "part": [1], "point_order": [1]})
    monkeypatch.setattr(run_reference.outline, "build_outline", lambda *a: points)
    run_reference.run(offline=True)
    output = tmp_path / "staged" / "dim_geography"
    names = (
        "dim_district.csv",
        "dim_tract.csv",
        "bridge_tract_district.csv",
        "district_outline.csv",
    )
    first = {name: (output / name).read_bytes() for name in names}
    run_reference.run(offline=True)
    assert first == {name: (output / name).read_bytes() for name in names}
    assert (tmp_path / "raw" / "reference" / "geo" / "reference.gpkg").is_file()


def test_reference_checks_reject_incorrect_population_share():
    house = gpd.GeoDataFrame(
        {
            "district_key": [f"H{i:02}" for i in range(1, 61)],
            "GEOID": [f"41{i:03}" for i in range(1, 61)],
            "ALAND": [1] * 60,
        },
        geometry=[box(i, 0, i + 1, 1) for i in range(60)],
        crs="EPSG:2992",
    )
    senate = gpd.GeoDataFrame(
        {
            "district_key": [f"S{i:02}" for i in range(1, 31)],
            "GEOID": [f"41{i:03}" for i in range(1, 31)],
            "ALAND": [2] * 30,
        },
        geometry=[box(i * 2, 0, i * 2 + 2, 1) for i in range(30)],
        crs="EPSG:2992",
    )
    population, remainder = divmod(checks.OREGON_POPULATION, 60)
    tracts = pd.DataFrame(
        {
            "tract_geoid": [f"41{i:09}" for i in range(60)],
            "population": [population + (i < remainder) for i in range(60)],
        }
    )
    rows = []
    for i, tract in enumerate(tracts.itertuples()):
        for chamber, key in (
            ("house", f"H{i + 1:02}"),
            ("senate", f"S{i // 2 + 1:02}"),
        ):
            rows.append(
                {
                    "tract_geoid": tract.tract_geoid,
                    "district_key": key,
                    "chamber": chamber,
                    "population_2020": tract.population,
                    "population_share": 1.0,
                }
            )
    bridge = pd.DataFrame(rows)
    districts = build.build_districts(house, senate, bridge)
    checks.validate_reference(tracts, districts, bridge, house, senate)
    bridge.loc[0, "population_share"] = 0.9
    with pytest.raises(ValueError, match="shares do not sum"):
        checks.validate_reference(tracts, districts, bridge, house, senate)
