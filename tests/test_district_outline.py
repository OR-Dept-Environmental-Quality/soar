import geopandas as gpd
import pytest
from shapely.geometry import MultiPolygon, box

from soar.reference import outline, sources


def _layer(path, count, field):
    shapes = [box(-120 + i, 44, -119 + i, 45) for i in range(count)]
    # A sliver far below 0.1% of the first district must be left out.
    shapes[0] = MultiPolygon([shapes[0], box(-125, 44, -124.99, 44.01)])
    gpd.GeoDataFrame(
        {"GEOID": [f"41{n:03}" for n in range(1, count + 1)], field: "x"},
        geometry=shapes,
        crs="EPSG:4269",
    ).to_file(path)
    return path


def test_outline_has_ordered_closed_boundaries(tmp_path):
    house = _layer(tmp_path / "house.shp", 60, "house")
    senate = _layer(tmp_path / "senate.shp", 30, "senate")
    result = outline.build_outline(house, senate)
    assert result.columns.tolist() == outline.COLUMNS
    assert result.district_key.nunique() == 90
    first = result[result.district_key == "H01"]
    assert first.part.unique().tolist() == [1]
    assert first.point_order.tolist() == list(range(1, len(first) + 1))
    ends = first[["latitude", "longitude"]].iloc[[0, -1]].to_numpy().tolist()
    assert ends[0] == ends[1]
    assert len(first) >= 400


def test_outline_rejects_missing_districts(tmp_path):
    house = _layer(tmp_path / "house.shp", 59, "house")
    with pytest.raises(ValueError, match="does not hold districts H01-H60"):
        outline.build_outline(house, house)


def test_reference_downloads_outline_sources(tmp_path, monkeypatch):
    geocorr = tmp_path / "sources" / "geocorr_2022"
    geocorr.mkdir(parents=True)
    for name in ("house.csv", "senate.csv"):
        (geocorr / name).write_text("county\n")
    urls = []

    def download(url, path, **kwargs):
        urls.append(url)
        path.write_text("[]")

    monkeypatch.setattr(sources, "_download", download)
    files = sources.prepare_sources(tmp_path)
    folder = tmp_path / "sources" / "cartographic_2022"
    assert files["outline_house"] == folder / "cb_2022_41_sldl_500k.zip"
    assert f"{sources.OUTLINE_URL}/cb_2022_41_sldu_500k.zip" in urls
    assert "cb_2022_41_sldl_500k.zip: SHA-256" in (folder / "SOURCE.txt").read_text()
    files["outline_house"].unlink()
    with pytest.raises(FileNotFoundError, match="cb_2022_41_sldl_500k"):
        sources.prepare_sources(tmp_path, offline=True)
