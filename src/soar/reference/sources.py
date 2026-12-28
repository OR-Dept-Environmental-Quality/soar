"""Acquire and document the public reference inputs."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import shutil
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import requests

from soar.paths import OPS_DIR

TIGER_URL = "https://www2.census.gov/geo/tiger/TIGER2024"
OUTLINE_URL = "https://www2.census.gov/geo/tiger/GENZ2022/shp"
POPULATION_URL = "https://api.census.gov/data/2020/dec/pl"
POPULATION_PARAMS = {"get": "NAME,P1_001N", "for": "tract:*", "in": "state:41"}
GEOCORR_FORM = (
    "https://mcdc.missouri.edu/applications/geocorr2022.html\n"
    "Oregon; source: county and 2020 census tract; target: state legislative "
    "district lower (2026) or upper (2026); weighting: population (2020 census); "
    "ignore zero-population blocks; CSV output."
)
TIGER_FILES = {
    "sldl": "tl_2024_41_sldl.zip",
    "sldu": "tl_2024_41_sldu.zip",
    "tract": "tl_2024_41_tract.zip",
}
# Cartographic boundaries stop at the shoreline; TIGER/Line districts can extend
# over coastal water, which would distort the map outline.
OUTLINE_FILES = {
    "outline_house": "cb_2022_41_sldl_500k.zip",
    "outline_senate": "cb_2022_41_sldu_500k.zip",
}


def _record(directory: Path, source: str, files: list[Path]) -> None:
    lines = [source, f"Recorded UTC: {datetime.now(timezone.utc).isoformat()}"]
    lines.extend(
        f"{path.name}: SHA-256 {hashlib.sha256(path.read_bytes()).hexdigest()}; "
        f"file modified UTC {datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()}"
        for path in files
    )
    (directory / "SOURCE.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _download(url: str, path: Path, *, params: dict | None = None) -> None:
    try:
        response = requests.get(url, params=params, timeout=180)
    except requests.RequestException:
        raise RuntimeError(f"Download failed: {url}") from None
    if not response.ok:
        raise RuntimeError(f"Download failed with HTTP {response.status_code}: {url}")
    if path.suffix == ".json":
        try:
            response.json()
        except requests.exceptions.JSONDecodeError as exc:
            raise ValueError(
                "Census API did not return JSON; set CENSUS_API_KEY to a valid Census API key"
            ) from exc
    elif not zipfile.is_zipfile(io.BytesIO(response.content)):
        raise ValueError(f"Census download is not a valid ZIP file: {url}")
    path.write_bytes(response.content)


def _copy_geocorr_from_ops(house: Path, senate: Path) -> None:
    needed = {"sldl26": house, "sldu26": senate}
    found = {}
    for path in Path(OPS_DIR).glob("geocorr*.csv"):
        with path.open(encoding="utf-8-sig", newline="") as stream:
            columns = set(next(csv.reader(stream), []))
        for field in needed.keys() & columns:
            if field in found:
                raise ValueError(f"Multiple Geocorr files in ops contain {field}")
            found[field] = path
    for field, destination in needed.items():
        if not destination.exists() and field in found:
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(found[field], destination)


def prepare_sources(
    root: Path, *, offline: bool = False, refresh: bool = False
) -> dict:
    """Find manual Geocorr inputs and download missing Census files."""
    sources = root / "sources"
    geocorr = sources / "geocorr_2022"
    house, senate = geocorr / "house.csv", geocorr / "senate.csv"
    if not house.is_file() or not senate.is_file():
        _copy_geocorr_from_ops(house, senate)
    missing = [str(path) for path in (house, senate) if not path.is_file()]
    if missing:
        raise FileNotFoundError(
            "Missing Geocorr CSVs: " + ", ".join(missing) + "\n" + GEOCORR_FORM
        )
    _record(geocorr, GEOCORR_FORM, [house, senate])
    tiger = sources / "tiger_2024"
    outline = sources / "cartographic_2022"
    population = sources / "pl94171_2020"
    files = {key: tiger / filename for key, filename in TIGER_FILES.items()}
    files.update({key: outline / name for key, name in OUTLINE_FILES.items()})
    files.update(house=house, senate=senate, population=population / "population.json")
    missing_downloads = [
        files[key]
        for key in (*TIGER_FILES, *OUTLINE_FILES, "population")
        if not files[key].is_file()
    ]
    if offline and missing_downloads:
        raise FileNotFoundError(
            f"Offline reference inputs missing: {missing_downloads}"
        )
    if refresh and offline:
        raise ValueError("--offline and --refresh cannot be used together")
    for folder in (tiger, outline, population):
        folder.mkdir(parents=True, exist_ok=True)
    for key, filename in TIGER_FILES.items():
        if refresh or not files[key].exists():
            _download(f"{TIGER_URL}/{key.upper()}/{filename}", files[key])
    _record(
        tiger,
        "\n".join(
            f"{TIGER_URL}/{key.upper()}/{name}" for key, name in TIGER_FILES.items()
        ),
        [files[k] for k in TIGER_FILES],
    )
    for key, filename in OUTLINE_FILES.items():
        if refresh or not files[key].exists():
            _download(f"{OUTLINE_URL}/{filename}", files[key])
    _record(
        outline,
        "\n".join(f"{OUTLINE_URL}/{name}" for name in OUTLINE_FILES.values()),
        [files[k] for k in OUTLINE_FILES],
    )
    if refresh or not files["population"].exists():
        params = dict(POPULATION_PARAMS)
        if os.getenv("CENSUS_API_KEY"):
            params["key"] = os.environ["CENSUS_API_KEY"]
        _download(POPULATION_URL, files["population"], params=params)
    with files["population"].open(encoding="utf-8") as stream:
        json.load(stream)
    _record(population, f"{POPULATION_URL} {POPULATION_PARAMS}", [files["population"]])
    return files
