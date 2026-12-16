"""Build tract, district, and population crosswalk tables."""

from __future__ import annotations

import json

import geopandas as gpd
import pandas as pd


def build_tracts(tracts, population_path):
    with population_path.open(encoding="utf-8") as stream:
        rows = json.load(stream)
    pop = pd.DataFrame(rows[1:], columns=rows[0], dtype=str)
    pop["tract_geoid"] = pop["state"] + pop["county"] + pop["tract"]
    pop["population"] = pd.to_numeric(pop["P1_001N"], errors="raise").astype("int64")
    pop["county_name"] = pop["NAME"].str.split(",").str[1].str.strip()
    if pop["tract_geoid"].duplicated().any() or set(pop.tract_geoid) != set(
        tracts.tract_geoid
    ):
        raise ValueError("TIGER and Census tract GEOIDs do not match one-to-one")
    result = tracts[["tract_geoid", "COUNTYFP", "ALAND", "AWATER"]].merge(
        pop[["tract_geoid", "population", "county_name"]],
        on="tract_geoid",
        validate="one_to_one",
    )
    result = result.rename(
        columns={
            "COUNTYFP": "county_fips",
            "ALAND": "land_area_m2",
            "AWATER": "water_area_m2",
        }
    )
    result["source_vintage"] = "pl94171_2020"
    return result[
        [
            "tract_geoid",
            "county_fips",
            "county_name",
            "population",
            "land_area_m2",
            "water_area_m2",
            "source_vintage",
        ]
    ].sort_values("tract_geoid")


def _read_crosswalk(path, chamber, field, prefix):
    data = pd.read_csv(path, dtype=str, skiprows=[1])
    required = {"county", "tract", field, "pop20", "afact"}
    if not required.issubset(data.columns):
        raise ValueError(
            f"{path} lacks Geocorr columns: {sorted(required - set(data.columns))}"
        )
    data["tract_geoid"] = data["county"].str.zfill(5) + data["tract"].str.replace(
        ".", "", regex=False
    ).str.zfill(6)
    data["district_key"] = prefix + data[field].str.zfill(3).str[-2:]
    data["population_2020"] = pd.to_numeric(data["pop20"], errors="raise").astype(
        "int64"
    )
    data["population_share"] = pd.to_numeric(data["afact"], errors="raise")
    data["chamber"] = chamber
    data["share_basis"] = "geocorr_pop2020"
    return data[
        [
            "tract_geoid",
            "district_key",
            "chamber",
            "population_2020",
            "population_share",
            "share_basis",
        ]
    ]


def _centroid_rows(missing, geometry, districts, chamber):
    source = geometry[geometry["tract_geoid"].isin(missing.index)].copy()
    points = source.geometry.centroid
    points = points.where(
        source.geometry.covers(points), source.geometry.representative_point()
    )
    source = source.set_geometry(points)
    joined = gpd.sjoin(
        source[["tract_geoid", "geometry"]],
        districts[["district_key", "geometry"]],
        how="left",
        predicate="intersects",
    )
    if joined["district_key"].isna().any():
        raise ValueError(f"Could not assign {chamber} district to every centroid")
    joined = joined.sort_values(["tract_geoid", "district_key"]).drop_duplicates(
        "tract_geoid"
    )
    joined["chamber"] = chamber
    joined["population_2020"] = joined["tract_geoid"].map(missing)
    joined["population_share"] = 1.0
    joined["share_basis"] = "centroid"
    print(f"{chamber} centroid-assigned tracts: {len(joined)}")
    return pd.DataFrame(
        joined[
            [
                "tract_geoid",
                "district_key",
                "chamber",
                "population_2020",
                "population_share",
                "share_basis",
            ]
        ]
    )


def build_bridge(files, tract_table, geometry, house, senate):
    populations = tract_table.set_index("tract_geoid")["population"]
    results = []
    for chamber, key, field, prefix, districts in (
        ("house", "house", "sldl26", "H", house),
        ("senate", "senate", "sldu26", "S", senate),
    ):
        data = _read_crosswalk(files[key], chamber, field, prefix)
        if not set(data.tract_geoid).issubset(set(populations.index)):
            raise ValueError(f"{chamber} Geocorr contains unknown tracts")
        if data.duplicated(["tract_geoid", "district_key"]).any():
            raise ValueError(
                f"{chamber} Geocorr contains duplicate tract/district rows"
            )
        fallback = populations[
            (populations == 0) | ~populations.index.isin(data.tract_geoid)
        ]
        data = data[~data.tract_geoid.isin(fallback.index)]
        if len(fallback):
            data = pd.concat(
                [data, _centroid_rows(fallback, geometry, districts, chamber)],
                ignore_index=True,
            )
        results.append(data)
    result = pd.concat(results, ignore_index=True)
    result["source_vintage"] = "geocorr_2022"
    return result.sort_values(["tract_geoid", "district_key"]).reset_index(drop=True)


def build_districts(house, senate, bridge):
    totals = bridge.groupby("district_key")["population_2020"].sum()
    frames = []
    for chamber, prefix, layer in (("house", "H", house), ("senate", "S", senate)):
        data = pd.DataFrame(layer[["district_key", "GEOID", "ALAND"]]).rename(
            columns={"GEOID": "geoid", "ALAND": "land_area_m2"}
        )
        data["chamber"] = chamber
        data["district_number"] = data["district_key"].str[1:].astype(int)
        data["senate_district_key"] = (
            "S" + ((data["district_number"] + 1) // 2).astype(str).str.zfill(2)
            if prefix == "H"
            else ""
        )
        data["population"] = data["district_key"].map(totals).fillna(0).astype("int64")
        data["source_vintage"] = "tiger_2024"
        frames.append(data)
    return pd.concat(frames, ignore_index=True)[
        [
            "district_key",
            "geoid",
            "chamber",
            "district_number",
            "senate_district_key",
            "population",
            "land_area_m2",
            "source_vintage",
        ]
    ].sort_values("district_key")
