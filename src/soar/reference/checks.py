"""Validation gates for the Oregon reference tables."""

from __future__ import annotations

import numpy as np

OREGON_POPULATION = 4_237_256


def validate_reference(tracts, districts, bridge, house, senate):
    expected = {
        "house": {f"H{n:02}" for n in range(1, 61)},
        "senate": {f"S{n:02}" for n in range(1, 31)},
    }
    if tracts["tract_geoid"].duplicated().any():
        raise ValueError("Duplicate tract GEOIDs")
    if int(tracts["population"].sum()) != OREGON_POPULATION:
        raise ValueError("Census tract population does not match Oregon total")
    if districts["district_key"].duplicated().any():
        raise ValueError("Duplicate district keys")
    if bridge.duplicated(["tract_geoid", "district_key"]).any():
        raise ValueError("Duplicate tract/district bridge rows")
    if not set(bridge["tract_geoid"]).issubset(set(tracts["tract_geoid"])):
        raise ValueError("Bridge contains unknown tract")
    if (
        not np.isfinite(bridge["population_share"]).all()
        or not bridge["population_share"].between(0, 1).all()
    ):
        raise ValueError("Population shares must be finite and between 0 and 1")
    if (bridge["population_2020"] < 0).any():
        raise ValueError("Population cannot be negative")
    population = tracts.set_index("tract_geoid")["population"].sort_index()
    for chamber, layer in (("house", house), ("senate", senate)):
        rows = bridge[bridge["chamber"] == chamber]
        keys = set(districts.loc[districts.chamber == chamber, "district_key"])
        if keys != expected[chamber] or set(layer["district_key"]) != expected[chamber]:
            raise ValueError(
                f"{chamber} TIGER district count or numbering is incorrect"
            )
        if set(rows["district_key"]) != expected[chamber]:
            raise ValueError(
                f"{chamber} Geocorr district count or numbering is incorrect"
            )
        totals = rows.groupby("tract_geoid")["population_2020"].sum().sort_index()
        if not totals.equals(population):
            raise ValueError(f"{chamber} tract population sums differ from Census")
        shares = rows.groupby("tract_geoid")["population_share"].sum()
        if not np.isclose(shares, 1, atol=1e-3, rtol=0).all():
            raise ValueError(f"{chamber} population shares do not sum to one")
        chamber_districts = districts[districts.chamber == chamber]
        if int(chamber_districts.population.sum()) != OREGON_POPULATION:
            raise ValueError(
                f"{chamber} district population does not sum to state total"
            )
        ideal = OREGON_POPULATION / len(expected[chamber])
        if not chamber_districts.population.between(ideal * 0.95, ideal * 1.05).all():
            raise ValueError(
                f"{chamber} district population differs from ideal by more than 5%"
            )
    upper = senate.set_index("district_key").geometry
    for row in house.itertuples():
        key = f"S{(int(row.district_key[1:]) + 1) // 2:02}"
        # Tiny differences may arise from separately digitized shared borders.
        if row.geometry.difference(upper[key]).area > row.geometry.area * 1e-6:
            raise ValueError(f"{row.district_key} does not nest inside {key}")
    print(
        f"Reference checks passed: {len(tracts)} tracts, {len(districts)} districts, "
        f"{len(bridge)} bridge rows"
    )
