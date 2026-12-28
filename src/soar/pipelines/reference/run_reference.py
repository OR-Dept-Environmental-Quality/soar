"""Build legislative and tract reference tables and geometry."""

from __future__ import annotations

import argparse

from soar import config
from soar.reference import build, checks, geo, outline, sources
from soar.settings import current


def run(*, offline=False, refresh=False):
    settings = current()
    settings.validate_run(extract=not offline)
    root = config.INPUT_ROOT / "raw" / "reference"
    if (
        settings.shared_root
        and root.resolve().is_relative_to(settings.shared_root)
        and not settings.publish
    ):
        raise PermissionError(
            f"Reference writes inside shared root blocked: {root}; use --publish"
        )
    files = sources.prepare_sources(root, offline=offline, refresh=refresh)
    house, senate, tracts = geo.load_layers(files)
    tract_table = build.build_tracts(tracts, files["population"])
    bridge = build.build_bridge(files, tract_table, tracts, house, senate)
    district_table = build.build_districts(house, senate, bridge)
    checks.validate_reference(tract_table, district_table, bridge, house, senate)
    outline_table = outline.build_outline(
        files["outline_house"], files["outline_senate"]
    )
    geo.write_geometry(root / "geo", house, senate, tracts)
    output = config.ROOT / "staged" / "dim_geography"
    output.mkdir(parents=True, exist_ok=True)
    for name, table in (
        ("dim_district", district_table),
        ("dim_tract", tract_table),
        ("bridge_tract_district", bridge),
        ("district_outline", outline_table),
    ):
        table.to_csv(output / f"{name}.csv", index=False, lineterminator="\n")
        print(f"{name}: {len(table)} rows")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--refresh", action="store_true")
    args = parser.parse_args()
    run(offline=args.offline, refresh=args.refresh)


if __name__ == "__main__":
    config.validate_run()
    main()
