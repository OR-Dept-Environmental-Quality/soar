# Legislative reference data

The reference pipeline builds Oregon's 2020 tracts and 2021 legislative plan
using TIGER/Line 2024 boundaries, 2020 Census PL 94-171 tract population, and
Geocorr 2022 population-weighted tract-to-district crosswalks. It does not use
block files as inputs.

## Preparing the inputs

Use an existing, writable SOAR input and output root. For a first online run,
the roots must match. The pipeline stores source data outside Git under
`raw/reference/sources/` and downloads the following files if missing:

- `tiger_2024/tl_2024_41_sldl.zip`,
  `tl_2024_41_sldu.zip`, and `tl_2024_41_tract.zip` from
  `https://www2.census.gov/geo/tiger/TIGER2024/`.
- `cartographic_2022/cb_2022_41_sldl_500k.zip` and
  `cb_2022_41_sldu_500k.zip` from
  `https://www2.census.gov/geo/tiger/GENZ2022/shp/`. Used only for
  `district_outline.csv`, because these boundaries stop at the shoreline.
- `pl94171_2020/population.json`, from
  `https://api.census.gov/data/2020/dec/pl` with
  `get=NAME,P1_001N`, `for=tract:*`, and `in=state:41`.

The Census API requires an API key. Set the secret as `CENSUS_API_KEY` in
`.env` or the environment; an existing environment variable takes precedence.
The key is not included in source manifests. Alternatively, place
the original API JSON response at the path above for an offline run.

Download the Geocorr files manually from
https://mcdc.missouri.edu/applications/geocorr2022.html. Select Oregon;
source geographies county and 2020 census tract; population (2020 Census)
weight; ignore zero-population blocks; CSV output. Run once with target
state legislative district, lower (2026), and once with upper (2026). Put
the untouched files at:

```
raw/reference/sources/geocorr_2022/house.csv
raw/reference/sources/geocorr_2022/senate.csv
```

For an editable checkout, the pipeline can also discover `geocorr*.csv` files
in `ops/` by their House or Senate column and copy them into the source
directory. These downloaded files are local inputs and should not be committed.

Each source directory has a `SOURCE.txt` recording the source or form options,
metadata recording time, file modification times in UTC, and SHA-256 hashes.
For manually provided files, retain the original download date alongside them;
the file modification time is not necessarily the download date.

## Running

Run `soar run reference` when a source changes, not on every staging run.
Use `--refresh` to redownload Census data, or `--offline` to use only files
already on disk. A configured shared root requires `--publish` for writes.
Reference geometry is written under the **input** root; CSVs are written under
the **output** root. The command checks the shared-root guard for both.

The GeoPackage at `raw/reference/geo/reference.gpkg` has full-detail
`district_house`, `district_senate`, and `tract` layers in EPSG:2992.
Simplified WGS84 GeoJSON copies in the same folder are for Power BI. They
and all source files stay outside Git.

## Staged tables

All six CSVs live in `staged/dim_geography/`:

| Table | Contents |
| --- | --- |
| `dim_district.csv` | H01–H60 and S01–S30, Census GEOID, chamber, district number, parent Senate key for House districts, population, land area, vintage. |
| `dim_tract.csv` | 11-digit tract GEOID, county, 2020 population, land and water area, vintage. |
| `bridge_tract_district.csv` | Tract, district, chamber, 2020 population, population share, share basis, vintage. Shares use Geocorr `afact`; zero-population or missing tracts use a flagged centroid assignment. |
| `bridge_site_district.csv` | Site code, House and Senate district keys, tract GEOID and match status. |
| `district_outline.csv` | District key, part, point order, latitude, longitude: district boundaries as ordered points for the Power BI map and nearest-monitor distance. |
| `bridge_point_source_district.csv` | Source number, House and Senate district keys for each permitted facility with coordinates. |

`soar run staging_all` rebuilds the site bridge immediately after `dim_sites`.
`soar run bridge_site_district` runs it independently. If the GeoPackage is
absent, the step logs a skip. Sites without coordinates or outside Oregon
remain in the bridge; non-WGS84 or blank datums are logged and coordinates
are treated as WGS84.

`soar run reference` writes `district_outline.csv`. `soar run staging_all` and
`soar run bridge_point_source_district` write the facility bridge from
`staged/dim_point_sources/dim_points.xlsx` under the **input** root. That
workbook is maintained by hand. Facilities whose latitude or longitude is 0 or
blank (portable facilities) are left out. If the workbook or the GeoPackage is
absent, the step logs a skip.
