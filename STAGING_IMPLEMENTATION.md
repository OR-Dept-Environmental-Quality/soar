# Staging Pipeline Implementation Summary

## Overview
Successfully implemented comprehensive staging pipelines to create fact and dimension tables from transform layer data. All pipelines properly exclude geographic fields (latitude, longitude, county) from fact tables to maintain separation between measurement data and site dimension data.

## Created Staging Scripts

### Fact Table Staging Scripts
Located in `src/soar/stage/`:

1. **`consolidate_fct_toxics_annual.py`**
   - Source: `transform/trv/annual/trv_annual_YYYY.csv`
   - Output: `staged/fct_toxics_annual_YYYY.csv`
   - Fields: All TRV annual fields except geographic coordinates
   - Status: ✅ Tested and working (20 years, 10,549 total records)

2. **`consolidate_fct_toxics_sample.py`**
   - Source: `transform/trv/sample/trv_sample_YYYY.csv` 
   - Output: `staged/fct_toxics_sample_YYYY.csv`
   - Fields: All TRV sample fields except geographic coordinates

3. **`consolidate_fct_criteria_daily.py`**
   - Source: `transform/aqi/aqi_aqs_daily_YYYY.csv`
   - Output: `staged/fct_criteria_daily_YYYY.csv`
   - Fields: All AQI daily fields except geographic coordinates

### Dimension Table Staging Scripts
Located in `src/soar/stage/`:

4. **`consolidate_dim_sites.py`**
   - Source: `transform/monitors/aqs_monitors.csv`
   - Output: `staged/dim_sites.csv` 
   - Purpose: Site dimension data including geographic coordinates
   - Status: ✅ Tested and working (170 site records)

5. **`consolidate_dim_pollutant.py`**
   - Source: `ops/dimPollutant.csv`
   - Output: `staged/dim_pollutant.csv`
   - Purpose: Pollutant parameter dimension data
   - Status: ✅ Tested and working (112 parameters: 109 toxics, 1 PM2.5, 1 ozone)

## Pipeline Runner Scripts
Located in `src/soar/pipelines/aqs/` (original paths remain compatibility shims):

- **`run_staging_all.py`** - Comprehensive runner for all staging pipelines
- **`run_fct_toxics_annual.py`** - Individual runner for toxics annual staging
- **`run_fct_toxics_sample.py`** - Individual runner for toxics sample staging  
- **`run_fct_criteria_daily.py`** - Individual runner for criteria daily staging
- **`run_dim_tables.py`** - Runner for both dimension table staging

## Field Architecture

### Envista PM2.5 hourly prerequisite

Before rebuilding PM2.5 hourly, create the Envista sample transform for the
requested year, for example:

```powershell
soar run env_transform --bdate 2025-01-01 --edate 2025-12-31 --group-store pm25 --service sample
soar run fct_pm25_hourly --bdate 2025-01-01 --edate 2025-12-31
```

Hourly staging normalizes site and parameter codes before choosing AQS 88101,
then AQS 88502 other than POC 99, then Envista POC 99. If raw Envista data exist
but the transform is missing, staging warns explicitly and retains its existing
AQS-only fallback.

### PM2.5 design-value evidence and validity

The DV concentration input remains `staged/fct_criteria_daily`. Neither that
schema changes. The recovered legacy `fct_pm25_dv.csv` contract has 35 columns,
including `hms_smoke_days` and 15 `_no_smoke` fields expected by Power Query.
The reduced 19-column recovery output is accepted only as a migration source;
the published target must match the complete ordered 35-column contract.
The calculation
selects one instrument per site-day: AQS FRM/FEM, then agency non-FRM/Envista,
then SensOR. Agency non-FRM includes the AQS nephelometer and integrated
non-FRM series; these are not relabeled FEM. The existing Envista catalog's
88502/99/method 999 mapping remains SensOR. The calculation never averages
monitors or selects the highest concentration as a substitute for a primary
designation. These are operational SOAR estimates, not official EPA regulatory
determinations.

The input root may supply `metadata/pm25_dv_monitors.csv` with these columns:

```csv
site_code,parameter_code,poc,begin_date,end_date,source,source_tier,sample_interval_days,schedule_anchor,continuous_fem,reference
```

Each row documents one **designated instrument** for an inclusive effective
period, not every collocated monitor. `source` is `AQS` or `Envista`; `source_tier`
is `aqs_frm_fem`, `agency_non_frm`, `envista`, or `sensor`. These represent provenance and instrument
class separately. Parameter 88502 or the import label `Envista` does not
establish the instrument class. Supply authoritative primary histories and
approved operating/sampling calendars, not the existing site-only monitor
inventory or dates inferred from available readings as authoritative history.

Missing metadata no longer blocks numerical results. Where a documented
designation is unavailable, the operational preference is the instrument with
the greatest number of usable unique days within its site/year/class, then
stable parameter/POC/source tie-breaks. Other collocated instruments in that
class do not replace it; missing preferred values fall through to the next
class. This is disclosed as `primary_basis=operational_coverage_proxy`, never
as an EPA primary designation.

`sample_interval_days` is a positive whole number. `schedule_anchor` is a
documented scheduled date that fixes the sampling phase, including for 1-in-3
or 1-in-6 schedules. Split periods for schedule/primary changes and approved
seasonal operation. `continuous_fem` is an explicit boolean documenting
eligibility for the Appendix N continuous-FEM credit exception; do not mark
non-FEM instruments as FEMs. `reference` identifies the supporting public
record/network plan. Multiple designated instruments in the same tier on the
same day are an error.

Supporting joins do not replace staged concentrations:

- Raw AQS daily `Concurred Events Excluded` summaries establish concurrence
  for the matching monitor, date, duration and staged summary. Conflicting
  standard-specific summaries remain unresolved. Generic exclusions without
  concurrence cannot replace an available events-included value.
- Envista daily coverage comes from distinct valid hours of the same raw
  station/channel in fixed Oregon local-standard time. The raw daily `count`
  field is not an hourly count. Ambiguous multi-instrument coverage is omitted
  with a warning, not averaged.
- AQS duration X reports count 24-hour blocks, not hours, including reports
  with more than one block. Unambiguous duration-1 AQS daily summaries
  supply same-monitor hourly counts where available. Ambiguous count evidence
  is warned about and omitted, never selected by maximum.
- Where hourly counts are known, continuous daily values require at least
  18 hours, or a zero-filled 24-hour average of at least 35.5. Integrated
  24-hour filter samples do not need 18 hourly readings.
- Where hourly proof is unavailable, an otherwise valid staged daily value
  marked `Y` is retained with `coverage_basis=staged_validity_only`. This does
  not waive known inadequate coverage. Legacy Envista labels such as
  `Micrograms per cubic meter` are recognized as micrograms per cubic meter;
  incompatible concentration units still fail.

Quarterly capture uses the documented schedule, scheduled/make-up sample
credit, and Appendix N rounding. Extra values remain eligible for means and
percentile selection, but do not deepen the percentile rank. Only contributed
continuous-FEM samples receive the special credit exception. Annual and daily
validity are evaluated independently, including exceedance exceptions and
minimum/maximum quarterly substitution diagnostics. Without a documented
schedule, one selected usable day supplies one operational credit
(`credit_basis=observed_days_proxy`); required scheduled counts and capture
remain unknown, not fabricated as 100 percent.

Annual operational means equally weight the available quarterly means,
disclosing the number of quarters represented. Three consecutive years with
computable components are required for three-year values. Missing years and
empty quarters are not filled with zero. Computable current-year estimates
are published as provisional, with the selected concentration cutoff in
`concentration_as_of`. Substitution tests never replace observed data.

No SOAR wildfire flag, HMS tag or concentration/season heuristic excludes
observations from the main DV columns. Blank event labels do not count as
exceptional events.

The restored descriptive no-smoke scenario removes a selected day only when
both HMS smoke was observed and its untruncated concentration exceeded
15 ug/m3 in the legacy season, excluding July 4: July 1-September 30 before
2020, June 1-October 25 from 2020 onward. `wildfire_days` uses this recovered
season/threshold rule; `hms_smoke_days` counts HMS detections on selected usable
DV days independently of season or concentration. This differs from the
AQI-day-based HMS companion below.

Both scenarios share the corrected primary selection, credit, precision,
three-consecutive-year and operational partial-quarter rules. Smoke removal
never triggers another monitor selection. No-smoke sample credit is recomputed
after removal, and an empty component year cannot produce a three-year value.
The historical highest-concentration selection and unconditional compliance
flags were not restored. No-smoke fields are counterfactual estimates, not
EPA-authorized exceptional-event exclusions or regulatory determinations.

HMS enrichment reuses the daily AQI coverage-aware join, with concentration
rather than AQI indicating PM2.5 presence. Entirely unknown HMS counts remain
null, not zero. Partial counts are observed lower bounds. No-smoke estimates
retain days without confirmed smoke evidence, but unknown HMS on potentially
excludable days prevents verified no-smoke comparison flags. The validity
companion records no-smoke known/unknown HMS days, excluded counts, evidence,
capture and validity separately; the daily audit records both smoke flags.

Computable operational three-year DV fields are populated even when strict
validity is unknown or fails. The associated `meets_*` flags remain null unless
the evidence and validity checks support them. This intentionally separates
numerical availability from an evidence-supported standard comparison.
`transform/pm25_dv/validity.csv` contains candidate values, validity reasons,
required/creditable quarterly counts and capture, operational-estimate flags,
simple threshold comparisons and the evidence/selection bases.
`transform/pm25_dv/monitor_days.csv` contains the selected monitor and daily
decision audit. Missing primary, schedule, coverage or event evidence produces
an explicit warning. A computable estimate does not imply EPA-equivalent
validity. Reports must not filter away operational values merely because
their unverified `meets_*` flags are null.

Before publication the runner verifies the exact staged schema, unique
nonempty keys and usable numerical payload. It refuses to replace populated
DVs with all-null DVs, checks for concurrent output changes and atomically
replaces the staged CSV. Missing inputs or a calculation regression must not
silently erase the published product.

### HMS smoke enrichment in daily AQI

The AQI daily staging runner enriches each year's output before writing it,
using `add_hms_smoke_tags` in `consolidate_aqi_daily.py`. It reads
`staged/hms/hms_smoke_YYYY.csv` and left-joins normalized `site_code` and
`date_local` keys. Duplicate HMS keys fail explicitly rather than multiplying
AQI rows.

`smoke_level` and `hms_smoke_tag` apply only to days with PM2.5 AQI data,
including SensOR. With an available HMS file, unmatched days have no smoke level
and a false tag. If the HMS file is unavailable, the runner warns and writes
null smoke levels and nullable boolean tags to indicate unknown coverage.
No separate enrichment command is required.

The published AQI contract is the existing ordered 16-column schema, ending
with `pm25_wildfire_tag,hms_smoke_tag,smoke_level`. The runner rejects missing,
extra or reordered columns before overwriting an annual output. Every data
refresh must verify schema compatibility against the existing published
contract before publication, including column names/order, compatible types
and consistent schemas across annual partitions. Validate an isolated build,
preserve unrelated values, back up the target and check for concurrent changes
before publishing. Missing HMS coverage must remain unknown, not false.

For the 2026 refresh, NOAA daily smoke polygon archives and their retrieval
manifest are retained in `raw/hms/2026`. Spatial matching uses documented site
coordinates transformed from their declared datum to WGS84. UTC polygon
`Start`/`End` observations are assigned to overlapping fixed UTC-08:00
local-standard days; the highest observed density wins for a site-day.
Invalid source geometries are repaired with `make_valid` and an explicit
warning; the original downloaded archives are preserved for audit.
`hms_smoke.py` supplies the spatial matching and descriptive DV summary helpers.
The [NOAA HMS product information](https://www.ospo.noaa.gov/products/land/hms.html)
documents the observation timestamps as UTC.

The existing three-column `staged/hms/hms_smoke_2026.csv` contract is retained.
`transform/hms/coverage_2026.csv` separately records site-day coverage. An
unmatched PM2.5 day is false only when coverage is complete; missing archives,
provisional UTC archives or unlocated sites remain unknown. Both UTC dates
overlapping a local-standard day must be available and completed before
coverage is marked complete. Historical HMS files without coverage companions
retain their existing behavior.

`transform/pm25_dv/hms_smoke_2026.csv` is a descriptive site/year companion
keyed to the existing DV rows. It is separate from the restored staged count. Its
`hms_smoke_days` counts observed smoke on PM2.5 AQI days, not DV-creditable
samples. `pm25_days`, `hms_known_days`, `hms_unknown_days` and
`hms_coverage_complete` disclose coverage. An entirely unknown count is null;
partially covered counts are lower bounds. These annotations neither alter
numeric DVs nor exclude observations. Strict evidence validation still
requires the primary/sampling metadata above; operational estimates do not.

### Excluded from Fact Tables
Geographic fields properly excluded to maintain data architecture:
- `latitude`
- `longitude` 
- `county`
- `monitors_site_code` (not present in source data)

### Available in Dimension Tables
Geographic and site information available via `dim_sites.csv` for joins on `site_code`:
- Site coordinates (latitude, longitude)
- County information
- Site metadata (monitoring objectives, methods, etc.)

## Data Schema Alignment

### fct_toxics_annual_YYYY.csv
```
site_code, parameter, sample_duration, parameter_code, poc, method, year, 
units_of_measure, observation_count, observation_percent, validity_indicator,
valid_day_count, required_day_count, exceptional_data_count, null_observation_count,
primary_exceedance_count, secondary_exceedance_count, certification_indicator,
arithmetic_mean, arithmetic_mean_ug_m3, ugm3_converted, xtrv_cancer, xtrv_noncancer,
standard_deviation, first_max_value, first_max_value_ug_m3, xtrv_acute_first,
first_max_datetime, second_max_value, second_max_value_ug_m3, xtrv_acute_second,
second_max_datetime, third_max_value, third_max_datetime, fourth_max_value,
fourth_max_datetime, first_max_nonoverlap_value, first_max_n_o_datetime,
second_max_nonoverlap_value, second_max_n_o_datetime, ninety_ninth_percentile,
ninety_eighth_percentile, ninety_fifth_percentile, ninetieth_percentile,
seventy_fifth_percentile, fiftieth_percentile, tenth_percentile
```

### fct_toxics_sample_YYYY.csv
```
site_code, parameter_code, poc, parameter, date_local, sample_measurement,
units_of_measure, sample_measurement_ug_m3, trv_cancer, trv_noncancer, trv_acute,
xtrv_cancer, xtrv_noncancer, xtrv_acute, qualifier, sample_duration, sample_frequency,
detection_limit, uncertainty, method_type, method, method_code
```

### fct_criteria_daily_YYYY.csv
```
parameter_code, poc, parameter, sample_duration_code, sample_duration, date_local,
units_of_measure, event_type, observation_count, observation_percent, validity_indicator,
arithmetic_mean, first_max_value, first_max_hour, aqi, method_code, method, site_code
```

## Test Results

✅ **Dimension Tables**: Successfully created
- `dim_sites.csv`: 170 site records
- `dim_pollutant.csv`: 112 parameter records

✅ **Toxics Annual Facts**: Successfully created 20 yearly files
- Years 2005-2024 processed
- Total: 10,549 records across all years
- All 47 required columns present
- Geographic fields properly excluded

## Usage

### Run All Staging Pipelines
```bash
soar run staging_all
```

### Run Individual Pipelines
```bash
soar run fct_toxics_annual
soar run fct_toxics_sample
soar run fct_criteria_daily
soar run dim_tables
```

## Architecture Benefits

1. **Proper Data Separation**: Fact tables contain only measurement data
2. **Dimensional Modeling**: Geographic data available via dimension table joins
3. **Consistent Schema**: All staging scripts follow the same pattern
4. **Comprehensive Coverage**: Handles toxics annual, toxics sample, criteria daily, and dimensions
5. **Error Handling**: Scripts provide detailed logging and error reporting
6. **Flexible Execution**: Can run all pipelines together or individually

## Output Location
All staging files written to: `C:\Users\abiberi\Oregon\DEQ - Air Data Team - DataRepo\soar\staged\`