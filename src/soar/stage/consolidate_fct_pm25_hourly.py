"""PM2.5 Hourly Consolidation Script.

Consolidates hourly PM2.5 data from AQS (parameters 88101 and 88502) and
Envista (parameter 88502, POC 99) into a single deduplicated fact table.

When multiple sources cover the same site-hour, one record is kept using a
priority hierarchy that matches the criteria daily pipeline:
    1 — AQS 88101 (FRM/FEM, highest quality)
    2 — AQS 88502, POC ≠ 99 (non-FRM/FEM regulatory monitor)
    3 — Envista 88502, POC = 99 (SensOR low-cost sensor)

Output: staged/fct_pm25_hourly/fct_pm25_hourly_{year}.csv
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from soar import config
from soar.aqs.transformers.sample_hourly import transform_aqs_sample_hourly_for_year
from soar.envista.stagers.stage_env import select_transformed_env
from soar.utils import normalize_site_codes

# PM2.5 parameter codes to pull from AQS sample files
_PM25_PARAM_CODES = ["88101", "88502"]

_OUTPUT_COLUMNS = [
    "site_code",
    "date_local",
    "time_local",
    "parameter_code",
    "poc",
    "parameter",
    "sample_measurement",
    "units_of_measure",
    "sample_duration_code",
    "sample_duration",
    "validity_indicator",
    "method_code",
    "method",
    "qualifier",
    "source",
]


def _assign_priority(df: pd.DataFrame) -> "pd.Series[int]":
    """Return a priority integer Series (1 = best) for each row.

    Priority rules:
        1 — parameter_code == "88101"
        2 — parameter_code == "88502" and poc != 99
        3 — parameter_code == "88502" and poc == 99  (Envista / SensOR)
    """
    poc_numeric = pd.to_numeric(df["poc"], errors="coerce")
    param = df["parameter_code"].astype(str)

    priority = np.where(
        param == "88101",
        1,
        np.where(
            (param == "88502") & (poc_numeric != 99),
            2,
            3,
        ),
    )
    return pd.Series(priority, index=df.index, dtype="int64")


def consolidate_pm25_hourly_for_year(
    year: str,
    raw_sample_dir: Path,
    trans_sample_dir: Path,
) -> pd.DataFrame:
    """Consolidate PM2.5 hourly records for a given year.

    Transforms and merges AQS and Envista hourly PM2.5 data, then deduplicates
    to one record per (site_code, date_local, time_local) using the priority
    hierarchy described in the module docstring.

    Args:
        year: Four-digit year string.
        raw_sample_dir: Directory containing raw AQS sample CSV files.
        trans_sample_dir: Directory containing transformed Envista hourly CSV files.

    Returns:
        Consolidated DataFrame. Empty DataFrame if no data is available.
    """
    print(f"  [PM2.5 hourly] Transforming AQS sample data for {year}...")
    aqs_df = transform_aqs_sample_hourly_for_year(
        year, raw_sample_dir, parameter_codes=_PM25_PARAM_CODES
    )

    print(f"  [PM2.5 hourly] Selecting transformed Envista sample data for {year}...")
    env_path = trans_sample_dir / f"env_sample_pm25_{year}.csv"
    raw_env_path = config.RAW_ENV_SAMPLE / f"env_sample_pm25_{year}.csv"
    if not env_path.exists() and raw_env_path.is_file():
        print(
            f"WARNING: Available raw Envista PM2.5 data for {year} will be omitted "
            f"because {env_path} is missing. Run: soar run env_transform "
            f"--bdate {year}-01-01 --edate {year}-12-31 "
            "--group-store pm25 --service sample"
        )
    env_df = select_transformed_env(trans_sample_dir, "sample", "pm25", year)

    frames = [df for df in (aqs_df, env_df) if not df.empty]

    if not frames:
        print(f"  [PM2.5 hourly] No data available for {year}")
        return pd.DataFrame()

    combined = pd.concat(frames, ignore_index=True)
    combined["site_code"] = normalize_site_codes(combined["site_code"])
    combined["parameter_code"] = (
        pd.to_numeric(combined["parameter_code"], errors="raise")
        .astype("Int64")
        .astype("string")
    )

    if combined.empty:
        return pd.DataFrame()

    # Assign priority and sort so keep='first' retains the best record
    combined["_priority"] = _assign_priority(combined)
    combined = combined.sort_values(
        ["site_code", "date_local", "time_local", "_priority"],
        na_position="last",
    )

    # Deduplicate: one record per site-hour
    before = len(combined)
    combined = combined.drop_duplicates(
        subset=["site_code", "date_local", "time_local"],
        keep="first",
    )

    after = len(combined)

    combined = combined.drop(columns=["_priority"])

    # Ensure all output columns are present
    for col in _OUTPUT_COLUMNS:
        if col not in combined.columns:
            combined[col] = pd.NA

    result = combined[_OUTPUT_COLUMNS].copy()

    print(
        f"  [PM2.5 hourly] {year}: {before} rows → {after} after deduplication"
    )

    return result


def run_consolidation() -> None:
    """Run PM2.5 hourly consolidation for all configured years."""

    print("Starting PM2.5 Hourly Consolidation Pipeline")

    raw_sample_dir = config.RAW_AQS_SAMPLE
    trans_sample_dir = config.TRANS_SAMPLE

    if not raw_sample_dir.exists():
        print(f"AQS sample directory not found: {raw_sample_dir}")
        print("Please run the AQS sample extraction pipeline first.")
        raise FileNotFoundError(f"AQS sample directory not found: {raw_sample_dir}")

    staged_dir = config.ROOT / "staged" / "fct_pm25_hourly"
    staged_dir.mkdir(parents=True, exist_ok=True)

    years_processed = 0
    total_records = 0

    for year in range(config.START_YEAR, config.END_YEAR + 1):
        year_str = str(year)
        print(f"\nConsolidating PM2.5 hourly for year {year_str}...")

        consolidated_df = consolidate_pm25_hourly_for_year(
            year_str, raw_sample_dir, trans_sample_dir
        )

        if consolidated_df.empty:
            print(f"  No consolidated data for {year_str}, skipping")
            continue

        output_path = staged_dir / f"fct_pm25_hourly_{year_str}.csv"
        consolidated_df.to_csv(output_path, index=False)

        print(f"  Wrote {len(consolidated_df)} records to {output_path.name}")

        years_processed += 1
        total_records += len(consolidated_df)

    print("\nPM2.5 hourly consolidation complete!")
    print(f"Processed {years_processed} years with {total_records} total records")
    print(f"Output: staged/fct_pm25_hourly/fct_pm25_hourly_{{year}}.csv")


if __name__ == "__main__":
    from soar import config
    config.validate_run()
    run_consolidation()
