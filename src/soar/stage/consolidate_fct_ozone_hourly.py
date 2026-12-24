"""Ozone Hourly Consolidation Script.

Consolidates hourly ozone data from AQS (parameter 44201) and fills missing
site-hours from transformed Envista ozone data.

Output: staged/fct_ozone_hourly/fct_ozone_hourly_{year}.csv
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd


from soar import config
from soar.aqs.transformers.sample_hourly import transform_aqs_sample_hourly_for_year
from soar.envista.stagers.stage_env import select_transformed_env
from soar.utils import normalize_site_codes


_OZONE_PARAM_CODES = ["44201"]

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


def consolidate_ozone_hourly_for_year(
    year: str,
    raw_sample_dir: Path,
    trans_sample_dir: Path | None = None,
) -> pd.DataFrame:
    """Consolidate ozone hourly records for a given year.

    Transforms AQS hourly ozone data and returns it ready for staging.
    AQS takes priority when both sources contain the same site-hour.

    Args:
        year: Four-digit year string.
        raw_sample_dir: Directory containing raw AQS sample CSV files.

    Returns:
        Consolidated DataFrame. Empty DataFrame if no data is available.
    """
    print(f"  [Ozone hourly] Transforming AQS sample data for {year}...")
    aqs_df = transform_aqs_sample_hourly_for_year(
        year, raw_sample_dir, parameter_codes=_OZONE_PARAM_CODES
    )
    env_df = (
        select_transformed_env(trans_sample_dir, "sample", "ozone", year)
        if trans_sample_dir is not None
        else pd.DataFrame()
    )
    frames = [df for df in (aqs_df, env_df) if not df.empty]

    if not frames:
        print(f"  [Ozone hourly] No data available for {year}")
        return pd.DataFrame()

    aqs_df["_source_priority"] = 0
    env_df["_source_priority"] = 1
    df = pd.concat(
        [frame for frame in (aqs_df, env_df) if not frame.empty],
        ignore_index=True,
    )
    df["site_code"] = normalize_site_codes(df["site_code"])
    df = (
        df.sort_values(
            ["site_code", "date_local", "time_local", "_source_priority"]
        )
        .drop_duplicates(
            subset=["site_code", "date_local", "time_local"],
            keep="first",
        )
        .drop(columns=["_source_priority"])
    )

    # Ensure all output columns are present
    for col in _OUTPUT_COLUMNS:
        if col not in df.columns:
            df[col] = pd.NA

    result = df[_OUTPUT_COLUMNS].copy()

    print(f"  [Ozone hourly] {year}: {len(result)} records")

    return result


def run_consolidation() -> None:
    """Run ozone hourly consolidation for all configured years."""
    print("Starting Ozone Hourly Consolidation Pipeline")

    raw_sample_dir = config.RAW_AQS_SAMPLE
    trans_sample_dir = config.TRANS_SAMPLE

    if not raw_sample_dir.exists():
        print(f"AQS sample directory not found: {raw_sample_dir}")
        print("Please run the AQS sample extraction pipeline first.")
        raise FileNotFoundError(f"AQS sample directory not found: {raw_sample_dir}")

    staged_dir = config.ROOT / "staged" / "fct_ozone_hourly"
    staged_dir.mkdir(parents=True, exist_ok=True)

    years_processed = 0
    total_records = 0

    for year in range(config.START_YEAR, config.END_YEAR + 1):
        year_str = str(year)
        print(f"\nConsolidating ozone hourly for year {year_str}...")

        consolidated_df = consolidate_ozone_hourly_for_year(        year_str, raw_sample_dir, trans_sample_dir)

        if consolidated_df.empty:
            print(f"  No consolidated data for {year_str}, skipping")
            continue

        output_path = staged_dir / f"fct_ozone_hourly_{year_str}.csv"
        consolidated_df.to_csv(output_path, index=False)

        print(f"  Wrote {len(consolidated_df)} records to {output_path.name}")

        years_processed += 1
        total_records += len(consolidated_df)

    print("\nOzone hourly consolidation complete!")
    print(f"Processed {years_processed} years with {total_records} total records")
    print(f"Output: staged/fct_ozone_hourly/fct_ozone_hourly_{{year}}.csv")


if __name__ == "__main__":
    from soar import config
    config.validate_run()
    run_consolidation()
