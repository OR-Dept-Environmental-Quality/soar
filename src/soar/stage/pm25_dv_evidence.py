"""Supporting evidence for PM2.5 DVs; never supplies daily concentrations."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from soar.utils import normalize_site_codes

MONITOR_DAY = ["site_code", "date_local", "parameter_code", "poc"]
TIERS = {"aqs_frm_fem": 1, "agency_non_frm": 2, "envista": 2, "sensor": 3}


def operational_calendar(daily: pd.DataFrame, documented: pd.DataFrame) -> pd.DataFrame:
    """Provide observed-day selection keys without inventing sampling schedules."""
    fallback = (
        daily[daily["sample_duration_code"].isin(["X", "7"])][MONITOR_DAY]
        .drop_duplicates()
        .copy()
    )
    sensor = fallback["parameter_code"].eq(88502) & fallback["poc"].eq(99)
    fallback["source"] = np.where(sensor, "Envista", "AQS")
    fallback["source_tier"] = np.select(
        [sensor, fallback["parameter_code"].eq(88101)],
        ["sensor", "aqs_frm_fem"],
        default="agency_non_frm",
    )
    fallback["_priority"] = fallback["source_tier"].map(TIERS)
    fallback["_scheduled"] = False
    fallback["sample_interval_days"] = 1
    fallback["continuous_fem"] = False
    fallback["primary_basis"] = "operational_coverage_proxy"
    fallback["schedule_known"] = False
    if documented.empty:
        return fallback
    documented = documented.copy()
    documented["primary_basis"] = "documented"
    documented["schedule_known"] = True
    priorities = ["site_code", "date_local", "_priority"]
    covered = documented[priorities].drop_duplicates().assign(_documented=True)
    fallback = fallback.merge(
        covered, on=priorities, how="left", validate="many_to_one"
    )
    fallback = fallback[fallback["_documented"].isna()].drop(columns="_documented")
    if fallback.empty:
        return documented
    result = pd.concat([documented, fallback], ignore_index=True)
    return result.drop_duplicates(MONITOR_DAY, keep="first")


def normalize_keys(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.copy()
    frame["site_code"] = normalize_site_codes(frame["site_code"])
    frame["date_local"] = pd.to_datetime(
        frame["date_local"], format="mixed", errors="raise"
    ).dt.normalize()
    for column in ["parameter_code", "poc"]:
        frame[column] = pd.to_numeric(frame[column], errors="raise").astype("Int64")
    if "sample_duration_code" in frame:
        frame["sample_duration_code"] = (
            frame["sample_duration_code"]
            .astype("string")
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
        )
    if frame[MONITOR_DAY].isna().any().any():
        raise ValueError("PM2.5 DV evidence contains missing monitor/date keys")
    return frame


def monitor_calendar(path: Path, first_year: int, last_year: int) -> pd.DataFrame:
    """Expand documented designated-monitor periods, including missing days."""
    columns = [
        *MONITOR_DAY,
        "source",
        "source_tier",
        "_priority",
        "_scheduled",
        "sample_interval_days",
        "continuous_fem",
    ]
    if not path.is_file():
        print(
            f"WARNING: PM2.5 DV primary/schedule metadata unavailable: {path}. "
            "Operational estimates will use disclosed primary/credit proxies."
        )
        return pd.DataFrame(columns=columns)
    periods = pd.read_csv(path, dtype=str).drop_duplicates()
    required = {
        "site_code",
        "parameter_code",
        "poc",
        "begin_date",
        "end_date",
        "source",
        "source_tier",
        "sample_interval_days",
        "schedule_anchor",
        "continuous_fem",
        "reference",
    }
    if not required.issubset(periods.columns):
        raise ValueError(
            f"PM2.5 monitor metadata missing columns: {sorted(required - set(periods.columns))}"
        )
    if periods[list(required)].isna().any().any():
        raise ValueError(
            "PM2.5 monitor metadata requires documented, non-null periods and schedules"
        )
    if periods["reference"].str.strip().eq("").any():
        raise ValueError("PM2.5 monitor metadata requires a reference")
    periods["site_code"] = normalize_site_codes(periods["site_code"])
    for column in ["begin_date", "end_date", "schedule_anchor"]:
        periods[column] = pd.to_datetime(periods[column], errors="raise")
    periods["sample_interval_days"] = pd.to_numeric(
        periods["sample_interval_days"], errors="raise"
    )
    interval = periods["sample_interval_days"]
    if ((interval < 1) | (interval % 1 != 0)).any():
        raise ValueError("PM2.5 sampling intervals must be positive whole days")
    if (periods["begin_date"] > periods["end_date"]).any():
        raise ValueError("PM2.5 monitor period ends before it begins")
    if not periods["source_tier"].isin(TIERS).all():
        raise ValueError(f"PM2.5 source_tier must be one of {sorted(TIERS)}")
    if not periods["source"].isin(["AQS", "Envista"]).all():
        raise ValueError("PM2.5 monitor source must be AQS or Envista")
    if ((periods["source_tier"] == "aqs_frm_fem") & (periods["source"] != "AQS")).any():
        raise ValueError("The AQS FRM/FEM tier requires AQS provenance")
    boolean = periods["continuous_fem"].str.lower().str.strip()
    if not boolean.isin(["true", "false", "y", "n", "1", "0"]).all():
        raise ValueError("continuous_fem must be an explicit boolean")
    periods["continuous_fem"] = boolean.isin(["true", "y", "1"])
    frames = []
    for row in periods.to_dict("records"):
        start = max(row["begin_date"], pd.Timestamp(first_year, 1, 1))
        end = min(row["end_date"], pd.Timestamp(last_year, 12, 31))
        if start > end:
            continue
        dates = pd.date_range(start, end)
        frame = pd.DataFrame(
            {
                key: row[key]
                for key in [
                    "site_code",
                    "parameter_code",
                    "poc",
                    "source",
                    "source_tier",
                    "sample_interval_days",
                    "continuous_fem",
                ]
            },
            index=dates,
        )
        frame["date_local"] = dates
        frame["_priority"] = TIERS[row["source_tier"]]
        frame["_scheduled"] = (dates - row["schedule_anchor"]).days % int(
            row["sample_interval_days"]
        ) == 0
        frames.append(frame)
    if not frames:
        return pd.DataFrame(columns=columns)
    calendar = normalize_keys(pd.concat(frames, ignore_index=True))
    if calendar.duplicated(["site_code", "date_local", "_priority"]).any():
        raise ValueError("Overlapping primary designations within a PM2.5 source tier")
    if calendar.duplicated(MONITOR_DAY).any():
        raise ValueError(
            "A PM2.5 monitor cannot occupy multiple source tiers on the same day"
        )
    return calendar[columns]


def aqs_concurrence(raw_dir: Path, years: list[int]) -> pd.DataFrame:
    """Read only documented AQS concurred summaries, not replacement values."""
    frames = []
    for year in years:
        path = raw_dir / f"aqs_daily_pm25_{year}.csv"
        if not path.is_file():
            continue
        frame = pd.read_csv(path, dtype=str)
        frame = frame[frame["event_type"].eq("Concurred Events Excluded")].copy()
        if frame.empty:
            continue
        frame["site_code"] = (
            pd.to_numeric(frame["state_code"], errors="raise")
            .astype("Int64")
            .astype("string")
            .str.zfill(2)
            + pd.to_numeric(frame["county_code"], errors="raise")
            .astype("Int64")
            .astype("string")
            .str.zfill(3)
            + pd.to_numeric(frame["site_number"], errors="raise")
            .astype("Int64")
            .astype("string")
            .str.zfill(4)
        )
        frame = normalize_keys(frame)
        scope_keys = [*MONITOR_DAY, "sample_duration_code"]
        frame["_scope_known"] = frame.groupby(scope_keys)[
            "pollutant_standard"
        ].transform(
            lambda standards: (
                standards.isna().any()
                or {"PM25 Annual 2024", "PM25 24-hour 2024"}.issubset(set(standards))
            )
        )
        frame["arithmetic_mean"] = pd.to_numeric(
            frame["arithmetic_mean"], errors="raise"
        )
        frame["_concurred_count"] = pd.to_numeric(
            frame["observation_count"], errors="raise"
        )
        frames.append(
            frame[
                [
                    *MONITOR_DAY,
                    "sample_duration_code",
                    "arithmetic_mean",
                    "_concurred_count",
                    "_scope_known",
                ]
            ]
        )
    columns = [
        *MONITOR_DAY,
        "sample_duration_code",
        "arithmetic_mean",
        "_concurred_count",
        "_scope_known",
    ]
    return (
        pd.concat(frames, ignore_index=True).drop_duplicates()
        if frames
        else pd.DataFrame(columns=columns)
    )


def aqs_hourly_coverage(raw_dir: Path, years: list[int]) -> pd.DataFrame:
    """Recover unambiguous hourly counts; a daily block count is not hours."""
    frames = []
    for year in years:
        path = raw_dir / f"aqs_daily_pm25_{year}.csv"
        if not path.is_file():
            continue
        frame = pd.read_csv(
            path,
            dtype=str,
            usecols=[
                "state_code",
                "county_code",
                "site_number",
                "parameter_code",
                "poc",
                "date_local",
                "sample_duration_code",
                "observation_count",
            ],
        )
        frame = frame[frame["sample_duration_code"].isin(["1", "1.0"])].copy()
        if frame.empty:
            continue
        frame["site_code"] = (
            frame["state_code"].str.zfill(2)
            + frame["county_code"].str.zfill(3)
            + frame["site_number"].str.zfill(4)
        )
        frame = normalize_keys(frame)
        frame["_hour_count"] = pd.to_numeric(frame["observation_count"], errors="raise")
        counts = frame.groupby(MONITOR_DAY)["_hour_count"]
        consistent = counts.nunique().eq(1)
        if not consistent.all():
            print(
                f"WARNING: Omitting {int((~consistent).sum())} ambiguous AQS hourly counts in {year}"
            )
        frame = counts.first().loc[consistent].reset_index()
        frames.append(frame)
    columns = [*MONITOR_DAY, "_hour_count", "_zero_fill_mean"]
    if not frames:
        return pd.DataFrame(columns=columns)
    result = pd.concat(frames, ignore_index=True)
    result["_zero_fill_mean"] = np.nan
    return result[columns]


def envista_hourly_coverage(input_root: Path, years: list[int]) -> pd.DataFrame:
    """Recover same-instrument coverage; never average monitors or supply a mean."""
    columns = [*MONITOR_DAY, "_hour_count", "_zero_fill_mean"]
    metadata = (
        input_root / "raw" / "envista" / "monitors" / "envista_stations_monitors.csv"
    )
    if not metadata.is_file():
        return pd.DataFrame(columns=columns)
    stations = pd.read_csv(metadata, dtype=str)[
        ["station_id", "stations_tag"]
    ].drop_duplicates()
    if stations["station_id"].duplicated().any():
        raise ValueError(
            "Ambiguous Envista station-to-site mapping for PM2.5 DV coverage"
        )
    frames = []
    for year in years:
        path = input_root / "raw" / "envista" / "sample" / f"env_sample_pm25_{year}.csv"
        if not path.is_file():
            continue
        frame = pd.read_csv(
            path,
            dtype={
                "stationId": str,
                "data_channels_id": str,
                "data_datetime": str,
            },
        )
        valid = (
            frame["data_channels_valid"]
            .astype("string")
            .str.lower()
            .isin(["true", "1"])
        )
        frame = frame[valid].copy()
        if frame.empty:
            continue
        if frame[["stationId", "data_channels_id"]].isna().any().any():
            raise ValueError(
                "Envista DV hourly evidence has missing instrument identifiers"
            )
        # Envista stores local timestamps with a fixed offset. Do not mix DST days.
        times = pd.to_datetime(frame["data_datetime"], format="mixed", errors="raise")
        if not isinstance(times.dtype, pd.DatetimeTZDtype):
            raise ValueError(
                "Envista DV hourly evidence requires fixed-offset local-standard timestamps"
            )
        offsets = times.map(lambda value: value.utcoffset().total_seconds())
        if not offsets.eq(-8 * 3600).all():
            raise ValueError(
                "Envista DV hourly evidence is not Oregon local standard time"
            )
        if not (times.dt.minute.eq(0) & times.dt.second.eq(0)).all():
            raise ValueError("Envista DV hourly evidence is not aligned to whole hours")
        frame["date_local"] = times.dt.tz_localize(None).dt.normalize()
        frame["_hour"] = times.dt.hour
        values = pd.to_numeric(frame["data_channels_value"], errors="raise")
        if not (np.isfinite(values) & values.ne(-9999)).all():
            raise ValueError(
                "Invalid/sentinel Envista measurement marked valid in hourly evidence"
            )
        frame["_hour_value"] = np.trunc(values * 10) / 10
        instrument_hour = ["stationId", "data_channels_id", "date_local", "_hour"]
        frame = frame.drop_duplicates([*instrument_hour, "_hour_value"])
        if frame.duplicated(instrument_hour).any():
            raise ValueError("Conflicting Envista values for the same instrument-hour")
        coverage = (
            frame.groupby(instrument_hour[:-1])
            .agg(_hour_count=("_hour", "count"), _zero_fill_mean=("_hour_value", "sum"))
            .reset_index()
        )
        coverage["_zero_fill_mean"] /= 24
        coverage = coverage.merge(
            stations, left_on="stationId", right_on="station_id", validate="many_to_one"
        )
        if coverage["stations_tag"].isna().any():
            raise ValueError("Envista hourly evidence has unmapped station identifiers")
        coverage["site_code"] = coverage["stations_tag"]
        coverage["parameter_code"] = 88502
        coverage["poc"] = 99
        coverage = normalize_keys(coverage)
        ambiguous = coverage.duplicated(MONITOR_DAY, keep=False)
        if ambiguous.any():
            print(
                f"WARNING: Omitting {int(ambiguous.sum())} ambiguous multi-instrument Envista coverage records"
            )
        frames.append(coverage.loc[~ambiguous, columns])
    return (
        pd.concat(frames, ignore_index=True)
        if frames
        else pd.DataFrame(columns=columns)
    )
