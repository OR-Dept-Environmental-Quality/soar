"""Build daily ozone records from transformed Envista hourly samples."""

from __future__ import annotations

import numpy as np
import pandas as pd

from .calculate_aqi import calculate_aqi

_OUTPUT_COLUMNS = [
    "site_code",
    "parameter_code",
    "poc",
    "parameter",
    "sample_duration_code",
    "sample_duration",
    "date_local",
    "units_of_measure",
    "event_type",
    "observation_count",
    "observation_percent",
    "validity_indicator",
    "arithmetic_mean",
    "first_max_value",
    "first_max_hour",
    "aqi",
    "method_code",
    "method",
    "source",
]


def transform_env_ozone_daily(hourly: pd.DataFrame) -> pd.DataFrame:
    """Calculate daily maximum 8-hour ozone from transformed hourly samples."""
    required = {
        "site_code",
        "date_local",
        "time_local",
        "sample_measurement",
    }
    missing = required - set(hourly.columns)
    if missing:
        raise KeyError(f"Missing ozone hourly columns: {sorted(missing)}")
    if hourly.empty:
        return pd.DataFrame(columns=_OUTPUT_COLUMNS)

    hourly = hourly[
        (hourly["validity_indicator"] == "Y")
        & (pd.to_numeric(hourly["parameter_code"], errors="coerce") == 44201)
    ].copy()
    if hourly.empty:
        return pd.DataFrame(columns=_OUTPUT_COLUMNS)

    hourly["timestamp"] = pd.to_datetime(
        hourly["date_local"].astype(str) + " " + hourly["time_local"].astype(str),
        errors="coerce",
    )
    hourly["sample_measurement"] = pd.to_numeric(
        hourly["sample_measurement"], errors="coerce"
    )
    hourly = hourly.dropna(subset=["timestamp", "sample_measurement"])

    rows: list[dict] = []
    for site_code, site_hourly in hourly.groupby("site_code", sort=False):
        site_hourly = (
            site_hourly.sort_values("timestamp")
            .drop_duplicates("timestamp", keep="last")
            .set_index("timestamp")["sample_measurement"]
        )
        full_index = pd.date_range(
            start=site_hourly.index.min(),
            end=site_hourly.index.max(),
            freq="h",
        )
        values = np.floor(site_hourly.reindex(full_index) * 1000) / 1000
        rolling_counts = values.rolling(8, min_periods=6).count()
        rolling_means = values.rolling(8, min_periods=6).mean()
        windows = pd.DataFrame(
            {"mean": rolling_means, "count": rolling_counts}
        ).dropna()
        windows.index = windows.index - pd.to_timedelta(7, unit="h")
        windows = windows[
            (windows.index.date >= site_hourly.index.min().date())
            & (windows.index.date <= site_hourly.index.max().date())
        ]
        if windows.empty:
            continue

        representative = (
            site_hourly.reset_index()
            .assign(date=lambda frame: frame["timestamp"].dt.strftime("%Y-%m-%d"))
            .groupby("date")["sample_measurement"]
            .agg(["mean", "count"])
        )
        windows["date"] = windows.index.strftime("%Y-%m-%d")
        windows["max_8hr"] = np.floor(windows["mean"] * 1000) / 1000
        windows = windows[windows["date"].isin(representative.index)]
        if windows.empty:
            continue
        max_by_date = (
            windows.sort_values(["date", "max_8hr", "count"])
            .groupby("date", sort=False)
            .tail(1)
        )
        meta = hourly[hourly["site_code"] == site_code].iloc[0]

        for window in max_by_date.itertuples():
            stats = representative.loc[window.date]
            observation_count = int(stats["count"])
            rows.append(
                {
                    "site_code": site_code,
                    "parameter_code": meta["parameter_code"],
                    "poc": int(meta["poc"]) if pd.notna(meta["poc"]) else pd.NA,
                    "parameter": meta["parameter"],
                    "sample_duration_code": "W",
                    "sample_duration": "8-HR RUN AVG BEGIN HOUR",
                    "date_local": str(window.date),
                    "units_of_measure": meta["units_of_measure"],
                    "event_type": "No Events",
                    "observation_count": observation_count,
                    "observation_percent": round(observation_count / 24 * 100, 1),
                    "validity_indicator": "Y",
                    "arithmetic_mean": float(stats["mean"]),
                    "first_max_value": float(window.max_8hr),
                    "first_max_hour": int(window.Index.hour),
                    "aqi": pd.NA,
                    "method_code": meta["method_code"],
                    "method": meta["method"],
                    "source": meta["source"],
                }
            )

    result = pd.DataFrame(rows, columns=_OUTPUT_COLUMNS)
    return calculate_aqi(result, pollutant="ozone")
