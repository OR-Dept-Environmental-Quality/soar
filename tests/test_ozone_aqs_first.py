"""Tests for AQS-first ozone selection in staged daily data."""

from __future__ import annotations

import pandas as pd

from soar.stage import consolidate_fct_ozone_hourly as ozone_hourly
from soar.stage.consolidate_aqi_daily import consolidate_aqi_daily_for_year
from soar.stage.consolidate_fct_criteria_daily import (
    consolidate_criteria_daily_for_year,
)

_DAILY_COLUMNS = [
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
    "site_code",
]


def _ozone_row(value: float, aqi: int) -> dict:
    return {
        "parameter_code": 44201,
        "poc": 1,
        "parameter": "Ozone",
        "sample_duration_code": "W",
        "sample_duration": "8-HR RUN AVG BEGIN HOUR",
        "date_local": "2026-06-23",
        "units_of_measure": "Parts per million",
        "event_type": "No Events",
        "observation_count": 24,
        "observation_percent": 100,
        "validity_indicator": "Y",
        "arithmetic_mean": value,
        "first_max_value": value,
        "first_max_hour": 10,
        "aqi": aqi,
        "method_code": 87,
        "method": "INSTRUMENTAL - ULTRA VIOLET ABSORPTION",
        "site_code": "410050004",
    }


def test_criteria_daily_prefers_aqs_ozone_for_matching_date(tmp_path):
    pd.DataFrame([_ozone_row(0.050, 46)], columns=_DAILY_COLUMNS).to_csv(
        tmp_path / "aqi_aqs_daily_2026.csv", index=False
    )
    pd.DataFrame([_ozone_row(0.080, 133)], columns=_DAILY_COLUMNS).to_csv(
        tmp_path / "aqi_envista_daily_2026.csv", index=False
    )

    result = consolidate_criteria_daily_for_year("2026", tmp_path)

    assert len(result) == 1
    assert result.iloc[0]["first_max_value"] == 0.050


def test_aqi_daily_prefers_aqs_ozone_for_matching_date(tmp_path):
    pd.DataFrame([_ozone_row(0.050, 46)], columns=_DAILY_COLUMNS).to_csv(
        tmp_path / "aqi_envista_daily_2026.csv", index=False
    )
    pd.DataFrame([_ozone_row(0.080, 133)], columns=_DAILY_COLUMNS).to_csv(
        tmp_path / "aqi_aqs_daily_2026.csv", index=False
    )
    categories = pd.DataFrame(
        {
            "aqi_category": ["Good", "Moderate"],
            "low_aqi": [0, 51],
            "high_aqi": [50, 100],
        }
    )

    result = consolidate_aqi_daily_for_year("2026", tmp_path, categories)

    assert len(result) == 1
    assert result.iloc[0]["ozone_aqi"] == 133


def test_invalid_aqs_ozone_still_suppresses_envista_fill(tmp_path):
    invalid_aqs = _ozone_row(0.027, 23)
    invalid_aqs["validity_indicator"] = "N"
    pd.DataFrame([invalid_aqs], columns=_DAILY_COLUMNS).to_csv(
        tmp_path / "aqi_aqs_daily_2026.csv", index=False
    )
    envista = _ozone_row(0.048, 44)
    envista["site_code"] = "410050004.0"
    pd.DataFrame([envista], columns=_DAILY_COLUMNS).to_csv(
        tmp_path / "aqi_envista_daily_2026.csv", index=False
    )

    criteria = consolidate_criteria_daily_for_year("2026", tmp_path)
    categories = pd.DataFrame(
        {"aqi_category": ["Good"], "low_aqi": [0], "high_aqi": [50]}
    )
    aqi = consolidate_aqi_daily_for_year("2026", tmp_path, categories)

    assert criteria.empty
    assert aqi.empty


def test_ozone_hourly_prefers_aqs_and_fills_missing_hour(monkeypatch, tmp_path):
    columns = [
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
    aqs = pd.DataFrame(
        [["410050004", "2026-06-01", "10:00", 44201, 1, "Ozone", 0.040,
          "Parts per million", "1", "1 HOUR", "Y", 87,
          "INSTRUMENTAL - ULTRA VIOLET ABSORPTION", pd.NA, "AQS"]],
        columns=columns,
    )
    env = pd.DataFrame(
        [
            ["410050004.0", "2026-06-01", "10:00", 44201, 1, "Ozone", 0.080,
             "Parts per million", "1", "1 HOUR", "Y", 87,
             "INSTRUMENTAL - ULTRA VIOLET ABSORPTION", pd.NA, "Envista"],
            ["410050004.0", "2026-06-01", "11:00", 44201, 1, "Ozone", 0.041,
             "Parts per million", "1", "1 HOUR", "Y", 87,
             "INSTRUMENTAL - ULTRA VIOLET ABSORPTION", pd.NA, "Envista"],
        ],
        columns=columns,
    )
    monkeypatch.setattr(
        ozone_hourly,
        "transform_aqs_sample_hourly_for_year",
        lambda *args, **kwargs: aqs,
    )
    monkeypatch.setattr(
        ozone_hourly,
        "select_transformed_env",
        lambda *args, **kwargs: env,
    )

    result = ozone_hourly.consolidate_ozone_hourly_for_year(
        "2026", tmp_path, tmp_path
    )

    assert result["source"].tolist() == ["AQS", "Envista"]
    assert result["sample_measurement"].tolist() == [0.040, 0.041]
