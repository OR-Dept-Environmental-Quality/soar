from pathlib import Path

import pandas as pd
import pytest

from soar.stage import consolidate_fct_pm25_hourly as hourly


def test_mixed_site_types_keep_aqs_priority_and_sensor_only_hours(monkeypatch):
    aqs = pd.DataFrame({
        "site_code": ["410510080", "410510080"],
        "date_local": ["2025-01-01"] * 2,
        "time_local": ["00:00", "01:00"],
        "parameter_code": ["88101", "88502"],
        "poc": [1, 3],
        "source": ["AQS"] * 2,
    })
    env = pd.DataFrame({
        "site_code": [410510080.0] * 3,
        "date_local": ["2025-01-01"] * 3,
        "time_local": ["00:00", "01:00", "02:00"],
        "parameter_code": [88502.0] * 3,
        "poc": [99] * 3,
        "source": ["Envista"] * 3,
    })
    monkeypatch.setattr(hourly, "transform_aqs_sample_hourly_for_year", lambda *a, **k: aqs)
    monkeypatch.setattr(hourly, "select_transformed_env", lambda *a: env)

    result = hourly.consolidate_pm25_hourly_for_year("2025", Path("."), Path("."))

    assert result["source"].tolist() == ["AQS", "AQS", "Envista"]
    assert result["site_code"].tolist() == ["410510080"] * 3
    assert not result.duplicated(["site_code", "date_local", "time_local"]).any()


@pytest.mark.parametrize("raw_available", [True, False])
def test_missing_transform_preserves_aqs_and_warns_only_for_available_raw(
    tmp_path, monkeypatch, capsys, raw_available
):
    raw = tmp_path / "raw"
    raw.mkdir()
    if raw_available:
        (raw / "env_sample_pm25_2025.csv").touch()
    aqs = pd.DataFrame({
        "site_code": ["410510080"],
        "date_local": ["2025-01-01"],
        "time_local": ["00:00"],
        "parameter_code": ["88101"],
        "poc": [1],
        "sample_measurement": [4.2],
        "source": ["AQS"],
    })
    monkeypatch.setattr(hourly.config, "RAW_ENV_SAMPLE", raw)
    monkeypatch.setattr(
        hourly, "transform_aqs_sample_hourly_for_year", lambda *a, **k: aqs
    )

    result = hourly.consolidate_pm25_hourly_for_year("2025", raw, tmp_path / "transform")

    pd.testing.assert_frame_equal(
        result[aqs.columns].reset_index(drop=True), aqs, check_dtype=False
    )
    warning = capsys.readouterr().out
    assert ("WARNING:" in warning) == raw_available
    if raw_available:
        assert "will be omitted" in warning
        assert "--group-store pm25 --service sample" in warning
