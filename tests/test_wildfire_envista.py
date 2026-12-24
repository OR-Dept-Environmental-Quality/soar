"""Tests for wildfire use of Envista PM2.5 data."""

from __future__ import annotations

import pandas as pd

from soar.stage.consolidate_wildfire import load_fct_criteria_pm25


def test_load_fct_criteria_pm25_includes_envista_poc_99(tmp_path):
    criteria_dir = tmp_path / "fct_criteria_daily"
    criteria_dir.mkdir()
    pd.DataFrame(
        {
            "site_code": ["410050004", "410050102"],
            "date_local": ["2026-08-01", "2026-08-01"],
            "parameter_code": [88101, 88502],
            "poc": [1, 99],
            "arithmetic_mean": [12.0, 18.0],
        }
    ).to_csv(criteria_dir / "fct_criteria_daily_2026.csv", index=False)

    result = load_fct_criteria_pm25(tmp_path)

    assert set(result["poc"]) == {1, 99}
