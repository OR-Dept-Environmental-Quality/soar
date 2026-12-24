import os
import subprocess
import sys

import pytest

from soar.pipelines.aqs import run_staging_all


STEPS = (
    "run_toxics_annual",
    "run_toxics_sample",
    "run_criteria_daily",
    "run_dim_sites",
    "run_dim_pollutant",
    "run_pm25_hourly",
    "run_ozone_hourly",
    "run_ozone_dv",
    "run_pm25_dv",
)


@pytest.mark.parametrize("failed_step", ["run_toxics_annual", "run_dim_sites"])
def test_staging_reports_exceptions_and_failed_dimensions(
    tmp_path, monkeypatch, failed_step
):
    monkeypatch.setattr(run_staging_all.config, "ROOT", tmp_path)
    calls = []

    def step(name):
        def run():
            calls.append(name)
            if name == failed_step:
                if name == "run_dim_sites":
                    return False
                raise RuntimeError("staging failed")
            return True

        return run

    for name in STEPS:
        monkeypatch.setattr(run_staging_all, name, step(name))

    assert run_staging_all.run_all_staging() is False
    assert calls == list(STEPS)


def test_staging_succeeds_when_all_steps_succeed(tmp_path, monkeypatch):
    monkeypatch.setattr(run_staging_all.config, "ROOT", tmp_path)
    for name in STEPS:
        monkeypatch.setattr(run_staging_all, name, lambda: True)

    assert run_staging_all.run_all_staging() is True


def test_staging_command_exits_nonzero_for_missing_inputs(tmp_path):
    env = os.environ.copy()
    env.update(
        DATAREPO_ROOT=str(tmp_path),
        BDATE="2021-01-01",
        EDATE="2021-12-31",
        PYTHONUTF8="1",
    )
    result = subprocess.run(
        [sys.executable, "-m", "pipelines.aqs.run_staging_all"],
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )

    assert result.returncode == 1
    assert "Some pipelines failed" in result.stdout
