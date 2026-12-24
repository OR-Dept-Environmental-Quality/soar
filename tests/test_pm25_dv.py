import numpy as np
import pandas as pd
import pytest

from soar.stage import consolidate_fct_pm25_dv as dv
from soar.stage.pm25_dv_evidence import (
    MONITOR_DAY,
    aqs_concurrence,
    aqs_hourly_coverage,
    envista_hourly_coverage,
    monitor_calendar,
)

SITE = "410510080"


def observations(dates, value=6.0, poc=1, parameter=88101):
    return pd.DataFrame(
        {
            "site_code": SITE,
            "date_local": pd.DatetimeIndex(dates).strftime("%Y-%m-%d"),
            "parameter_code": parameter,
            "poc": poc,
            "sample_duration_code": "X",
            "units_of_measure": "Micrograms/cubic meter (LC)",
            "observation_count": 24,
            "observation_percent": 100,
            "validity_indicator": "Y",
            "event_type": "No Events",
            "arithmetic_mean": value,
        }
    )


def period(poc=1, tier="aqs_frm_fem", parameter=88101, **changes):
    result = {
        "site_code": SITE,
        "parameter_code": parameter,
        "poc": poc,
        "begin_date": "2023-01-01",
        "end_date": "2025-12-31",
        "source": "AQS" if tier == "aqs_frm_fem" else "Envista",
        "source_tier": tier,
        "sample_interval_days": 1,
        "schedule_anchor": "2023-01-01",
        "continuous_fem": tier == "aqs_frm_fem",
        "reference": "Test network schedule",
    }
    return {**result, **changes}


def hourly_evidence(daily):
    evidence = daily.loc[daily.poc.ne(99), MONITOR_DAY + ["observation_count"]].copy()
    evidence["date_local"] = pd.to_datetime(evidence.date_local)
    evidence = evidence.rename(columns={"observation_count": "_hour_count"})
    evidence["_zero_fill_mean"] = np.nan
    return evidence.drop_duplicates(MONITOR_DAY)


def run_staged(tmp_path, monkeypatch, daily, periods=None):
    staged = tmp_path / "staged" / "fct_criteria_daily"
    staged.mkdir(parents=True)
    daily = daily.copy()
    years = pd.to_datetime(daily.date_local).dt.year
    for year, frame in daily.groupby(years):
        frame.to_csv(staged / f"fct_criteria_daily_{year}.csv", index=False)
        hourly = hourly_evidence(frame).rename(
            columns={"_hour_count": "observation_count"}
        )
        hourly["sample_duration_code"] = "1"
        hourly["event_type"] = "No Events"
        hourly["state_code"], hourly["county_code"], hourly["site_number"] = 41, 51, 80
        raw = tmp_path / "raw" / "aqs" / "daily"
        raw.mkdir(parents=True, exist_ok=True)
        hourly.to_csv(raw / f"aqs_daily_pm25_{year}.csv", index=False)
    metadata = tmp_path / "metadata"
    metadata.mkdir()
    pd.DataFrame(periods or [period()]).to_csv(
        metadata / "pm25_dv_monitors.csv", index=False
    )
    monkeypatch.setattr(dv.config, "INPUT_ROOT", tmp_path)
    monkeypatch.setattr(dv.config, "ROOT", tmp_path)
    monkeypatch.setattr(dv.config, "END_YEAR", 2025)
    return dv.consolidate_pm25_dv(staged).set_index("year")


def test_sparse_quarters_do_not_claim_compliance(tmp_path, monkeypatch):
    dates = [
        f"{year}-{month:02d}-01"
        for year in range(2023, 2026)
        for month in [1, 4, 7, 10]
    ]
    result = run_staged(tmp_path, monkeypatch, observations(dates))

    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 6
    assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 6
    assert pd.isna(result.loc[2025, "meets_annual_naaqs"])
    assert pd.isna(result.loc[2025, "meets_24hr_naaqs"])


def test_primary_is_not_replaced_by_higher_secondary(tmp_path, monkeypatch):
    dates = pd.date_range("2023-01-01", "2025-12-31")
    daily = pd.concat([observations(dates), observations(dates, 20, poc=2)])
    result = run_staged(tmp_path, monkeypatch, daily)

    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 6.0
    assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 6.0


def test_blank_event_labels_are_not_exceptional_events(tmp_path, monkeypatch):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily["event_type"] = np.nan
    result = run_staged(tmp_path, monkeypatch, daily)

    assert result.loc[2025, "exceptional_event_days"] == 0


def test_extra_samples_do_not_increase_creditable_count(tmp_path, monkeypatch):
    dates = pd.date_range("2023-01-01", "2025-12-31")
    metadata = period(sample_interval_days=3, continuous_fem=False)
    result = run_staged(tmp_path, monkeypatch, observations(dates), [metadata])
    scheduled = pd.date_range("2023-01-01", "2025-12-31", freq="3D")

    assert result.loc[2025, "creditable_samples"] == (scheduled.year == 2025).sum()


def compute(tmp_path, daily, periods=None, concurrence=None, coverage=None):
    path = tmp_path / "periods.csv"
    pd.DataFrame(periods or [period()]).to_csv(path, index=False)
    calendar = monitor_calendar(path, 2023, 2025)
    if concurrence is None:
        concurrence = pd.DataFrame(
            columns=[
                *MONITOR_DAY,
                "sample_duration_code",
                "arithmetic_mean",
            ]
        )
    if coverage is None:
        coverage = hourly_evidence(daily)
    elif not coverage.empty:
        coverage = coverage.copy()
        coverage["date_local"] = pd.to_datetime(coverage.date_local)
        coverage = pd.concat([coverage, hourly_evidence(daily)]).drop_duplicates(
            MONITOR_DAY
        )
    result, diagnostic, audit = dv.calculate_pm25_dv(
        daily, calendar, concurrence, coverage
    )
    return result.set_index("year"), diagnostic.set_index("year"), audit


def test_complete_leap_year_and_existing_staged_schema(tmp_path, monkeypatch):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    result = run_staged(tmp_path, monkeypatch, daily)
    assert result.loc[2024, "q1_samples"] == 91
    assert result.loc[2025, "creditable_samples"] == 365
    assert result.loc[2025, "meets_annual_naaqs"]
    before = (
        tmp_path / "staged" / "fct_criteria_daily" / "fct_criteria_daily_2025.csv"
    ).read_bytes()

    dv.run_consolidation()

    persisted = pd.read_csv(tmp_path / "staged" / "fct_pm25_dv" / "fct_pm25_dv.csv")
    assert persisted.columns.tolist() == [
        "site_code",
        "year",
        "q1_mean",
        "q2_mean",
        "q3_mean",
        "q4_mean",
        "q1_samples",
        "q2_samples",
        "q3_samples",
        "q4_samples",
        "annual_mean_ugm3",
        "creditable_samples",
        "p98_ugm3",
        "wildfire_days",
        "hms_smoke_days",
        "exceptional_event_days",
        "dv_annual_3yr_ugm3",
        "dv_24hr_3yr_ugm3",
        "meets_annual_naaqs",
        "meets_24hr_naaqs",
        "q1_mean_no_smoke",
        "q2_mean_no_smoke",
        "q3_mean_no_smoke",
        "q4_mean_no_smoke",
        "q1_samples_no_smoke",
        "q2_samples_no_smoke",
        "q3_samples_no_smoke",
        "q4_samples_no_smoke",
        "annual_mean_no_smoke_ugm3",
        "creditable_samples_no_smoke",
        "p98_no_smoke_ugm3",
        "dv_annual_3yr_no_smoke_ugm3",
        "dv_24hr_3yr_no_smoke_ugm3",
        "meets_annual_naaqs_no_smoke",
        "meets_24hr_naaqs_no_smoke",
    ]
    assert (tmp_path / "transform" / "pm25_dv" / "validity.csv").is_file()
    assert (
        before
        == (
            tmp_path / "staged" / "fct_criteria_daily" / "fct_criteria_daily_2025.csv"
        ).read_bytes()
    )


def test_extra_values_can_supply_percentile_without_deeper_rank(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    high = daily.index[pd.to_datetime(daily.date_local).dt.year.eq(2025)][:8]
    daily.loc[high, "arithmetic_mean"] = [100, 90, 80, 70, 60, 50, 40, 30]
    result, _, _ = compute(
        tmp_path, daily, [period(sample_interval_days=3, continuous_fem=False)]
    )
    assert result.loc[2025, "p98_ugm3"] == 80


def test_effective_primary_changes_not_highest_concentration(tmp_path):
    dates = pd.date_range("2023-01-01", "2025-12-31")
    daily = pd.concat([observations(dates, 4), observations(dates, 8, poc=2)])
    periods = [
        period(end_date="2025-06-30"),
        period(poc=2, begin_date="2025-07-01"),
    ]
    result, _, audit = compute(tmp_path, daily, periods)
    assert result.loc[2025, "annual_mean_ugm3"] == 6
    assert (
        audit.loc[audit.date_local.eq(pd.Timestamp("2025-06-30")), "selected_poc"].iloc[
            0
        ]
        == 1
    )
    assert (
        audit.loc[audit.date_local.eq(pd.Timestamp("2025-07-01")), "selected_poc"].iloc[
            0
        ]
        == 2
    )


def test_fallback_is_one_envista_value_not_sensor_or_average(tmp_path):
    dates = pd.date_range("2023-01-01", "2025-12-31")
    primary = observations(dates)
    primary.loc[0, "observation_count"] = 17
    env = observations(["2023-01-01"], 8, poc=2, parameter=88502)
    sensor = observations(["2023-01-01"], 20, poc=99, parameter=88502)
    periods = [
        period(),
        period(2, "envista", 88502, continuous_fem=False),
        period(99, "sensor", 88502, continuous_fem=False),
    ]
    coverage = pd.concat([env[MONITOR_DAY], sensor[MONITOR_DAY]])
    coverage["date_local"] = pd.to_datetime(coverage.date_local)
    coverage["_hour_count"] = 24
    coverage["_zero_fill_mean"] = [8, 20]
    _, diagnostic, audit = compute(
        tmp_path, pd.concat([primary, env, sensor]), periods, coverage=coverage
    )
    selected = audit[audit.date_local.eq(pd.Timestamp("2023-01-01"))].iloc[0]
    assert selected["_value"] == 8
    assert selected["selected_tier"] == "envista"
    assert diagnostic.loc[2025, "annual_valid"]


def test_unknown_preferred_coverage_cannot_silently_validate_fallback(tmp_path):
    primary = observations(pd.date_range("2023-01-01", "2025-12-31"))
    primary.loc[0, "observation_count"] = np.nan
    result, diagnostic, _ = compute(tmp_path, primary)
    assert pd.isna(result.loc[2025, "meets_annual_naaqs"])
    assert diagnostic.loc[2023, "evidence_reason"] == "missing_hourly_coverage"


@pytest.mark.parametrize("documented", [True, False])
def test_concurred_events_require_aqs_documentation(tmp_path, documented):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[0, ["arithmetic_mean", "event_type"]] = [80, "Events Included"]
    excluded = daily.iloc[[0]].copy()
    excluded["event_type"] = "Concurred Events Excluded"
    excluded["arithmetic_mean"] = 6.0
    proof = excluded[[*MONITOR_DAY, "sample_duration_code", "arithmetic_mean"]].copy()
    proof["date_local"] = pd.to_datetime(proof.date_local)
    _, _, audit = compute(
        tmp_path,
        pd.concat([daily, excluded]),
        concurrence=proof if documented else None,
    )
    assert audit.iloc[0]["_value"] == (6 if documented else 80)


def test_excluded_only_without_concurrence_is_unresolved(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[0, "event_type"] = "Events Excluded"
    result, diagnostic, _ = compute(tmp_path, daily)
    assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 6
    assert pd.isna(result.loc[2025, "meets_24hr_naaqs"])
    assert diagnostic.loc[2023, "evidence_reason"] == "unresolved_aqs_event_summary"


def test_fully_concurred_exclusion_is_a_known_missing_day(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[0, ["arithmetic_mean", "event_type"]] = [80, "Events Included"]
    proof = daily.iloc[[0]][
        [*MONITOR_DAY, "sample_duration_code", "arithmetic_mean"]
    ].copy()
    proof["date_local"] = pd.to_datetime(proof.date_local)
    proof["arithmetic_mean"] = np.nan
    proof["_concurred_count"] = 0
    result, diagnostic, audit = compute(tmp_path, daily, concurrence=proof)
    assert pd.isna(audit.iloc[0]["_value"])
    assert not audit.iloc[0]["_unknown"]
    assert diagnostic.loc[2023, "concurred_event_days"] == 1
    assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 6


def test_missing_middle_year_is_not_a_three_year_window(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily = daily[~daily.date_local.str.startswith("2024")]
    result, diagnostic, _ = compute(tmp_path, daily)
    assert pd.isna(result.loc[2025, "dv_annual_3yr_ugm3"])
    assert diagnostic.loc[2025, "annual_reason"] == "missing_consecutive_years"


def test_minimum_substitution_requires_thirty_quarterly_donors(tmp_path):
    dates = [
        date
        for year in range(2023, 2026)
        for month in [1, 4, 7, 10]
        for date in pd.date_range(
            f"{year}-{month:02d}-01", periods=1 if month == 1 else 11
        )
    ]
    result, diagnostic, _ = compute(tmp_path, observations(dates, 50))
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 50
    assert pd.isna(result.loc[2025, "meets_annual_naaqs"])
    assert diagnostic.loc[2025, "annual_reason"] == "incomplete"


def test_capture_rounds_before_seventy_five_percent_comparison(tmp_path):
    dates = []
    for year in range(2023, 2026):
        for month in [1, 4, 7, 10]:
            quarter = pd.date_range(f"{year}-{month:02d}-01", periods=3, freq="MS")
            all_days = pd.date_range(quarter[0], quarter[-1] + pd.offsets.MonthEnd())
            dates.extend(all_days[: int(np.ceil(len(all_days) * 0.745))])
    _, diagnostic, _ = compute(tmp_path, observations(dates))
    assert diagnostic.loc[2025, "annual_reason"] == "complete"
    assert diagnostic.loc[2025, "q3_capture_percent"] == 75


def test_wildfire_hms_flags_never_exclude_observations(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[daily.date_local.eq("2025-06-01"), "arithmetic_mean"] = 100
    daily["pm25_wildfire_tag"] = True
    daily["hms_smoke_tag"] = True
    result, _, audit = compute(tmp_path, daily)
    assert (
        audit.loc[audit.date_local.eq(pd.Timestamp("2025-06-01")), "_value"].iloc[0]
        == 100
    )
    assert result.loc[2025, "exceptional_event_days"] == 0
    assert result.loc[2025, "wildfire_days"] == 1


def test_makeup_samples_receive_credit_once_with_correct_timing():
    dates = pd.date_range("2025-01-01", periods=10)
    days = pd.DataFrame(
        {
            "date_local": dates,
            "_scheduled": [True, False, False] * 3 + [True],
            "_value": [np.nan, 6, 6, 6, np.nan, np.nan, np.nan, 6, 6, 6],
            "sample_interval_days": 3,
        }
    )
    result = dv._credit_samples(days)
    assert result["_credit"].tolist() == [
        False,
        True,
        False,
        True,
        False,
        False,
        False,
        True,
        False,
        True,
    ]


def test_24_hour_exceedance_validity_does_not_require_annual_validity(tmp_path):
    dates = [
        f"{year}-{month:02d}-01"
        for year in range(2023, 2026)
        for month in [1, 4, 7, 10]
    ]
    result, diagnostic, _ = compute(tmp_path, observations(dates, 40))
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 40
    assert pd.isna(result.loc[2025, "meets_annual_naaqs"])
    assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 40
    assert not result.loc[2025, "meets_24hr_naaqs"]
    assert diagnostic.loc[2025, "24hr_reason"] == "exceedance_exception"


def test_annual_eleven_sample_exceedance_exception(tmp_path):
    dates = [
        date
        for year in range(2023, 2026)
        for month in [1, 4, 7, 10]
        for date in pd.date_range(f"{year}-{month:02d}-01", periods=11)
    ]
    result, diagnostic, _ = compute(tmp_path, observations(dates, 10))
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 10
    assert diagnostic.loc[2025, "annual_reason"] == "exceedance_exception"
    assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 10
    assert pd.isna(result.loc[2025, "meets_24hr_naaqs"])


@pytest.mark.parametrize("fraction,valid", [(0.60, True), (0.49, False)])
def test_maximum_quarter_substitution_capture_boundary(tmp_path, fraction, valid):
    dates = []
    for year in range(2023, 2026):
        for month in [1, 4, 7, 10]:
            quarter = pd.date_range(f"{year}-{month:02d}-01", periods=3, freq="MS")
            all_days = pd.date_range(quarter[0], quarter[-1] + pd.offsets.MonthEnd())
            dates.extend(all_days[: int(len(all_days) * fraction)])
    result, diagnostic, _ = compute(tmp_path, observations(dates))
    assert bool(diagnostic.loc[2025, "annual_valid"]) == valid
    assert bool(diagnostic.loc[2025, "24hr_valid"]) == valid
    if valid:
        assert diagnostic.loc[2025, "annual_reason"] == "maximum_quarter_substitution"
        assert result.loc[2025, "dv_annual_3yr_ugm3"] == 6


def test_minimum_substitution_validates_without_replacing_observed_dv(tmp_path):
    sparse = pd.to_datetime(["2023-01-01", "2023-04-01", "2023-07-01", "2023-10-01"])
    dates = sparse.append(pd.date_range("2024-01-01", "2025-12-31"))
    result, diagnostic, _ = compute(tmp_path, observations(dates, 50))
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 50
    assert result.loc[2023, "q1_samples"] == 1
    assert diagnostic.loc[2025, "annual_reason"] == "minimum_quarter_substitution"


def test_empty_quarters_cannot_pass_maximum_substitution(tmp_path):
    dates = [
        date
        for year in range(2023, 2026)
        for date in pd.date_range(f"{year}-01-01", periods=80)
    ]
    result, diagnostic, _ = compute(tmp_path, observations(dates))
    assert not diagnostic.loc[2025, "annual_valid"]
    assert not diagnostic.loc[2025, "24hr_valid"]
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 6
    assert pd.isna(result.loc[2025, "meets_annual_naaqs"])


def test_failing_maximum_substitution_does_not_validate_low_observed_p98(tmp_path):
    frames = []
    for year in range(2023, 2026):
        for month in [1, 4, 7, 10]:
            frame = observations(pd.date_range(f"{year}-{month:02d}-01", periods=55))
            frame.loc[0, "arithmetic_mean"] = 1000
            frames.append(frame)
    result, diagnostic, _ = compute(tmp_path, pd.concat(frames))
    assert diagnostic.loc[2025, "24hr_candidate_ugm3"] == 6
    assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 6
    assert pd.isna(result.loc[2025, "meets_24hr_naaqs"])


@pytest.mark.parametrize("contributes", [True, False])
def test_continuous_fem_extra_credit_requires_an_actual_contribution(
    tmp_path, contributes
):
    dates = pd.date_range("2023-01-01", "2025-12-31")
    primary_dates = dates[::3] if contributes else dates
    primary = observations(primary_dates)
    env = observations(dates, 6, poc=99, parameter=88502)
    coverage = env[MONITOR_DAY].copy()
    coverage["date_local"] = pd.to_datetime(coverage.date_local)
    coverage["_hour_count"] = 24
    coverage["_zero_fill_mean"] = 6.0
    result, _, _ = compute(
        tmp_path,
        pd.concat([primary, env]),
        [
            period(sample_interval_days=3, continuous_fem=False),
            period(99, "envista", 88502, continuous_fem=True),
        ],
        coverage=coverage,
    )
    expected = 365 if contributes else int((dates[::3].year == 2025).sum())
    assert result.loc[2025, "creditable_samples"] == expected


def test_hourly_summaries_are_not_daily_values(tmp_path):
    daily = observations(["2023-01-01"])
    daily["sample_duration_code"] = "1"
    result, _, _ = compute(tmp_path, daily)
    assert result.loc[2023, "q1_samples"] == 0
    assert result.loc[2023, "creditable_samples"] == 0


def test_numeric_integrated_duration_does_not_require_eighteen_hours(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily["sample_duration_code"] = 7
    daily["observation_count"] = 1
    result, diagnostic, _ = compute(tmp_path, daily)
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 6
    assert diagnostic.loc[2025, "annual_reason"] == "complete"


def test_negative_truncation_and_exact_final_half_up_rounding(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"), 9.0)
    daily.loc[pd.to_datetime(daily.date_local).dt.quarter.ge(3), "arithmetic_mean"] = (
        9.1
    )
    result, _, _ = compute(tmp_path, daily)
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 9.1
    negative = observations(["2023-01-01"], -1.29)
    _, _, audit = compute(tmp_path, negative)
    assert audit.iloc[0]["_value"] == -1.2


def test_low_hourly_count_requires_zero_fill_exceedance(tmp_path):
    daily = observations(["2023-01-01", "2023-01-02"], 50)
    daily["observation_count"] = 17
    daily.loc[1, "arithmetic_mean"] = 60
    _, _, audit = compute(tmp_path, daily)
    assert pd.isna(audit.iloc[0]["_value"])
    assert audit.iloc[1]["_value"] == 60


def test_missing_primary_metadata_publishes_operational_values(
    tmp_path, monkeypatch, capsys
):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    run_staged(tmp_path, monkeypatch, daily)
    (tmp_path / "metadata" / "pm25_dv_monitors.csv").unlink()
    result = dv.consolidate_pm25_dv(tmp_path / "staged" / "fct_criteria_daily")
    assert result.loc[result.year.eq(2025), "dv_annual_3yr_ugm3"].iloc[0] == 6
    assert result["meets_24hr_naaqs"].isna().all()
    audit = pd.read_csv(tmp_path / "transform" / "pm25_dv" / "monitor_days.csv")
    assert audit["_value"].notna().all()
    assert audit["primary_basis"].eq("operational_coverage_proxy").all()
    diagnostic = pd.read_csv(tmp_path / "transform" / "pm25_dv" / "validity.csv")
    assert diagnostic["q1_capture_percent"].isna().all()
    assert diagnostic["credit_basis"].eq("observed_days_proxy").all()
    assert "primary/schedule metadata unavailable" in capsys.readouterr().out


def test_operational_preference_uses_coverage_not_concentration():
    dates = pd.date_range("2023-01-01", "2025-12-31")
    primary = observations(dates, 6)
    secondary = observations(dates[::3], 40, poc=2)
    agency = observations(dates, 8, poc=3, parameter=88502)
    sensor = observations(dates, 30, poc=99, parameter=88502)
    primary.loc[0, "observation_count"] = 17
    result, diagnostic, audit = dv.calculate_pm25_dv(
        pd.concat([primary, secondary, agency, sensor]),
        pd.DataFrame(),
        pd.DataFrame(),
        hourly_evidence(primary),
    )
    first = audit[audit.date_local.eq(pd.Timestamp("2023-01-01"))].iloc[0]
    assert first["_value"] == 8
    assert first["selected_tier"] == "agency_non_frm"
    assert result.loc[result.year.eq(2025), "dv_annual_3yr_ugm3"].iloc[0] == 6
    assert not diagnostic["evidence_complete"].any()


def test_missing_hourly_proof_keeps_valid_daily_value_but_not_known_bad_day():
    daily = observations(["2025-01-01", "2025-01-02", "2025-01-03"])
    daily["observation_count"] = [np.nan, 17, 24]
    result, _, audit = dv.calculate_pm25_dv(
        daily, pd.DataFrame(), pd.DataFrame(), hourly_evidence(daily)
    )
    assert result.iloc[0]["creditable_samples"] == 2
    assert (
        audit.loc[audit.date_local.eq(pd.Timestamp("2025-01-01")), "_value"].iloc[0]
        == 6
    )
    assert (
        audit.loc[audit.date_local.eq(pd.Timestamp("2025-01-02")), "_value"]
        .isna()
        .all()
    )
    assert "staged_validity_only" in set(audit["coverage_basis"])


def test_provisional_operational_three_year_value_is_not_suppressed():
    year = pd.Timestamp.today().year
    daily = observations(pd.date_range(f"{year - 2}-01-01", f"{year}-10-01"))
    result, diagnostic, _ = dv.calculate_pm25_dv(
        daily, pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
    )
    latest = result[result.year.eq(year)].iloc[0]
    assert latest["dv_annual_3yr_ugm3"] == 6
    assert latest["dv_24hr_3yr_ugm3"] == 6
    assert pd.isna(latest["meets_annual_naaqs"])
    assert diagnostic.loc[diagnostic.year.eq(year), "provisional"].iloc[0]


def test_legacy_envista_ugm3_label_preserves_historical_concentrations():
    daily = observations(
        pd.date_range("2023-01-01", "2025-12-31"), parameter=88502, poc=99
    )
    daily["units_of_measure"] = "Micrograms per cubic meter"
    result, _, _ = dv.calculate_pm25_dv(
        daily, pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
    )
    assert result.loc[result.year.eq(2025), "dv_annual_3yr_ugm3"].iloc[0] == 6


@pytest.mark.parametrize("hourly_proof", [True, False])
@pytest.mark.parametrize("block_count", [1, 2, 24])
def test_daily_block_count_is_not_hourly_coverage(tmp_path, hourly_proof, block_count):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily["observation_count"] = block_count
    coverage = pd.DataFrame()
    if hourly_proof:
        coverage = daily[MONITOR_DAY].copy()
        coverage["_hour_count"] = 24
        coverage["_zero_fill_mean"] = np.nan
    result, diagnostic, audit = compute(tmp_path, daily, coverage=coverage)
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 6
    assert result.loc[2025, "creditable_samples"] == 365
    assert audit["_value"].notna().all()
    assert bool(diagnostic.loc[2025, "annual_valid"]) == hourly_proof


def test_aqs_hourly_evidence_rejects_conflicting_scenarios(tmp_path, capsys):
    rows = pd.DataFrame(
        {
            "state_code": [41] * 4,
            "county_code": [51] * 4,
            "site_number": [80] * 4,
            "parameter_code": [88101] * 4,
            "poc": [1] * 4,
            "date_local": ["2025-01-01"] * 2 + ["2025-01-02"] * 2,
            "sample_duration_code": ["1"] * 4,
            "observation_count": [24, 24, 17, 24],
        }
    )
    rows.to_csv(tmp_path / "aqs_daily_pm25_2025.csv", index=False)
    evidence = aqs_hourly_coverage(tmp_path, [2025])
    assert evidence.site_code.tolist() == [SITE]
    assert evidence["_hour_count"].tolist() == [24]
    assert evidence.date_local.dt.strftime("%Y-%m-%d").tolist() == ["2025-01-01"]
    assert "1 ambiguous AQS hourly counts" in capsys.readouterr().out


def test_ambiguous_concurrence_retains_available_included_value(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[0, ["arithmetic_mean", "event_type"]] = [80, "Events Included"]
    proof = daily.iloc[[0]][
        [*MONITOR_DAY, "sample_duration_code", "arithmetic_mean"]
    ].copy()
    proof["arithmetic_mean"] = 6.0
    proof["date_local"] = pd.to_datetime(proof["date_local"])
    proof["_scope_known"] = False
    result, diagnostic, audit = compute(tmp_path, daily, concurrence=proof)
    assert audit.iloc[0]["_value"] == 80
    assert not audit.iloc[0]["_excluded"]
    assert not diagnostic.loc[2025, "annual_valid"]
    assert pd.isna(result.loc[2025, "meets_annual_naaqs"])


def test_undocumented_fallback_does_not_inherit_primary_evidence(tmp_path):
    dates = pd.date_range("2023-01-01", "2025-12-31")
    primary = observations(dates)
    primary.loc[0, "observation_count"] = 17
    agency = observations(dates, 8, parameter=88502, poc=3)
    result, diagnostic, audit = compute(tmp_path, pd.concat([primary, agency]))
    first = audit[audit.date_local.eq(pd.Timestamp("2023-01-01"))].iloc[0]
    assert first["_value"] == 8
    assert first["selected_parameter_code"] == 88502
    assert first["selected_primary_basis"] == "operational_coverage_proxy"
    assert diagnostic.loc[2023, "evidence_reason"] == "operational_fallback_monitor"
    assert pd.isna(result.loc[2025, "meets_annual_naaqs"])


def test_restored_no_smoke_requires_both_flags_and_does_not_reselect(tmp_path):
    dates = pd.date_range("2023-01-01", "2025-12-31")
    primary = observations(dates)
    tagged = ["2025-01-02", "2025-06-02", "2025-07-04"]
    primary.loc[primary.date_local.isin([*tagged, "2025-06-01"]), "arithmetic_mean"] = (
        90
    )
    primary["hms_smoke_tag"] = primary.date_local.isin(tagged).astype("boolean")
    agency = observations(dates, 10, parameter=88502, poc=3)
    agency["hms_smoke_tag"] = agency.date_local.isin(tagged).astype("boolean")
    result, diagnostic, audit = compute(tmp_path, pd.concat([primary, agency]))
    row = result.loc[2025]
    assert row["hms_smoke_days"] == 3
    assert row["creditable_samples"] == 365
    assert row["creditable_samples_no_smoke"] == 364
    assert row["q2_mean"] == pytest.approx((89 * 6 + 2 * 90) / 91)
    assert row["q2_mean_no_smoke"] == pytest.approx((89 * 6 + 90) / 90)
    assert row["q1_mean"] == row["q1_mean_no_smoke"]
    assert row["q3_mean"] == row["q3_mean_no_smoke"]
    assert diagnostic.loc[2025, "no_smoke_excluded_days"] == 1
    assert (
        audit.loc[audit.date_local.eq(pd.Timestamp("2025-06-02")), "_value"].iloc[0]
        == 90
    )
    without_tags, _, _ = compute(
        tmp_path, pd.concat([primary, agency]).drop(columns="hms_smoke_tag")
    )
    pd.testing.assert_frame_equal(
        result[dv.BASE_COLUMNS[2:]], without_tags[dv.BASE_COLUMNS[2:]]
    )


def test_unknown_hms_is_not_reported_as_zero_or_verified_no_smoke(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[daily.date_local.eq("2025-06-02"), "arithmetic_mean"] = 90
    result, diagnostic, _ = compute(tmp_path, daily)
    assert pd.isna(result.loc[2025, "hms_smoke_days"])
    assert (
        result.loc[2025, "dv_annual_3yr_no_smoke_ugm3"]
        == result.loc[2025, "dv_annual_3yr_ugm3"]
    )
    assert pd.isna(result.loc[2025, "meets_annual_naaqs_no_smoke"])
    assert diagnostic.loc[2025, "no_smoke_hms_unknown_days"] == 365


def test_legacy_smoke_seasons_and_untruncated_threshold():
    dates = [
        "2019-06-01",
        "2019-07-01",
        "2019-07-04",
        "2019-09-30",
        "2019-10-01",
        "2020-05-31",
        "2020-06-01",
        "2020-07-04",
        "2020-10-25",
        "2020-10-26",
    ]
    daily = observations(dates, 15.09)
    daily["hms_smoke_tag"] = True
    result, _, _ = dv.calculate_pm25_dv(
        daily, pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
    )
    assert result["wildfire_days"].tolist() == [2, 2]
    assert result["hms_smoke_days"].tolist() == [5, 5]
    assert result["creditable_samples_no_smoke"].tolist() == [3, 3]


def test_no_smoke_empty_year_does_not_manufacture_components(tmp_path):
    daily = observations(["2023-06-02", "2024-06-02", "2025-06-02"], 90)
    daily["hms_smoke_tag"] = True
    result, diagnostic, _ = compute(tmp_path, daily)
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 90
    assert result.loc[2025, "creditable_samples_no_smoke"] == 0
    assert pd.isna(result.loc[2025, "dv_annual_3yr_no_smoke_ugm3"])
    assert pd.isna(result.loc[2025, "p98_no_smoke_ugm3"])
    assert (
        diagnostic.loc[2025, "no_smoke_annual_reason"] == "insufficient_creditable_data"
    )


def test_smoke_restoration_reads_input_root_and_preserves_main_values(
    tmp_path, monkeypatch
):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[daily.date_local.eq("2025-06-02"), "arithmetic_mean"] = 90
    original = run_staged(tmp_path, monkeypatch, daily)
    folder = tmp_path / "staged" / "hms"
    folder.mkdir()
    for year in range(2023, 2026):
        pd.DataFrame(
            {
                "site_code": [SITE],
                "date_local": [f"{year}-06-02"],
                "smoke_level": ["Light"],
            }
        ).to_csv(folder / f"hms_smoke_{year}.csv", index=False)
    monkeypatch.setattr(dv.config, "ROOT", tmp_path / "isolated")
    result = dv.consolidate_pm25_dv(
        tmp_path / "staged" / "fct_criteria_daily"
    ).set_index("year")
    assert result.loc[2025, "hms_smoke_days"] == 1
    assert result.loc[2025, "creditable_samples_no_smoke"] == 364
    pd.testing.assert_frame_equal(
        result[dv.BASE_COLUMNS[2:]], original[dv.BASE_COLUMNS[2:]]
    )


@pytest.mark.parametrize(
    "change", ["empty_values", "all_dvs_missing", "all_no_smoke_dvs_missing", "schema"]
)
def test_output_guard_rejects_regressions_before_overwrite(tmp_path, change):
    output = tmp_path / "dv.csv"
    baseline = pd.DataFrame([dict.fromkeys(dv.OUTPUT_COLUMNS, 1)])
    baseline["site_code"] = SITE
    baseline.to_csv(output, index=False)
    before = output.read_bytes()
    candidate = baseline.copy()
    if change == "empty_values":
        candidate[["annual_mean_ugm3", "p98_ugm3"]] = np.nan
    elif change == "all_dvs_missing":
        candidate[["dv_annual_3yr_ugm3", "dv_24hr_3yr_ugm3"]] = np.nan
    elif change == "all_no_smoke_dvs_missing":
        candidate[["dv_annual_3yr_no_smoke_ugm3", "dv_24hr_3yr_no_smoke_ugm3"]] = np.nan
    else:
        candidate = candidate.drop(columns="wildfire_days")
    with pytest.raises(ValueError):
        dv.validate_output(candidate, output)
    assert output.read_bytes() == before


@pytest.mark.parametrize("raw_value", [6.0, 7.0])
def test_aqs_evidence_never_replaces_staged_concentration(tmp_path, raw_value):
    raw_dir = tmp_path / "raw" / "aqs" / "daily"
    raw_dir.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "state_code": 41,
                "county_code": 51,
                "site_number": 80,
                "parameter_code": 88101,
                "poc": 1,
                "date_local": "2023-01-01",
                "sample_duration_code": "X",
                "event_type": "Concurred Events Excluded",
                "arithmetic_mean": raw_value,
                "observation_count": 24,
                "pollutant_standard": None,
            }
        ]
    ).to_csv(raw_dir / "aqs_daily_pm25_2023.csv", index=False)
    proof = aqs_concurrence(raw_dir, [2023])
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[0, ["arithmetic_mean", "event_type"]] = [80, "Events Included"]
    excluded = daily.iloc[[0]].copy()
    excluded["event_type"] = "Concurred Events Excluded"
    excluded["arithmetic_mean"] = 6.0
    result, _, audit = compute(
        tmp_path, pd.concat([daily, excluded]), concurrence=proof
    )
    if raw_value == 6:
        assert audit.iloc[0]["_value"] == 6
        assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 6
    else:
        assert pd.isna(audit.iloc[0]["_value"])
        assert result.loc[2025, "dv_24hr_3yr_ugm3"] == 6
        assert pd.isna(result.loc[2025, "meets_24hr_naaqs"])


def test_concurrence_for_another_standard_is_not_implicitly_applicable(tmp_path):
    daily = observations(pd.date_range("2023-01-01", "2025-12-31"))
    daily.loc[0, "event_type"] = "Concurred Events Excluded"
    proof = daily.iloc[[0]][
        [*MONITOR_DAY, "sample_duration_code", "arithmetic_mean"]
    ].copy()
    proof["date_local"] = pd.to_datetime(proof.date_local)
    proof["_scope_known"] = False
    result, _, _ = compute(tmp_path, daily, concurrence=proof)
    assert result.loc[2025, "dv_annual_3yr_ugm3"] == 6
    assert pd.isna(result.loc[2025, "meets_annual_naaqs"])


def test_overlapping_primary_periods_are_an_error(tmp_path):
    path = tmp_path / "periods.csv"
    pd.DataFrame([period(), period(poc=2)]).to_csv(path, index=False)
    with pytest.raises(ValueError, match="Overlapping primary"):
        monitor_calendar(path, 2023, 2025)


def test_envista_coverage_uses_distinct_valid_same_instrument_hours(tmp_path):
    monitor_dir = tmp_path / "raw" / "envista" / "monitors"
    sample_dir = tmp_path / "raw" / "envista" / "sample"
    monitor_dir.mkdir(parents=True)
    sample_dir.mkdir()
    pd.DataFrame({"station_id": [1], "stations_tag": [SITE]}).to_csv(
        monitor_dir / "envista_stations_monitors.csv", index=False
    )
    hourly = pd.DataFrame(
        {
            "stationId": 1,
            "data_channels_id": 10,
            "data_datetime": pd.date_range(
                "2025-01-01", periods=19, freq="h", tz="Etc/GMT+8"
            ).astype(str),
            "data_channels_valid": [True] * 18 + [False],
            "data_channels_value": [10.19] * 19,
        }
    )
    pd.concat([hourly, hourly.iloc[[0]]]).to_csv(
        sample_dir / "env_sample_pm25_2025.csv", index=False
    )
    coverage = envista_hourly_coverage(tmp_path, [2025])
    assert len(coverage) == 1
    assert coverage.iloc[0]["_hour_count"] == 18
    assert coverage.iloc[0]["_zero_fill_mean"] == pytest.approx(18 * 10.1 / 24)
