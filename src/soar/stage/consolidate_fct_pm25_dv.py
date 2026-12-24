"""Operational all-monitor PM2.5 DVs with separate evidence/validity checks.

Concentrations come exclusively from fct_criteria_daily. Supporting metadata
and raw coverage/concurrence evidence never replace those concentrations.
The restored 35-column schema includes a separate descriptive no-smoke scenario.
"""

from __future__ import annotations

import os
from decimal import ROUND_HALF_UP, Decimal, localcontext
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np
import pandas as pd

from soar import config
from soar.stage.consolidate_aqi_daily import add_hms_smoke_tags
from soar.stage.pm25_dv_evidence import (
    MONITOR_DAY,
    aqs_concurrence,
    aqs_hourly_coverage,
    envista_hourly_coverage,
    monitor_calendar,
    normalize_keys,
    operational_calendar,
)

PM25_ANNUAL_NAAQS_UGM3 = 9.0
PM25_24HR_NAAQS_UGM3 = 35
PM25_PARAMS = {88101, 88502}
DV_START_YEAR = 2005
BASE_COLUMNS = [
    "site_code",
    "year",
    *[f"q{q}_mean" for q in range(1, 5)],
    *[f"q{q}_samples" for q in range(1, 5)],
    "annual_mean_ugm3",
    "creditable_samples",
    "p98_ugm3",
    "wildfire_days",
    "exceptional_event_days",
    "dv_annual_3yr_ugm3",
    "dv_24hr_3yr_ugm3",
    "meets_annual_naaqs",
    "meets_24hr_naaqs",
]
NO_SMOKE_RENAME = {
    **{f"q{q}_mean": f"q{q}_mean_no_smoke" for q in range(1, 5)},
    **{f"q{q}_samples": f"q{q}_samples_no_smoke" for q in range(1, 5)},
    "annual_mean_ugm3": "annual_mean_no_smoke_ugm3",
    "creditable_samples": "creditable_samples_no_smoke",
    "p98_ugm3": "p98_no_smoke_ugm3",
    "dv_annual_3yr_ugm3": "dv_annual_3yr_no_smoke_ugm3",
    "dv_24hr_3yr_ugm3": "dv_24hr_3yr_no_smoke_ugm3",
    "meets_annual_naaqs": "meets_annual_naaqs_no_smoke",
    "meets_24hr_naaqs": "meets_24hr_naaqs_no_smoke",
}
OUTPUT_COLUMNS = [
    *BASE_COLUMNS[:14],
    "hms_smoke_days",
    *BASE_COLUMNS[14:],
    *NO_SMOKE_RENAME.values(),
]
AUDIT_COLUMNS = [
    "site_code",
    "date_local",
    "parameter_code",
    "poc",
    "source",
    "source_tier",
    "selected_poc",
    "selected_parameter_code",
    "selected_primary_basis",
    "selected_tier",
    "selected_source",
    "_value",
    "selected_mean_ugm3",
    "pm25_wildfire_tag",
    "hms_smoke_tag",
    "no_smoke_excluded",
    "no_smoke_hms_unknown",
    "_primary_scheduled",
    "_scheduled",
    "_credit",
    "_unknown",
    "_reason",
    "_event",
    "_excluded",
    "primary_basis",
    "credit_basis",
    "coverage_basis",
    "schedule_known",
    "year",
    "quarter",
]


def _p98_rank(n_creditable: int) -> int:
    if not 1 <= n_creditable <= 366:
        raise ValueError("Annual creditable sample count must be between 1 and 366")
    return (n_creditable - 1) // 50 + 1


def _mean(values: list) -> Fraction:
    return sum((Fraction(str(value)) for value in values), Fraction()) / len(values)


def _round(value: Fraction, places: int) -> float:
    with localcontext() as context:
        context.prec = 50
        number = Decimal(value.numerator) / Decimal(value.denominator)
        return float(
            number.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
        )


def _annual_mean(quarters: list[list[float]]) -> Fraction | None:
    means = [_mean(values) for values in quarters if values]
    return sum(means, Fraction()) / len(means) if means else None


def _percentile(quarters: list[list[float]], creditable: int) -> float:
    values = sorted((value for quarter in quarters for value in quarter), reverse=True)
    return values[_p98_rank(creditable) - 1] if creditable else np.nan


def _load_criteria_daily(staged_dir: Path, end_year: int) -> pd.DataFrame:
    frames, missing = [], []
    for year in range(DV_START_YEAR, end_year + 1):
        path = staged_dir / f"fct_criteria_daily_{year}.csv"
        if not path.is_file():
            missing.append(year)
            continue
        for chunk in pd.read_csv(path, dtype={"site_code": str}, chunksize=100_000):
            parameter = pd.to_numeric(chunk["parameter_code"], errors="raise")
            frame = chunk[parameter.isin(PM25_PARAMS)]
            if not frame.empty:
                frames.append(frame)
    if missing:
        print(
            f"WARNING: Missing criteria daily years: {missing}. "
            "Affected three-year windows cannot be validated."
        )
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _select_days(
    daily: pd.DataFrame,
    calendar: pd.DataFrame,
    concurrence: pd.DataFrame,
    coverage: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Select one documented or coverage-preferred instrument, never a maximum."""
    daily = normalize_keys(daily)
    daily = daily[daily["parameter_code"].isin(PM25_PARAMS)].copy()
    daily = daily[daily["date_local"].le(pd.Timestamp.today().normalize())].copy()
    identities = daily[["site_code", "date_local"]].drop_duplicates()
    calendar = operational_calendar(daily, calendar)
    calendar = calendar[calendar["date_local"].le(pd.Timestamp.today().normalize())]
    if calendar.empty:
        identities["reason"] = "no_eligible_24hr_observations"
        return pd.DataFrame(), identities
    metadata = calendar.drop(columns=["_scheduled"])
    candidates = daily.merge(
        metadata, on=MONITOR_DAY, how="inner", validate="many_to_one"
    )
    candidates = candidates[
        candidates["sample_duration_code"].astype("string").isin(["X", "7"])
    ].copy()
    base = (
        calendar.sort_values("_priority")
        .drop_duplicates(["site_code", "date_local"])
        .copy()
    )
    base["_primary_scheduled"] = base["_scheduled"]
    missing = identities.merge(
        base[["site_code", "date_local"]], how="left", indicator=True
    )
    missing = missing.loc[
        missing["_merge"].eq("left_only"), ["site_code", "date_local"]
    ]
    missing["reason"] = "missing_primary_schedule_metadata"
    if candidates.empty:
        base["_value"] = np.nan
        base["_unknown"] = False
        base["_event"] = False
        base["_excluded"] = False
        base["selected_poc"] = pd.NA
        base["selected_parameter_code"] = pd.NA
        base["selected_primary_basis"] = pd.NA
        base["selected_tier"] = pd.NA
        base["selected_source"] = pd.NA
        base["selected_mean_ugm3"] = np.nan
        base["hms_smoke_tag"] = pd.NA
        base["credit_basis"] = np.where(
            base["schedule_known"], "documented_schedule", "observed_days_proxy"
        )
        base["coverage_basis"] = "no_usable_observation"
        base["_reason"] = ""
        return base, missing

    candidates["arithmetic_mean"] = pd.to_numeric(
        candidates["arithmetic_mean"], errors="raise"
    )
    candidates["_event_label"] = candidates["event_type"].fillna("").str.strip()
    candidates["_event"] = candidates["_event_label"].isin(
        [
            "Events Included",
            "Events Excluded",
            "Concurred Events Excluded",
        ]
    ) & candidates["source"].eq("AQS")
    units = (
        candidates["units_of_measure"]
        .str.lower()
        .str.replace(r"[^a-z0-9]", "", regex=True)
    )
    if not units.isin(
        [
            "microgramscubicmeterlc",
            "microgramspercubicmeterlc",
            "microgramscubicmeter",
            "microgramspercubicmeter",
            "ugm3",
            "ugm3lc",
        ]
    ).all():
        raise ValueError(
            "PM2.5 DV concentrations must use local-condition micrograms per cubic meter"
        )

    proof_keys = [*MONITOR_DAY, "sample_duration_code"]
    if concurrence.empty:
        candidates["_has_concurrence"] = False
        candidates["_matches_concurrence"] = False
        candidates["_ambiguous_concurrence"] = False
        candidates["_fully_excluded"] = False
    else:
        proof = concurrence.copy()
        if "_concurred_count" not in proof:
            proof["_concurred_count"] = np.nan
        if "_scope_known" not in proof:
            proof["_scope_known"] = True
        proof["_ambiguous_concurrence"] = (
            proof.duplicated(proof_keys, keep=False) | ~proof["_scope_known"]
        )
        ambiguous = (
            proof.groupby(proof_keys)["_ambiguous_concurrence"].any().reset_index()
        )
        proof = proof.drop_duplicates(proof_keys).rename(
            columns={"arithmetic_mean": "_concurred_mean"}
        )
        proof = proof.drop(columns="_ambiguous_concurrence").merge(
            ambiguous, on=proof_keys, validate="one_to_one"
        )
        candidates = candidates.merge(
            proof, on=proof_keys, how="left", validate="many_to_one", indicator=True
        )
        candidates["_has_concurrence"] = candidates["_merge"].eq("both") & candidates[
            "source"
        ].eq("AQS")
        candidates["_matches_concurrence"] = (
            candidates["_has_concurrence"]
            & candidates["_event_label"].eq("Concurred Events Excluded")
            & candidates["arithmetic_mean"].eq(candidates["_concurred_mean"])
        )
        candidates["_ambiguous_concurrence"] = (
            candidates["_ambiguous_concurrence"].astype("boolean").fillna(False)
            & candidates["_has_concurrence"]
        )
        candidates["_fully_excluded"] = (
            candidates["_has_concurrence"]
            & candidates["_concurred_mean"].isna()
            & candidates["_concurred_count"].eq(0)
            & ~candidates["_ambiguous_concurrence"]
        )
        candidates = candidates.drop(columns="_merge")
    included = candidates["_event_label"].isin(["", "No Events", "Events Included"])
    actionable_concurrence = (
        candidates["_has_concurrence"] & ~candidates["_ambiguous_concurrence"]
    )
    candidates["_scenario"] = np.where(
        actionable_concurrence,
        np.where(
            candidates["_matches_concurrence"] | candidates["_fully_excluded"], 0, 9
        ),
        np.where(included, 1, 9),
    )
    candidates["_unknown_event"] = candidates["_scenario"].eq(9)
    candidates["_event"] |= candidates["_has_concurrence"]
    candidates["_event"] = candidates.groupby(MONITOR_DAY)["_event"].transform("any")
    best = candidates.groupby(MONITOR_DAY)["_scenario"].transform("min")
    candidates = candidates[candidates["_scenario"].eq(best)].copy()
    # Identical summaries for different NAAQS standards are one observation.
    fields = [
        *MONITOR_DAY,
        "arithmetic_mean",
        "sample_duration_code",
        "observation_count",
        "observation_percent",
        "validity_indicator",
    ]
    candidates = candidates.drop_duplicates(fields)
    candidates["_conflicting"] = (
        candidates.duplicated(MONITOR_DAY, keep=False) & ~candidates["_fully_excluded"]
    )
    candidates = candidates.drop_duplicates(MONITOR_DAY)
    candidates = candidates.merge(
        normalize_keys(coverage)
        if not coverage.empty
        else pd.DataFrame(columns=[*MONITOR_DAY, "_hour_count", "_zero_fill_mean"]),
        on=MONITOR_DAY,
        how="left",
        validate="one_to_one",
    )
    counts = pd.to_numeric(candidates["observation_count"], errors="raise").astype(
        float
    )
    env = candidates["source"].eq("Envista")
    daily_block_count = ~env & candidates["sample_duration_code"].eq("X")
    counts = counts.mask(daily_block_count)
    counts = counts.where(
        ~env, pd.to_numeric(candidates["_hour_count"], errors="raise").astype(float)
    )
    counts = counts.fillna(
        pd.to_numeric(candidates["_hour_count"], errors="raise").astype(float)
    )
    if (
        (counts.dropna() < 0) | (counts.dropna() > 24) | (counts.dropna() % 1 != 0)
    ).any():
        raise ValueError("PM2.5 daily hourly counts must be integers from 0 to 24")
    is_filter = candidates["sample_duration_code"].eq("7")
    zero_fill = candidates["_zero_fill_mean"].where(
        env, candidates["arithmetic_mean"] * counts / 24
    )
    enough = counts.ge(18) | zero_fill.ge(35.5)
    unknown_coverage = (
        ~is_filter
        & counts.isna()
        & candidates["validity_indicator"].eq("Y")
        & np.isfinite(candidates["arithmetic_mean"])
    )
    unknown_coverage &= ~candidates["_fully_excluded"]
    candidates["coverage_basis"] = np.select(
        [
            is_filter,
            unknown_coverage,
            env,
            daily_block_count & candidates["_hour_count"].notna(),
        ],
        ["integrated_24hr", "staged_validity_only", "raw_hourly", "aqs_hourly_summary"],
        default="aqs_observation_count",
    )
    candidates["_unknown"] = (
        candidates["_unknown_event"]
        | candidates["_conflicting"]
        | unknown_coverage
        | candidates["_ambiguous_concurrence"]
    )
    candidates["_reason"] = np.select(
        [
            candidates["_conflicting"],
            candidates["_unknown_event"] | candidates["_ambiguous_concurrence"],
            unknown_coverage,
        ],
        [
            "conflicting_monitor_summaries",
            "unresolved_aqs_event_summary",
            "missing_hourly_coverage",
        ],
        default="",
    )
    usable = (
        candidates["validity_indicator"].eq("Y")
        & np.isfinite(candidates["arithmetic_mean"])
        & candidates["arithmetic_mean"].ne(-9999)
        & (is_filter | enough | unknown_coverage)
        & ~candidates["_unknown_event"]
        & ~candidates["_conflicting"]
        & ~candidates["_fully_excluded"]
    )
    candidates["_usable"] = usable
    candidates["_value"] = np.trunc(candidates["arithmetic_mean"] * 10) / 10
    proxy = candidates["primary_basis"].ne("documented")
    candidates["_year"] = candidates["date_local"].dt.year
    preference_keys = ["site_code", "_year", "_priority"]
    instrument = [*preference_keys, "parameter_code", "poc", "source"]
    preferred = (
        candidates.loc[proxy & usable]
        .groupby(instrument, as_index=False)
        .size()
        .sort_values(
            [*preference_keys, "size", "parameter_code", "poc", "source"],
            ascending=[True, True, True, False, True, True, True],
        )
        .drop_duplicates(preference_keys)
    )
    candidates = candidates.merge(
        preferred[instrument].assign(_preferred=True),
        on=instrument,
        how="left",
        validate="many_to_one",
    )
    candidates = candidates[
        candidates["primary_basis"].eq("documented") | candidates["_preferred"].eq(True)
    ].copy()
    candidates["_excluded"] = (
        candidates["_has_concurrence"] & ~candidates["_ambiguous_concurrence"]
    ) & (candidates["_matches_concurrence"] | candidates["_fully_excluded"])
    # Unknown preferred data cannot be silently replaced by a known lower tier.
    unknown = (
        candidates[candidates["_unknown"]]
        .sort_values("_priority")
        .drop_duplicates(["site_code", "date_local"])
    )
    unknown = unknown[["site_code", "date_local", "_priority", "_reason"]].rename(
        columns={"_priority": "_unknown_priority"}
    )
    event = candidates.groupby(["site_code", "date_local"])[
        ["_event", "_excluded"]
    ].any()
    selected = (
        candidates[candidates["_usable"]]
        .sort_values("_priority")
        .drop_duplicates(["site_code", "date_local"])
    )
    selected = selected.rename(
        columns={
            "poc": "selected_poc",
            "parameter_code": "selected_parameter_code",
            "primary_basis": "selected_primary_basis",
            "source_tier": "selected_tier",
            "source": "selected_source",
            "arithmetic_mean": "selected_mean_ugm3",
        }
    )
    selected = selected[
        [
            "site_code",
            "date_local",
            "_value",
            "selected_mean_ugm3",
            "hms_smoke_tag",
            "selected_poc",
            "selected_parameter_code",
            "selected_primary_basis",
            "selected_tier",
            "selected_source",
            "_priority",
            "sample_interval_days",
            "continuous_fem",
            "coverage_basis",
        ]
    ].rename(
        columns={
            "_priority": "_selected_priority",
            "sample_interval_days": "_selected_interval",
            "continuous_fem": "_selected_fem",
        }
    )
    base = base.merge(
        selected, how="left", on=["site_code", "date_local"], validate="one_to_one"
    )
    base = base.merge(
        unknown, how="left", on=["site_code", "date_local"], validate="one_to_one"
    )
    base = base.merge(
        event, how="left", on=["site_code", "date_local"], validate="one_to_one"
    )
    unknown_priority = pd.to_numeric(base["_unknown_priority"]).astype(float)
    selected_priority = pd.to_numeric(base["_selected_priority"]).astype(float)
    base["_unknown"] = unknown_priority.notna() & unknown_priority.le(
        selected_priority.fillna(np.inf)
    )
    base["_reason"] = base["_reason"].fillna("").where(base["_unknown"], "")
    proxy_fallback = base["primary_basis"].eq("documented") & base[
        "selected_primary_basis"
    ].eq("operational_coverage_proxy")
    base.loc[proxy_fallback, "_unknown"] = True
    base.loc[proxy_fallback, "_reason"] = "operational_fallback_monitor"
    base["credit_basis"] = np.where(
        base["schedule_known"], "documented_schedule", "observed_days_proxy"
    )
    base["coverage_basis"] = base["coverage_basis"].fillna("no_usable_observation")
    # The Appendix N continuous FEM exception changes credit, not source selection.
    contributed_fem = (
        base["_selected_fem"].astype("boolean").fillna(False)
        & base["_selected_interval"].lt(base["sample_interval_days"])
        & base["_value"].notna()
    )
    base["_scheduled"] |= contributed_fem
    for column in ["_event", "_excluded"]:
        base[column] = base[column].astype("boolean").fillna(False).astype(bool)
    no_value = base["_value"].isna() & base["_reason"].eq("")
    base.loc[no_value, "_reason"] = np.where(
        base.loc[no_value, "_excluded"], "concurred_excluded", "no_usable_daily_value"
    )
    return base, missing


def _credit_samples(days: pd.DataFrame) -> pd.DataFrame:
    days = days.sort_values("date_local").copy()
    if "schedule_known" in days and not days["schedule_known"].all():
        proxy = days[~days["schedule_known"]].copy()
        proxy["_credit"] = proxy["_value"].notna()
        documented = days[days["schedule_known"]]
        if documented.empty:
            return proxy
        return pd.concat([_credit_samples(documented), proxy]).sort_values("date_local")
    days["_credit"] = days["_scheduled"] & days["_value"].notna()
    primary_schedule = days.get("_primary_scheduled", days["_scheduled"])
    scheduled = days.loc[primary_schedule, "date_local"].tolist()
    missing = set(days.loc[primary_schedule & days["_value"].isna(), "date_local"])
    if not scheduled:
        return days
    final_interval = int(
        days.loc[days["date_local"].eq(scheduled[-1]), "sample_interval_days"].iloc[0]
    )
    next_date = dict(
        zip(
            scheduled,
            [*scheduled[1:], scheduled[-1] + pd.Timedelta(final_interval, unit="D")],
        )
    )
    for index, row in days.loc[~days["_scheduled"] & days["_value"].notna()].iterrows():
        eligible = [
            date
            for date in missing
            if date < row["date_local"]
            and (
                row["date_local"] < next_date[date]
                or row["date_local"] == date + pd.Timedelta(days=7)
            )
        ]
        if eligible:
            missing.remove(min(eligible))
            days.loc[index, "_credit"] = True
    return days


def _window_value(stats: list[dict], daily: bool) -> float:
    if daily:
        values = [_percentile(item["values"], sum(item["credit"])) for item in stats]
        return _round(_mean(values), 0) if all(pd.notna(v) for v in values) else np.nan
    means = [_annual_mean(item["values"]) for item in stats]
    return (
        _round(sum(means, Fraction()) / 3, 1)
        if all(value is not None for value in means)
        else np.nan
    )


def _substitution(stats: list[dict], daily: bool, minimum: bool) -> float:
    changed = []
    for item in stats:
        values = [list(quarter) for quarter in item["values"]]
        credit = list(item["credit"])
        for q in range(4):
            deficient = (
                credit[q] < 11
                if minimum
                else not np.isfinite(item["capture"][q]) or item["capture"][q] < 75
            )
            if not deficient:
                continue
            donors = [v for year in stats for v in year["values"][q]]
            if not donors or (minimum and len(donors) < 30):
                return np.nan
            if not minimum and (
                not np.isfinite(item["capture"][q]) or item["capture"][q] < 50
            ):
                return np.nan
            count = (
                11 - credit[q] if minimum else max(0, item["required"][q] - credit[q])
            )
            values[q].extend([min(donors) if minimum else max(donors)] * count)
            credit[q] += count
        changed.append({**item, "values": values, "credit": credit})
    return _window_value(changed, daily)


def _validate(stats: list[dict], daily: bool) -> tuple[bool, str, float]:
    if len(stats) != 3:
        return False, "missing_consecutive_years", np.nan
    candidate = _window_value(stats, daily)
    if pd.isna(candidate):
        return False, "insufficient_creditable_data", candidate
    if not all(item["known"] for item in stats):
        return False, "unresolved_input_evidence", candidate
    if any(item["provisional"] for item in stats):
        return False, "provisional_calendar_year", candidate
    threshold = PM25_24HR_NAAQS_UGM3 if daily else PM25_ANNUAL_NAAQS_UGM3
    valid_years = []
    for item in stats:
        complete = all(value >= 75 for value in item["capture"])
        if daily:
            component = _percentile(item["values"], sum(item["credit"]))
            exceeds = sum(item["credit"]) > 0 and (
                (
                    pd.notna(component)
                    and _round(Fraction(str(component)), 0) > threshold
                )
                or candidate > threshold
            )
        else:
            component = _annual_mean(item["values"])
            exceeds = min(item["credit"]) >= 11 and (
                (component is not None and _round(component, 1) > threshold)
                or candidate > threshold
            )
        valid_years.append(complete or exceeds)
    if all(valid_years):
        reason = (
            "complete"
            if all(all(v >= 75 for v in item["capture"]) for item in stats)
            else "exceedance_exception"
        )
        return True, reason, candidate
    if not daily and candidate > threshold:
        test = _substitution(stats, daily=False, minimum=True)
        if pd.notna(test) and test > threshold:
            return True, "minimum_quarter_substitution", candidate
    if candidate <= threshold:
        test = _substitution(stats, daily=daily, minimum=False)
        if pd.notna(test) and test <= threshold:
            return True, "maximum_quarter_substitution", candidate
    return False, "incomplete", candidate


def calculate_pm25_dv(
    daily: pd.DataFrame,
    calendar: pd.DataFrame,
    concurrence: pd.DataFrame,
    coverage: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Calculate all-data and descriptive no-smoke values from the same monitors."""
    daily = normalize_keys(daily)
    daily = daily[daily["parameter_code"].isin(PM25_PARAMS)].copy()
    if "hms_smoke_tag" not in daily:
        daily["hms_smoke_tag"] = pd.NA
    daily["hms_smoke_tag"] = daily["hms_smoke_tag"].astype("boolean")
    days, missing = _select_days(daily, calendar, concurrence, coverage)
    if not days.empty:
        mmdd = days["date_local"].dt.month * 100 + days["date_local"].dt.day
        first = np.where(days["date_local"].dt.year.lt(2020), 701, 601)
        last = np.where(days["date_local"].dt.year.lt(2020), 930, 1025)
        days["pm25_wildfire_tag"] = (
            mmdd.ge(first)
            & mmdd.le(last)
            & mmdd.ne(704)
            & days["selected_mean_ugm3"].gt(15)
            & days["_value"].notna()
        )
        tags = days["hms_smoke_tag"].astype("boolean")
        days["no_smoke_excluded"] = days["pm25_wildfire_tag"] & tags.fillna(False)
        days["no_smoke_hms_unknown"] = days["pm25_wildfire_tag"] & tags.isna()
    result, diagnostic, audit = _summarize_selected_days(daily, days, missing)
    scenario = days.copy()
    if not scenario.empty:
        scenario.loc[scenario["no_smoke_excluded"], "_value"] = np.nan
        uncertain = scenario["no_smoke_hms_unknown"]
        scenario.loc[uncertain, "_unknown"] = True
        scenario.loc[uncertain, "_reason"] = (
            scenario.loc[uncertain, "_reason"] + ";missing_hms_smoke_coverage"
        ).str.strip(";")
    no_smoke, ns_diagnostic, _ = _summarize_selected_days(daily, scenario, missing)
    keys = ["site_code", "year"]
    result = result.merge(
        no_smoke[keys + list(NO_SMOKE_RENAME)].rename(columns=NO_SMOKE_RENAME),
        on=keys,
        validate="one_to_one",
    )
    diagnostic = diagnostic.merge(
        ns_diagnostic.rename(
            columns={
                name: f"no_smoke_{name}" for name in ns_diagnostic if name not in keys
            }
        ),
        on=keys,
        validate="one_to_one",
    )
    if not audit.empty:
        selected = audit[audit["_value"].notna()].copy()
        selected["_hms_known"] = selected["hms_smoke_tag"].notna()
        selected["_hms_unknown"] = selected["hms_smoke_tag"].isna()
        counts = selected.groupby(keys, as_index=False).agg(
            hms_smoke_days=("hms_smoke_tag", lambda values: values.sum(min_count=1)),
            no_smoke_hms_known_days=("_hms_known", "sum"),
            no_smoke_hms_unknown_days=("_hms_unknown", "sum"),
            no_smoke_excluded_days=("no_smoke_excluded", "sum"),
        )
        result = result.merge(
            counts[keys + ["hms_smoke_days"]],
            on=keys,
            how="left",
            validate="one_to_one",
        )
        diagnostic = diagnostic.merge(
            counts.drop(columns="hms_smoke_days"),
            on=keys,
            how="left",
            validate="one_to_one",
        )
        unknown = int(selected["_hms_unknown"].sum())
        if unknown:
            print(
                f"WARNING: {unknown} selected PM2.5 days have unknown HMS coverage. "
                "No-smoke estimates retain unconfirmed days; see coverage diagnostics."
            )
    else:
        result["hms_smoke_days"] = pd.NA
        for column in [
            "no_smoke_hms_known_days",
            "no_smoke_hms_unknown_days",
            "no_smoke_excluded_days",
        ]:
            diagnostic[column] = 0
    result["hms_smoke_days"] = result["hms_smoke_days"].astype("Int64")
    return result[OUTPUT_COLUMNS], diagnostic, audit


def _summarize_selected_days(
    daily: pd.DataFrame,
    days: pd.DataFrame,
    missing: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    days, missing = days.copy(), missing.copy()
    identities = daily[["site_code", "date_local"]].copy()
    identities["year"] = identities["date_local"].dt.year
    identities = (
        identities[["site_code", "year"]]
        .drop_duplicates()
        .sort_values(["site_code", "year"])
    )
    if not days.empty:
        days = pd.concat(
            [_credit_samples(frame) for _, frame in days.groupby("site_code")],
            ignore_index=True,
        )
        days["year"] = days["date_local"].dt.year
        days["quarter"] = days["date_local"].dt.quarter
    missing["year"] = missing["date_local"].dt.year
    missing_keys = set(zip(missing["site_code"], missing["year"]))
    grouped = {} if days.empty else dict(tuple(days.groupby(["site_code", "year"])))
    rows, diagnostics, history = [], [], {}
    for site_code, year_value in identities.itertuples(index=False, name=None):
        year = int(year_value)
        key = (site_code, year)
        frame = grouped.get(key, pd.DataFrame())
        values, credit, required, capture = [], [], [], []
        for q in range(1, 5):
            quarter = frame[frame["quarter"].eq(q)] if not frame.empty else frame
            values.append(
                quarter["_value"].dropna().tolist() if not quarter.empty else []
            )
            credit.append(int(quarter["_credit"].sum()) if not quarter.empty else 0)
            required.append(
                int(quarter["_scheduled"].sum())
                if not quarter.empty and quarter["schedule_known"].all()
                else np.nan
            )
            capture.append(
                _round(Fraction(100 * credit[-1], required[-1]), 0)
                if np.isfinite(required[-1]) and required[-1] > 0
                else np.nan
            )
        known = (
            not frame.empty
            and key not in missing_keys
            and frame["schedule_known"].all()
            and not frame["_unknown"].any()
        )
        item = {
            "values": values,
            "credit": credit,
            "required": required,
            "capture": capture,
            "known": known,
            "provisional": year >= pd.Timestamp.today().year,
        }
        history[key] = item
        annual = _annual_mean(values)
        row = {
            "site_code": site_code,
            "year": year,
            **{
                f"q{q}_mean": float(_mean(values[q - 1])) if values[q - 1] else np.nan
                for q in range(1, 5)
            },
            **{f"q{q}_samples": len(values[q - 1]) for q in range(1, 5)},
            "annual_mean_ugm3": float(annual) if annual is not None else np.nan,
            "creditable_samples": sum(credit),
            "p98_ugm3": _percentile(values, sum(credit)),
            "exceptional_event_days": int(frame["_event"].sum())
            if not frame.empty
            else 0,
            "wildfire_days": 0,
        }
        if not frame.empty:
            row["wildfire_days"] = int(frame["pm25_wildfire_tag"].sum())
        diagnostic = {
            "site_code": site_code,
            "year": year,
            "evidence_complete": known,
            "provisional": item["provisional"],
            "evidence_reason": (
                "no_eligible_24hr_observations"
                if frame.empty
                else ";".join(
                    sorted(
                        set(frame.loc[frame["_unknown"], "_reason"])
                        | (
                            {"missing_primary_schedule_metadata"}
                            if not frame["schedule_known"].all() or key in missing_keys
                            else set()
                        )
                    )
                )
            ),
            "primary_basis": (
                ";".join(sorted(set(frame["primary_basis"]))) if not frame.empty else ""
            ),
            "credit_basis": (
                ";".join(sorted(set(frame["credit_basis"]))) if not frame.empty else ""
            ),
            "coverage_basis": (
                ";".join(
                    sorted(set(frame.loc[frame["_value"].notna(), "coverage_basis"]))
                )
                if not frame.empty
                else ""
            ),
            "concentration_as_of": (
                frame.loc[frame["_value"].notna(), "date_local"].max()
                if not frame.empty
                else pd.NaT
            ),
            "quarters_with_values": sum(bool(quarter) for quarter in values),
            "concurred_event_days": int(frame["_excluded"].sum())
            if not frame.empty
            else 0,
            **{f"q{q}_scheduled": required[q - 1] for q in range(1, 5)},
            **{f"q{q}_creditable": credit[q - 1] for q in range(1, 5)},
            **{f"q{q}_capture_percent": capture[q - 1] for q in range(1, 5)},
        }
        window = [
            history[(site_code, previous)]
            for previous in range(year - 2, year + 1)
            if (site_code, previous) in history
        ]
        for is_daily, name, threshold in [
            (False, "annual", PM25_ANNUAL_NAAQS_UGM3),
            (True, "24hr", PM25_24HR_NAAQS_UGM3),
        ]:
            valid, reason, candidate = _validate(window, is_daily)
            column = f"dv_{name}_3yr_ugm3"
            row[column] = candidate
            flag = "meets_annual_naaqs" if not is_daily else "meets_24hr_naaqs"
            row[flag] = bool(candidate <= threshold) if valid else pd.NA
            diagnostic.update(
                {
                    f"{name}_valid": valid,
                    f"{name}_reason": reason,
                    f"{name}_candidate_ugm3": candidate,
                    f"{name}_operational_estimate": pd.notna(candidate) and not valid,
                    f"{name}_below_threshold": (
                        bool(candidate <= threshold) if pd.notna(candidate) else pd.NA
                    ),
                }
            )
        rows.append(row)
        diagnostics.append(diagnostic)
    result = pd.DataFrame(rows, columns=BASE_COLUMNS)
    for column in ["meets_annual_naaqs", "meets_24hr_naaqs"]:
        result[column] = result[column].astype("boolean")
    return result, pd.DataFrame(diagnostics), days.reindex(columns=AUDIT_COLUMNS)


def consolidate_pm25_dv(staged_dir: Path) -> pd.DataFrame:
    daily = _load_criteria_daily(staged_dir, config.END_YEAR)
    if daily.empty:
        print("WARNING: No criteria daily inputs available for PM2.5 DVs")
        return pd.DataFrame(columns=OUTPUT_COLUMNS)
    daily = daily[
        pd.to_numeric(daily["parameter_code"], errors="raise").isin(PM25_PARAMS)
    ].copy()
    if daily.empty:
        print("WARNING: No PM2.5 observations in criteria daily")
        return pd.DataFrame(columns=OUTPUT_COLUMNS)
    daily = pd.concat(
        [
            add_hms_smoke_tags(
                frame,
                str(year),
                config.INPUT_ROOT / "staged",
                pm25_column="arithmetic_mean",
            )
            for year, frame in daily.groupby(
                pd.to_datetime(daily["date_local"]).dt.year
            )
        ],
        ignore_index=True,
    )
    years = sorted(pd.to_datetime(daily["date_local"]).dt.year.unique().tolist())
    calendar = monitor_calendar(
        config.INPUT_ROOT / "metadata" / "pm25_dv_monitors.csv", min(years), max(years)
    )
    concurrence = aqs_concurrence(config.INPUT_ROOT / "raw" / "aqs" / "daily", years)
    needs_env = (daily["parameter_code"].eq(88502) & daily["poc"].eq(99)).any() or (
        not calendar.empty and calendar["source"].eq("Envista").any()
    )
    env_coverage = (
        envista_hourly_coverage(config.INPUT_ROOT, years)
        if needs_env
        else pd.DataFrame(columns=[*MONITOR_DAY, "_hour_count", "_zero_fill_mean"])
    )
    aqs_coverage = aqs_hourly_coverage(
        config.INPUT_ROOT / "raw" / "aqs" / "daily", years
    )
    evidence = [frame for frame in [aqs_coverage, env_coverage] if not frame.empty]
    coverage = pd.concat(evidence, ignore_index=True) if evidence else env_coverage
    result, diagnostics, audit = calculate_pm25_dv(
        daily, calendar, concurrence, coverage
    )
    validate_output(result, config.ROOT / "staged" / "fct_pm25_dv" / "fct_pm25_dv.csv")
    diagnostic_dir = config.ROOT / "transform" / "pm25_dv"
    diagnostic_dir.mkdir(parents=True, exist_ok=True)
    diagnostics.to_csv(diagnostic_dir / "validity.csv", index=False)
    audit.to_csv(diagnostic_dir / "monitor_days.csv", index=False)
    unresolved = int((~diagnostics["evidence_complete"]).sum())
    if unresolved:
        print(
            f"WARNING: {unresolved} PM2.5 site-years use incomplete evidence; "
            "computable operational estimates are published with unverified "
            f"compliance flags null. See {diagnostic_dir / 'validity.csv'}"
        )
    print(f"Calculated PM2.5 DV diagnostics for {len(result)} site-years")
    return result


def validate_output(result: pd.DataFrame, previous: Path) -> None:
    """Reject schema and empty-numerical-payload regressions before publication."""
    if result.columns.tolist() != OUTPUT_COLUMNS:
        raise ValueError("PM2.5 DV output schema mismatch")
    if result.empty or result[["site_code", "year"]].isna().any().any():
        raise ValueError("PM2.5 DV output has no rows or missing keys")
    if result.duplicated(["site_code", "year"]).any():
        raise ValueError("PM2.5 DV output has duplicate site/year keys")
    if not result[["annual_mean_ugm3", "p98_ugm3"]].notna().any().any():
        raise ValueError("PM2.5 DV output has no usable numerical statistics")
    if previous.is_file():
        previous_columns = pd.read_csv(previous, nrows=0).columns.tolist()
        if previous_columns not in [BASE_COLUMNS, OUTPUT_COLUMNS]:
            raise ValueError(
                "Published PM2.5 DV schema differs from the output contract"
            )
        if previous_columns == BASE_COLUMNS:
            print(
                "Restoring the legacy 35-column PM2.5 DV contract from the reduced 19-column output."
            )
        columns = ["dv_annual_3yr_ugm3", "dv_24hr_3yr_ugm3"]
        old = pd.read_csv(previous, usecols=columns)
        if old.notna().any().any() and not result[columns].notna().any().any():
            raise ValueError("Refusing to replace populated DVs with all-null DVs")
        if previous_columns == OUTPUT_COLUMNS:
            columns = [
                "dv_annual_3yr_no_smoke_ugm3",
                "dv_24hr_3yr_no_smoke_ugm3",
            ]
            old = pd.read_csv(previous, usecols=columns)
            if old.notna().any().any() and not result[columns].notna().any().any():
                raise ValueError(
                    "Refusing to replace populated no-smoke DVs with all-null DVs"
                )


def run_consolidation() -> None:
    staged_dir = config.ROOT / "staged" / "fct_criteria_daily"
    if not staged_dir.is_dir():
        raise FileNotFoundError(
            f"Staged criteria daily directory not found: {staged_dir}"
        )
    output_dir = config.ROOT / "staged" / "fct_pm25_dv"
    output = output_dir / "fct_pm25_dv.csv"
    previous_hash = sha256(output.read_bytes()).digest() if output.is_file() else None
    result = consolidate_pm25_dv(staged_dir)
    if result.empty:
        raise RuntimeError("No PM2.5 DV data produced")
    output_dir.mkdir(parents=True, exist_ok=True)
    validate_output(result, output)
    with NamedTemporaryFile(dir=output_dir, suffix=".csv", delete=False) as stream:
        pending = Path(stream.name)
    try:
        result.to_csv(pending, index=False)
        current_hash = (
            sha256(output.read_bytes()).digest() if output.is_file() else None
        )
        if current_hash != previous_hash:
            raise RuntimeError("Published PM2.5 DVs changed during calculation")
        os.replace(pending, output)
    finally:
        pending.unlink(missing_ok=True)
    print(
        f"Wrote {len(result)} PM2.5 DV rows with the restored 35-column smoke contract"
    )


if __name__ == "__main__":
    config.validate_run()
    run_consolidation()
