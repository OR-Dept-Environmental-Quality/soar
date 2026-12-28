"""Unified command-line interface for existing SOAR pipeline modules."""

from __future__ import annotations

import argparse
import runpy
import sys

from soar.settings import Settings, activate

PIPELINES = {
    name: f"soar.pipelines.{service}.run_{name}"
    for service, names in (
        (
            "aqs",
            (
                "aqi_daily_consolidation",
                "aqi_daily_transform",
                "aqs_service",
                "bridge_point_source_district",
                "bridge_site_district",
                "dim_tables",
                "fct_advisories",
                "fct_criteria_daily",
                "fct_ozone_dv",
                "fct_ozone_hourly",
                "fct_pm25_dv",
                "fct_pm25_hourly",
                "fct_toxics_annual",
                "fct_toxics_sample",
                "fct_wind_speed",
                "fct_wood_smoke_toxics",
                "fct_wood_smoke_toxics_annual",
                "metadata",
                "monitors",
                "monitors_transform",
                "qualifiers_toxics",
                "staging_all",
                "trv_only",
                "wildfire_consolidation",
            ),
        ),
        ("envista", ("env_service", "env_transform")),
        ("reference", ("reference",)),
    )
    for name in names
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="soar", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="List available pipeline names")
    run = commands.add_parser("run", help="Run a pipeline with its existing arguments")
    run.add_argument("name", choices=sorted(PIPELINES))
    run.add_argument("args", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    if args.command == "list":
        print("\n".join(sorted(PIPELINES)))
        return 0
    module = PIPELINES[args.name]
    forwarded = args.args[1:] if args.args[:1] == ["--"] else args.args
    settings_parser = argparse.ArgumentParser(add_help=False)
    settings_parser.add_argument("--input-root")
    settings_parser.add_argument("--output-root")
    settings_parser.add_argument("--shared-root")
    settings_parser.add_argument("--bdate")
    settings_parser.add_argument("--edate")
    publishing = settings_parser.add_mutually_exclusive_group()
    publishing.add_argument("--publish", dest="publish", action="store_true", default=None)
    publishing.add_argument("--no-publish", dest="publish", action="store_false")
    options, forwarded = settings_parser.parse_known_args(forwarded)
    settings = Settings.load(vars(options))
    extraction = args.name in {"metadata", "monitors", "qualifiers_toxics", "env_service"}
    if args.name == "aqs_service":
        service_parser = argparse.ArgumentParser(add_help=False)
        service_parser.add_argument("--services")
        selected, _ = service_parser.parse_known_args(forwarded)
        import os
        services = (selected.services or os.getenv("AQS_SERVICES", "sample,annual,daily")).split(",")
        extraction = any(service.strip() in {"sample", "annual", "daily"} for service in services)
    settings.validate_run(extract=extraction)
    settings.describe()
    activate(settings)
    from soar import config
    config.configure(settings)
    previous_argv = sys.argv
    try:
        sys.argv = [module, *forwarded]
        runpy.run_module(module, run_name="__main__")
    finally:
        sys.argv = previous_argv
    return 0
