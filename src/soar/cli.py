"""Unified command-line interface for existing SOAR pipeline modules."""

from __future__ import annotations

import argparse
import runpy
import sys


PIPELINES = {
    name: f"soar.pipelines.{service}.run_{name}"
    for service, names in (
        (
            "aqs",
            (
                "aqi_daily_consolidation",
                "aqi_daily_transform",
                "aqs_service",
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
    previous_argv = sys.argv
    try:
        sys.argv = [module, *forwarded]
        runpy.run_module(module, run_name="__main__")
    finally:
        sys.argv = previous_argv
    return 0
