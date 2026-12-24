"""Pipeline runner for PM2.5 hourly staging.

Runs the PM2.5 hourly consolidation pipeline which merges AQS (88101/88502)
and Envista (88502 POC=99) hourly records into annual staged fact tables at:

    staged/fct_pm25_hourly/fct_pm25_hourly_{year}.csv
"""

from __future__ import annotations

from soar import config
from soar.stage.consolidate_fct_pm25_hourly import run_consolidation


def main() -> None:
    """Run the PM2.5 hourly staging pipeline."""
    print("Starting PM2.5 Hourly Staging Pipeline")

    run_consolidation()


if __name__ == "__main__":
    from soar import config
    config.validate_run()
    main()
