"""Pipeline to run criteria daily staging.

This pipeline reads AQI daily transform data and creates staged fact tables
for criteria daily data, excluding geographic fields.
"""

from __future__ import annotations

from pathlib import Path


from soar.stage.consolidate_fct_criteria_daily import run_consolidation


def main():
    """Run the criteria daily staging pipeline."""
    print("🚀 Starting Criteria Daily Staging Pipeline")
    run_consolidation()


if __name__ == "__main__":
    from soar import config
    config.validate_run()
    main()