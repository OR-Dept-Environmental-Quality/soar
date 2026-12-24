"""Pipeline to run PM2.5 design value staging.

Reads staged/fct_criteria_daily and produces staged/fct_pm25_dv/fct_pm25_dv.csv.
Publishes operational estimates with separate evidence/Appendix N diagnostics.
Documented monitor/schedule metadata takes precedence over disclosed fallbacks.
Restores the legacy 35-column HMS/no-smoke output without smoke exclusions in
the main DV columns.
Staged columns are unchanged; diagnostics go to transform/pm25_dv.
"""

from __future__ import annotations

from soar.stage.consolidate_fct_pm25_dv import run_consolidation


def main() -> None:
    """Run the PM2.5 design value staging pipeline."""
    run_consolidation()


if __name__ == "__main__":
    from soar import config

    config.validate_run()
    main()
