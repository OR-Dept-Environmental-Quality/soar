"""Pipeline to run toxics annual staging.

This pipeline reads TRV annual transform data and creates staged fact tables
for annual toxics data, excluding geographic fields.
"""

from __future__ import annotations

from pathlib import Path


from soar.stage.consolidate_fct_toxics_annual import run_consolidation


def main():
    """Run the toxics annual staging pipeline."""
    print("🚀 Starting Toxics Annual Staging Pipeline")
    run_consolidation()


if __name__ == "__main__":
    from soar import config
    config.validate_run()
    main()