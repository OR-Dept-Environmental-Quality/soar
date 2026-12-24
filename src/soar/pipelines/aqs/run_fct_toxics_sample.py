"""Pipeline to run toxics sample staging.

This pipeline reads TRV sample transform data and creates staged fact tables
for sample toxics data, excluding geographic fields.
"""

from __future__ import annotations

from pathlib import Path


from soar.stage.consolidate_fct_toxics_sample import run_consolidation


def main():
    """Run the toxics sample staging pipeline."""
    print("🚀 Starting Toxics Sample Staging Pipeline")
    run_consolidation()


if __name__ == "__main__":
    from soar import config
    config.validate_run()
    main()