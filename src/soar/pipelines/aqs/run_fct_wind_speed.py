"""Pipeline to run wind speed staging
"""

from __future__ import annotations

from pathlib import Path


from soar.stage.consolidate_fct_wind_speed import run_consolidation


if __name__ == "__main__":
    from soar import config
    config.validate_run()
    run_consolidation()