"""Pipeline to run wind speed staging
"""

from __future__ import annotations

from pathlib import Path


from soar.stage.consolidate_fct_wind_speed import run_consolidation


if __name__ == "__main__":
    run_consolidation()