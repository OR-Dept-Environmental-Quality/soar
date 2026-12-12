"""Pipeline to run wind speed staging
"""

from __future__ import annotations

from pathlib import Path


from stage.consolidate_fct_wind_speed import run_consolidation

ROOT = Path(__file__).resolve().parents[2]

if __name__ == "__main__":
    run_consolidation()