""" Pipeline to run air quality advisory tracking staging."""

from __future__ import annotations

from pathlib import Path


from stage.consolidate_fct_advisories import run_consolidation

ROOT = Path(__file__).resolve().parents[2]

if __name__ == '__main__':
    run_consolidation()