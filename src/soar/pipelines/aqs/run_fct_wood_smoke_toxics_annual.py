""" Pipeline to run wood smoke toxics annual staging.

Entry point that filters the staged toxics annual fact table down to wood smoke toxics parameters and writes the result to a new fact table.
"""

from __future__ import annotations

from pathlib import Path


from soar.stage.consolidate_fct_wood_smoke_toxics_annual import run_consolidation #Pulls in the run_consolidation function from the consolidate_fct_wood_smoke_toxics module


def main(): #run the wood smoke toxics consolidation pipeline
    print("Running Wood Smoke Toxics Annual Consolidation Pipeline")
    run_consolidation()

if __name__ == "__main__":
    from soar import config
    config.validate_run()
    main()
