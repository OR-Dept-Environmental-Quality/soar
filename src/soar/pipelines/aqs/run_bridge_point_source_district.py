"""Build the facility-to-district bridge."""

from soar import config
from soar.stage.consolidate_bridge_point_source_district import run_consolidation

if __name__ == "__main__":
    config.validate_run()
    run_consolidation()
