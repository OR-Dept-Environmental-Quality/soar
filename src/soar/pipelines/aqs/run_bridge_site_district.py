"""Build the site-to-district and tract bridge."""

from soar import config
from soar.stage.consolidate_bridge_site_district import run_consolidation

if __name__ == "__main__":
    config.validate_run()
    run_consolidation()
