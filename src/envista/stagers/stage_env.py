"""Stagers for transformed Envista hourly data.

This module provides functions to select transformed Envista sample data for staging.
Specifically, it handles the selection of Envista sample CSV files based on group and year.
"""

from __future__ import annotations

from pathlib import Path
from typing import List, Optional

import pandas as pd

def select_transformed_env(
    trans_sample_dir: Path,
    service: str,
    group_store: str,
    year: str,
) -> pd.DataFrame:
    """Select transformed Envista sample data for a given year.

    Args:
        trans_sample_dir: Directory containing transformed Envista sample CSV files.
        group_store: Group identifier string.
        year: Four-digit year string.

    Returns:
        DataFrame with transformed Envista hourly data for the specified year.
        Empty DataFrame if no data is available.
    """
    file_path = trans_sample_dir / f"env_{service}_{group_store}_{year}.csv"
    if not file_path.exists():
        print(f"No transformed Envista {group_store} {service} data found for {year}")
        return pd.DataFrame()

    return pd.read_csv(file_path)