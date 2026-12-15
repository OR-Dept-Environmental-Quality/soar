"""Operational resources, independent of the current working directory."""

from pathlib import Path
import sys


_SOURCE_ROOT = Path(__file__).resolve().parents[2]
if (_SOURCE_ROOT / "src" / "soar" / "paths.py").resolve() == Path(__file__).resolve():
    _RESOURCE_ROOT = _SOURCE_ROOT
else:
    _RESOURCE_ROOT = Path(sys.prefix) / "share" / "soar"

OPS_DIR = _RESOURCE_ROOT / "ops"
METADATA_DIR = _RESOURCE_ROOT / "metadata"
