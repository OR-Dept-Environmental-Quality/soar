"""Read-only, ordered CSV comparison for the nine staging outputs."""

from __future__ import annotations

import csv
from decimal import Decimal, InvalidOperation
import hashlib
from itertools import zip_longest
from pathlib import Path


TABLES = (
    "dim_sites",
    "dim_pollutant",
    "fct_toxics_annual",
    "fct_toxics_sample",
    "fct_criteria_daily",
    "fct_pm25_hourly",
    "fct_ozone_hourly",
    "fct_ozone_dv",
    "fct_pm25_dv",
)


def digest(path: Path) -> str:
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(block)
    return sha.hexdigest()


def equal_value(left: str, right: str, column: str, tolerance: Decimal) -> bool:
    if left == right:
        return True
    if (
        column.endswith(("_code", "_id"))
        or column in {"poc", "year"}
        or "date" in column
        or "time" in column
    ):
        return False
    try:
        a, b = Decimal(left), Decimal(right)
    except InvalidOperation:
        return False
    return a.is_finite() and b.is_finite() and abs(a - b) <= tolerance


def compare_csv(left: Path, right: Path, tolerance: Decimal) -> dict:
    with left.open(encoding="utf-8-sig", newline="") as a, right.open(
        encoding="utf-8-sig", newline=""
    ) as b:
        rows_a, rows_b = csv.reader(a), csv.reader(b)
        columns_a, columns_b = next(rows_a, None), next(rows_b, None)
        if not columns_a or columns_a != columns_b or len(set(columns_a)) != len(columns_a):
            return {"ok": False, "reason": "columns/order", "left": columns_a, "right": columns_b}
        differences = []
        count_a = count_b = differing_rows = 0
        for row_number, (row_a, row_b) in enumerate(zip_longest(rows_a, rows_b), 1):
            count_a += row_a is not None
            count_b += row_b is not None
            if row_a is None or row_b is None:
                continue
            if len(row_a) != len(columns_a) or len(row_b) != len(columns_a):
                differing_rows += 1
                if len(differences) < 10:
                    differences.append({"row": row_number, "reason": "column count"})
                continue
            if row_a == row_b:
                continue
            mismatches = [
                column
                for column, value_a, value_b in zip(columns_a, row_a, row_b)
                if not equal_value(value_a, value_b, column, tolerance)
            ]
            if mismatches:
                differing_rows += 1
                if len(differences) < 10:
                    differences.append({"row": row_number, "columns": mismatches})
        return {
            "ok": count_a == count_b and differing_rows == 0,
            "left_rows": count_a,
            "right_rows": count_b,
            "differing_rows": differing_rows,
            "examples": differences,
        }


def staged_files(root: Path) -> dict[str, Path]:
    return {
        str(path.relative_to(root)): path
        for table in TABLES
        for path in sorted((root / table).rglob("*.csv"))
    }


def compare_staged(left: Path, right: Path, tolerance: Decimal, *, exact: bool = False) -> dict:
    files_a, files_b = staged_files(left), staged_files(right)
    missing_tables = [
        table
        for table in TABLES
        if not any(path.parts[0] == table for path in (Path(name) for name in files_a))
        or not any(path.parts[0] == table for path in (Path(name) for name in files_b))
    ]
    results = {}
    for name in sorted(files_a.keys() & files_b.keys()):
        sha_a, sha_b = digest(files_a[name]), digest(files_b[name])
        if sha_a == sha_b:
            results[name] = {"ok": True, "sha256": sha_a, "byte_identical": True}
        elif exact:
            results[name] = {"ok": False, "reason": "bytes differ"}
        else:
            results[name] = compare_csv(files_a[name], files_b[name], tolerance)
    return {
        "ok": (
            not missing_tables
            and files_a.keys() == files_b.keys()
            and all(result["ok"] for result in results.values())
        ),
        "missing_tables": missing_tables,
        "only_left": sorted(files_a.keys() - files_b.keys()),
        "only_right": sorted(files_b.keys() - files_a.keys()),
        "files": results,
    }
