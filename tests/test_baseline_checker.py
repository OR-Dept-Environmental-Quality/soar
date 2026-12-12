from decimal import Decimal
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

from tools.baseline.compare import TABLES, compare_csv, compare_staged
from tools.baseline.replay import WriteBoundary, preflight, worker
from tools.baseline import replay


@pytest.mark.parametrize("location", ["baseline", "original", "checkout", "parent"])
def test_preflight_rejects_protected_outputs_without_writing(tmp_path, location):
    baseline, original, checkout = (tmp_path / name for name in ("baseline", "original", "checkout"))
    candidates = {
        "baseline": baseline / "run",
        "original": original / "run",
        "checkout": checkout / "run",
        "parent": tmp_path,
    }
    with pytest.raises(ValueError, match="Unsafe output"):
        preflight(candidates[location], baseline, original, checkout)
    assert list(tmp_path.iterdir()) == []


def test_preflight_resolves_directory_aliases(tmp_path):
    baseline = tmp_path / "baseline"
    baseline.mkdir()
    alias = tmp_path / "alias"
    if os.name == "nt":
        result = subprocess.run(
            [os.environ["COMSPEC"], "/c", "mklink", "/J", str(alias), str(baseline)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr
    else:
        alias.symlink_to(baseline, target_is_directory=True)
    with pytest.raises(ValueError, match="Unsafe output"):
        preflight(alias / "run", baseline, tmp_path / "original", tmp_path / "checkout")


def test_worker_cannot_bypass_protected_root_preflight(tmp_path):
    baseline = tmp_path / "baseline"
    baseline.mkdir()
    with pytest.raises(ValueError, match="Unsafe output"):
        worker(baseline, tmp_path / "checkout", baseline, tmp_path / "original")
    assert list(baseline.iterdir()) == []


def test_worker_guard_blocks_writes_raw_mutations_and_network(tmp_path):
    output, protected = tmp_path / "run", tmp_path / "protected"
    output.mkdir()
    protected.mkdir()
    raw = output / "raw"
    raw.mkdir()
    code = """
import pathlib, socket, sys
from tools.baseline.replay import WriteBoundary
output, protected = map(pathlib.Path, sys.argv[1:])
sys.addaudithook(WriteBoundary(output))
(output / "allowed.txt").write_text("ok")
for operation in (
    lambda: (protected / "bad.txt").write_text("bad"),
    lambda: (output / "raw" / "bad.txt").write_text("bad"),
    lambda: (protected / "bad").mkdir(),
    lambda: (output / "allowed.txt").rename(protected / "bad.txt"),
    lambda: socket.socket().connect(("127.0.0.1", 9)),
):
    try:
        operation()
    except PermissionError:
        pass
    else:
        raise AssertionError("operation was not blocked")
"""
    result = subprocess.run(
        [sys.executable, "-B", "-c", code, str(output), str(protected)],
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert (output / "allowed.txt").read_text() == "ok"
    assert list(protected.iterdir()) == []
    assert list(raw.iterdir()) == []


@pytest.mark.parametrize(
    "right,ok",
    [
        ("site_code,value\n001,1.0000000001\n", True),
        ("site_code,value\n1,1.0\n", False),
        ("site_code,value\n001,1.0001\n", False),
        ("value,site_code\n1.0,001\n", False),
        ("site_code,value\n001,1.0\n002,2.0\n", False),
        ("site_code,value\n001,\n", False),
    ],
)
def test_csv_comparison_checks_columns_keys_rows_and_tolerance(tmp_path, right, ok):
    left_path, right_path = tmp_path / "left.csv", tmp_path / "right.csv"
    left_path.write_text("site_code,value\n001,1.0\n")
    right_path.write_text(right)
    assert compare_csv(left_path, right_path, Decimal("1e-9"))["ok"] is ok


def test_staged_comparison_rejects_missing_files_and_requires_exact_reruns(tmp_path):
    left, right = tmp_path / "left", tmp_path / "right"
    for root in (left, right):
        for table in TABLES:
            directory = root / table
            directory.mkdir(parents=True)
            (directory / "data.csv").write_text("value\n1.0\n")
    assert compare_staged(left, right, Decimal("1e-9"), exact=True)["ok"]
    (right / TABLES[0] / "data.csv").write_text("value\n1.0000000001\n")
    assert compare_staged(left, right, Decimal("1e-9"))["ok"]
    assert not compare_staged(left, right, Decimal("1e-9"), exact=True)["ok"]
    (right / TABLES[1] / "data.csv").unlink()
    result = compare_staged(left, right, Decimal("1e-9"))
    assert not result["ok"]
    assert result["missing_tables"] == [TABLES[1]]


def test_boundary_rechecks_resolved_destinations(tmp_path):
    boundary = WriteBoundary(tmp_path / "run")
    with pytest.raises(PermissionError, match="write blocked"):
        boundary.check(tmp_path / "run" / ".." / "original" / "data.csv")


def test_reference_comparison_error_cannot_save_a_passing_report(tmp_path, monkeypatch):
    baseline, original = tmp_path / "baseline", tmp_path / "original"
    baseline.mkdir()
    original.mkdir()
    (baseline / "baseline_commit.txt").write_text("frozen\n")
    output = tmp_path / "replay"
    monkeypatch.setattr(replay, "preflight", lambda *args: (output, baseline, original, tmp_path))
    monkeypatch.setattr(replay, "snapshot", lambda root: {})
    monkeypatch.setattr(replay.shutil, "copytree", lambda *args: None)
    monkeypatch.setattr(replay.subprocess, "check_output", lambda *args, **kwargs: "checkout")
    monkeypatch.setattr(replay.subprocess, "run", lambda *args, **kwargs: None)

    def compare(*args, exact=False):
        if exact:
            return {"ok": True}
        raise ValueError("invalid reference CSV")

    monkeypatch.setattr(replay, "compare_staged", compare)
    args = SimpleNamespace(
        output=output,
        baseline=baseline,
        original=original,
        checkout=tmp_path,
        preflight=False,
        bdate="2021-01-01",
        edate="2021-12-31",
        tolerance=Decimal("1e-9"),
        python=sys.executable,
    )
    with pytest.raises(ValueError, match="invalid reference CSV"):
        replay.run_checks(args)
    assert json.loads((output / "report.json").read_text())["ok"] is False


@pytest.mark.parametrize("reference_ok", [True, False])
def test_single_replay_requires_reference_match(tmp_path, monkeypatch, reference_ok):
    baseline, original = tmp_path / "baseline", tmp_path / "original"
    baseline.mkdir()
    original.mkdir()
    (baseline / "baseline_commit.txt").write_text("frozen\n")
    output = tmp_path / "replay"
    monkeypatch.setattr(replay, "preflight", lambda *args: (output, baseline, original, tmp_path))
    monkeypatch.setattr(replay, "snapshot", lambda root: {})
    monkeypatch.setattr(replay.shutil, "copytree", lambda *args: None)
    monkeypatch.setattr(replay.subprocess, "check_output", lambda *args, **kwargs: "checkout")
    calls = []
    monkeypatch.setattr(replay.subprocess, "run", lambda *args, **kwargs: calls.append(args))
    monkeypatch.setattr(replay, "compare_staged", lambda *args, **kwargs: {"ok": reference_ok})
    args = SimpleNamespace(
        output=output, baseline=baseline, original=original, checkout=tmp_path,
        preflight=False, bdate="2021-01-01", edate="2021-12-31",
        tolerance=Decimal("1e-9"), python=sys.executable, runs=1,
    )
    assert replay.run_checks(args) is reference_ok
    report = json.loads((output / "report.json").read_text())
    assert report["ok"] is reference_ok
    assert len(report["reference"]) == len(calls) == 1
    assert "reruns" not in report
