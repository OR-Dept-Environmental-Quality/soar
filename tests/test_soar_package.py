import importlib
import os
from pathlib import Path
import pkgutil
import subprocess
import sys

import pytest

import soar
from soar import cli


def test_every_soar_module_imports():
    modules = {module.name for module in pkgutil.walk_packages(soar.__path__, "soar.")}
    assert set(cli.PIPELINES.values()) <= modules
    for name in sorted(modules):
        importlib.import_module(name)


@pytest.mark.parametrize("fails", [False, True])
def test_cli_forwards_pipeline_arguments_and_preserves_failure(monkeypatch, fails):
    previous = sys.argv
    calls = []

    def run_module(name, run_name):
        calls.append((name, run_name, sys.argv[1:]))
        if fails:
            raise SystemExit(1)

    monkeypatch.setattr(cli.runpy, "run_module", run_module)
    arguments = ["run", "aqs_service", "--services", "transform", "--group-store", "toxics"]
    if fails:
        with pytest.raises(SystemExit) as exc:
            cli.main(arguments)
        assert exc.value.code == 1
    else:
        assert cli.main(arguments) == 0
    assert calls == [
        ("soar.pipelines.aqs.run_aqs_service", "__main__", arguments[2:])
    ]
    assert sys.argv is previous


def test_soar_list_works_outside_checkout_without_configuration(tmp_path):
    env = {key: value for key, value in os.environ.items() if key not in {
        "DATAREPO_ROOT", "BDATE", "EDATE", "AQS_EMAIL", "AQS_KEY", "ENV_USER", "ENV_KEY", "PYTHONPATH"
    }}
    result = subprocess.run(
        [sys.executable, "-m", "soar", "list"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == sorted(cli.PIPELINES)


def test_soar_staging_command_outside_checkout_uses_catalog_and_exits_one(tmp_path):
    executable = Path(sys.executable).parent / ("soar.exe" if os.name == "nt" else "soar")
    output = tmp_path / "output"
    output.mkdir()
    env = {
        **os.environ,
        "DATAREPO_ROOT": str(output),
        "BDATE": "2021-01-01",
        "EDATE": "2021-12-31",
        "PYTHONUTF8": "1",
    }
    env.pop("PYTHONPATH", None)
    result = subprocess.run(
        [str(executable), "run", "staging_all"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    assert result.returncode == 1, result.stderr
    assert "Some pipelines failed" in result.stdout
    assert (output / "staged" / "dim_pollutant" / "dim_pollutant.csv").is_file()
