import os
import subprocess
import sys
from datetime import date

import pytest

from soar.settings import Settings


def test_settings_precedence_and_legacy_alias(tmp_path):
    settings_file = tmp_path / "soar.toml"
    settings_file.write_text(
        'output_root = "toml-output"\ninput_root = "toml-input"\n'
        'bdate = 2010-01-01\nedate = 2020-12-31\npublish = false\n',
        encoding="utf-8",
    )
    env = {
        "DATAREPO_ROOT": str(tmp_path / "legacy"),
        "SOAR_INPUT_ROOT": str(tmp_path / "env-input"),
        "BDATE": "2015-01-01",
        "SOAR_PUBLISH": "yes",
    }
    settings = Settings.load(
        {"output_root": tmp_path / "cli-output", "bdate": "2018-01-01"},
        environ=env,
        config_path=settings_file,
    )
    assert settings.output_root == tmp_path / "cli-output"
    assert settings.input_root == tmp_path / "env-input"
    assert settings.bdate == date(2018, 1, 1)
    assert settings.edate == date(2020, 12, 31)
    assert settings.publish is True
    legacy = Settings.load(environ={"DATAREPO_ROOT": str(tmp_path / "legacy")}, config_path=tmp_path / "absent")
    assert legacy.output_root == legacy.input_root == tmp_path / "legacy"
    defaults = Settings.load(environ={"USERPROFILE": str(tmp_path)}, config_path=tmp_path / "absent")
    assert defaults.input_root == defaults.output_root == tmp_path / "soar_output"
    assert defaults.shared_root is None


def test_publish_guard_rejects_shared_root_and_descendants(tmp_path):
    shared = tmp_path / "shared"
    output = shared / "nested"
    output.mkdir(parents=True)
    env = {"SOAR_SHARED_ROOT": str(shared), "DATAREPO_ROOT": str(output)}
    settings = Settings.load(environ=env, config_path=tmp_path / "absent")
    with pytest.raises(PermissionError, match="--publish"):
        settings.validate_run(extract=False)
    allowed = Settings.load({"publish": True}, environ=env, config_path=tmp_path / "absent")
    allowed.validate_run(extract=False)
    sibling = tmp_path / "shared-not-inside"
    sibling.mkdir()
    Settings.load({"output_root": sibling}, environ=env, config_path=tmp_path / "absent").validate_run(extract=False)


def test_extraction_requires_same_existing_roots_and_valid_dates(tmp_path):
    raw, output = tmp_path / "input", tmp_path / "output"
    raw.mkdir()
    output.mkdir()
    values = {"input_root": raw, "output_root": output, "bdate": "2021-01-01", "edate": "2021-12-31"}
    settings = Settings.load(values, environ={}, config_path=tmp_path / "absent")
    settings.validate_run(extract=False)
    with pytest.raises(ValueError, match="Extraction requires"):
        settings.validate_run(extract=True)
    with pytest.raises(ValueError, match="bdate"):
        Settings.load({**values, "bdate": "2022-01-01"}, environ={}, config_path=tmp_path / "absent").validate_run(extract=False)
    with pytest.raises(FileNotFoundError, match="input root"):
        Settings.load({**values, "input_root": tmp_path / "missing"}, environ={}, config_path=tmp_path / "absent").validate_run(extract=False)


def test_cli_blocks_extract_and_shared_output_before_pipeline_runs(tmp_path):
    source, output = tmp_path / "input", tmp_path / "shared"
    source.mkdir()
    output.mkdir()
    env = {**os.environ, "PYTHONUTF8": "1"}
    for key in ("SOAR_INPUT_ROOT", "SOAR_OUTPUT_ROOT", "SOAR_SHARED_ROOT", "SOAR_PUBLISH", "INPUT_ROOT", "OUTPUT_ROOT", "SHARED_ROOT"):
        env.pop(key, None)
    env.update(DATAREPO_ROOT=str(output), BDATE="2021-01-01", EDATE="2021-12-31")
    base = [sys.executable, "-m", "soar", "run"]
    blocked = subprocess.run(
        [*base, "staging_all", "--shared-root", str(output)],
        cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert blocked.returncode != 0
    assert "use --publish" in blocked.stderr
    no_publish = subprocess.run(
        [*base, "staging_all", "--shared-root", str(output), "--no-publish"],
        cwd=tmp_path, env={**env, "SOAR_PUBLISH": "1"}, capture_output=True, text=True, encoding="utf-8",
    )
    assert no_publish.returncode != 0
    assert "use --publish" in no_publish.stderr
    blocked_extract = subprocess.run(
        [*base, "aqs_service", "--input-root", str(source), "--services", "sample"],
        cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert blocked_extract.returncode != 0
    assert "Extraction requires" in blocked_extract.stderr
    assert list(output.iterdir()) == []


def test_dotenv_supplies_legacy_root_and_aqs_settings_but_not_dates(tmp_path):
    (tmp_path / ".env").write_text(
        f"DATAREPO_ROOT={tmp_path / 'data'}\n"
        "STATE_CODE=41\nAQS_EMAIL=private-identifier\n"
        "BDATE=1999-01-01\nAQS_KEY=private-key\n",
        encoding="utf-8",
    )
    env = {key: value for key, value in os.environ.items() if key not in {
        "DATAREPO_ROOT", "SOAR_OUTPUT_ROOT", "OUTPUT_ROOT", "SOAR_INPUT_ROOT",
        "INPUT_ROOT", "SOAR_SHARED_ROOT", "SHARED_ROOT", "BDATE", "SOAR_BDATE",
        "AQS_EMAIL", "AQS_KEY", "STATE_CODE", "PYTHONPATH",
    }}
    code = (
        "from soar import config; "
        "assert config.ROOT.name == 'data'; "
        "assert config.INPUT_ROOT == config.ROOT; "
        "assert config.BDATE.year == 2005; "
        "assert config.STATE == '41'; "
        "assert config.AQS_EMAIL == 'private-identifier'; "
        "assert config.AQS_KEY == 'private-key'"
    )
    result = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_dotenv_settings_respect_environment_and_toml_precedence(tmp_path):
    (tmp_path / ".env").write_text(
        "DATAREPO_ROOT=dotenv-data\nSTATE_CODE=41\nAQS_EMAIL=dotenv-identifier\n",
        encoding="utf-8",
    )
    (tmp_path / "soar.toml").write_text('output_root = "toml-data"\n', encoding="utf-8")
    env = dict(os.environ)
    for key in (
        "DATAREPO_ROOT", "SOAR_OUTPUT_ROOT", "OUTPUT_ROOT", "SOAR_INPUT_ROOT",
        "INPUT_ROOT", "SOAR_SHARED_ROOT", "SHARED_ROOT", "AQS_EMAIL", "STATE_CODE",
    ):
        env.pop(key, None)
    code = (
        "from soar import config; "
        "from soar.settings import Settings; "
        "assert config.ROOT.name == 'toml-data'; "
        "assert config.STATE == '42'; "
        "assert config.AQS_EMAIL == 'environment-identifier'; "
        "import os; os.environ['DATAREPO_ROOT'] = 'environment-data'; "
        "assert Settings.load().output_root.name == 'environment-data'; "
        "assert Settings.load({'output_root': 'cli-data'}).output_root.name == 'cli-data'"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=tmp_path,
        env={**env, "STATE_CODE": "42", "AQS_EMAIL": "environment-identifier"},
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr


def test_cli_reads_dotenv_data_root_before_loading_pipeline(tmp_path):
    data = tmp_path / "data"
    raw = data / "raw" / "aqs" / "daily"
    raw.mkdir(parents=True)
    (raw / "aqs_daily_pm25_2021.csv").write_text(
        "state_code,county_code,site_number,date_local,aqi\n"
        "41,51,80,2021-01-01,42\n",
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text(f"DATAREPO_ROOT={data}\n", encoding="utf-8")
    env = dict(os.environ)
    for key in (
        "DATAREPO_ROOT", "SOAR_OUTPUT_ROOT", "OUTPUT_ROOT", "SOAR_INPUT_ROOT",
        "INPUT_ROOT", "SOAR_SHARED_ROOT", "SHARED_ROOT", "SOAR_PUBLISH",
    ):
        env.pop(key, None)
    result = subprocess.run(
        [
            sys.executable, "-m", "soar", "run", "aqi_daily_transform",
            "--bdate", "2021-01-01", "--edate", "2021-12-31",
        ],
        cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert result.returncode == 0, result.stderr
    assert (data / "transform" / "aqi" / "aqi_aqs_daily_2021.csv").is_file()

    blocked = subprocess.run(
        [
            sys.executable, "-m", "soar", "run", "aqi_daily_transform",
            "--shared-root", str(data),
        ],
        cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert blocked.returncode != 0
    assert "use --publish" in blocked.stderr


@pytest.mark.parametrize("existing", [None, "from-environment"])
def test_dotenv_loads_census_key_with_environment_precedence(tmp_path, existing):
    (tmp_path / ".env").write_text("CENSUS_API_KEY=from-dotenv\n", encoding="utf-8")
    env = dict(os.environ)
    env.pop("CENSUS_API_KEY", None)
    if existing is not None:
        env["CENSUS_API_KEY"] = existing
    expected = existing or "from-dotenv"
    code = (
        "import os; from soar import config; assert os.environ['CENSUS_API_KEY'] == "
        + repr(expected)
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_shared_root_write_guard_checks_resolved_file_destinations(tmp_path):
    shared, output = tmp_path / "shared", tmp_path / "output"
    shared.mkdir()
    output.mkdir()
    code = """
import sys
from pathlib import Path
from soar.settings import Settings, activate
shared, output = map(Path, sys.argv[1:])
activate(Settings.load({'shared_root': shared, 'output_root': output}, environ={}))
(output / 'allowed.txt').write_text('ok')
try:
    (shared / 'blocked.txt').write_text('no')
except PermissionError:
    pass
else:
    raise AssertionError('write was not blocked')
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(shared), str(output)],
        cwd=tmp_path, capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    assert not (shared / "blocked.txt").exists()


def test_transform_reads_input_root_and_writes_only_output_root(tmp_path):
    source, output = tmp_path / "input", tmp_path / "output"
    raw_daily = source / "raw" / "aqs" / "daily"
    raw_daily.mkdir(parents=True)
    output.mkdir()
    raw_file = raw_daily / "aqs_daily_pm25_2021.csv"
    raw_file.write_text(
        "state_code,county_code,site_number,date_local,aqi\n"
        "41,51,80,2021-01-01,42\n",
        encoding="utf-8",
    )
    before = raw_file.read_bytes()
    env = {**os.environ, "PYTHONUTF8": "1"}
    for key in ("SOAR_INPUT_ROOT", "SOAR_OUTPUT_ROOT", "SOAR_SHARED_ROOT", "SOAR_PUBLISH", "INPUT_ROOT", "OUTPUT_ROOT", "SHARED_ROOT"):
        env.pop(key, None)
    result = subprocess.run(
        [
            sys.executable, "-m", "soar", "run", "aqi_daily_transform",
            "--input-root", str(source), "--output-root", str(output),
            "--bdate", "2021-01-01", "--edate", "2021-12-31",
        ],
        cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert result.returncode == 0, result.stderr
    assert f"Input root: {source}" in result.stdout
    assert f"Output root: {output}" in result.stdout
    assert (output / "transform" / "aqi" / "aqi_aqs_daily_2021.csv").is_file()
    assert raw_file.read_bytes() == before
    assert not (source / "transform").exists()


def test_legacy_pipeline_stops_before_writing_shared_root(tmp_path):
    env = {**os.environ, "PYTHONUTF8": "1", "DATAREPO_ROOT": str(tmp_path), "SOAR_SHARED_ROOT": str(tmp_path)}
    for key in ("SOAR_INPUT_ROOT", "SOAR_OUTPUT_ROOT", "OUTPUT_ROOT", "INPUT_ROOT", "SOAR_PUBLISH"):
        env.pop(key, None)
    result = subprocess.run(
        [sys.executable, "-m", "pipelines.aqs.run_staging_all"],
        env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert result.returncode != 0
    assert "use --publish" in result.stderr
    assert list(tmp_path.iterdir()) == []


def test_transform_only_aqs_service_does_not_write_raw_input_or_require_credentials(tmp_path):
    source, output = tmp_path / "input", tmp_path / "output"
    source.mkdir()
    output.mkdir()
    env = {**os.environ, "PYTHONUTF8": "1"}
    for key in (
        "SOAR_INPUT_ROOT", "SOAR_OUTPUT_ROOT", "SOAR_SHARED_ROOT", "SOAR_PUBLISH",
        "INPUT_ROOT", "OUTPUT_ROOT", "SHARED_ROOT", "AQS_EMAIL", "AQS_KEY",
        "AQS_SERVICES",
    ):
        env.pop(key, None)
    result = subprocess.run(
        [
            sys.executable, "-m", "soar", "run", "aqs_service",
            "--input-root", str(source), "--output-root", str(output),
            "--bdate", "2021-01-01", "--edate", "2021-12-31",
            "--services", "transform",
        ],
        cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert result.returncode == 0, result.stderr
    assert list(source.iterdir()) == []
    assert (output / "transform" / "trv").is_dir()


def test_publish_flag_allows_writing_to_configured_shared_root(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir()
    env = {**os.environ, "PYTHONUTF8": "1"}
    for key in ("SOAR_INPUT_ROOT", "SOAR_OUTPUT_ROOT", "INPUT_ROOT", "OUTPUT_ROOT"):
        env.pop(key, None)
    result = subprocess.run(
        [
            sys.executable, "-m", "soar", "run", "staging_all",
            "--output-root", str(shared), "--shared-root", str(shared),
            "--bdate", "2021-01-01", "--edate", "2021-12-31", "--publish",
        ],
        cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8",
    )
    assert result.returncode == 1
    assert "Some pipelines failed" in result.stdout
    assert (shared / "staged" / "dim_pollutant" / "dim_pollutant.csv").is_file()
