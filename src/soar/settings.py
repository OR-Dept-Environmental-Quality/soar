"""Runtime settings for the input and output data roots."""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from dotenv import dotenv_values, find_dotenv

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.9 and 3.10
    import tomli as tomllib


def _boolean(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.lower() in {"1", "true", "yes", "on"}:
        return True
    if isinstance(value, str) and value.lower() in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid publish value: {value!r}")


@dataclass(frozen=True)
class Settings:
    input_root: Path
    output_root: Path
    shared_root: Path | None
    bdate: date
    edate: date
    publish: bool

    @classmethod
    def load(
        cls,
        overrides: Mapping[str, object] | None = None,
        *,
        environ: Mapping[str, str] | None = None,
        config_path: Path | None = None,
    ) -> Settings:
        env = os.environ if environ is None else environ
        overrides = overrides or {}
        dotenv_path = find_dotenv(usecwd=True) if environ is None else ""
        dotenv = dotenv_values(dotenv_path) if dotenv_path else {}
        path = config_path if config_path is not None else Path.cwd() / "soar.toml"
        values = {}
        if path.exists():
            with path.open("rb") as stream:
                values = tomllib.load(stream)
            allowed = {"input_root", "output_root", "shared_root", "bdate", "edate", "publish"}
            unknown = values.keys() - allowed
            if unknown:
                raise ValueError(f"Unknown settings in {path}: {', '.join(sorted(unknown))}")

        def choose(name: str, aliases: tuple[str, ...], default: object) -> object:
            if name in overrides and overrides[name] is not None:
                return overrides[name]
            for key in aliases:
                if key in env:
                    return env[key]
            return values.get(name, default)

        default_output = Path(env.get("USERPROFILE") or str(Path.home())) / "soar_output"
        dotenv_output = dotenv.get("DATAREPO_ROOT") or default_output
        output = Path(str(choose("output_root", ("SOAR_OUTPUT_ROOT", "OUTPUT_ROOT", "DATAREPO_ROOT"), dotenv_output))).expanduser().resolve()
        input_root = Path(str(choose("input_root", ("SOAR_INPUT_ROOT", "INPUT_ROOT"), output))).expanduser().resolve()
        shared = choose("shared_root", ("SOAR_SHARED_ROOT", "SHARED_ROOT"), None)
        shared_root = Path(str(shared)).expanduser().resolve() if shared else None
        bdate = date.fromisoformat(str(choose("bdate", ("SOAR_BDATE", "BDATE"), "2005-01-01")))
        edate = date.fromisoformat(str(choose("edate", ("SOAR_EDATE", "EDATE"), date.today())))
        publish = _boolean(choose("publish", ("SOAR_PUBLISH",), False))
        return cls(input_root, output, shared_root, bdate, edate, publish)

    def validate_guard(self) -> None:
        if self.shared_root and self.output_root.is_relative_to(self.shared_root) and not self.publish:
            raise PermissionError(f"Output root is inside shared root: {self.output_root}; use --publish")

    def validate_run(self, *, extract: bool) -> None:
        self.validate_guard()
        for label, root in (("input", self.input_root), ("output", self.output_root), ("shared", self.shared_root)):
            if root is not None and not root.is_dir():
                raise FileNotFoundError(f"{label} root is not an existing directory: {root}")
        if self.bdate > self.edate:
            raise ValueError("bdate must not be later than edate")
        if extract and self.input_root != self.output_root:
            raise ValueError("Extraction requires input_root and output_root to be the same")

    def describe(self) -> None:
        print(f"Input root: {self.input_root}")
        print(f"Output root: {self.output_root}")
        print(f"Shared root: {self.shared_root if self.shared_root else '(not configured)'}")


_active: Settings | None = None
_audit_installed = False


def _guard_writes(event: str, args: tuple) -> None:
    settings = _active
    if settings is None or settings.shared_root is None or settings.publish:
        return
    paths = ()
    if event == "open" and (args[2] or 0) & (
        os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
    ):
        paths = (args[0],)
    elif event in {"os.mkdir", "os.remove", "os.rmdir", "os.chmod", "os.utime", "os.truncate"}:
        paths = (args[0],)
    elif event == "os.rename":
        paths = (args[0], args[1])
    elif event in {"os.link", "os.symlink"}:
        paths = (args[1],)
    for path in paths:
        if isinstance(path, int):
            continue
        resolved = Path(os.fsdecode(path)).resolve()
        if resolved.is_relative_to(settings.shared_root):
            raise PermissionError(f"Write inside shared root blocked: {resolved}; use --publish")


def activate(settings: Settings) -> None:
    global _active, _audit_installed
    settings.validate_guard()
    _active = settings
    if not _audit_installed:
        sys.addaudithook(_guard_writes)
        _audit_installed = True


def current() -> Settings:
    global _active
    if _active is None:
        activate(Settings.load())
    return _active
