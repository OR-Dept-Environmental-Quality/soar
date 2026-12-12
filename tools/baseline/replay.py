"""Run two isolated, offline replays and check the frozen staging reference."""

from __future__ import annotations

import argparse
from datetime import date
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from tools.baseline.compare import TABLES, compare_staged, digest


RAW_DIRS = (
    Path("aqs") / "monitors",
    Path("aqs") / "sample",
    Path("aqs") / "annual",
    Path("aqs") / "daily",
    Path("envista") / "monitors",
    Path("envista") / "sample",
    Path("envista") / "daily",
)
CHECKOUT = Path(__file__).resolve().parents[2]


def overlaps(left: Path, right: Path) -> bool:
    return left.is_relative_to(right) or right.is_relative_to(left)


def check_output(output: Path, baseline: Path, original: Path, checkout: Path) -> None:
    for protected in (baseline, original, checkout):
        if overlaps(output.resolve(), protected.resolve()):
            raise ValueError(f"Unsafe output: {output} overlaps {protected}")


def preflight(output: Path, baseline: Path, original: Path, checkout: Path) -> tuple[Path, ...]:
    output, baseline, original, checkout = (
        path.resolve() for path in (output, baseline, original, checkout)
    )
    check_output(output, baseline, original, checkout)
    if output.exists():
        raise FileExistsError(f"Output must be a new folder: {output}")
    if not output.parent.is_dir():
        raise FileNotFoundError(f"Output parent does not exist: {output.parent}")
    for path in (baseline, original, checkout):
        if not path.is_dir():
            raise FileNotFoundError(path)
    if overlaps(baseline, original):
        raise ValueError("Baseline and original must be separate trees")
    reference = baseline / "staged_reference"
    for table in TABLES:
        if not list((reference / table).glob("*.csv")):
            raise FileNotFoundError(f"Missing reference table: {reference / table}")
    for directory in RAW_DIRS:
        if not (baseline / "raw" / directory).is_dir():
            raise FileNotFoundError(baseline / "raw" / directory)
    for path in (
        baseline / "baseline_commit.txt",
        checkout / "src" / "soar" / "config.py",
        checkout / "src" / "soar" / "pipelines" / "aqs" / "run_staging_all.py",
    ):
        if not path.is_file():
            raise FileNotFoundError(path)
    return output, baseline, original, checkout


class WriteBoundary:
    """Audit Python filesystem mutations and network/process access in a worker."""

    def __init__(self, output: Path):
        self.output = output.resolve()
        self.raw = self.output / "raw"

    def check(self, path) -> None:
        if isinstance(path, int):
            return
        resolved = Path(os.fsdecode(path)).resolve()
        if not resolved.is_relative_to(self.output) or resolved.is_relative_to(self.raw):
            raise PermissionError(f"Replay write blocked: {resolved}")

    def __call__(self, event: str, args: tuple) -> None:
        if event == "open":
            flags = args[2] or 0
            if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                self.check(args[0])
        elif event in {"os.mkdir", "os.remove", "os.rmdir", "os.chmod", "os.utime", "os.truncate"}:
            self.check(args[0])
        elif event == "os.rename":
            self.check(args[0])
            self.check(args[1])
        elif event in {"os.link", "os.symlink"}:
            raise PermissionError("Replay links are disabled")
        elif event.startswith("socket.") and event != "socket.__new__":
            raise PermissionError(f"Replay network access blocked: {event}")
        elif event in {"subprocess.Popen", "os.system", "os.posix_spawn"}:
            raise PermissionError(f"Replay subprocess blocked: {event}")


def snapshot(root: Path) -> dict:
    result = {}
    for path in sorted(root.rglob("*")):
        stat = path.stat()
        relative = str(path.relative_to(root))
        if path.is_file():
            result[relative] = {
                "size": stat.st_size,
                "mtime_ns": stat.st_mtime_ns,
                "sha256": digest(path),
            }
        elif path.is_dir():
            result[relative] = {"directory": True, "mtime_ns": stat.st_mtime_ns}
    return result


def worker(output: Path, checkout: Path, baseline: Path, original: Path) -> None:
    output, checkout = output.resolve(), checkout.resolve()
    check_output(output, baseline, original, checkout)
    if not (output / "raw").is_dir() or (output / "staged").exists():
        raise ValueError("Worker requires copied raw inputs and no staged output")
    os.environ.update(
        DATAREPO_ROOT=str(output),
        ENV_GROUP_STORE="",
        PROJ_NETWORK="OFF",
        GDAL_PAM_ENABLED="NO",
        TMP=str(output / "tmp"),
        TEMP=str(output / "tmp"),
        TMPDIR=str(output / "tmp"),
        XDG_CACHE_HOME=str(output / "cache"),
        MPLCONFIGDIR=str(output / "cache"),
    )
    (output / "tmp").mkdir()
    sys.addaudithook(WriteBoundary(output))

    from soar import config
    from soar.pipelines.aqs import run_monitors_transform, run_aqi_daily_transform
    from soar.pipelines.aqs.run_aqs_service import run_transform_service
    from soar.pipelines.envista import run_env_transform
    from soar import cli

    if config.ROOT.resolve() != output:
        raise RuntimeError(f"Wrong output root: {config.ROOT}")
    if Path(config.__file__).resolve() != checkout / "src" / "soar" / "config.py":
        raise RuntimeError("config was not imported from the selected checkout")
    if Path(cli.__file__).resolve() != checkout / "src" / "soar" / "cli.py":
        raise RuntimeError("CLI was not imported from the selected checkout")
    for name, run in (
        ("monitor transform", run_monitors_transform.run),
        ("AQS TRV transforms", run_transform_service),
        ("AQI daily transform", run_aqi_daily_transform.run),
        ("Envista transforms", lambda: run_env_transform.run(["--service", "sample", "daily"])),
    ):
        print(f"STEP: {name}", flush=True)
        run()
    print("STEP: run_staging_all", flush=True)
    previous_directory = Path.cwd()
    try:
        os.chdir(output)
        cli.main(["run", "staging_all"])
    finally:
        os.chdir(previous_directory)


def save_json(path: Path, value: dict) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def run_checks(args) -> bool:
    output, baseline, original, checkout = preflight(
        args.output, args.baseline, args.original, args.checkout
    )
    print(f"Confirmed: all replay writes are confined to {output}", flush=True)
    print(f"Read-only: {original} and {baseline}", flush=True)
    if args.preflight:
        return True
    output.mkdir()
    report = {
        "ok": False,
        "output": str(output),
        "baseline_commit": (baseline / "baseline_commit.txt").read_text().strip(),
        "checkout_commit": subprocess.check_output(
            ["git", "-C", str(checkout), "rev-parse", "HEAD"], text=True
        ).strip(),
        "dates": {"bdate": args.bdate, "edate": args.edate},
        "numeric_tolerance": str(args.tolerance),
        "tables": TABLES,
    }
    print("Fingerprinting protected trees before replay...", flush=True)
    before = {"original": snapshot(original), "baseline": snapshot(baseline)}
    save_json(output / "protected_before.json", before)
    runs = []
    try:
        for number in range(1, getattr(args, "runs", 2) + 1):
            run_root = output / f"run_{number}"
            run_root.mkdir()
            runs.append(run_root)
            print(f"Copying frozen raw inputs for run {number}...", flush=True)
            for directory in RAW_DIRS:
                shutil.copytree(baseline / "raw" / directory, run_root / "raw" / directory)
            env = os.environ.copy()
            for name in (
                "SOAR_INPUT_ROOT", "INPUT_ROOT", "SOAR_OUTPUT_ROOT", "OUTPUT_ROOT",
                "SOAR_SHARED_ROOT", "SHARED_ROOT", "SOAR_PUBLISH", "SOAR_BDATE", "SOAR_EDATE",
            ):
                env.pop(name, None)
            env.update(
                PYTHONPATH=os.pathsep.join((str(checkout), str(checkout / "src"))),
                PYTHONDONTWRITEBYTECODE="1",
                PYTHONUTF8="1",
                DATAREPO_ROOT=str(run_root),
                BDATE=args.bdate,
                EDATE=args.edate,
            )
            print(f"Running offline replay {number}; log: {run_root / 'replay.log'}", flush=True)
            with (run_root / "replay.log").open("w", encoding="utf-8") as log:
                subprocess.run(
                    [
                        str(args.python),
                        "-u",
                        "-B",
                        "-m",
                        "tools.baseline.replay",
                        "--worker",
                        str(run_root),
                        "--checkout",
                        str(checkout),
                        "--baseline",
                        str(baseline),
                        "--original",
                        str(original),
                    ],
                    cwd=checkout,
                    env=env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=True,
                )
        print("Comparing replay outputs and the saved answer key...", flush=True)
        if len(runs) == 2:
            report["reruns"] = compare_staged(
                runs[0] / "staged", runs[1] / "staged", args.tolerance, exact=True
            )
        report["reference"] = [
            compare_staged(run / "staged", baseline / "staged_reference", args.tolerance)
            for run in runs
        ]
    finally:
        print("Fingerprinting protected trees after replay...", flush=True)
        after = {"original": snapshot(original), "baseline": snapshot(baseline)}
        save_json(output / "protected_after.json", after)
        report["protected_unchanged"] = {
            tree: before[tree] == after[tree] for tree in before
        }
        report["ok"] = (
            (len(runs) == 1 or report.get("reruns", {}).get("ok", False))
            and len(report.get("reference", [])) == getattr(args, "runs", 2)
            and all(item["ok"] for item in report.get("reference", []))
            and all(report["protected_unchanged"].values())
        )
        save_json(output / "report.json", report)
    print(f"{'PASS' if report['ok'] else 'FAIL'}: {output / 'report.json'}", flush=True)
    return report["ok"]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--original", type=Path)
    parser.add_argument("--checkout", type=Path, default=CHECKOUT)
    parser.add_argument("--python", type=Path, default=Path(sys.executable))
    parser.add_argument("--bdate", default="2005-01-01")
    parser.add_argument("--edate", default="2027-01-01")
    parser.add_argument("--tolerance", type=Decimal, default=Decimal("1e-9"))
    parser.add_argument("--preflight", action="store_true")
    parser.add_argument("--runs", type=int, choices=(1, 2), default=2)
    parser.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        if not all((args.baseline, args.original)):
            parser.error("Workers require --baseline and --original")
        worker(args.worker, args.checkout, args.baseline, args.original)
        return 0
    if not all((args.output, args.baseline, args.original)):
        parser.error("--output, --baseline, and --original are required")
    if not args.tolerance.is_finite() or args.tolerance < 0:
        parser.error("--tolerance must be finite and nonnegative")
    if date.fromisoformat(args.bdate) > date.fromisoformat(args.edate):
        parser.error("--bdate must not be later than --edate")
    return 0 if run_checks(args) else 1


if __name__ == "__main__":
    sys.exit(main())
