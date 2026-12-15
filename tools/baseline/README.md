# Offline baseline checker

Run from the repository root. No extraction services are called. The worker
blocks Python network/process operations and filesystem writes outside its run
folder, including writes to its copied raw inputs. The data `soar` and
`soar_baseline` trees are only read, never destinations.

Use Python 3.13 and the same dependencies used to freeze the reference, including
GeoPandas for the monitor transform (`pip install -e ".[baseline]"` for the
development venv). For a dependencies-only venv, install the runtime dependencies
and the `baseline` extra's dependencies from `pyproject.toml` without installing SOAR.
`--python` selects that interpreter; the worker uses `PYTHONPATH` to import
`src/soar` and its packaged pipelines from `--checkout` (default: this repository).

First confirm the output boundary without writing anything:

```powershell
$arguments = @(
    '--baseline', 'C:\Users\abiberi\Oregon\DEQ - Air Data Team - DataRepo\soar_baseline',
    '--original', 'C:\Users\abiberi\Oregon\DEQ - Air Data Team - DataRepo\soar',
    '--output', 'C:\Users\abiberi\Oregon\DEQ - Air Data Team - DataRepo\soar_replay'
)
.\.venv\Scripts\python.exe -B -m tools.baseline.replay @arguments --preflight
.\.venv\Scripts\python.exe -B -m tools.baseline.replay @arguments
```

The output must not already exist and must not overlap either protected tree or
the code checkout, including resolved directory aliases. An unsafe destination
stops before any output is created. For a later invocation, choose another new
output folder. Nothing is deleted or overwritten.

By default the checker performs two replays. Use `--runs 1` for one replay
against the reference.

Each fresh run copies frozen raw inputs, regenerates monitors, AQS TRV, AQS AQI
daily, and Envista sample/daily transforms, then runs the nine stages in
`soar run staging_all` from its output folder (outside the checkout). Dates default to the frozen run's `2005-01-01` through
`2027-01-01`; use `--bdate` and `--edate` for other references.

For two runs, `report.json` passes only when both reruns are byte-identical, both match
`staged_reference`, and SHA-256/size/modification-time inventories of both
protected trees are unchanged. With `--runs 1`, the replay must match the
reference and the protected-tree inventories must be unchanged. Comparisons require the same scoped CSV filenames,
column order, row order, row counts, identifiers, and values. Numeric differences
may be within `--tolerance` (absolute, default `1e-9`); identifiers and dates remain
exact. Only the nine staging tables are compared; other saved tables are ignored.
Exit code is 1 on failed checks; runtime exceptions are surfaced, not suppressed.
Logs, copied raw inputs, transforms, staging output, and manifests remain under
`run_1`, `run_2`, and the new output root.
