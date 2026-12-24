# SOAR AQS Data Pipeline

This repository contains the SOAR (State of Oregon Air Resources) data pipeline for EPA AQS air quality data. This guide will help first-time users download and run the code.

## First Time Setup

### 1. Download the Code

If you're new to GitHub, here's how to get the code:

1. Click the green "Code" button at the top of the GitHub page
2. Copy the HTTPS URL (looks like `https://github.com/OR-Dept-Environmental-Quality/soar.git`)
3. Open PowerShell on your Windows computer
4. Navigate to where you want to store the code:
```powershell
# Example: create and navigate to a code folder in your Documents
cd ~\Documents
mkdir code
cd code

# Clone (download) the repository
git clone https://github.com/OR-Dept-Environmental-Quality/soar.git
cd soar
```

### 2. Install Python

1. Download Python 3.9 or newer (3.10/3.11 recommended) from [python.org](https://www.python.org/downloads/)
2. During installation:
   - ✅ Check "Add Python to PATH"
   - ✅ Check "Install pip"
3. Verify installation in PowerShell:
```powershell
python --version
pip --version
```

### 3. Set Up Python Environment

```powershell
# Create a virtual environment (keeps dependencies isolated)
python -m venv .venv

# Activate it (you'll need to do this each time you open a new terminal)
.\.venv\Scripts\Activate.ps1

# Install the project and development dependencies
python -m pip install -e ".[dev]"
```

### 4. Configure settings and secrets

Copy the settings template and edit it for your machine:
```powershell
Copy-Item soar.example.toml soar.toml
Copy-Item .env.template .env
```

`soar.toml` is read from the current directory and is not committed. Configure
existing `input_root` and `output_root` folders, the dates, and (if applicable)
`shared_root`. The default output is `%USERPROFILE%\soar_output`, and input
defaults to output. Create the folders before running a pipeline.

Precedence is command-line flags, environment, `soar.toml`, then `.env`
for `DATAREPO_ROOT`, followed by defaults.
Environment names are `SOAR_INPUT_ROOT`, `SOAR_OUTPUT_ROOT`, `SOAR_SHARED_ROOT`,
`SOAR_BDATE`, `SOAR_EDATE`, and `SOAR_PUBLISH`. `DATAREPO_ROOT` remains an
alias for **output**; input defaults to output unless separately configured.
For example:

```powershell
soar run staging_all --input-root C:\data\input --output-root C:\data\output --bdate 2021-01-01 --edate 2021-12-31
```

Set `shared_root` to the actual shared data folder; there is no default and the
guard cannot protect an unconfigured shared location. Writes into that root
are refused unless publishing is enabled with `--publish`, `SOAR_PUBLISH=1`,
or `publish = true` in `soar.toml`. Real access control is enforced by shared
folder permissions. Use `--no-publish` to override a publishing environment or
TOML setting. Extraction requires identical input and output roots.

Keep `AQS_EMAIL`, `AQS_KEY` and, if used, `ENV_USER`, `ENV_KEY`, and
`CENSUS_API_KEY` private in `.env` or environment variables. `.env` also
supports `DATAREPO_ROOT` and `STATE_CODE`; explicit environment variables
override them. Set `ENV_URL`, dates, and method and tuning settings in the
environment or, for dates, `soar.toml`. Other `.env` settings are ignored.
Never commit private `.env` files, credentials, or email addresses; ignore rules
do not prevent force-adding files or placing secrets elsewhere.

### 5. First-Time Test

Run these commands to verify your setup:

```powershell
# Make sure you're in the project directory with .venv activated
cd path\to\soar
.\.venv\Scripts\Activate.ps1

# Test that dependencies are installed
python -c "import requests, pandas, pyarrow; print('Dependencies OK')"

# Verify AQS credentials (if you have them)
python -c "from soar import config; config.set_aqs_credentials(); print('AQS credentials OK')"

# Run the test suite
python -m pytest -v
```

## Running the Pipeline

Once everything is set up, you can run the pipeline components:

```powershell
# List every available pipeline
soar list

# Fetch monitor metadata
soar run metadata

# Get monitor data
soar run monitors

# Get AQS service data
soar run aqs_service

# Transform and stage existing data without extraction
soar run aqs_service --services transform
soar run aqi_daily_transform
soar run env_transform --service sample daily
soar run staging_all
soar run reference  # Build legislative geography; see docs/reference_data.md
```

The installed `soar` command works from any folder; `python -m soar` is equivalent.
Code is under `src/soar/`, and imports use `soar.*`. Operational resources are
resolved by `soar.paths`, not the current working directory. Editable installs use
the checkout's `ops/` and `metadata/`; wheels install resources under
`share/soar/` in the Python environment.

Existing `soar-run-*` aliases are retained. Each original script in `pipelines/`
is a three-line shim, so commands such as
`python -m pipelines.aqs.run_staging_all` and direct script execution still work
when SOAR is installed.

### AQS Service Extraction: Selecting `group_store`

The AQS service runner reads the list of parameters to extract from `ops/dimPollutant.csv`.
Each row includes a `group_store` value that controls output file grouping (for example: `pm25`, `ozone`, `pm10`, `co`, `so2`, `no2`, `toxics`).

By default, `run_aqs_service` runs **sample + annual** extraction for all parameters, and runs **daily** extraction for all **non-toxics** parameters.

You can run only a subset of parameters by filtering on `group_store`:

```powershell
# Run just one group_store
soar run aqs_service --group-store pm25

# Run multiple group_stores (comma-separated)
soar run aqs_service --group-store pm25,ozone
```

If you are running via the installed entry point (`soar-run-aqs-service`), set the filter via environment variable:

```powershell
# Equivalent to --group-store pm25,ozone
$env:AQS_GROUP_STORE = "pm25,ozone"
soar-run-aqs-service
```

Output files are written under your `DATAREPO_ROOT` in the raw AQS folders and are split by `group_store`, for example:
- `raw/aqs/sample/aqs_sample_pm25_YYYY.csv`
- `raw/aqs/annual/aqs_annual_pm25_YYYY.csv`
- `raw/aqs/daily/aqs_daily_pm25_YYYY.csv`

Note: daily outputs are not written for `toxics`.

Sample extraction automatically breaks each year into smaller API requests to avoid
over-sized responses. You can tune the chunk size with the optional
`SAMPLE_MONTHS_PER_REQUEST` environment variable (default `1`, meaning monthly
requests). Larger values reduce API calls but risk AQS dropping rows if the
response becomes too large.

#### Running only certain services

Sometimes you may want to re-run just one portion of the pipeline (for example,
sample backfills). Use the `--services` flag to pick a subset from
`sample`, `annual`, `daily`, `transform`:

```powershell
soar run aqs_service --services sample
soar run aqs_service --services sample,daily --group-store pm25
```

When invoking the installed command (`soar-run-aqs-service`), configure
`AQS_SERVICES` similarly:

```powershell
$env:AQS_SERVICES = "sample"
soar-run-aqs-service
```

Or use the installed command-line tools (if you ran `pip install -e .`):
```powershell
soar-run-metadata
soar-run-monitors
soar-run-aqs-service
```

## Common Issues & Solutions

For offline replay and frozen-output validation without changing either data
repository, see the [baseline checker](tools/baseline/README.md).

1. **"python not found"**
   - Check if Python is in your PATH
   - Try running `py` instead of `python`
   - Try reopening PowerShell

2. **Import errors after installation**
   - Make sure your virtual environment is activated (you should see `(.venv)` in your prompt)
   - Try reinstalling dependencies: `python -m pip install -r .\ops\requirements.txt`

3. **Environment variable errors**
   - Check that your `.env` file exists in the project root
   - Verify no quotes around values in `.env`
   - Make sure `python-dotenv` is installed

4. **AQS API errors**
   - Verify your AQS_EMAIL and AQS_KEY are correct
   - Check your internet connection
   - The API might have rate limits or be temporarily down

5. **Data folder errors**
   - Create the folder specified in DATAREPO_ROOT
   - Make sure you have write permissions to that location

## Next Steps

1. Read the pipeline module docstrings for detailed parameter info:
```powershell
python -c "import pipelines.aqs.run_monitors; help(pipelines.aqs.run_monitors)"
```

2. Explore the data structure under your DATAREPO_ROOT:
   - `raw/aqs/` - Raw data from AQS API
   - `transform/aqs/` - Processed data
   - `staged/aqs/` - Analytics-ready data

3. Check the AQS parameters file:
   - Open `ops/dimPollutant.csv` to see available parameters and their `group_store`

## Getting Help

- For code issues: Open a GitHub issue with error details
- For AQS API questions: Contact EPA AQS support
- For project questions: Email the Oregon DEQ Air Data Team at airdata@deq.state.or.us

## Contributing Back

If you make improvements:

1. Create a new branch for your changes:
```powershell
git checkout -b feature/my-improvement
```

2. Make and test your changes

3. Commit and push:
```powershell
git add .
git commit -m "Description of your changes"
git push -u origin feature/my-improvement
```

4. Open a Pull Request on GitHub