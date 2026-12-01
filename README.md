# Chicago Traffic Crash Data Quality Pipeline

**Course module:** Quality and Cleaning
**Platform:** Jetstream2 Ubuntu 24.04 VM (m3.small) with Docker
**Author:** Jyothi Swaroop Malladi

A reproducible, rule-based pipeline that assesses one year (2024) of City of Chicago traffic
crash records across five quality dimensions (completeness, validity, consistency,
uniqueness, referential integrity). It cleans or quarantines failing rows according to a
documented plan (`config/cleaning-plan.json`) and logs every change, so each cleaned value
can be traced back to its raw source line.

## Data

| Table | Portal dataset | Key | Link to parent |
|---|---|---|---|
| Crashes | `85ca-t3if` | `crash_record_id` | (parent) |
| Vehicles | `68nd-jvt3` | `crash_unit_id` | `crash_record_id` -> Crashes |
| People | `u6pd-qa9d` | `person_id` | `crash_record_id` -> Crashes, `vehicle_id` -> Vehicles |

* Source: City of Chicago Data Portal, https://data.cityofchicago.org (Chicago Police Department crash reports).
* Terms: public data published under the City of Chicago Data Portal Terms of Use. No separate open license is stated.
* Sampling: a study window set in `config/cleaning-plan.json` (calendar year 2024: `start` 2024-01-01, `end` 2025-01-01 exclusive), filtered on `crash_date`.
* Data minimisation: only the columns needed for the quality rules are downloaded (see `DATASETS` in
  `src/quality.py`). Personal attributes such as sex, home city/ZIP, licence data and BAC results are
  **not** downloaded.
* `data/raw/manifest.json` records the exact query, row counts, download time and SHA-256 of each raw file.

## Folder layout

```
config/cleaning-plan.json   the cleaning plan: thresholds, allowed values, action per rule
src/quality.py              all pipeline logic
scripts/*.sh                one script per step (each runs the pinned Docker image)
data/raw/                   raw zone: exact download, made read-only, never modified
data/clean/                 clean zone: rows that passed, plus source_line and dq_flags columns
data/quarantine/            rows removed, each with a quarantine_reason
output/                     assessments, cleaning log, verification, report, figures
```

## Setup (Jetstream2 web desktop terminal)

```bash
git clone https://github.com/SwaroopMJ07/chicago-crash-quality.git
cd chicago-crash-quality
df -h /                      # need about 3 GB free
bash scripts/start.sh        # builds the pinned Docker image, prints tool versions
```

## Run

```bash
bash scripts/download.sh     # the only networked step (study window from the config)
bash scripts/assess.sh       # BEFORE: output/before-summary.txt, before-issues.csv
bash scripts/clean.sh        # data/clean, data/quarantine, output/cleaning-log.csv
bash scripts/verify.sh       # AFTER + 12 invariant checks -> output/verification.txt
bash scripts/badbatch.sh     # injects known defects and confirms they are caught
bash scripts/report.sh       # output/quality-report.txt + output/figures/*.png
```

Or run everything with `bash scripts/run_all.sh`.

### Alternative to `download.sh`: import full exports you already have

If you exported the full CSVs from the portal yourself (Export -> CSV on each dataset page), put all
three in `landing/` and run `bash scripts/import.sh` instead of `download.sh`:

```
landing/Traffic_Crashes_-_Crashes.csv
landing/Traffic_Crashes_-_Vehicles.csv
landing/Traffic_Crashes_-_People.csv
```

The import reads the files in 200,000-row chunks (safe on an m3.small), converts the export's
`MM/DD/YYYY hh:mm:ss AM` dates to ISO 8601, keeps only the study window and the needed columns, and
records the original file's size, row count and SHA-256 in `data/raw/manifest.json`. The export
files themselves are never modified.

Every step except `download` runs with `--network none`, as your own user (not root), and
limited to 2 CPUs and 4 GB of memory.

## Validation

`verify.sh` must print 12 `[PASS]` lines, including:
* raw rows = clean rows + quarantined rows (no row silently lost);
* no quarantine-class or fix-class rule violations remain in the clean zone;
* every vehicle and person row references a crash that is in the clean zone;
* every cleaning-log entry points to an existing raw source line;
* the raw files still match the SHA-256 values in the manifest;
* re-running the cleaning gives byte-identical outputs.

`badbatch.sh` must end with `OVERALL: PASS`.

## Teardown

```bash
bash scripts/cleanup.sh          # removes clean/quarantine data, temp files, Docker image
bash scripts/cleanup.sh --all    # also removes raw data and outputs (copy the report first)
```

Then shelve or stop the instance in Exosphere.

## Changing the plan

Edit `config/cleaning-plan.json` (e.g. `study_window`, `allowed_speed_limits`, `age_max`), then rerun
`assess`, `clean`, `verify` and `report`. To change the window, delete `data/raw` (run
`chmod -R u+w data/raw` first) and rerun `download.sh`.
