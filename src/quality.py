#!/usr/bin/env python3
"""
Chicago Traffic Crash Data Quality Pipeline
Course project - Module: Quality and Cleaning

Subcommands
  download   fetch the study window of Crashes / Vehicles / People from the City of Chicago portal
  assess     measure quality of the raw data (before)
  clean      apply config/cleaning-plan.json -> data/clean + data/quarantine + cleaning log
  verify     re-measure cleaned data (after) and check pipeline invariants
  badbatch   inject known errors into a copy of the data and confirm they are caught
  report     write output/quality-report.txt and figures
"""
import argparse
import hashlib
import io
import json
import os
import platform
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parent.parent))
RAW = ROOT / "data" / "raw"
CLEAN = ROOT / "data" / "clean"
QUAR = ROOT / "data" / "quarantine"
OUT = ROOT / "output"
CONFIG = ROOT / "config" / "cleaning-plan.json"

PORTAL = "https://data.cityofchicago.org/resource/{id}.csv"
TABLES = ["crashes", "vehicles", "people"]
DIMENSIONS = ["completeness", "validity", "consistency", "uniqueness", "integrity"]

# Data minimisation: only the columns needed for the quality rules are downloaded.
# Personal attributes in People (sex, city, zipcode, licence data, BAC, EMS run numbers) are NOT downloaded.
DATASETS = {
    "crashes": {
        "id": "85ca-t3if",
        "key": "crash_record_id",
        "columns": [
            "crash_record_id", "crash_date", "date_police_notified", "posted_speed_limit",
            "traffic_control_device", "weather_condition", "lighting_condition", "first_crash_type",
            "report_type", "crash_type", "damage", "prim_contributory_cause", "street_no",
            "street_direction", "street_name", "num_units", "most_severe_injury", "injuries_total",
            "injuries_fatal", "injuries_incapacitating", "injuries_non_incapacitating",
            "injuries_reported_not_evident", "crash_hour", "crash_day_of_week", "crash_month",
            "latitude", "longitude",
        ],
    },
    "vehicles": {
        "id": "68nd-jvt3",
        "key": "crash_unit_id",
        "columns": [
            "crash_unit_id", "crash_record_id", "crash_date", "unit_no", "unit_type",
            "vehicle_id", "vehicle_year", "vehicle_type", "maneuver", "occupant_cnt",
        ],
    },
    "people": {
        "id": "u6pd-qa9d",
        "key": "person_id",
        "columns": [
            "person_id", "person_type", "crash_record_id", "vehicle_id", "crash_date",
            "age", "injury_classification",
        ],
    },
}

# Rule catalogue: id -> (table, dimension, scored, action key in plan, description)
RULES = {
    # ---- crashes
    "CR_MISSING_ID": ("crashes", "completeness", True, "missing_identity", "crash_record_id is blank"),
    "CR_MISSING_DATE": ("crashes", "completeness", True, "missing_or_invalid_crash_date", "crash_date is blank"),
    "CR_MISSING_LOCATION": ("crashes", "completeness", True, None, "latitude or longitude is blank"),
    "CR_MISSING_SPEED": ("crashes", "completeness", True, None, "posted_speed_limit is blank"),
    "CR_MISSING_SEVERITY": ("crashes", "completeness", True, None, "most_severe_injury is blank"),
    "CR_DISGUISED_MISSING": ("crashes", "completeness", False, "disguised_missing", "category recorded as UNKNOWN / UNABLE TO DETERMINE"),
    "CR_BAD_DATE": ("crashes", "validity", True, "missing_or_invalid_crash_date", "crash_date is not a valid timestamp"),
    "CR_DATE_OUT_OF_WINDOW": ("crashes", "validity", True, "date_outside_study_window", "crash_date outside the study window"),
    "CR_BAD_COORDS": ("crashes", "validity", True, "invalid_coordinates", "coordinates non-numeric or outside Chicago bounding box"),
    "CR_BAD_SPEED": ("crashes", "validity", True, "invalid_speed_limit", "posted_speed_limit not a standard posted value"),
    "CR_BAD_NUM_UNITS": ("crashes", "validity", True, "invalid_num_units", "num_units non-numeric or < 1"),
    "CR_HOUR_MISMATCH": ("crashes", "consistency", True, "derived_time_mismatch", "crash_hour disagrees with crash_date"),
    "CR_DOW_MISMATCH": ("crashes", "consistency", True, "derived_time_mismatch", "crash_day_of_week disagrees with crash_date"),
    "CR_MONTH_MISMATCH": ("crashes", "consistency", True, "derived_time_mismatch", "crash_month disagrees with crash_date"),
    "CR_INJURY_SUM_MISMATCH": ("crashes", "consistency", True, "injury_sum_mismatch", "injuries_total != fatal+incap+non-incap+reported-not-evident"),
    "CR_SEVERITY_CONFLICT": ("crashes", "consistency", True, "severity_conflict", "most_severe_injury disagrees with injuries_fatal"),
    "CR_NOTIFIED_BEFORE_CRASH": ("crashes", "consistency", True, "notified_before_crash", "date_police_notified earlier than crash_date"),
    "CR_NONCANONICAL_TEXT": ("crashes", "consistency", True, "noncanonical_text", "category has extra whitespace or lowercase"),
    "CR_NONCANONICAL_NUMBER": ("crashes", "consistency", True, "noncanonical_number", "whole number written with decimals, e.g. '2.0'"),
    "CR_LATE_NOTIFICATION": ("crashes", "timeliness", False, "late_notification", "police notified more than N days after the crash"),
    "CR_NUM_UNITS_VS_VEHICLES": ("crashes", "consistency", True, "num_units_vs_vehicle_rows", "num_units != number of vehicle rows for the crash"),
    "CR_DUPLICATE_ID": ("crashes", "uniqueness", True, "duplicate_id", "crash_record_id appears more than once"),
    # ---- vehicles
    "VE_MISSING_ID": ("vehicles", "completeness", True, "missing_identity", "crash_unit_id is blank"),
    "VE_MISSING_PARENT": ("vehicles", "completeness", True, "missing_identity", "crash_record_id is blank"),
    "VE_MISSING_UNIT_TYPE": ("vehicles", "completeness", True, None, "unit_type is blank"),
    "VE_DISGUISED_MISSING": ("vehicles", "completeness", False, "disguised_missing", "category recorded as UNKNOWN / UNABLE TO DETERMINE"),
    "VE_BAD_VEHICLE_YEAR": ("vehicles", "validity", True, "invalid_vehicle_year", "vehicle_year non-numeric or implausible"),
    "VE_BAD_OCCUPANT_CNT": ("vehicles", "validity", True, "invalid_occupant_cnt", "occupant_cnt non-numeric, negative or implausible"),
    "VE_NONCANONICAL_TEXT": ("vehicles", "consistency", True, "noncanonical_text", "category has extra whitespace or lowercase"),
    "VE_NONCANONICAL_NUMBER": ("vehicles", "consistency", True, "noncanonical_number", "whole number written with decimals, e.g. '2.0'"),
    "VE_DUPLICATE_ID": ("vehicles", "uniqueness", True, "duplicate_id", "crash_unit_id appears more than once"),
    "VE_ORPHAN": ("vehicles", "integrity", True, "orphan_child_record", "crash_record_id not found in Crashes"),
    # ---- people
    "PE_MISSING_ID": ("people", "completeness", True, "missing_identity", "person_id is blank"),
    "PE_MISSING_PARENT": ("people", "completeness", True, "missing_identity", "crash_record_id is blank"),
    "PE_MISSING_TYPE": ("people", "completeness", True, None, "person_type is blank"),
    "PE_MISSING_AGE": ("people", "completeness", True, None, "age is blank"),
    "PE_AGE_ZERO": ("people", "completeness", False, "disguised_missing", "age recorded as 0 (infant or placeholder)"),
    "PE_DISGUISED_MISSING": ("people", "completeness", False, "disguised_missing", "category recorded as UNKNOWN / UNABLE TO DETERMINE"),
    "PE_BAD_AGE": ("people", "validity", True, "invalid_age", "age non-numeric or outside plausible range"),
    "PE_NONCANONICAL_TEXT": ("people", "consistency", True, "noncanonical_text", "category has extra whitespace or lowercase"),
    "PE_NONCANONICAL_NUMBER": ("people", "consistency", True, "noncanonical_number", "whole number written with decimals, e.g. '2.0'"),
    "PE_DRIVER_UNDERAGE": ("people", "consistency", True, "driver_underage", "DRIVER younger than driver_min_age"),
    "PE_DUPLICATE_ID": ("people", "uniqueness", True, "duplicate_id", "person_id appears more than once"),
    "PE_ORPHAN_CRASH": ("people", "integrity", True, "orphan_child_record", "crash_record_id not found in Crashes"),
    "PE_ORPHAN_VEHICLE": ("people", "integrity", True, "person_vehicle_link_missing", "driver/passenger vehicle_id not found in Vehicles"),
}


# ------------------------------------------------------------------ helpers
def load_plan():
    with open(CONFIG) as f:
        return json.load(f)


def window(plan):
    """Study window [start, end): only crashes in this period are studied."""
    w = plan["study_window"]
    return pd.Timestamp(w["start"]), pd.Timestamp(w["end"])


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def blank(s):
    return s.fillna("").astype(str).str.strip().eq("")


def num(s):
    return pd.to_numeric(s.fillna("").astype(str).str.strip(), errors="coerce")


def ts(s):
    return pd.to_datetime(s.fillna("").astype(str).str.strip(), errors="coerce", format="ISO8601")


def norm_id(s):
    """Compare numeric-looking IDs consistently ('123', '123.0' -> '123')."""
    s = s.fillna("").astype(str).str.strip()
    return s.str.replace(r"\.0+$", "", regex=True)


def read_table(folder, name):
    path = Path(folder) / f"{name}.csv"
    df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[])
    if "source_line" not in df.columns:
        # header is line 1, so data row i (0-based) is line i+2 of the raw file
        df.insert(0, "source_line", (np.arange(len(df)) + 2).astype(str))
    return df


def load_tables(folder):
    return {t: read_table(folder, t) for t in TABLES}


# ------------------------------------------------------------------ download
def download(args):
    plan = load_plan()
    start, end = window(plan)
    RAW.mkdir(parents=True, exist_ok=True)
    where = f"crash_date >= '{start:%Y-%m-%dT%H:%M:%S}' AND crash_date < '{end:%Y-%m-%dT%H:%M:%S}'"
    manifest = {"study_window": {"start": str(start.date()), "end_exclusive": str(end.date())}, "downloaded_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "source": "City of Chicago Data Portal (https://data.cityofchicago.org)", "tables": {}}
    # Small pages + long timeout + many retries + resumable parts: the portal is often slow or returns 503.
    page = int(os.environ.get("PAGE_SIZE", 10000))
    attempts = int(os.environ.get("ATTEMPTS", 10))
    parts_dir = RAW / "_parts"
    parts_dir.mkdir(parents=True, exist_ok=True)
    for name, spec in DATASETS.items():
        out = RAW / f"{name}.csv"
        done_flag = parts_dir / f"{name}.done"
        log(f"Downloading {name} ({spec['id']}) for {start.date()} to {end.date()} (exclusive) in pages of {page:,} ...")
        offset, t0 = 0, time.time()
        while not done_flag.exists():
            part = parts_dir / f"{name}_{offset:09d}.csv"
            if part.exists():  # resume: this page was already downloaded in an earlier run
                n = len(pd.read_csv(part, dtype=str, keep_default_na=False))
                log(f"  {name}: page at offset {offset:,} already on disk ({n:,} rows), skipping")
            else:
                params = {"$select": ",".join(spec["columns"]), "$where": where,
                          "$order": ":id", "$limit": page, "$offset": offset}
                url = PORTAL.format(id=spec["id"]) + "?" + urllib.parse.urlencode(params)
                text = None
                for attempt in range(1, attempts + 1):
                    try:
                        req = urllib.request.Request(url, headers={"User-Agent": "I535-course-project"})
                        with urllib.request.urlopen(req, timeout=300) as r:
                            text = r.read().decode("utf-8")
                        break
                    except Exception as e:  # retry with growing backoff (max 2 minutes)
                        wait = min(120, 10 * attempt)
                        log(f"  attempt {attempt}/{attempts} failed: {e}; waiting {wait}s")
                        time.sleep(wait)
                if text is None:
                    sys.exit(f"\nDownload stopped for {name} at offset {offset:,} (portal unavailable).\n"
                             f"Pages already saved are kept. Just run  bash scripts/download.sh  again later to resume.")
                chunk = pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False, na_values=[]) \
                    if text.strip() else pd.DataFrame(columns=spec["columns"])
                chunk = chunk.reindex(columns=spec["columns"])  # fixed column order
                tmp = part.with_suffix(".tmp")
                chunk.to_csv(tmp, index=False)
                tmp.rename(part)  # only complete pages ever get the final name
                n = len(chunk)
                log(f"  {name}: offset {offset:,} -> {n:,} rows ({time.time() - t0:,.0f}s elapsed)")
            if n < page:
                done_flag.touch()
            offset += page
        # assemble the pages into one raw file
        parts = sorted(parts_dir.glob(f"{name}_*.csv"))
        with open(out, "w", newline="", encoding="utf-8") as fh:
            for i, pth in enumerate(parts):
                with open(pth, encoding="utf-8") as ph:
                    header = ph.readline()
                    if i == 0:
                        fh.write(header)
                    fh.write(ph.read())
        rows = len(pd.read_csv(out, dtype=str, keep_default_na=False, usecols=[0]))
        log(f"  {name}: {rows:,} rows assembled from {len(parts)} pages")
        manifest["tables"][name] = {
            "dataset_id": spec["id"], "file": f"data/raw/{name}.csv", "rows": rows,
            "columns": spec["columns"], "sha256": sha256(out),
            "seconds": round(time.time() - t0, 1),
            "query": {"$where": where, "$select": "(columns listed)", "$order": ":id"},
        }
    with open(RAW / "manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)
    import shutil
    shutil.rmtree(parts_dir, ignore_errors=True)
    log("Download complete. Raw files are never modified after this point.")
    for n, m in manifest["tables"].items():
        log(f"  {n:9s} {m['rows']:>9,} rows  sha256={m['sha256'][:16]}...")


# ------------------------------------------------------------------ import (alternative to download)
def _to_iso(s):
    """Bulk portal exports use 'MM/DD/YYYY hh:mm:ss AM'; convert to the API's ISO form. Unparseable text is kept as-is."""
    s = s.fillna("").astype(str)
    parsed = pd.to_datetime(s.str.strip(), format="%m/%d/%Y %I:%M:%S %p", errors="coerce")
    return s.where(parsed.isna(), parsed.dt.strftime("%Y-%m-%dT%H:%M:%S.000"))


def import_files(args):
    """Build the raw zone from full CSV exports downloaded manually from the portal ('Export' -> CSV)."""
    plan = load_plan()
    start, end = window(plan)
    if (RAW / "manifest.json").exists():
        sys.exit("data/raw already contains data. Remove it first: chmod -R u+w data/raw && rm -rf data/raw")
    paths = {"crashes": args.crashes, "vehicles": args.vehicles, "people": args.people}
    for t, pth in paths.items():
        if not pth or not (ROOT / pth).exists():
            sys.exit(f"Missing --{t} file ({pth}). All three tables are needed for the integrity rules.\n"
                     f"Export it from https://data.cityofchicago.org/d/{DATASETS[t]['id']} or use scripts/download.sh instead.")
    RAW.mkdir(parents=True, exist_ok=True)
    manifest = {"study_window": {"start": str(start.date()), "end_exclusive": str(end.date())},
                "downloaded_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "source": "Full CSV exports from the City of Chicago Data Portal, imported locally", "tables": {}}
    for t, pth in paths.items():
        src = ROOT / pth
        spec = DATASETS[t]
        out = RAW / f"{t}.csv"
        log(f"Importing {t} from {pth} ({src.stat().st_size / 1e6:,.0f} MB), keeping {start.date()} to {end.date()} only ...")
        read = kept = 0
        first = True
        with open(out, "w", newline="", encoding="utf-8") as fh:
            for chunk in pd.read_csv(src, dtype=str, keep_default_na=False, na_values=[], chunksize=200_000):
                chunk.columns = [c.strip().lower() for c in chunk.columns]
                missing = [c for c in spec["columns"] if c not in chunk.columns]
                if missing:
                    sys.exit(f"{pth} lacks columns {missing}. Is this really the {t} table?")
                read += len(chunk)
                chunk = chunk[spec["columns"]].copy()
                for col in ("crash_date", "date_police_notified"):
                    if col in chunk.columns:
                        chunk[col] = _to_iso(chunk[col])
                d = pd.to_datetime(chunk["crash_date"].str.strip(), errors="coerce", format="ISO8601")
                chunk = chunk[(d >= start) & (d < end)]
                chunk.to_csv(fh, index=False, header=first)
                first = False
                kept += len(chunk)
                log(f"  {t}: read {read:,}  kept {kept:,}")
        manifest["tables"][t] = {
            "dataset_id": spec["id"], "file": f"data/raw/{t}.csv", "rows": kept, "columns": spec["columns"],
            "sha256": sha256(out), "source_file": pth, "source_file_rows": read,
            "source_file_bytes": src.stat().st_size, "source_file_sha256": sha256(src),
            "transformation": f"lowercased headers; kept listed columns; dates converted to ISO 8601; crash_date in [{start.date()}, {end.date()})",
        }
    with open(RAW / "manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)
    log("Import complete. The original export files are not modified.")
    for n, m in manifest["tables"].items():
        log(f"  {n:9s} {m['source_file_rows']:>10,} rows in export -> {m['rows']:>9,} rows in window")


# ------------------------------------------------------------------ rules
def evaluate(tables, plan):
    """Return one row per (record, rule) violation."""
    start, end = window(plan)
    year = (end - pd.Timedelta(days=1)).year
    bb = plan["chicago_bbox"]
    tokens = set(plan["disguised_missing_tokens"])
    issues = []

    def add(table, df, mask, rule, column):
        mask = mask.fillna(False).astype(bool)
        if not mask.any():
            return
        key = DATASETS[table]["key"]
        sub = df.loc[mask]
        vals = sub[column].astype(str) if column in sub.columns else ""
        issues.append(pd.DataFrame({
            "table": table, "source_line": sub["source_line"].values, "record_id": sub[key].values,
            "rule": rule, "dimension": RULES[rule][1], "scored": RULES[rule][2],
            "column": column, "value": vals.values if column in sub.columns else "",
        }))

    def text_rules(table, df, prefix):
        for c in plan["categorical_columns"][table]:
            if c in df.columns:
                s = df[c].astype(str)
                add(table, df, ~blank(s) & s.ne(s.str.strip().str.upper()), f"{prefix}_NONCANONICAL_TEXT", c)
        for c in plan["disguised_missing_columns"][table]:
            if c in df.columns:
                add(table, df, df[c].astype(str).str.strip().str.upper().isin(tokens), f"{prefix}_DISGUISED_MISSING", c)

    def number_rule(table, df, prefix):
        for col in plan["numeric_columns"][table]:
            if col in df.columns:
                add(table, df, df[col].astype(str).str.strip().str.match(r"^-?\d+\.0+$"), f"{prefix}_NONCANONICAL_NUMBER", col)

    def dup_rule(table, df, rule):
        key = DATASETS[table]["key"]
        k = df[key].astype(str).str.strip()
        add(table, df, ~blank(k) & k.duplicated(keep="first"), rule, key)

    # ---------------- crashes
    c = tables["crashes"]
    add("crashes", c, blank(c["crash_record_id"]), "CR_MISSING_ID", "crash_record_id")
    add("crashes", c, blank(c["crash_date"]), "CR_MISSING_DATE", "crash_date")
    add("crashes", c, blank(c["latitude"]) | blank(c["longitude"]), "CR_MISSING_LOCATION", "latitude")
    add("crashes", c, blank(c["posted_speed_limit"]), "CR_MISSING_SPEED", "posted_speed_limit")
    add("crashes", c, blank(c["most_severe_injury"]), "CR_MISSING_SEVERITY", "most_severe_injury")
    d = ts(c["crash_date"])
    add("crashes", c, ~blank(c["crash_date"]) & d.isna(), "CR_BAD_DATE", "crash_date")
    add("crashes", c, d.notna() & ((d < start) | (d >= end)),
        "CR_DATE_OUT_OF_WINDOW", "crash_date")
    lat, lon = num(c["latitude"]), num(c["longitude"])
    has_loc = ~blank(c["latitude"]) & ~blank(c["longitude"])
    bad_loc = has_loc & ~(lat.between(bb["lat_min"], bb["lat_max"]) & lon.between(bb["lon_min"], bb["lon_max"]))
    add("crashes", c, bad_loc, "CR_BAD_COORDS", "latitude")
    sp = num(c["posted_speed_limit"])
    add("crashes", c, ~blank(c["posted_speed_limit"]) & ~sp.isin(plan["allowed_speed_limits"]), "CR_BAD_SPEED", "posted_speed_limit")
    nu = num(c["num_units"])
    add("crashes", c, ~blank(c["num_units"]) & ~(nu >= 1), "CR_BAD_NUM_UNITS", "num_units")
    hr, dw, mo = num(c["crash_hour"]), num(c["crash_day_of_week"]), num(c["crash_month"])
    ok = d.notna()
    add("crashes", c, ok & (hr != d.dt.hour), "CR_HOUR_MISMATCH", "crash_hour")
    add("crashes", c, ok & (dw != ((d.dt.dayofweek + 1) % 7 + 1)), "CR_DOW_MISMATCH", "crash_day_of_week")
    add("crashes", c, ok & (mo != d.dt.month), "CR_MONTH_MISMATCH", "crash_month")
    parts = ["injuries_fatal", "injuries_incapacitating", "injuries_non_incapacitating", "injuries_reported_not_evident"]
    inj = pd.concat([num(c[p]) for p in parts], axis=1)
    tot = num(c["injuries_total"])
    complete_inj = inj.notna().all(axis=1) & tot.notna()
    add("crashes", c, complete_inj & (inj.sum(axis=1) != tot), "CR_INJURY_SUM_MISMATCH", "injuries_total")
    fat = num(c["injuries_fatal"])
    msi = c["most_severe_injury"].astype(str).str.strip().str.upper()
    add("crashes", c, fat.notna() & (((fat > 0) & msi.ne("FATAL")) | ((fat == 0) & msi.eq("FATAL"))),
        "CR_SEVERITY_CONFLICT", "most_severe_injury")
    npd = ts(c["date_police_notified"])
    add("crashes", c, d.notna() & npd.notna() & (npd < d), "CR_NOTIFIED_BEFORE_CRASH", "date_police_notified")
    late_h = (npd - d).dt.total_seconds() / 3600
    add("crashes", c, late_h > 24 * plan["late_notification_days"], "CR_LATE_NOTIFICATION", "date_police_notified")
    text_rules("crashes", c, "CR")
    number_rule("crashes", c, "CR")
    dup_rule("crashes", c, "CR_DUPLICATE_ID")

    # cross-table: num_units vs vehicle rows
    v = tables["vehicles"]
    vcount = v.groupby(v["crash_record_id"].astype(str).str.strip()).size()
    expected = c["crash_record_id"].astype(str).str.strip().map(vcount)
    add("crashes", c, nu.notna() & expected.notna() & (nu != expected), "CR_NUM_UNITS_VS_VEHICLES", "num_units")

    crash_ids = set(c.loc[~blank(c["crash_record_id"]), "crash_record_id"].astype(str).str.strip())

    # ---------------- vehicles
    add("vehicles", v, blank(v["crash_unit_id"]), "VE_MISSING_ID", "crash_unit_id")
    add("vehicles", v, blank(v["crash_record_id"]), "VE_MISSING_PARENT", "crash_record_id")
    add("vehicles", v, blank(v["unit_type"]), "VE_MISSING_UNIT_TYPE", "unit_type")
    vy = num(v["vehicle_year"])
    add("vehicles", v, ~blank(v["vehicle_year"]) & ~vy.between(plan["vehicle_year_min"], year + 1), "VE_BAD_VEHICLE_YEAR", "vehicle_year")
    oc = num(v["occupant_cnt"])
    add("vehicles", v, ~blank(v["occupant_cnt"]) & ~oc.between(0, plan["occupant_cnt_max"]), "VE_BAD_OCCUPANT_CNT", "occupant_cnt")
    text_rules("vehicles", v, "VE")
    number_rule("vehicles", v, "VE")
    dup_rule("vehicles", v, "VE_DUPLICATE_ID")
    vpar = v["crash_record_id"].astype(str).str.strip()
    add("vehicles", v, ~blank(vpar) & ~vpar.isin(crash_ids), "VE_ORPHAN", "crash_record_id")

    # ---------------- people
    p = tables["people"]
    add("people", p, blank(p["person_id"]), "PE_MISSING_ID", "person_id")
    add("people", p, blank(p["crash_record_id"]), "PE_MISSING_PARENT", "crash_record_id")
    add("people", p, blank(p["person_type"]), "PE_MISSING_TYPE", "person_type")
    age = num(p["age"])
    add("people", p, ~blank(p["age"]) & ~age.between(plan["age_min"], plan["age_max"]), "PE_BAD_AGE", "age")
    add("people", p, blank(p["age"]), "PE_MISSING_AGE", "age")
    add("people", p, age == 0, "PE_AGE_ZERO", "age")
    ptype_e = p["person_type"].astype(str).str.strip().str.upper()
    add("people", p, ptype_e.eq("DRIVER") & age.between(plan["age_min"], plan["age_max"]) & (age < plan["driver_min_age"]),
        "PE_DRIVER_UNDERAGE", "age")
    text_rules("people", p, "PE")
    number_rule("people", p, "PE")
    dup_rule("people", p, "PE_DUPLICATE_ID")
    ppar = p["crash_record_id"].astype(str).str.strip()
    add("people", p, ~blank(ppar) & ~ppar.isin(crash_ids), "PE_ORPHAN_CRASH", "crash_record_id")
    veh_ids = set(norm_id(v["vehicle_id"])) - {""}
    ptype = p["person_type"].astype(str).str.strip().str.upper()
    pv = norm_id(p["vehicle_id"])
    add("people", p, ptype.isin(["DRIVER", "PASSENGER"]) & pv.ne("") & ~pv.isin(veh_ids), "PE_ORPHAN_VEHICLE", "vehicle_id")

    cols = ["table", "source_line", "record_id", "rule", "dimension", "scored", "column", "value"]
    return pd.concat(issues, ignore_index=True) if issues else pd.DataFrame(columns=cols)


def score(tables, issues):
    """Per-table and overall percentage of rows with no scored issue in each dimension."""
    rows = []
    sc = issues[issues["scored"].astype(bool)] if len(issues) else issues
    for t in TABLES:
        n = len(tables[t])
        rec = {"table": t, "rows": n}
        for dim in DIMENSIONS:
            if t == "crashes" and dim == "integrity":
                rec[dim] = np.nan  # crashes are the parent table: no parent to check
                continue
            bad = sc[(sc["table"] == t) & (sc["dimension"] == dim)]["source_line"].nunique() if len(sc) else 0
            rec[dim] = 100.0 * (n - bad) / n if n else np.nan
            rec[f"{dim}_bad_rows"] = bad
        rows.append(rec)
    df = pd.DataFrame(rows)
    overall = {"table": "ALL", "rows": int(df["rows"].sum())}
    for dim in DIMENSIONS:
        tabs = [r for r in rows if not pd.isna(r[dim])]
        n = sum(r["rows"] for r in tabs)
        bad = sum(r.get(f"{dim}_bad_rows", 0) for r in tabs)
        overall[dim] = 100.0 * (n - bad) / n if n else np.nan
    return pd.concat([df, pd.DataFrame([overall])], ignore_index=True)


def fmt_scores(s):
    lines = [f"{'table':10s}{'rows':>10s}" + "".join(f"{d:>14s}" for d in DIMENSIONS)]
    for _, r in s.iterrows():
        lines.append(f"{r['table']:10s}{int(r['rows']):>10,}" +
                     "".join(f"{'n/a':>14s}" if pd.isna(r[d]) else f"{r[d]:>13.2f}%" for d in DIMENSIONS))
    return "\n".join(lines)


def rule_counts(issues):
    if not len(issues):
        return pd.DataFrame(columns=["rule", "table", "dimension", "scored", "rows", "description"])
    g = issues.groupby("rule")["source_line"].nunique().rename("rows").reset_index()
    g["table"] = g["rule"].map(lambda r: RULES[r][0])
    g["dimension"] = g["rule"].map(lambda r: RULES[r][1])
    g["scored"] = g["rule"].map(lambda r: RULES[r][2])
    g["description"] = g["rule"].map(lambda r: RULES[r][4])
    return g.sort_values(["table", "dimension", "rows"], ascending=[True, True, False])[
        ["rule", "table", "dimension", "scored", "rows", "description"]]


def assess_folder(folder, out_dir, label):
    plan = load_plan()
    tables = load_tables(folder)
    issues = evaluate(tables, plan)
    s = score(tables, issues)
    out_dir.mkdir(parents=True, exist_ok=True)
    issues.to_csv(out_dir / f"{label}-issues.csv", index=False)
    s.to_csv(out_dir / f"{label}-scores.csv", index=False)
    rc = rule_counts(issues)
    rc.to_csv(out_dir / f"{label}-rule-counts.csv", index=False)
    with open(out_dir / f"{label}-summary.txt", "w") as f:
        f.write(f"Quality assessment ({label})\n\n{fmt_scores(s)}\n\n")
        f.write("Rows affected per rule (scored=False rules are reported but not counted in the percentages)\n")
        f.write(rc.to_string(index=False) + "\n")
    return tables, issues, s


def assess(args):
    _, issues, s = assess_folder(RAW, OUT, "before")
    log("BEFORE cleaning")
    print(fmt_scores(s))
    print(f"\n{len(issues):,} rule violations written to output/before-issues.csv")


# ------------------------------------------------------------------ clean
def run_clean(src, clean_dir, quar_dir, log_path, plan):
    tables = load_tables(src)
    start, end = window(plan)
    year = (end - pd.Timedelta(days=1)).year
    bb = plan["chicago_bbox"]
    entries = []
    quarantine = {t: [] for t in TABLES}

    def note(table, df, mask, rule, column, new, action):
        mask = mask.fillna(False).astype(bool)
        if not mask.any():
            return
        key = DATASETS[table]["key"]
        sub = df.loc[mask]
        old = sub[column].astype(str).values if column in sub.columns else ""
        newv = new.loc[mask].astype(str).values if isinstance(new, pd.Series) else new
        entries.append(pd.DataFrame({"table": table, "source_line": sub["source_line"].values,
                                     "record_id": sub[key].values, "rule": rule, "column": column,
                                     "old_value": old, "new_value": newv, "action": action}))

    def send_to_quarantine(table, df, mask, reason):
        mask = mask.fillna(False).astype(bool)
        if not mask.any():
            return df
        q = df.loc[mask].copy()
        q["quarantine_reason"] = reason
        quarantine[table].append(q)
        note(table, df, mask, reason, DATASETS[table]["key"], "", "quarantine")
        return df.loc[~mask].copy()

    def add_flag(df, mask, flag):
        mask = mask.fillna(False).astype(bool)
        if "dq_flags" not in df.columns:
            df["dq_flags"] = ""
        df.loc[mask, "dq_flags"] = np.where(df.loc[mask, "dq_flags"].eq(""), flag, df.loc[mask, "dq_flags"] + ";" + flag)
        return df

    def normalize_text(table, df, prefix):
        for col in plan["categorical_columns"][table]:
            if col in df.columns:
                s = df[col].astype(str)
                new = s.str.strip().str.upper()
                m = ~blank(s) & s.ne(new)
                note(table, df, m, f"{prefix}_NONCANONICAL_TEXT", col, new, "trim_and_uppercase")
                df.loc[m, col] = new[m]
        return df

    def normalize_numbers(table, df, prefix):
        for col in plan["numeric_columns"][table]:
            if col in df.columns:
                s_ = df[col].astype(str)
                m = s_.str.strip().str.match(r"^-?\d+\.0+$")
                new = s_.str.strip().str.replace(r"\.0+$", "", regex=True)
                note(table, df, m, f"{prefix}_NONCANONICAL_NUMBER", col, new, "convert_to_integer_text")
                df.loc[m, col] = new[m]
        return df

    def dedupe(table, df, rule):
        key = DATASETS[table]["key"]
        df = df.copy()
        df["_k"] = df[key].astype(str).str.strip()
        df["_filled"] = (~df.drop(columns=["source_line", "_k"]).apply(blank)).sum(axis=1)
        df["_order"] = np.arange(len(df))
        # keep_most_complete: most non-blank fields wins; ties -> earliest row in the file
        df = df.sort_values(["_k", "_filled", "_order"], ascending=[True, False, True])
        losers = df["_k"].duplicated(keep="first") & df["_k"].ne("")
        df = df.sort_values("_order")
        losers = losers.loc[df.index]
        df = df.drop(columns=["_k", "_filled", "_order"])
        return send_to_quarantine(table, df, losers, rule)

    def set_missing(table, df, mask, rule, columns):
        for col in columns:
            note(table, df, mask, rule, col, "", "set_missing")
            df.loc[mask.fillna(False).astype(bool), col] = ""
        return df

    # ---------------- crashes
    c = tables["crashes"]
    c["dq_flags"] = ""
    c = normalize_text("crashes", c, "CR")
    c = normalize_numbers("crashes", c, "CR")
    c = send_to_quarantine("crashes", c, blank(c["crash_record_id"]), "CR_MISSING_ID")
    c = send_to_quarantine("crashes", c, blank(c["crash_date"]), "CR_MISSING_DATE")
    d = ts(c["crash_date"])
    c = send_to_quarantine("crashes", c, d.isna(), "CR_BAD_DATE")
    d = ts(c["crash_date"])
    c = send_to_quarantine("crashes", c, (d < start) | (d >= end), "CR_DATE_OUT_OF_WINDOW")
    c = dedupe("crashes", c, "CR_DUPLICATE_ID")

    lat, lon = num(c["latitude"]), num(c["longitude"])
    has_loc = ~blank(c["latitude"]) & ~blank(c["longitude"])
    bad = has_loc & ~(lat.between(bb["lat_min"], bb["lat_max"]) & lon.between(bb["lon_min"], bb["lon_max"]))
    c = set_missing("crashes", c, bad, "CR_BAD_COORDS", ["latitude", "longitude"])
    sp = num(c["posted_speed_limit"])
    c = set_missing("crashes", c, ~blank(c["posted_speed_limit"]) & ~sp.isin(plan["allowed_speed_limits"]), "CR_BAD_SPEED", ["posted_speed_limit"])
    nu = num(c["num_units"])
    c = set_missing("crashes", c, ~blank(c["num_units"]) & ~(nu >= 1), "CR_BAD_NUM_UNITS", ["num_units"])

    d = ts(c["crash_date"])
    for rule, col, truth in [("CR_HOUR_MISMATCH", "crash_hour", d.dt.hour),
                             ("CR_DOW_MISMATCH", "crash_day_of_week", (d.dt.dayofweek + 1) % 7 + 1),
                             ("CR_MONTH_MISMATCH", "crash_month", d.dt.month)]:
        truth_s = truth.astype("Int64").astype(str)
        m = num(c[col]) != truth
        note("crashes", c, m, rule, col, truth_s, "recompute_from_crash_date")
        c.loc[m, col] = truth_s[m]

    parts = ["injuries_fatal", "injuries_incapacitating", "injuries_non_incapacitating", "injuries_reported_not_evident"]
    inj = pd.concat([num(c[p]) for p in parts], axis=1)
    tot = num(c["injuries_total"])
    m = inj.notna().all(axis=1) & tot.notna() & (inj.sum(axis=1) != tot)
    note("crashes", c, m, "CR_INJURY_SUM_MISMATCH", "injuries_total", c["injuries_total"], "flag")
    c = add_flag(c, m, "INJURY_SUM_MISMATCH")
    fat = num(c["injuries_fatal"])
    msi = c["most_severe_injury"].astype(str).str.strip().str.upper()
    m = fat.notna() & (((fat > 0) & msi.ne("FATAL")) | ((fat == 0) & msi.eq("FATAL")))
    note("crashes", c, m, "CR_SEVERITY_CONFLICT", "most_severe_injury", c["most_severe_injury"], "flag")
    c = add_flag(c, m, "SEVERITY_CONFLICT")
    npd = ts(c["date_police_notified"])
    m = npd.notna() & (npd < ts(c["crash_date"]))
    note("crashes", c, m, "CR_NOTIFIED_BEFORE_CRASH", "date_police_notified", c["date_police_notified"], "flag")
    c = add_flag(c, m, "NOTIFIED_BEFORE_CRASH")

    raw_crash_ids = set(tables["crashes"]["crash_record_id"].astype(str).str.strip()) - {""}
    clean_ids = set(c["crash_record_id"].astype(str).str.strip())

    def handle_children(table, df, prefix):
        df["dq_flags"] = ""
        df = normalize_text(table, df, prefix)
        df = normalize_numbers(table, df, prefix)
        key = DATASETS[table]["key"]
        df = send_to_quarantine(table, df, blank(df[key]), f"{prefix}_MISSING_ID")
        df = send_to_quarantine(table, df, blank(df["crash_record_id"]), f"{prefix}_MISSING_PARENT")
        par = df["crash_record_id"].astype(str).str.strip()
        # parent was quarantined -> cascade; parent never existed -> orphan
        df = send_to_quarantine(table, df, par.isin(raw_crash_ids) & ~par.isin(clean_ids), "PARENT_QUARANTINED")
        par = df["crash_record_id"].astype(str).str.strip()
        orphan_rule = "VE_ORPHAN" if table == "vehicles" else "PE_ORPHAN_CRASH"
        df = send_to_quarantine(table, df, ~par.isin(clean_ids), orphan_rule)
        df = dedupe(table, df, f"{prefix}_DUPLICATE_ID")
        return df

    # ---------------- vehicles
    v = handle_children("vehicles", tables["vehicles"], "VE")
    vy = num(v["vehicle_year"])
    v = set_missing("vehicles", v, ~blank(v["vehicle_year"]) & ~vy.between(plan["vehicle_year_min"], year + 1), "VE_BAD_VEHICLE_YEAR", ["vehicle_year"])
    oc = num(v["occupant_cnt"])
    v = set_missing("vehicles", v, ~blank(v["occupant_cnt"]) & ~oc.between(0, plan["occupant_cnt_max"]), "VE_BAD_OCCUPANT_CNT", ["occupant_cnt"])

    # crash-level cross-table flag (after vehicles are final)
    vcount = v.groupby(v["crash_record_id"].astype(str).str.strip()).size()
    expected = c["crash_record_id"].astype(str).str.strip().map(vcount)
    nu = num(c["num_units"])
    m = nu.notna() & expected.notna() & (nu != expected)
    note("crashes", c, m, "CR_NUM_UNITS_VS_VEHICLES", "num_units", expected.astype("Int64").astype(str), "flag")
    c = add_flag(c, m, "NUM_UNITS_VS_VEHICLES")

    # ---------------- people
    p = handle_children("people", tables["people"], "PE")
    age = num(p["age"])
    p = set_missing("people", p, ~blank(p["age"]) & ~age.between(plan["age_min"], plan["age_max"]), "PE_BAD_AGE", ["age"])
    age = num(p["age"])
    m = p["person_type"].astype(str).str.strip().str.upper().eq("DRIVER") & (age < plan["driver_min_age"])
    note("people", p, m, "PE_DRIVER_UNDERAGE", "age", p["age"], "flag")
    p = add_flag(p, m, "DRIVER_UNDERAGE")
    veh_ids = set(norm_id(v["vehicle_id"])) - {""}
    ptype = p["person_type"].astype(str).str.strip().str.upper()
    pv = norm_id(p["vehicle_id"])
    m = ptype.isin(["DRIVER", "PASSENGER"]) & pv.ne("") & ~pv.isin(veh_ids)
    note("people", p, m, "PE_ORPHAN_VEHICLE", "vehicle_id", p["vehicle_id"], "flag")
    p = add_flag(p, m, "VEHICLE_LINK_MISSING")

    # ---------------- write
    clean_dir.mkdir(parents=True, exist_ok=True)
    quar_dir.mkdir(parents=True, exist_ok=True)
    result = {"crashes": c, "vehicles": v, "people": p}
    counts = {}
    for t in TABLES:
        result[t].to_csv(clean_dir / f"{t}.csv", index=False)
        q = pd.concat(quarantine[t], ignore_index=True) if quarantine[t] else \
            pd.DataFrame(columns=[x for x in tables[t].columns if x != "dq_flags"] + ["dq_flags", "quarantine_reason"])
        q.to_csv(quar_dir / f"{t}.csv", index=False)
        counts[t] = {"raw": len(tables[t]), "clean": len(result[t]), "quarantined": len(q),
                     "quarantine_reasons": q["quarantine_reason"].value_counts().to_dict() if len(q) else {},
                     "flagged_rows": int(result[t]["dq_flags"].ne("").sum())}
    log_df = pd.concat(entries, ignore_index=True) if entries else pd.DataFrame(
        columns=["table", "source_line", "record_id", "rule", "column", "old_value", "new_value", "action"])
    log_df.insert(0, "log_id", [f"L{i:07d}" for i in range(1, len(log_df) + 1)])
    log_df.to_csv(log_path, index=False)
    return counts, log_df


def clean(args):
    plan = load_plan()
    OUT.mkdir(parents=True, exist_ok=True)
    counts, log_df = run_clean(RAW, CLEAN, QUAR, OUT / "cleaning-log.csv", plan)
    with open(OUT / "clean-counts.json", "w") as f:
        json.dump(counts, f, indent=2)
    log("Cleaning complete")
    for t, cnt in counts.items():
        log(f"  {t:9s} raw={cnt['raw']:>9,}  clean={cnt['clean']:>9,}  quarantined={cnt['quarantined']:>7,}  flagged={cnt['flagged_rows']:>7,}")
    log(f"  cleaning-log entries: {len(log_df):,}")
    print("\nActions taken:")
    print(log_df.groupby(["table", "action"]).size().to_string())


# ------------------------------------------------------------------ verify
HARD_RULES = ["CR_MISSING_ID", "CR_MISSING_DATE", "CR_BAD_DATE", "CR_DATE_OUT_OF_WINDOW", "CR_BAD_COORDS",
              "CR_BAD_SPEED", "CR_BAD_NUM_UNITS", "CR_HOUR_MISMATCH", "CR_DOW_MISMATCH", "CR_MONTH_MISMATCH",
              "CR_NONCANONICAL_TEXT", "CR_NONCANONICAL_NUMBER", "CR_DUPLICATE_ID", "VE_MISSING_ID", "VE_MISSING_PARENT", "VE_BAD_VEHICLE_YEAR",
              "VE_BAD_OCCUPANT_CNT", "VE_NONCANONICAL_TEXT", "VE_NONCANONICAL_NUMBER", "VE_DUPLICATE_ID", "VE_ORPHAN", "PE_MISSING_ID",
              "PE_MISSING_PARENT", "PE_BAD_AGE", "PE_NONCANONICAL_TEXT", "PE_NONCANONICAL_NUMBER", "PE_DUPLICATE_ID", "PE_ORPHAN_CRASH"]


def verify(args):
    plan = load_plan()
    tables, issues, s = assess_folder(CLEAN, OUT, "after")
    counts = json.load(open(OUT / "clean-counts.json"))
    checks = []

    def check(name, ok, detail=""):
        checks.append((name, bool(ok), detail))

    for t in TABLES:
        c = counts[t]
        check(f"{t}: raw = clean + quarantined", c["raw"] == c["clean"] + c["quarantined"],
              f"{c['raw']:,} = {c['clean']:,} + {c['quarantined']:,}")
        q = pd.read_csv(QUAR / f"{t}.csv", dtype=str, keep_default_na=False)
        check(f"{t}: every quarantined row has a reason", (q["quarantine_reason"] != "").all() if len(q) else True)
    remaining = issues[issues["rule"].isin(HARD_RULES)] if len(issues) else issues
    check("no fix/quarantine-class rule violations remain in clean data", len(remaining) == 0,
          f"{len(remaining)} remaining" + ("" if not len(remaining) else f" ({remaining['rule'].unique().tolist()})"))
    cid = set(tables["crashes"]["crash_record_id"])
    for t in ["vehicles", "people"]:
        check(f"{t}: every row references a clean crash", tables[t]["crash_record_id"].isin(cid).all())
    lg = pd.read_csv(OUT / "cleaning-log.csv", dtype=str, keep_default_na=False)
    raw_lines = {t: set(read_table(RAW, t)["source_line"]) for t in TABLES}
    traceable = all(set(lg.loc[lg["table"] == t, "source_line"]) <= raw_lines[t] for t in TABLES)
    check("every cleaning-log entry points to an existing raw source line", traceable, f"{len(lg):,} entries")
    raw_ok = all(sha256(RAW / f"{t}.csv") == m["sha256"] for t, m in json.load(open(RAW / "manifest.json"))["tables"].items()) \
        if (RAW / "manifest.json").exists() else True
    check("raw files unchanged since download (SHA-256 matches manifest)", raw_ok)

    # idempotency: run the whole cleaning again into a temp area and compare hashes
    tmp = OUT / "_rerun"
    run_clean(RAW, tmp / "clean", tmp / "quarantine", tmp / "cleaning-log.csv", plan)
    same = all(sha256(CLEAN / f"{t}.csv") == sha256(tmp / "clean" / f"{t}.csv") for t in TABLES) and \
        sha256(OUT / "cleaning-log.csv") == sha256(tmp / "cleaning-log.csv")
    check("re-running the cleaning produces byte-identical outputs (deterministic)", same)
    import shutil
    shutil.rmtree(tmp, ignore_errors=True)

    with open(OUT / "verification.txt", "w") as f:
        for name, ok, detail in checks:
            f.write(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else "") + "\n")
    log("AFTER cleaning")
    print(fmt_scores(s))
    print()
    print(open(OUT / "verification.txt").read())
    if not all(ok for _, ok, _ in checks):
        sys.exit(1)


# ------------------------------------------------------------------ bad batch test
def badbatch(args):
    """Copy a slice of the raw data, inject known defects, and check the pipeline catches each one."""
    plan = load_plan()
    rng = np.random.default_rng(535)
    base = OUT / "badbatch"
    src = base / "input"
    src.mkdir(parents=True, exist_ok=True)
    raw = load_tables(RAW)
    c = raw["crashes"].drop(columns=["source_line"]).head(1000).copy().reset_index(drop=True)
    ids = set(c["crash_record_id"])
    v = raw["vehicles"].drop(columns=["source_line"])
    v = v[v["crash_record_id"].isin(ids)].copy().reset_index(drop=True)
    p = raw["people"].drop(columns=["source_line"])
    p = p[p["crash_record_id"].isin(ids)].copy().reset_index(drop=True)

    picks = rng.choice(len(c), size=140, replace=False).reshape(7, 20)
    injected = {}
    c.loc[picks[0], "crash_record_id"] = ""; injected["CR_MISSING_ID"] = 20
    c.loc[picks[1], "crash_date"] = "not-a-date"; injected["CR_BAD_DATE"] = 20
    c.loc[picks[2], ["latitude", "longitude"]] = ["0", "0"]; injected["CR_BAD_COORDS"] = 20
    c.loc[picks[3], "posted_speed_limit"] = "999"; injected["CR_BAD_SPEED"] = 20
    c.loc[picks[4], "weather_condition"] = "  clear "; injected["CR_NONCANONICAL_TEXT"] = 20
    good = c["crash_date"].ne("not-a-date") & c["crash_date"].ne("")
    hour_rows = [i for i in picks[5] if good[i]]
    c.loc[hour_rows, "crash_hour"] = ((num(c.loc[hour_rows, "crash_hour"]).fillna(0) + 5) % 24).astype(int).astype(str)
    injected["CR_HOUR_MISMATCH"] = len(hour_rows)
    dups = c.loc[[i for i in picks[6] if c.loc[i, "crash_record_id"] != ""]].copy()
    c = pd.concat([c, dups], ignore_index=True); injected["CR_DUPLICATE_ID"] = len(dups)
    orphans = v.head(15).copy()
    orphans["crash_record_id"] = [f"FAKE{i:04d}" for i in range(15)]
    orphans["crash_unit_id"] = [f"99999{i:04d}" for i in range(15)]
    v = pd.concat([v, orphans], ignore_index=True); injected["VE_ORPHAN"] = 15
    bad_age = rng.choice(len(p), size=min(15, len(p)), replace=False)
    p.loc[bad_age, "age"] = "-7"; injected["PE_BAD_AGE"] = len(bad_age)

    for name, df in {"crashes": c, "vehicles": v, "people": p}.items():
        df.to_csv(src / f"{name}.csv", index=False)
    tables = load_tables(src)
    issues = evaluate(tables, plan)
    detected = issues.groupby("rule")["source_line"].nunique()
    counts, lg = run_clean(src, base / "clean", base / "quarantine", base / "cleaning-log.csv", plan)
    after = evaluate(load_tables(base / "clean"), plan)
    after_n = after.groupby("rule")["source_line"].nunique() if len(after) else pd.Series(dtype=int)

    lines = ["Bad-batch test: known defects injected into a 1,000-crash slice of the raw data", "",
             f"{'rule':26s}{'injected':>10s}{'detected':>10s}{'left after clean':>18s}  result"]
    all_ok = True
    for rule, n in injected.items():
        det = int(detected.get(rule, 0))
        left = int(after_n.get(rule, 0))
        ok = det >= n and left == 0
        all_ok &= ok
        lines.append(f"{rule:26s}{n:>10d}{det:>10d}{left:>18d}  {'PASS' if ok else 'FAIL'}")
    lines += ["", "(detected can exceed injected when the real rows already had the same defect)", "",
              "Rows per table: " + "; ".join(f"{t} raw={x['raw']} clean={x['clean']} quarantined={x['quarantined']}"
                                             for t, x in counts.items()),
              "", f"OVERALL: {'PASS' if all_ok else 'FAIL'}"]
    text = "\n".join(lines)
    (base / "badbatch-summary.txt").write_text(text + "\n")
    print(text)
    if not all_ok:
        sys.exit(1)


# ------------------------------------------------------------------ report
def report(args):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    figs = OUT / "figures"
    figs.mkdir(parents=True, exist_ok=True)
    b = pd.read_csv(OUT / "before-scores.csv")
    a = pd.read_csv(OUT / "after-scores.csv")
    rc_b = pd.read_csv(OUT / "before-rule-counts.csv")
    rc_a = pd.read_csv(OUT / "after-rule-counts.csv")
    counts = json.load(open(OUT / "clean-counts.json"))
    manifest = json.load(open(RAW / "manifest.json")) if (RAW / "manifest.json").exists() else {}
    lg = pd.read_csv(OUT / "cleaning-log.csv", dtype=str, keep_default_na=False)

    # Figure: before/after per dimension (all tables combined)
    ob, oa = b[b["table"] == "ALL"].iloc[0], a[a["table"] == "ALL"].iloc[0]
    x = np.arange(len(DIMENSIONS)); w = 0.38
    fig, ax = plt.subplots(figsize=(8, 4.2))
    bb = ax.bar(x - w / 2, [ob[d] for d in DIMENSIONS], w, label="Before (raw)", color="#9aa5b1")
    ba = ax.bar(x + w / 2, [oa[d] for d in DIMENSIONS], w, label="After (clean)", color="#2f6f9f")
    for bars in (bb, ba):
        ax.bar_label(bars, fmt="%.1f", fontsize=8, padding=2)
    lo = min(min(ob[d] for d in DIMENSIONS), min(oa[d] for d in DIMENSIONS))
    ax.set_ylim(max(0, lo - 5), 101.5)
    ax.set_xticks(x, [d.capitalize() for d in DIMENSIONS])
    ax.set_ylabel("% of rows passing")
    ax.set_title("Quality dimensions before and after cleaning (all tables)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=2, frameon=False); ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout(); fig.savefig(figs / "fig_dimensions_before_after.png", dpi=200); plt.close(fig)

    # Figure: rows affected per rule (before)
    r = rc_b.sort_values("rows")
    fig, ax = plt.subplots(figsize=(8, max(3, 0.32 * len(r))))
    colors = ["#c0504d" if s else "#bfbfbf" for s in r["scored"]]
    ax.barh(r["rule"], r["rows"], color=colors)
    ax.set_xscale("log"); ax.set_xlabel("rows affected (log scale)")
    ax.set_title("Rule violations in the raw data (grey = reported only, not scored)")
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout(); fig.savefig(figs / "fig_rule_violations_before.png", dpi=200); plt.close(fig)

    # Figure: row outcomes per table
    fig, ax = plt.subplots(figsize=(7, 3.6))
    names = TABLES
    cl = [counts[t]["clean"] - counts[t]["flagged_rows"] for t in names]
    fl = [counts[t]["flagged_rows"] for t in names]
    qu = [counts[t]["quarantined"] for t in names]
    ax.barh(names, cl, color="#2f6f9f", label="clean")
    ax.barh(names, fl, left=cl, color="#e3a33b", label="clean + flagged")
    ax.barh(names, qu, left=np.array(cl) + np.array(fl), color="#c0504d", label="quarantined")
    ax.set_xlabel("rows"); ax.set_title("Outcome of every raw row")
    ax.legend(loc="lower right", fontsize=8); ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout(); fig.savefig(figs / "fig_row_outcomes.png", dpi=200); plt.close(fig)

    # Text report
    L = []
    L.append("CHICAGO TRAFFIC CRASH DATA QUALITY REPORT")
    L.append("=" * 72)
    L.append(f"Generated (UTC): {datetime.now(timezone.utc).isoformat(timespec='seconds')}")
    L.append(f"Python {platform.python_version()} | pandas {pd.__version__} | numpy {np.__version__}")
    if manifest:
        w = manifest.get("study_window") or {"start": f"{manifest.get('year')}-01-01", "end_exclusive": f"{int(manifest.get('year', 0)) + 1}-01-01"}
        L.append(f"Study window: {w.get('start')} to {w.get('end_exclusive')} (exclusive)   Downloaded (UTC): {manifest['downloaded_at_utc']}")
        for t, m in manifest["tables"].items():
            L.append(f"  {t:9s} dataset {m['dataset_id']}  rows={m['rows']:,}  sha256={m['sha256']}")
    L.append("")
    L.append("1. BEFORE CLEANING (% of rows passing each dimension)")
    L.append(fmt_scores(b))
    L.append("")
    L.append("2. AFTER CLEANING")
    L.append(fmt_scores(a))
    L.append("")
    L.append("3. ROW RECONCILIATION")
    for t, cnt in counts.items():
        L.append(f"  {t:9s} raw={cnt['raw']:>9,}  clean={cnt['clean']:>9,}  quarantined={cnt['quarantined']:>7,}  "
                 f"flagged-in-clean={cnt['flagged_rows']:>7,}")
        for reason, n in cnt["quarantine_reasons"].items():
            L.append(f"      quarantine reason {reason:28s} {n:>7,}")
    L.append("")
    L.append("4. RULE VIOLATIONS (rows affected) BEFORE -> AFTER")
    m = rc_b.merge(rc_a[["rule", "rows"]], on="rule", how="left", suffixes=("_before", "_after")).fillna({"rows_after": 0})
    for _, rr in m.iterrows():
        L.append(f"  {rr['rule']:26s} {rr['dimension']:13s} {int(rr['rows_before']):>8,} -> {int(rr['rows_after']):>8,}"
                 f"{'' if rr['scored'] else '   (reported only)'}")
    L.append("")
    L.append("5. CLEANING ACTIONS (cleaning-log.csv)")
    for (t, act), n in lg.groupby(["table", "action"]).size().items():
        L.append(f"  {t:9s} {act:28s} {n:>8,}")
    L.append("")
    L.append("6. VERIFICATION")
    L.append(open(OUT / "verification.txt").read().rstrip() if (OUT / "verification.txt").exists() else "  (run verify)")
    L.append("")
    L.append("7. BAD-BATCH TEST")
    bpath = OUT / "badbatch" / "badbatch-summary.txt"
    L.append(bpath.read_text().rstrip() if bpath.exists() else "  (run badbatch)")
    L.append("")
    L.append("8. EXAMPLE CLEANING-LOG ENTRIES (one per action)")
    for act, g in lg.groupby("action"):
        e = g.iloc[0]
        L.append(f"  {e['log_id']} {e['table']} line {e['source_line']} id={e['record_id']} rule={e['rule']} "
                 f"col={e['column']} '{e['old_value']}' -> '{e['new_value']}' [{act}]")
    text = "\n".join(L) + "\n"
    (OUT / "quality-report.txt").write_text(text)
    print(text)
    log(f"Figures written to {figs}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("download")
    im = sub.add_parser("import")
    im.add_argument("--crashes"); im.add_argument("--vehicles"); im.add_argument("--people")
    for name in ["assess", "clean", "verify", "badbatch", "report"]:
        sub.add_parser(name)
    args = ap.parse_args()
    {"download": download, "import": import_files, "assess": assess, "clean": clean, "verify": verify,
     "badbatch": badbatch, "report": report}[args.cmd](args)


if __name__ == "__main__":
    main()
