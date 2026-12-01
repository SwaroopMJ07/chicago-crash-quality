# Data Contract and Cleaning Plan

Each rule belongs to one quality dimension. A dimension's percentage is the share of rows
in a table with **no** violation in that dimension. Rules marked *reported only* are measured
but not counted in the percentages.

| Rule | Table | Dimension | Check | Cleaning action |
|---|---|---|---|---|
| CR_MISSING_ID | crashes | completeness | `crash_record_id` blank | quarantine |
| CR_MISSING_DATE | crashes | completeness | `crash_date` blank | quarantine |
| CR_MISSING_LOCATION | crashes | completeness | latitude or longitude blank | keep (measured) |
| CR_MISSING_SPEED | crashes | completeness | `posted_speed_limit` blank | keep (measured) |
| CR_MISSING_SEVERITY | crashes | completeness | `most_severe_injury` blank | keep (measured) |
| CR_DISGUISED_MISSING | crashes | completeness | weather / lighting / cause / control device = UNKNOWN or UNABLE TO DETERMINE | reported only |
| CR_BAD_DATE | crashes | validity | `crash_date` not a valid timestamp | quarantine |
| CR_DATE_OUT_OF_WINDOW | crashes | validity | `crash_date` outside the study year | quarantine |
| CR_BAD_COORDS | crashes | validity | coordinates non-numeric or outside Chicago bounding box (41.60-42.05 N, 87.95-87.50 W) | set latitude/longitude missing |
| CR_BAD_SPEED | crashes | validity | speed limit not in {5, 10, ..., 70} | set missing |
| CR_BAD_NUM_UNITS | crashes | validity | `num_units` < 1 or non-numeric | set missing |
| CR_HOUR_MISMATCH / CR_DOW_MISMATCH / CR_MONTH_MISMATCH | crashes | consistency | derived field disagrees with `crash_date` (day of week: Sunday = 1) | recompute from `crash_date` |
| CR_INJURY_SUM_MISMATCH | crashes | consistency | `injuries_total` != fatal + incapacitating + non-incapacitating + reported-not-evident | flag |
| CR_SEVERITY_CONFLICT | crashes | consistency | `injuries_fatal` > 0 but most severe injury is not FATAL, or the reverse | flag |
| CR_NOTIFIED_BEFORE_CRASH | crashes | consistency | police notified before the crash happened | flag |
| CR_NONCANONICAL_TEXT | crashes | consistency | category has extra spaces or lowercase | trim and uppercase |
| CR_NONCANONICAL_NUMBER / VE_ / PE_ | all | consistency | whole number stored with decimals (`2.0` vs `2`) | convert to integer text |
| CR_LATE_NOTIFICATION | crashes | timeliness | police notified more than 30 days after the crash | reported only |
| CR_NUM_UNITS_VS_VEHICLES | crashes | consistency | `num_units` != number of vehicle rows for the crash | flag |
| CR_DUPLICATE_ID | crashes | uniqueness | `crash_record_id` repeated | keep most complete row, quarantine the rest |
| VE_MISSING_ID / VE_MISSING_PARENT | vehicles | completeness | unit id or crash id blank | quarantine |
| VE_MISSING_UNIT_TYPE | vehicles | completeness | `unit_type` blank | keep (measured) |
| VE_DISGUISED_MISSING | vehicles | completeness | vehicle type / maneuver = UNKNOWN/NA | reported only |
| VE_BAD_VEHICLE_YEAR | vehicles | validity | outside 1900 to study year + 1 | set missing |
| VE_BAD_OCCUPANT_CNT | vehicles | validity | negative, non-numeric or > 60 | set missing |
| VE_NONCANONICAL_TEXT | vehicles | consistency | extra spaces or lowercase | trim and uppercase |
| VE_DUPLICATE_ID | vehicles | uniqueness | `crash_unit_id` repeated | keep most complete |
| VE_ORPHAN | vehicles | integrity | crash id not in Crashes | quarantine |
| PE_MISSING_ID / PE_MISSING_PARENT | people | completeness | person id or crash id blank | quarantine |
| PE_MISSING_TYPE | people | completeness | `person_type` blank | keep (measured) |
| PE_MISSING_AGE | people | completeness | `age` blank | keep (measured) |
| PE_AGE_ZERO | people | completeness | age = 0 (real infant or placeholder: cannot tell) | reported only |
| PE_DRIVER_UNDERAGE | people | consistency | person_type DRIVER with age < 15 | flag |
| PE_DISGUISED_MISSING | people | completeness | injury classification unknown | reported only |
| PE_BAD_AGE | people | validity | age < 0, > 110 or non-numeric | set missing |
| PE_NONCANONICAL_TEXT | people | consistency | extra spaces or lowercase | trim and uppercase |
| PE_DUPLICATE_ID | people | uniqueness | `person_id` repeated | keep most complete |
| PE_ORPHAN_CRASH | people | integrity | crash id not in Crashes | quarantine |
| PE_ORPHAN_VEHICLE | people | integrity | driver/passenger `vehicle_id` not in Vehicles | flag |
| PARENT_QUARANTINED | vehicles, people | integrity | parent crash was quarantined | quarantine (cascade) |

## Rule refinement after profiling

The first assessment on the real data fired only 6 rules. Profiling (`output/profile.txt`) showed that the
vehicles table writes unknowns as `UNKNOWN/NA`, that age is blank for about 28% of people, that 1,464 ages are 0
and 1,134 drivers are under 16, that `num_units` mixes `2` and `2.0`, and that some reports were filed months late.
The rules above marked with these findings were added or changed in response.

## Principles

1. **The raw zone is never edited.** Files are made read-only and checked against SHA-256 values.
2. **No row disappears silently.** Every raw row ends up in either clean or quarantine.
3. **`crash_date` is the source of truth for time.** Derived fields (hour, day, month) are recomputed from it.
4. **When the correct value cannot be known, flag it rather than guess.** Injury totals, severity and notification-time conflicts are flagged, not overwritten.
5. **Invalid becomes missing, not invented.** No imputation is done, so validity improves while completeness can drop. That trade-off is intended and measured.
6. **"UNKNOWN" is information, not an error.** Disguised missing values are reported separately. NOT APPLICABLE is not treated as missing.
