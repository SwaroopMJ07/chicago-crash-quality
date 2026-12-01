#!/usr/bin/env bash
# Alternative to download.sh: build data/raw from full CSV exports you downloaded yourself.
# Put the three export files in  ~/chicago-crash-quality/landing/  then run:  bash scripts/import.sh
# (names as exported: Traffic_Crashes_-_Crashes.csv, ..._-_Vehicles.csv, ..._-_People.csv)
source "$(dirname "$0")/_common.sh"
# Portal exports are all named Traffic_Crashes_-_<Table>..., so match the part after "_-_".
V=$(ls landing/*Vehicles*.csv 2>/dev/null | head -1)
P=$(ls landing/*People*.csv 2>/dev/null | head -1)
C=$(ls landing/*.csv 2>/dev/null | grep -i 'crashes' | grep -iv -e vehicles -e people | head -1)
echo "crashes : ${C:-MISSING}"; echo "vehicles: ${V:-MISSING}"; echo "people  : ${P:-MISSING}"
run none import --crashes "$C" --vehicles "$V" --people "$P"
chmod a-w data/raw/*.csv
ls -lh data/raw
