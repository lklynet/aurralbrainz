#!/bin/sh
set -eu
DATA_DIR=${DATA_DIR:-/srv/aurral-data}
LAB=${LAB:-/srv/similarity-lab}
REPO=${REPO:-/opt/aurral-data}
PY=${PY:-/opt/aurral-data-venv/bin/python}
export DATA_DIR WORK=${WORK:-/var/lib/aurral-data} DUCKDB_MEMORY=${DUCKDB_MEMORY:-7GB} DUCKDB_THREADS=${DUCKDB_THREADS:-4}
cd "$DATA_DIR"
mkdir -p "$WORK" state exports
watermark=$("$PY" "$REPO/aurral_data/export.py" watermark)
"$PY" "$REPO/aurral_data/export.py" artist all > exports/full-artists.jsonl
"$PY" "$REPO/aurral_data/export.py" album all > exports/full-albums.jsonl
"$PY" "$REPO/aurral_data/export.py" label all > exports/full-labels.jsonl
"$PY" "$REPO/aurral_data/build.py" enrich exports/full-artists.jsonl exports/full-albums.jsonl
"$PY" "$REPO/aurral_data/build.py" ingest exports/full-artists.jsonl exports/full-albums.jsonl exports/full-labels.jsonl
"$PY" "$REPO/aurral_data/build.py" stats "$LAB"
echo "$watermark" > state/watermark
date -u +%Y-%m > state/stats-month
month_num=$(date -u +%m | sed 's/^0//')
echo "$(date -u +%Y)-Q$(( (month_num - 1) / 3 + 1 ))" > state/similar-quarter
echo seeded
