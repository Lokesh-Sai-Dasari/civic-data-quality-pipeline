#!/usr/bin/env bash
# Scheduled incremental run. Example crontab entry (daily at 06:15):
#   15 6 * * * /path/to/civic-data-quality-pipeline/scripts/run_pipeline.sh >> /var/log/civic.log 2>&1
# Exits non-zero if the run fails or if any error-severity rule quarantines
# more than MAX_QUARANTINE_SHARE of the batch, so cron/CI can alert on it.
set -euo pipefail

cd "$(dirname "$0")/.."
MAX_QUARANTINE_SHARE="${MAX_QUARANTINE_SHARE:-0.05}"
LOCK_FILE="${LOCK_FILE:-/tmp/civic-pipeline.lock}"
LOG_DIR="${LOG_DIR:-data/logs}"
mkdir -p "$LOG_DIR"

# Pick the venv interpreter on Linux/macOS or Windows (Git Bash); fall back to python3.
if [[ -x .venv/bin/python ]]; then PY=.venv/bin/python
elif [[ -x .venv/Scripts/python.exe ]]; then PY=.venv/Scripts/python.exe
else PY=python3; fi

# Prevent overlapping runs (flock is not available on every platform).
if command -v flock >/dev/null 2>&1; then
  exec 9>"$LOCK_FILE"
  flock -n 9 || { echo "another run is in progress; exiting"; exit 0; }
fi

stamp="$(date -u +%Y%m%dT%H%M%SZ)"
out="$LOG_DIR/run_$stamp.json"
echo "[$stamp] starting incremental run"
"$PY" -m pipeline -v run "$@" > "$out"

"$PY" - "$out" "$MAX_QUARANTINE_SHARE" <<'PY'
import json, sys
summary = json.load(open(sys.argv[1]))
limit = float(sys.argv[2])
share = summary["quarantined"] / summary["extracted"] if summary["extracted"] else 0.0
print(f"extracted={summary['extracted']} new={summary['inserted_new']} "
      f"quarantined={summary['quarantined']} ({share:.2%}) in {summary['total_seconds']}s")
sys.exit(1 if share > limit else 0)
PY
