#!/usr/bin/env bash
set -euo pipefail

# Reproducible end-to-end 4-phase drift benchmark runner (SQLite + Turso + adaptive-db)
# Usage:
#   bash bench/run_all.sh --scale full --repeat 5 --engines sqlite,turso,adaptive --out bench/results
#   bash bench/run_all.sh --scale smoke --repeat 5 --engines sqlite,turso,adaptive --out /tmp/adb-smoke --phase-secs 3

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

SCALE="smoke"
REPEAT="5"
SEED="1"
ENGINES="sqlite,turso,adaptive"
OUT_DIR="${REPO_ROOT}/bench/results"
DATA_DIR=""
PHASE_SECS=""
PYTHON_BIN="${PYTHON_BIN:-python3}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --scale) SCALE="$2"; shift 2 ;;
    --repeat) REPEAT="$2"; shift 2 ;;
    --seed) SEED="$2"; shift 2 ;;
    --engines) ENGINES="$2"; shift 2 ;;
    --out) OUT_DIR="$2"; shift 2 ;;
    --data) DATA_DIR="$2"; shift 2 ;;
    --phase-secs) PHASE_SECS="$2"; shift 2 ;;
    --python) PYTHON_BIN="$2"; shift 2 ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

mkdir -p "${OUT_DIR}"
if [[ -z "${DATA_DIR}" ]]; then
  DATA_DIR="${OUT_DIR}/data"
fi

PHASE_ARGS=()
if [[ -n "${PHASE_SECS}" ]]; then
  PHASE_ARGS=(--phase-secs "${PHASE_SECS}")
fi

echo "==> [1/4] Generating deterministic dataset (scale=${SCALE}, seed=${SEED}) -> ${DATA_DIR}"
if [[ ! -f "${DATA_DIR}/meta.json" ]]; then
  "${PYTHON_BIN}" "${SCRIPT_DIR}/gen_data.py" --scale "${SCALE}" --seed "${SEED}" --out "${DATA_DIR}"
else
  echo "    Reusing existing dataset at ${DATA_DIR}/meta.json"
fi

export PYTHONPATH="${SCRIPT_DIR}:${PYTHONPATH:-}"

if [[ ",${ENGINES}," == *",sqlite,"* ]]; then
  echo "==> [2/4] Running SQLite baselines (default-dba, full-index, pk-only) x ${REPEAT}"
  for profile in default-dba full-index pk-only; do
    "${PYTHON_BIN}" "${SCRIPT_DIR}/sqlite_baseline.py" \
      --scale "${SCALE}" --profile "${profile}" --repeat "${REPEAT}" --seed "${SEED}" \
      --data "${DATA_DIR}" --out "${OUT_DIR}" "${PHASE_ARGS[@]}"
  done
fi

if [[ ",${ENGINES}," == *",turso,"* ]]; then
  echo "==> [3/4] Running Turso baselines (WAL x3 + MVCC default-dba) x ${REPEAT}"
  for profile in default-dba full-index pk-only; do
    "${PYTHON_BIN}" "${SCRIPT_DIR}/turso_baseline.py" \
      --scale "${SCALE}" --profile "${profile}" --journal wal --repeat "${REPEAT}" --seed "${SEED}" \
      --data "${DATA_DIR}" --out "${OUT_DIR}" "${PHASE_ARGS[@]}"
  done
  "${PYTHON_BIN}" "${SCRIPT_DIR}/turso_baseline.py" \
    --scale "${SCALE}" --profile default-dba --journal mvcc --repeat "${REPEAT}" --seed "${SEED}" \
    --data "${DATA_DIR}" --out "${OUT_DIR}" "${PHASE_ARGS[@]}"
fi

if [[ ",${ENGINES}," == *",adaptive,"* ]]; then
  echo "==> [4/4] Running adaptive-db x ${REPEAT}"
  "${PYTHON_BIN}" "${SCRIPT_DIR}/adaptive_runner.py" \
    --scale "${SCALE}" --adaptive on --repeat "${REPEAT}" --seed "${SEED}" \
    --data "${DATA_DIR}" --out "${OUT_DIR}" "${PHASE_ARGS[@]}"
fi

echo "==> Generating summary CSV & Markdown report"
"${PYTHON_BIN}" "${SCRIPT_DIR}/report.py" --in "${OUT_DIR}" --out-csv "${OUT_DIR}/summary.csv" --markdown "${OUT_DIR}/summary.md"
echo "==> Done: ${OUT_DIR}"
