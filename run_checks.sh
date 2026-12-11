#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
PYTHON="${PYTHON:-python3}"

echo "== Python =="
"$PYTHON" --version

echo "== compileall =="
"$PYTHON" -m compileall -q indexed_job_completion_validator tests validate.py

echo "== unit tests =="
"$PYTHON" -m unittest discover -s tests -p 'test_*.py' -v

echo "== strict acceptance =="
mkdir -p artifacts
"$PYTHON" -m indexed_job_completion_validator acceptance \
  --strict \
  --profile standard \
  --output artifacts/indexed-job-completion-report.json

echo "== acceptance summary =="
"$PYTHON" - <<'PY'
import json
from pathlib import Path
report = json.loads(Path("artifacts/indexed-job-completion-report.json").read_text(encoding="utf-8"))
assert report["passed"] is True, report.get("summary")
summary = report["summary"]
assert summary["failedChecks"] == 0
print(f"acceptance {summary['passedChecks']}/{summary['totalChecks']} checks passed")
slo = report["slo"]
print(f"SLO throughput_ratio={slo['medianThroughputRatio']:.4f} gate>={slo['thresholds']['throughputRatioMin']}")
chaos = report["chaos"]["summary"]
print(f"chaos seeds={chaos['seeds']} operations={chaos['totalOperations']} violations={chaos['violationCount']}")
PY

echo "ALL CHECKS PASSED"
