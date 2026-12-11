import json
import tempfile
import unittest
from pathlib import Path

from indexed_job_completion_validator.acceptance import run_acceptance
from indexed_job_completion_validator.capacity import run_capacity_stress
from indexed_job_completion_validator.canonical import run_canonical
from indexed_job_completion_validator.chaos import run_chaos_campaign
from indexed_job_completion_validator.performance import run_slo_benchmark
from indexed_job_completion_validator.cli import main


class CanonicalAcceptanceTests(unittest.TestCase):
    def test_canonical_scenario_passes_all_contract_checks(self):
        run = run_canonical()
        self.assertTrue(run.passed, run.violations)
        self.assertGreaterEqual(len(run.checks), 50)
        self.assertTrue(run.naive["reproduced"])
        self.assertLessEqual(run.metrics["maxRecoveryLatencyMs"], 5000)
        self.assertEqual(run.metrics["primaryConfirmed"], 8)
        self.assertEqual(run.metrics["unaffectedConfirmed"], 3)
        self.assertEqual(run.metrics["cancelPhase"], "Cancelled")
        self.assertEqual(run.metrics["backendExternalWrites"], 13)
        self.assertGreaterEqual(run.metrics["effectDedupHits"], 2)

    def test_capacity_stress_passes(self):
        result = run_capacity_stress()
        self.assertTrue(result.passed, [c.detail for c in result.checks if not c.passed])
        names = {check.name for check in result.checks}
        self.assertIn("pending-indexes-have-hard-item-limit", names)
        self.assertIn("pod-results-have-hard-item-limit", names)
        self.assertIn("finalizers-have-hard-item-limit", names)
        self.assertIn("waiting-tasks-have-hard-item-limit", names)

    def test_small_chaos_and_slo_gates(self):
        chaos = run_chaos_campaign(seeds=2, events=10)
        self.assertTrue(chaos.passed, chaos.violations)
        self.assertLessEqual(chaos.summary["maxRecoveryLatencyMs"], 5000)
        slo = run_slo_benchmark(rounds=2, iterations=500, real_iterations=50)
        self.assertTrue(slo.passed)
        self.assertGreaterEqual(
            slo.medianThroughputRatio, slo.thresholds["throughputRatioMin"]
        )

    def test_quick_acceptance_report_and_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "report.json"
            report = run_acceptance(profile="quick", output=str(output))
            self.assertTrue(report["passed"], report["summary"])
            self.assertEqual(report["summary"]["failedChecks"], 0)
            loaded = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(loaded["passed"])

            cli_output = Path(tmp) / "cli-report.json"
            exit_code = main(
                [
                    "acceptance",
                    "--profile",
                    "quick",
                    "--strict",
                    "--output",
                    str(cli_output),
                ]
            )
            self.assertEqual(exit_code, 0)
            self.assertTrue(json.loads(cli_output.read_text())["passed"])

    def test_demo_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "demo.json"
            exit_code = main(["demo", "--output", str(output)])
            self.assertEqual(exit_code, 0)
            self.assertTrue(json.loads(output.read_text())["passed"])


if __name__ == "__main__":
    unittest.main()
