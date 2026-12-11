import threading
import unittest

from indexed_job_completion_validator.coordinator import JobCoordinator
from indexed_job_completion_validator.errors import (
    LeaseConflict,
    TerminalJobError,
)
from indexed_job_completion_validator.ledger import ExternalEffectLedger
from indexed_job_completion_validator.limits import ResourceLimits
from indexed_job_completion_validator.models import JobSpec, Outcome, PodPhase
from indexed_job_completion_validator.timing import Clock


def make_coordinator(limits=None):
    return JobCoordinator(limits=limits or ResourceLimits.standard(), clock=Clock(0))


def complete_index(coord, job_uid, index, pod_uid, at, digest, effect_key=None, generation=None):
    pod = coord.launch_pod(
        job_uid,
        index,
        pod_uid=pod_uid,
        node="node-test",
        at_ms=at,
        generation=generation,
    )
    receipt = coord.perform_external_write(
        pod.pod_uid, digest=digest, at_ms=at + 1, payload=None
    )
    coord.report_pod_phase(pod.pod_uid, PodPhase.SUCCEEDED, at_ms=at + 2)
    decision = coord.submit_completion(
        job_uid,
        index,
        pod.pod_uid,
        Outcome.SUCCEEDED,
        digest=receipt.effect.digest,
        effect_key=effect_key or receipt.effect.key,
        at_ms=at + 3,
        generation=generation,
    )
    return pod, receipt, decision


class IndexCompletionContractTests(unittest.TestCase):
    def test_concurrent_same_index_claims_have_one_winner(self):
        coord = make_coordinator()
        spec = JobSpec(uid="race-job", name="race-job", completions=1)
        coord.create_job(spec, at_ms=0)
        outcomes = []
        barrier = threading.Barrier(2)

        def claim(pod_uid):
            barrier.wait()
            try:
                coord.launch_pod(spec.uid, 0, pod_uid=pod_uid, at_ms=10)
                outcomes.append((pod_uid, "won"))
            except LeaseConflict:
                outcomes.append((pod_uid, "conflict"))

        threads = [
            threading.Thread(target=claim, args=("race-pod-a",)),
            threading.Thread(target=claim, args=("race-pod-b",)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(sorted(status for _, status in outcomes), ["conflict", "won"])
        winner_uid = next(pod_uid for pod_uid, status in outcomes if status == "won")
        winner = coord.pods.get(winner_uid)
        receipt = coord.perform_external_write(
            winner_uid, digest="race-effect", at_ms=20
        )
        coord.report_pod_phase(winner_uid, PodPhase.SUCCEEDED, at_ms=30)
        decision = coord.submit_completion(
            spec.uid,
            0,
            winner_uid,
            Outcome.SUCCEEDED,
            digest=receipt.effect.digest,
            effect_key=receipt.effect.key,
            at_ms=31,
        )
        self.assertEqual(decision["action"], "index-confirmed")
        job = coord.jobs.get(spec.uid)
        self.assertEqual(job.phase.value, "Complete")
        self.assertEqual(len(job.confirmed), 1)
        self.assertEqual(coord.ledger.total_backend_writes, 1)

    def test_failed_attempt_does_not_consume_index(self):
        coord = make_coordinator()
        spec = JobSpec(uid="retry-job", name="retry-job", completions=1, max_attempts=3)
        coord.create_job(spec, at_ms=0)
        first = coord.launch_pod(spec.uid, 0, pod_uid="retry-pod-a", at_ms=10)
        coord.report_pod_phase(first.pod_uid, PodPhase.FAILED, at_ms=20)
        failed = coord.submit_completion(
            spec.uid, 0, first.pod_uid, Outcome.FAILED, at_ms=21
        )
        self.assertEqual(failed["action"], "failed-attempt-retry-scheduled")
        job = coord.jobs.get(spec.uid)
        self.assertNotIn(0, job.confirmed)

        second, receipt, decision = complete_index(
            coord, spec.uid, 0, "retry-pod-b", 200, "retry-effect"
        )
        self.assertEqual(second.generation, 2)
        self.assertEqual(decision["action"], "index-confirmed")
        self.assertEqual(coord.jobs.get(spec.uid).confirmed[0].generation, 2)
        self.assertEqual(coord.ledger.total_backend_writes, 1)

    def test_late_old_result_cannot_reopen_complete_job(self):
        coord = make_coordinator()
        spec = JobSpec(uid="late-job", name="late-job", completions=1)
        coord.create_job(spec, at_ms=0)
        old = coord.launch_pod(
            spec.uid, 0, pod_uid="late-old", node="fault", at_ms=10
        )
        old_receipt = coord.perform_external_write(
            old.pod_uid, digest="late-effect", at_ms=11
        )
        coord.fail_node("fault", at_ms=20)
        coord.restart_controller(at_ms=30)
        winner, winner_receipt, decision = complete_index(
            coord, spec.uid, 0, "late-new", 100, "late-effect"
        )
        self.assertEqual(decision["action"], "index-confirmed")
        coord.reconcile_finalizer(spec.uid, at_ms=160)
        before = coord.job_signature(spec.uid)

        coord.report_pod_phase(old.pod_uid, PodPhase.SUCCEEDED, at_ms=300)
        late = coord.submit_completion(
            spec.uid,
            0,
            old.pod_uid,
            Outcome.SUCCEEDED,
            digest=old_receipt.effect.digest,
            effect_key=winner_receipt.effect.key,
            generation=1,
            at_ms=301,
        )
        self.assertFalse(late["accepted"])
        self.assertEqual(late["action"], "late-result-fenced")
        self.assertEqual(coord.job_signature(spec.uid), before)
        coord.restart_controller(at_ms=400)
        self.assertEqual(coord.job_signature(spec.uid), before)
        self.assertIsNone(coord.finalizers.get(spec.key))

    def test_restart_recovers_lost_result_from_pod_and_ledger(self):
        coord = make_coordinator()
        spec = JobSpec(uid="lost-result-job", name="lost-result-job", completions=1)
        coord.create_job(spec, at_ms=0)
        pod = coord.launch_pod(spec.uid, 0, pod_uid="lost-pod", at_ms=10)
        receipt = coord.perform_external_write(
            pod.pod_uid, digest="lost-effect", at_ms=11
        )
        coord.report_pod_phase(
            pod.pod_uid, PodPhase.SUCCEEDED, at_ms=20, finished_at_ms=20
        )
        recovery = coord.restart_controller(at_ms=50)
        job = coord.jobs.get(spec.uid)
        self.assertGreaterEqual(recovery["recoveredCompletedPods"], 1)
        self.assertIn(0, job.confirmed)
        self.assertEqual(job.phase.value, "Complete")
        self.assertIsNone(coord.finalizers.get(spec.key))
        self.assertEqual(coord.ledger.get(receipt.effect.key).backend_writes, 1)

    def test_cancellation_removes_retry_and_finalizer(self):
        coord = make_coordinator()
        spec = JobSpec(uid="cancel-job", name="cancel-job", completions=3)
        coord.create_job(spec, at_ms=0)
        complete_index(coord, spec.uid, 0, "cancel-winner", 10, "cancel-effect-0")
        active = coord.launch_pod(
            spec.uid, 1, pod_uid="cancel-active", at_ms=20
        )
        coord.perform_external_write(active.pod_uid, digest="cancel-effect-1", at_ms=21)
        failed = coord.launch_pod(spec.uid, 2, pod_uid="cancel-retry", at_ms=20)
        coord.report_pod_phase(failed.pod_uid, PodPhase.FAILED, at_ms=30)
        coord.submit_completion(
            spec.uid, 2, failed.pod_uid, Outcome.FAILED, at_ms=31
        )
        self.assertGreaterEqual(len(coord.waiting_tasks), 1)

        result = coord.request_cancel(spec.uid, at_ms=100)
        self.assertTrue(result["cancelled"])
        coord.report_pod_phase(active.pod_uid, PodPhase.FAILED, at_ms=120)
        finalizer = coord.reconcile_finalizer(spec.uid, at_ms=130)
        self.assertTrue(finalizer["removed"])
        self.assertEqual(coord.jobs.get(spec.uid).phase.value, "Cancelled")
        with self.assertRaises(TerminalJobError):
            coord.launch_pod(spec.uid, 2, pod_uid="cancel-after", at_ms=140)
        effects = coord.ledger.for_job(spec.uid)
        self.assertEqual(len(effects), 2)
        self.assertTrue(all(effect.backend_writes == 1 for effect in effects))

    def test_effect_ledger_deduplicates_concurrent_same_key(self):
        ledger = ExternalEffectLedger(ResourceLimits.standard())
        barrier = threading.Barrier(16)

        def apply_effect(index):
            barrier.wait()
            return ledger.apply(
                "effect:same-job:index-0:completion",
                job_uid="same-job",
                index=0,
                digest="same-digest",
                writer_pod_uid=f"pod-{index}",
                writer_generation=1,
                committed_at_ms=index,
            )

        results = []
        threads = [threading.Thread(target=lambda i=i: results.append(apply_effect(i))) for i in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sum(1 for receipt in results if receipt.created), 1)
        self.assertEqual(ledger.total_backend_writes, 1)
        self.assertEqual(ledger.total_dedup_hits, 15)


if __name__ == "__main__":
    unittest.main()
