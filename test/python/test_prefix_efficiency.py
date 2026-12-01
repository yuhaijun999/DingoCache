"""Actual fake backend and scheduler; no disk or service interaction."""
import copy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import prefix_efficiency as efficiency
from prefix_chain import _seal
from test_prefix_delayed import Backend, Clock
import prefix_delayed as workload


class EfficiencyTest(unittest.TestCase):
    def replay(self, **kwargs):
        plan = workload.generate(prefill=24, steps=12, arrival_batch=24,
            delays_sec=[1,3,7], hot_interval_sec=2, sizes=[4096],
            repeat_offsets_sec=[0,2,4], repeat_cohort_stride=2)
        clock = Clock()
        ledger = workload.replay(plan, Backend(clock, **kwargs),
                                 clock=clock.clock, sleep=clock.sleep)
        return plan, ledger

    def test_nearest_rank_and_missing_are_not_zero(self):
        self.assertIsNone(efficiency.distribution([])['p99_ns'])
        self.assertEqual(efficiency.distribution([1,2,3,4])['p50_ns'], 2)
        self.assertEqual(efficiency.distribution([1,2,3,4])['p99_ns'], 4)
        for bad in ([True], [-1], [0.5]):
            with self.assertRaises(ValueError):
                efficiency.distribution(bad)

    def test_success_refill_and_per_batch_latency_are_separate(self):
        plan, ledger = self.replay(capacity=24)
        result = efficiency.summarize(plan, ledger)
        self.assertEqual(result['business_completed_requests'], ledger['summary']['completed_requests'])
        self.assertTrue(result['operations'])
        self.assertFalse(any('prefill' in key or 'warmup' in key for key in result['operations']))
        partial = [row for key, row in result['prefix_requests'].items() if key.endswith(':partial')]
        self.assertTrue(partial)
        for row in partial:
            self.assertGreater(row['including_refill']['total_ns'], row['lookup']['total_ns'])
        for row in result['operations'].values():
            self.assertEqual(row['p99_ns'], 1000)
        self.assertEqual(result['operations_finishing_after_cutoff'], 0)

    def test_failed_and_resealed_tampered_ledgers_are_rejected(self):
        plan, failed = self.replay(fail=('put',1))
        self.assertFalse(failed['passed'])
        with self.assertRaises(ValueError):
            efficiency.summarize(plan, failed)
        plan, ledger = self.replay()
        changed = copy.deepcopy(ledger)
        changed['events'][-1]['finished_ns'] = 0
        with self.assertRaises(ValueError):
            efficiency.summarize(plan, _seal(changed))


if __name__ == '__main__':
    unittest.main()
