"""Real replay ledgers with fake data plane; no service and no hidden probes."""
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'deploy/validation'))
import prefix_attribution as attribution
import prefix_delayed as workload
from test_prefix_delayed import Backend, Clock


class AttributionTest(unittest.TestCase):
    def sample(self, capacity=None, fail=None):
        plan = workload.generate(prefill=24, steps=12, arrival_batch=24,
                                 delays_sec=[1, 3, 7], hot_interval_sec=2, length=32)
        clock = Clock()
        backend = Backend(clock, capacity=capacity, fail=fail)
        report = workload.replay(plan, backend, clock=clock.clock, sleep=clock.sleep)
        return plan, report, backend

    def test_all_hit_no_false_attribution_and_no_backend_calls(self):
        plan, report, backend = self.sample()
        before = backend.calls
        result = attribution.analyze(plan, report)
        self.assertFalse(result['first_breaks'])
        self.assertEqual(backend.calls, before)
        self.assertEqual(sum(result['planned_states'].values()), report['summary']['planned_requests'])
        self.assertTrue(any('unknown' in item for item in result['limits']))

    def test_actual_misses_partition_loss_not_suffix_residency(self):
        plan, report, _ = self.sample(capacity=24)
        original = copy.deepcopy(report)
        result = attribution.analyze(plan, report)
        self.assertTrue(result['first_breaks'])
        for values in result['groups'].values():
            self.assertEqual(values['target_tokens'] - values['usable_tokens'],
                             values.get('known_missing_block_tokens', 0) + values.get('unobserved_suffix_tokens', 0))
        self.assertTrue(any(row['prior_successful_get'] for row in result['first_breaks']))
        self.assertTrue(any(not row['object_first_miss'] for row in result['first_breaks']))
        self.assertEqual(report, original)
        for witness in result['first_breaks']:
            self.assertGreaterEqual(witness['since_ack_call_ns_lower'], 0)
            self.assertLessEqual(witness['since_ack_call_ns_lower'], witness['since_ack_call_ns_upper'])
            self.assertNotIn('victim_score', witness)

    def test_reference_window_is_not_occupancy_and_changes_no_requests(self):
        plan, report, _ = self.sample(capacity=24)
        short = attribution.analyze(plan, report, window_sec=15)
        long = attribution.analyze(plan, report, window_sec=180)
        self.assertEqual(short['groups'], long['groups'])
        self.assertEqual(len(short['first_breaks']), len(long['first_breaks']))
        for a, b in zip(short['first_breaks'], long['first_breaks']):
            self.assertLessEqual(a['recent_logical_ack_objects'], b['recent_logical_ack_objects'])

    def test_p30_window_preserves_ledger_and_business_denominator(self):
        plan, report, backend = self.sample(capacity=24)
        before = copy.deepcopy(report)
        calls = backend.calls
        short = attribution.analyze(plan, report, window_sec=15)
        middle = attribution.analyze(plan, report, window_sec=30)
        long = attribution.analyze(plan, report, window_sec=60)
        self.assertEqual(middle['analysis_window_sec'], 30)
        self.assertEqual(short['groups'], middle['groups'])
        self.assertEqual(middle['groups'], long['groups'])
        self.assertEqual(middle['planned_states'], long['planned_states'])
        for a, b, c in zip(short['first_breaks'], middle['first_breaks'], long['first_breaks']):
            self.assertLessEqual(a['recent_logical_ack_objects'], b['recent_logical_ack_objects'])
            self.assertLessEqual(b['recent_logical_ack_objects'], c['recent_logical_ack_objects'])
        self.assertEqual(report, before)
        self.assertEqual(backend.calls, calls)

    def test_failed_and_tampered_ledgers_rejected(self):
        plan, report, _ = self.sample(fail=('put', 1))
        with self.assertRaises(ValueError):
            attribution.analyze(plan, report)
        plan, report, _ = self.sample(capacity=24)
        report['requests'][-1]['target_tokens'] += 1
        with self.assertRaises(ValueError):
            attribution.analyze(plan, report)

    def test_window_strict_type_and_bound(self):
        plan, report, _ = self.sample()
        for invalid in (True, 0, 14, 181, '60', 60.0):
            with self.assertRaises(ValueError):
                attribution.analyze(plan, report, window_sec=invalid)

    def test_cli_real_files_and_no_overwrite(self):
        plan, report, _ = self.sample(capacity=24)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'plan').write_text(json.dumps(plan))
            (root / 'report').write_text(json.dumps(report))
            args = ['--plan', str(root / 'plan'), '--report', str(root / 'report'),
                    '--output', str(root / 'analysis'), '--window-sec', '60']
            attribution.main(args)
            result = json.loads((root / 'analysis').read_text())
            self.assertEqual(result, attribution.analyze(plan, report, window_sec=60))
            with self.assertRaises(FileExistsError):
                attribution.main(args)


if __name__ == '__main__':
    unittest.main()
