"""Probe control-flow tests; no actual RDMA hardware evidence."""
from pathlib import Path
import sys
import time
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import runtime_probe


class Backend:
    transport = 'rdma'
    def __init__(self):
        self.closed = False
        self.last_call_timing = None
    def put(self, obj, value):
        return 'ack'
    def reset_call_timing(self):
        self.last_call_timing = None
    def get(self, obj, value):
        start = time.monotonic_ns()
        time.sleep(.01)
        self.last_call_timing = (start, time.monotonic_ns())
        return 'hit', value
    def close(self):
        self.closed = True


class ProbeTest(unittest.TestCase):
    def run_probe(self, factory=Backend, snapshot=lambda b: 'metrics', **kwargs):
        self.backends = []
        def create(index):
            value = factory()
            self.backends.append(value)
            return value
        return runtime_probe.probe(create, snapshot, size=16, workers=4, rounds=2, **kwargs)

    def test_exact_denominators_and_native_overlap(self):
        result = self.run_probe()
        self.assertTrue(result['passed'], result)
        self.assertEqual(result['native_get_hits'], 8)
        self.assertEqual(result['seed_put_acks'], 2)
        self.assertEqual(result['seed_put_bytes'], 32)
        self.assertGreaterEqual(result['abi_peak_overlap'], 2)
        self.assertTrue(all(b.closed for b in self.backends))
        self.assertTrue(all(r['closed'] and r['quiescent'] == 'metrics' for r in result['handles']))

    def test_bad_payload_fails_and_closes(self):
        class Bad(Backend):
            def get(self, obj, value):
                return 'hit', b'wrong'
        result = self.run_probe(Bad)
        self.assertFalse(result['passed'])
        self.assertTrue(all(b.closed for b in self.backends))

    def test_one_worker_failure_retains_other_terminal_events(self):
        backends = [Backend() for _ in range(4)]
        def fail(obj, value):
            raise RuntimeError('single worker fault')
        backends[1].get = fail
        result = runtime_probe.probe(lambda i: backends[i], lambda b: 'metrics',
                                     workers=4, rounds=2, size=16)
        self.assertFalse(result['passed'])
        self.assertEqual(len(result['events']), 4)
        self.assertEqual(result['native_get_attempts'], 4)
        self.assertEqual(result['native_get_hits'], 3)
        self.assertEqual(result['native_get_errors'], 1)
        self.assertEqual(result['seed_put_acks'], 1)
        self.assertTrue(all(b.closed for b in backends))

    def test_missing_native_timing_fails(self):
        class Bad(Backend):
            def get(self, obj, value):
                return 'hit', value
        self.assertFalse(self.run_probe(Bad)['passed'])

    def test_setup_snapshot_failure_closes_allocated_handle(self):
        def fail(backend):
            raise RuntimeError('snapshot failure')
        self.assertFalse(self.run_probe(snapshot=fail)['passed'])
        self.assertEqual(len(self.backends), 1)
        self.assertTrue(self.backends[0].closed)

    def test_fallback_rejected(self):
        class Tcp(Backend):
            transport = 'tcp'
        self.assertFalse(self.run_probe(Tcp)['passed'])
        self.assertTrue(self.backends[0].closed)

    def test_close_failure_rejects(self):
        class Bad(Backend):
            def close(self):
                raise RuntimeError('close')
        self.assertFalse(self.run_probe(Bad)['passed'])

    def test_invalid_bounds_before_factory(self):
        for name, value in [('workers', 0), ('workers', True), ('rounds', 33), ('size', 0)]:
            with self.subTest(name=name, value=value), self.assertRaises(ValueError):
                runtime_probe.probe(lambda _: self.fail('factory called'), lambda b: '', **{name:value})


if __name__ == '__main__':
    unittest.main()
