"""Periodic HTTP isolation contracts using real, owned Python child processes."""
import json
import os
from pathlib import Path
import selectors
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'deploy/validation'))
import run_runtime_matrix as runtime
from test_matrix_resources import server


HEALTHY = (server() + 'dfkv_storage_healthy 1\ndfkv_slab_healthy 1\n'
           'dfkv_errors_total 0\ndfkv_uring_init_fallbacks_total 0\n')


class ObserverIsolationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.receipt = {}

    def sampler(self, isolated=True):
        return runtime.Sampler(self.root, os.getpid(), self.receipt, False,
                               isolate_metric_fetch_errors=isolated)

    def command(self, delay=0.1, code=0):
        script = ('import json,pathlib,time; time.sleep(' + repr(delay) + '); '
                  'pathlib.Path(' + repr(str(self.root / 'report.json')) + ').write_text('
                  'json.dumps({"terminal": True, "exit": ' + str(code) + '})); '
                  'raise SystemExit(' + str(code) + ')')
        return [sys.executable, '-c', script]

    def run_child(self, sampler, command=None, timeout=2):
        runtime.mixed.run_client(command or self.command(), os.environ.copy(),
                                 self.root / 'client.log', sampler,
                                 timeout=timeout, receipt=self.receipt)

    def assert_reaped(self):
        self.assertTrue(self.receipt['reaped'])
        with self.assertRaises(ProcessLookupError):
            os.kill(self.receipt['pid'], 0)

    def test_timeout_gap_does_not_kill_client_or_reuse_gauges(self):
        sampler = self.sampler()
        with mock.patch.object(runtime.baseline, '_scrape',
                               side_effect=[HEALTHY, runtime.baseline.MetricFetchTimeout('injected fetch timeout')]):
            self.run_child(sampler)
        self.assert_reaped()
        self.assertEqual(json.loads((self.root / 'report.json').read_text()),
                         {'terminal': True, 'exit': 0})
        self.assertEqual(len(sampler.metrics.rows), 1)
        self.assertEqual(len(sampler.gauges), 1)
        gap = json.loads((self.root / 'metric-observation-gaps.json').read_text())[0]
        self.assertEqual(gap['server_pid'], os.getpid())
        self.assertIsNone(gap['metrics'])
        self.assertLessEqual(gap['started_monotonic_sec'], gap['finished_monotonic_sec'])
        self.assertIn('MetricFetchTimeout', gap['reason'])
        self.assertEqual([row['role'] for row in sampler.rows], ['server', 'client', 'server'])

    def test_initial_gap_keeps_client_alive_until_terminal_report(self):
        sampler = self.sampler()
        with mock.patch.object(runtime.baseline, '_scrape', side_effect=runtime.baseline.MetricFetchTimeout('gap')):
            self.run_child(sampler)
        self.assert_reaped()
        self.assertTrue((self.root / 'report.json').is_file())
        self.assertEqual(sampler.metrics.rows, [])
        self.assertEqual(sampler.gauges, [])
        self.assertEqual([row['role'] for row in sampler.rows], ['server', 'client', 'server'])

    def test_default_timeout_remains_fatal_and_reaps(self):
        with mock.patch.object(runtime.baseline, '_scrape', side_effect=TimeoutError('strict')):
            with self.assertRaisesRegex(TimeoutError, 'strict'):
                self.run_child(self.sampler(False), self.command(60))
        self.assert_reaped()
        self.assertFalse((self.root / 'report.json').exists())

    def test_persistent_gaps_do_not_disable_process_deadline(self):
        sampler = self.sampler()
        with mock.patch.object(runtime.baseline, '_scrape', side_effect=runtime.baseline.MetricFetchTimeout('gap')):
            with self.assertRaisesRegex(TimeoutError, 'process deadline'):
                self.run_child(sampler, self.command(60), timeout=0.05)
        self.assert_reaped()
        self.assertTrue(sampler.rows)

    def test_exit_during_bounded_fetch_cannot_credit_late_success(self):
        sampler = self.sampler()
        def delayed_fetch(port):
            time.sleep(0.3)
            raise runtime.baseline.MetricFetchTimeout('bounded injected fetch')
        with mock.patch.object(runtime.baseline, '_scrape', side_effect=delayed_fetch):
            with self.assertRaisesRegex(TimeoutError, 'process deadline'):
                self.run_child(sampler, timeout=0.05)
        self.assert_reaped()
        self.assertEqual(self.receipt['exit'], 0)
        self.assertTrue((self.root / 'report.json').is_file())

    def test_nonzero_exit_and_report_survive_fetch_gap(self):
        sampler = self.sampler()
        def delayed_fetch(port):
            time.sleep(0.3)
            raise runtime.baseline.MetricFetchTimeout('gap across exit')
        with mock.patch.object(runtime.baseline, '_scrape', side_effect=delayed_fetch):
            with self.assertRaises(subprocess.CalledProcessError) as raised:
                self.run_child(sampler, self.command(0.05, 7), timeout=0.1)
        self.assertEqual(raised.exception.returncode, 7)
        self.assertEqual(self.receipt['exit'], 7)
        self.assertEqual(json.loads((self.root / 'report.json').read_text())['exit'], 7)
        self.assert_reaped()

    def test_successful_fetch_validation_errors_are_fatal(self):
        for name, text in [('health', HEALTHY.replace('dfkv_storage_healthy 1', 'dfkv_storage_healthy 0')),
                           ('counter', HEALTHY.replace('dfkv_errors_total 0', 'dfkv_errors_total 1')),
                           ('malformed', HEALTHY.replace('dfkv_rdma_recv_segment_bytes 1024',
                                                       'dfkv_rdma_recv_segment_bytes NaN'))]:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                self.root = Path(tmp)
                with mock.patch.object(runtime.baseline, '_scrape', return_value=text):
                    with self.assertRaises(ValueError):
                        self.run_child(self.sampler(), self.command(60))
                self.assert_reaped()
                self.assertFalse((self.root / 'metric-observation-gaps.json').exists())

    def test_identity_and_file_errors_outside_fetch_remain_fatal(self):
        for name in ('identity', 'resource', 'file', 'json'):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                self.root = Path(tmp)
                sampler = self.sampler()
                if name == 'identity':
                    sampler.metrics.identity = 'not-the-owned-starttime'
                if name == 'file':
                    (self.root / 'metrics-0000.prom').mkdir()
                with mock.patch.object(runtime.baseline, '_scrape', return_value=HEALTHY):
                    if name == 'resource':
                        with mock.patch.object(sampler.server, 'sample', side_effect=OSError('resource denied')):
                            with self.assertRaises(OSError):
                                self.run_child(sampler, self.command(60))
                    elif name == 'json':
                        with mock.patch.object(runtime.json, 'dumps', side_effect=ValueError('JSON write failure')):
                            with self.assertRaisesRegex(ValueError, 'JSON write failure'):
                                self.run_child(sampler, self.command(60))
                    else:
                        with self.assertRaises((ValueError, OSError)):
                            self.run_child(sampler, self.command(60))
                self.assert_reaped()
                self.assertFalse((self.root / 'metric-observation-gaps.json').exists())

    def http_endpoint(self, body, status=200):
        # One request, one owned child, and bounded socket operations. This is
        # an HTTP observer fixture, never a native cache data-plane listener.
        script = """
import socket, sys
with socket.socket() as listener:
    listener.bind(('127.0.0.1', 0))
    listener.listen(1)
    listener.settimeout(3)
    print(listener.getsockname()[1], flush=True)
    with listener.accept()[0] as connection:
        connection.settimeout(3)
        connection.recv(4096)
        body = bytes.fromhex(sys.argv[1]) if sys.argv[1] != 'oversize' else b'x' * (4 * 1024 * 1024 + 1)
        header = ('HTTP/1.1 ' + sys.argv[2] + ' Fixture\\r\\nContent-Length: ' + str(len(body)) + '\\r\\nConnection: close\\r\\n\\r\\n').encode()
        if sys.argv[2] == 'malformed':
            header = b'not-an-http-status\\r\\n\\r\\n'
        try:
            connection.sendall(header + body)
        except (BrokenPipeError, ConnectionResetError):
            pass
"""
        child = subprocess.Popen([sys.executable, '-c', script,
                                  body.hex() if isinstance(body, bytes) else body,
                                  str(status)], stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True)
        def cleanup():
            if child.poll() is None:
                child.terminate()
            child.wait(timeout=3)
            child.stdout.close()
            child.stderr.close()
        self.addCleanup(cleanup)
        with selectors.DefaultSelector() as selector:
            selector.register(child.stdout, selectors.EVENT_READ)
            if not selector.select(3):
                self.fail('owned HTTP fixture did not bind before deadline')
        line = child.stdout.readline()
        if not line.strip().isdigit():
            self.fail('HTTP fixture failed: ' + child.stderr.read())
        return int(line)

    def test_real_bounded_http_classifies_transport_not_payload_or_rejection(self):
        baseline = runtime.baseline
        port = self.http_endpoint(HEALTHY.encode())
        self.assertEqual(baseline._scrape(port), HEALTHY)
        for body, status in [('oversize', 200), (b'\xff', 200), (b'unhealthy', 503),
                             (b'not found', 404), (b'bad status', 'malformed')]:
            with self.subTest(body=str(body)[:20], status=status):
                port = self.http_endpoint(body, status)
                try:
                    baseline._scrape(port)
                except (OSError, UnicodeError) as error:
                    self.assertNotIsInstance(error, baseline.MetricFetchError)
                else:
                    self.fail('invalid HTTP observation must fail')
        with socket.socket() as unused:
            unused.bind(('127.0.0.1', 0))
            port = unused.getsockname()[1]
            # Bound but not listening: no unrelated service can claim this port.
            with self.assertRaises(baseline.MetricFetchError):
                baseline._scrape(port)

    def test_successful_prefetch_interval_encloses_actual_fetch(self):
        sampler = self.sampler()
        observed = {}
        def delayed_fetch(*args):
            observed['start'] = time.monotonic()
            time.sleep(.08)
            observed['finish'] = time.monotonic()
            return HEALTHY
        self.receipt['state'] = 'exited'
        with mock.patch.object(runtime.baseline, '_scrape', side_effect=delayed_fetch):
            sampler.sample()
        row = sampler.metrics.rows[0]
        self.assertLessEqual(row['started_monotonic_sec'], observed['start'])
        self.assertGreaterEqual(row['finished_monotonic_sec'], observed['finish'])
        self.assertGreaterEqual(row['finished_monotonic_sec'] - row['started_monotonic_sec'], .08)

    def test_real_child_socket_descriptor_exhaustion_is_fatal_not_gap(self):
        baseline = runtime.baseline
        # Set the real resource limit only in the owned fetch child, after its
        # imports; the host test process and unrelated services are unchanged.
        code = baseline._SCRAPE_CODE.replace('opener = ',
            'import resource, encodings.idna; resource.setrlimit(resource.RLIMIT_NOFILE, (3, 3))\nopener = ', 1)
        with mock.patch.object(baseline, '_SCRAPE_CODE', code):
            with self.assertRaises(OSError) as raised:
                baseline._scrape(12345)
        self.assertNotIsInstance(raised.exception, baseline.MetricFetchError)
        self.assertIn('Errno 24', str(raised.exception))

    def test_unknown_fetch_child_and_spawn_errors_are_not_isolated(self):
        baseline = runtime.baseline
        with mock.patch.object(baseline, '_SCRAPE_CODE', 'raise RuntimeError("child bug")'):
            with self.assertRaises(OSError) as raised:
                baseline._scrape(12345)
        self.assertNotIsInstance(raised.exception, baseline.MetricFetchError)
        with mock.patch.object(baseline.subprocess, 'run', side_effect=OSError('spawn failed')):
            with self.assertRaisesRegex(OSError, 'spawn failed') as raised:
                baseline._scrape(12345)
        self.assertNotIsInstance(raised.exception, baseline.MetricFetchError)

    def test_unclassified_fetch_io_error_still_fails_and_reaps(self):
        with mock.patch.object(runtime.baseline, '_scrape', side_effect=OSError('spawn or observer failure')):
            with self.assertRaisesRegex(OSError, 'spawn or observer failure'):
                self.run_child(self.sampler(), self.command(60))
        self.assert_reaped()

    def test_gap_diagnostic_write_failure_remains_fatal(self):
        (self.root / 'metric-observation-gaps.json').mkdir()
        with mock.patch.object(runtime.baseline, '_scrape',
                               side_effect=runtime.baseline.MetricFetchTimeout('gap')):
            with self.assertRaises(IsADirectoryError):
                self.run_child(self.sampler(), self.command(60))
        self.assert_reaped()

    def test_resource_failure_during_permitted_gap_is_not_swallowed(self):
        sampler = self.sampler()
        with mock.patch.object(runtime.baseline, '_scrape', side_effect=runtime.baseline.MetricFetchError('HTTP unavailable')):
            with mock.patch.object(sampler.server, 'sample', side_effect=ValueError('identity changed')):
                with self.assertRaisesRegex(ValueError, 'identity changed'):
                    self.run_child(sampler, self.command(60))
        self.assert_reaped()


if __name__ == '__main__':
    unittest.main()
