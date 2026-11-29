"""Production routing oracle and fail-closed RDMA qualification contracts."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'deploy/validation'))
import qualify_disk_routes as probe
import prefix_delayed as workload

# Actual server exposition: kv_node_server.cc exports three op/status series.
ERROR_METRICS = ''.join('dfkv_errors_total{' + labels + '} 0\n' for labels in (
    'op="put",status="io"', 'op="get",status="io"', 'op="any",status="invalid"'))


class RouteProbeTest(unittest.TestCase):
    def setUp(self):
        self.plan = workload.generate(sizes=[4096, 1048577], steps=1,
                                     arrival_batch=64, due_first=True)
        self.dirs = ['/data/disk1/fixed', '/data/disk2/fixed', '/data/disk3/fixed']

    def test_cpp_oracle_and_artifact_independence(self):
        helper = os.environ.get('DFKV_ROUTE_PROBE')
        if helper is None:
            self.skipTest('actual C++ helper supplied by CTest via DFKV_ROUTE_PROBE')
        with tempfile.TemporaryDirectory() as temp:
            a = probe.freeze_routes(Path(helper), self.plan, self.dirs, Path(temp) / 'run-a')
            b = probe.freeze_routes(Path(helper), self.plan, self.dirs, Path(temp) / 'other-tag')
            self.assertEqual(a['route_fingerprint'], b['route_fingerprint'])
            self.assertEqual(sum(a['per_disk_object_counts']), 12352)
            self.assertEqual(len(a['qualification_objects']), 9)
            self.assertEqual({row['disk_index'] for row in a['qualification_objects']}, {0, 1, 2})
            probe.check_pair(a, b)
            first = workload.object_for(self.plan, 0)
            namespace = bytes.fromhex(first['namespace_hex'])
            key = bytes.fromhex(first['key_hex'])
            tenant = hashlib.sha256(b'DFKVTENANT1' + len(namespace).to_bytes(8, 'little') + namespace).digest()[:8]
            digest = hashlib.sha256(b'DFKVKEY2' + len(namespace).to_bytes(8, 'little') + namespace +
                                    len(key).to_bytes(8, 'little') + key).digest()[:16]
            self.assertEqual((Path(temp) / 'run-a/oracle.stdout').read_text().splitlines()[0].split()[1],
                             (tenant + digest).hex())
            changed_plan = workload.generate(**dict(self.plan['config'], seed=123))
            variations = [(changed_plan, self.dirs, (10, 10, 10)),
                          (self.plan, list(reversed(self.dirs)), (10, 10, 10)),
                          (self.plan, self.dirs, (11, 10, 10))]
            for i, (plan, paths, weights) in enumerate(variations):
                other = probe.freeze_routes(Path(helper), plan, paths, Path(temp) / f'variation-{i}', weights=weights)
                with self.assertRaises(ValueError):
                    probe.check_pair(a, other)
            for field in ('server_visible_paths', 'weights', 'key_identity_sha256', 'map_sha256', 'plan_sha256'):
                changed = dict(b, **{field: [] if isinstance(b[field], list) else 'changed'})
                with self.subTest(field=field), self.assertRaises(ValueError):
                    probe.check_pair(a, changed)
            with self.assertRaises(FileExistsError):
                probe.freeze_routes(Path(helper), self.plan, self.dirs, Path(temp) / 'run-a')

    def test_actual_cpp_rejects_invalid_input_and_weights(self):
        helper = os.environ.get('DFKV_ROUTE_PROBE')
        if helper is None:
            self.skipTest('actual C++ helper supplied by CTest via DFKV_ROUTE_PROBE')
        command = [helper] + [v for p in self.dirs for v in (p, '10')]
        for text in ('', 'zz 11\n', '00 00 extra\n', '0 00\n', '00 \n'):
            with self.subTest(text=text):
                self.assertNotEqual(subprocess.run(command, input=text, text=True, capture_output=True).returncode, 0)
        command[-1] = '10suffix'
        self.assertNotEqual(subprocess.run(command, input='00 00\n', text=True, capture_output=True).returncode, 0)

    def test_oracle_malformed_and_nonzero_fail_before_output_success(self):
        with tempfile.TemporaryDirectory() as temp:
            helper = Path(temp) / 'helper'
            helper.write_text('not executed')
            for result in (subprocess.CompletedProcess([], 1, '', 'error'),
                           subprocess.CompletedProcess([], 0, '9 invalid\n', '')):
                with mock.patch.object(probe.subprocess, 'run', return_value=result):
                    with self.assertRaises(ValueError):
                        probe.freeze_routes(helper, self.plan, self.dirs, Path(temp) / ('out' + str(result.returncode)))
            with mock.patch.object(probe.subprocess, 'run', side_effect=subprocess.TimeoutExpired('helper', 60)):
                with self.assertRaises(subprocess.TimeoutExpired):
                    probe.freeze_routes(helper, self.plan, self.dirs, Path(temp) / 'timeout')

    def test_per_put_routing_checks_resident_gauge_not_cumulative_counter(self):
        def prom(values, puts=0, written=0, reads=0):
            return '\n'.join('dfkv_disk_objects{disk=' + json.dumps(p) + '} ' + str(n)
                             for p, n in zip(self.dirs, values)) + '\n' + '\n'.join(
                f'{key} {value}' for key, value in dict(dfkv_cache_put_total=puts,
                    dfkv_bytes_written_total=written, dfkv_slab_lifetime_read_success_total=reads,
                    dfkv_storage_healthy=1, dfkv_slab_healthy=1,
                    dfkv_cache_hit_total=0, dfkv_cache_miss_total=0,
                    dfkv_rdma_pull_requests_dispatched_total=0,
                    dfkv_rdma_pull_requests_terminal_total=0, dfkv_uring_reads_total=0).items()) + '\n' + ERROR_METRICS
        before = prom([0, 0, 0])
        after = prom([0, 1, 0], 1, 4096)
        probe.check_put_route(before, after, self.dirs, 1, 4096)
        for wrong in (prom([1, 0, 0], 1, 4096), prom([0, 2, 0], 1, 4096),
                      prom([0, 1, 0], 2, 4096), prom([0, 1, 0], 1, 4096, 1),
                      after.replace('dfkv_storage_healthy 1', 'dfkv_storage_healthy 0'),
                      after.replace('dfkv_cache_hit_total 0', 'dfkv_cache_hit_total 1')):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                probe.check_put_route(before, wrong, self.dirs, 1, 4096)
        for error_line in ERROR_METRICS.splitlines():
            for changed in (after.replace(error_line, error_line[:-1] + '1'),
                            after.replace(error_line + '\n', '')):
                with self.subTest(changed=changed), self.assertRaises((ValueError, RuntimeError)):
                    probe.check_put_route(before, changed, self.dirs, 1, 4096)
        for changed in (after + 'dfkv_errors_total{op="other",status="io"} 0\n',
                        after.replace(ERROR_METRICS, 'dfkv_errors_total 0\n')):
            with self.assertRaises(ValueError):
                probe.check_put_route(before, changed, self.dirs, 1, 4096)
        with self.assertRaises((ValueError, RuntimeError)):
            probe.check_put_route(before, '', self.dirs, 1, 4096)


    def test_captured_real_rdma_put_metric_contract(self):
        fixture = Path(__file__).parent / 'fixtures/route_qualification'
        dirs = [f'/data/disk{i}/cases/fixed-prefix-v1' for i in (1, 2, 3)]
        probe.check_put_route((fixture / 'before.prom').read_text(),
                              (fixture / 'after.prom').read_text(), dirs, 0, 4096)

    def test_qualification_put_only_close_and_failure_reports(self):
        helper = os.environ.get('DFKV_ROUTE_PROBE')
        if helper is None:
            self.skipTest('actual C++ helper supplied by CTest via DFKV_ROUTE_PROBE')
        with tempfile.TemporaryDirectory() as root:
            routes = Path(root) / 'routes'
            manifest = probe.freeze_routes(Path(helper), self.plan, self.dirs, routes)
            for failure in (None, 'initial', 'put', 'route', 'transport', 'close'):
                with self.subTest(failure=failure):
                    state = dict(puts=0, closed=False, values=[0, 0, 0])
                    def scrape():
                        return '\n'.join('dfkv_disk_objects{disk=' + json.dumps(path) + '} ' + str(n)
                            for path, n in zip(self.dirs, state['values'])) + '\n' + '\n'.join(
                            f'{key} {value}' for key, value in dict(dfkv_cache_put_total=state['puts'],
                            dfkv_bytes_written_total=4096 * state['puts'],
                            dfkv_slab_lifetime_read_success_total=0, dfkv_storage_healthy=1,
                            dfkv_slab_healthy=1,
                            dfkv_cache_hit_total=0, dfkv_cache_miss_total=0,
                            dfkv_rdma_pull_requests_dispatched_total=0,
                            dfkv_rdma_pull_requests_terminal_total=0, dfkv_uring_reads_total=0).items()) + '\n' + ERROR_METRICS
                    class Backend:
                        transport = 'tcp' if failure == 'transport' else 'rdma'
                        def put(inner, obj, value):
                            if failure == 'put':
                                raise RuntimeError('injected native PUT failure')
                            index = manifest['qualification_objects'][state['puts']]['disk_index']
                            state['values'][(index + (1 if failure == 'route' else 0)) % 3] += 1
                            state['puts'] += 1
                            return 'ack'
                        def close(inner):
                            state['closed'] = True
                            if failure == 'close':
                                raise RuntimeError('injected close failure')
                    directory = Path(root) / str(failure)
                    with mock.patch.object(probe.runtime, 'check_geometry',
                            side_effect=ValueError('dirty initial state') if failure == 'initial' else None) as initial:
                        if failure is None:
                            report = probe.qualify(Path(helper).parent / 'libdfkv.so', 'rdma', self.plan,
                                manifest, directory, routes_directory=routes,
                                backend_factory=lambda ns: Backend(), scrape=scrape)
                            self.assertTrue(report['passed'])
                            self.assertEqual(report['business_requests'], 0)
                            self.assertEqual(len(report['puts']), 9)
                            self.assertEqual(state['puts'], 9)
                        else:
                            with self.assertRaises((RuntimeError, ValueError)):
                                probe.qualify(Path(helper).parent / 'libdfkv.so', 'rdma', self.plan,
                                    manifest, directory, routes_directory=routes,
                                    backend_factory=lambda ns: Backend(), scrape=scrape)
                            report = json.loads((directory / 'report.json').read_text())
                            self.assertFalse(report['passed'])
                            self.assertTrue((directory / 'before.prom').is_file())
                            if failure == 'route':
                                self.assertTrue((directory / 'put-00.prom').is_file())
                                self.assertEqual(report['puts'][0]['terminal'], 'ack')
                                self.assertNotIn('route_checked', report['puts'][0])
                            if failure == 'put':
                                self.assertEqual(report['puts'][0]['terminal'], 'unknown')
                        initial.assert_called_once()
                    self.assertEqual(state['closed'], failure != 'initial')
            original = (routes / 'routes.bin').read_bytes()
            (routes / 'routes.bin').write_bytes(bytes([(original[0] + 1) % 3]) + original[1:])
            backend = mock.Mock()
            with self.assertRaises(ValueError):
                probe.qualify(Path(helper).parent / 'libdfkv.so', 'rdma', self.plan, manifest,
                              Path(root) / 'corrupt', routes_directory=routes, backend_factory=backend)
            backend.assert_not_called()
            self.assertFalse(json.loads((Path(root) / 'corrupt/report.json').read_text())['passed'])

    def test_qualification_rejects_changed_manifest_and_plan_before_native(self):
        for manifest in ({}, dict(schema='dfkv-fixed-disk-route-v1', route_fingerprint='bad')):
            with self.subTest(manifest=manifest), tempfile.TemporaryDirectory() as temp:
                backend = mock.Mock()
                directory = Path(temp) / 'out'
                with self.assertRaises(ValueError):
                    probe.qualify('unused', 'rdma', self.plan, manifest, directory,
                                  routes_directory=Path(temp), backend_factory=backend)
                backend.assert_not_called()
                self.assertFalse(json.loads((directory / 'report.json').read_text())['passed'])


if __name__ == '__main__':
    unittest.main()
