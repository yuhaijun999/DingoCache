"""Resource metric scope, exact-label parsing and point-in-time budget checks."""
import copy
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'deploy/validation'))
import boundary_resources
import matrix_resources as resources


def metrics(catalog, *, ram_labels=''):
    lines = []
    for name in catalog:
        lines.append('# TYPE ' + name + ' gauge')
        labels = [ram_labels] if name in resources.RAM_GAUGES else ['']
        if name == 'dfkv_rdma_connection_bytes':
            labels = ['{class="data"}', '{class="control"}', '{class="lease_put_inflight"}']
        elif name == 'dfkv_rdma_client_registered_slot_bytes_budget':
            labels = ['{kind="used"}', '{kind="limit"}']
        for label in labels:
            lines.append(name + label + ' 1024')
    return '\n'.join(lines) + '\n'


def server(ram=False, labels=''):
    return metrics(resources.SERVER_GAUGES) + (metrics(resources.RAM_GAUGES, ram_labels=labels) if ram else '')


class MatrixResourcesTest(unittest.TestCase):
    def test_server_records_each_label_and_raw_value_without_total_inference(self):
        observed = resources.snapshot(server(), ram_enabled=False)
        self.assertIsNone(observed['total_mr_bytes'])
        self.assertEqual(observed['ram_metrics'], 'absent-by-disabled-contract')
        self.assertEqual(set(observed['gauges']), set(resources.SERVER_GAUGES))
        family = observed['gauges']['dfkv_rdma_connection_bytes']
        self.assertEqual(family['unit'], 'bytes')
        self.assertEqual([row['label_values']['class'] for row in family['samples']],
                         ['data', 'control', 'lease_put_inflight'])
        self.assertEqual(family['samples'][0]['raw_value'], '1024')
        self.assertEqual(family['samples'][0]['value'], 1024)
        self.assertTrue(any('overlap' in item for item in observed['limitations']))

    def test_ram_enabled_requires_all_five_families_one_consistent_identity(self):
        for labels in ('', '{node="worker",group="g"}', '{node="a\\"b",group="g\\n"}'):
            observed = resources.snapshot(server(True, labels), ram_enabled=True)
            self.assertEqual(observed['ram_metrics'], 'measured')
            self.assertEqual(observed['gauges']['dfkv_ram_arena_bytes']['samples'][0]['labels'], labels)
        text = server(True).replace('dfkv_ram_arena_bytes 1024\n', '')
        with self.assertRaises(ValueError):
            resources.snapshot(text, ram_enabled=True)
        text = server(True, '{node="a",group="g"}').replace(
            'dfkv_ram_used_bytes{node="a",group="g"}', 'dfkv_ram_used_bytes{node="b",group="g"}')
        with self.assertRaisesRegex(ValueError, 'identity changed'):
            resources.snapshot(text, ram_enabled=True)

    def test_ram_disabled_never_turns_present_metrics_into_absent_or_zero(self):
        with self.assertRaisesRegex(ValueError, 'while RAM disabled'):
            resources.snapshot(server(True), ram_enabled=False)
        for value in (0, 1, 'on', None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                resources.snapshot(server(), ram_enabled=value)

    def test_exact_large_integer_preserved_without_float_rounding(self):
        value = '18446744073709551615'
        text = server().replace('dfkv_rdma_recv_segment_bytes 1024',
                                'dfkv_rdma_recv_segment_bytes ' + value)
        row = resources.snapshot(text, ram_enabled=False)['gauges']['dfkv_rdma_recv_segment_bytes']['samples'][0]
        self.assertEqual(row['value'], 18446744073709551615)
        self.assertEqual(row['raw_value'], value)

    def test_nonfinite_negative_fractional_or_malformed_known_gauge_rejected(self):
        for value in ('NaN', '+Inf', '-Inf', '-1', '1.5', '1e3', '1024 9', ''):
            text = server().replace('dfkv_rdma_recv_segment_bytes 1024',
                                    'dfkv_rdma_recv_segment_bytes ' + value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                resources.snapshot(text, ram_enabled=False)

    def test_missing_duplicate_or_counter_type_rejected(self):
        base = server()
        name = 'dfkv_rdma_recv_segment_bytes'
        variants = [base.replace(name + ' 1024\n', ''), base + name + ' 1024\n',
                    base.replace('# TYPE ' + name + ' gauge\n', ''),
                    base.replace('# TYPE ' + name + ' gauge', '# TYPE ' + name + ' counter'),
                    base + '# TYPE ' + name + ' gauge\n']
        for text in variants:
            with self.subTest(text=text[-80:]), self.assertRaises(ValueError):
                resources.snapshot(text, ram_enabled=False)

    def test_missing_extra_or_duplicate_connection_labels_rejected(self):
        for text in (server().replace('{class="control"} 1024\n', '{class="extra"} 1024\n'),
                     server().replace('{class="control"} 1024\n', '{class="data"} 1024\n'),
                     server() + 'dfkv_rdma_connection_bytes{class="extra"} 1024\n'):
            with self.subTest(text=text[-80:]), self.assertRaises(ValueError):
                resources.snapshot(text, ram_enabled=False)

    def test_ram_malformed_extra_identity_or_multiple_nodes_rejected(self):
        for labels in ('{}', '{node="a",node="b"}', '{node="a"}', '{group="g",}',
                       '{node="a",group="x\\q"}', '{node="a",group="g",extra="x"}'):
            with self.subTest(labels=labels), self.assertRaises(ValueError):
                resources.snapshot(server(True, labels), ram_enabled=True)
        text = server(True) + 'dfkv_ram_used_bytes{node="a",group="b"} 0\n'
        with self.assertRaisesRegex(ValueError, 'one RAM node'):
            resources.snapshot(text, ram_enabled=True)

    def test_unrelated_metrics_are_not_misidentified_by_prefix(self):
        text = server() + 'dfkv_ram_arena_bytes_other NaN\n' + 'dfkv_rdma_recv_segment_bytes_total -1\n'
        self.assertEqual(resources.snapshot(text, ram_enabled=False)['ram_metrics'],
                         'absent-by-disabled-contract')

    def test_client_contract_is_separate_and_keeps_budget_labels(self):
        observed = resources.client_snapshot(metrics(resources.CLIENT_GAUGES))
        self.assertIsNone(observed['total_mr_bytes'])
        self.assertEqual(len(observed['gauges']['dfkv_rdma_client_registered_slot_bytes_budget']['samples']), 2)
        with self.assertRaises(ValueError):
            resources.client_snapshot(server())
        text = metrics(resources.CLIENT_GAUGES).replace('{kind="limit"}', '{kind="used"}')
        with self.assertRaises(ValueError):
            resources.client_snapshot(text)

    def test_process_context_reuses_exact_identity_contract_not_vm_lck_as_mr(self):
        row = boundary_resources.ProcessSampler(os.getpid(), 'client').sample()
        observed = resources.snapshot(server(), ram_enabled=False, process_rows=[row])
        process = observed['process_observations']['roles']['client'][0]
        self.assertEqual(process['pid'], os.getpid())
        self.assertIsNone(observed['total_mr_bytes'])
        bad = copy.deepcopy(row)
        bad['resource']['vm_lck_kib'] = -1
        with self.assertRaises(ValueError):
            resources.snapshot(server(), ram_enabled=False, process_rows=[bad])


class MatrixPreflightTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.paths = [self.root / 'a', self.root / 'b']
        for path in self.paths:
            path.mkdir()
        self.meminfo = self.root / 'meminfo'
        self.meminfo.write_text('MemTotal: 8192 kB\nMemAvailable: 4096 kB\n')
        self.vfs = SimpleNamespace(f_frsize=1024, f_bavail=100, f_flag=0)

    def run_check(self, **kwargs):
        args = dict(memory_required_bytes=2048*1024, memory_reserve_bytes=2048*1024,
                    disk_required_bytes=40*1024, disk_reserve_bytes=20*1024,
                    meminfo_path=self.meminfo)
        args.update(kwargs)
        with mock.patch.object(resources.os, 'statvfs', return_value=self.vfs):
            return resources.preflight(self.paths, **args)

    def test_exact_budget_boundary_and_shared_filesystem_not_double_free(self):
        observed = self.run_check()
        self.assertTrue(observed['passed'])
        self.assertEqual(len(observed['filesystems']), 1)
        disk = observed['filesystems'][0]
        self.assertEqual(disk['available_bytes'], 100*1024)
        self.assertEqual(disk['required_bytes'], 80*1024)
        self.assertEqual(disk['reserve_bytes'], 20*1024)
        self.assertEqual(len(disk['roots']), 2)
        self.assertTrue(observed['memory']['passed'])

    def test_one_byte_over_memory_or_disk_budget_rejected_with_report(self):
        memory = self.run_check(memory_required_bytes=2048*1024+1)
        self.assertFalse(memory['passed'])
        self.assertFalse(memory['memory']['passed'])
        disk = self.run_check(disk_required_bytes=40*1024+1)
        self.assertFalse(disk['passed'])
        self.assertFalse(disk['filesystems'][0]['passed'])

    def test_readonly_filesystem_is_not_writable_budget(self):
        self.vfs.f_flag = os.ST_RDONLY
        self.assertFalse(self.run_check()['passed'])

    def test_same_filesystem_uses_minimum_observed_free_space(self):
        second = SimpleNamespace(f_frsize=1024, f_bavail=99, f_flag=0)
        args = dict(memory_required_bytes=0, memory_reserve_bytes=0,
                    disk_required_bytes=40*1024, disk_reserve_bytes=20*1024,
                    meminfo_path=self.meminfo)
        with mock.patch.object(resources.os, 'statvfs', side_effect=[self.vfs, second]):
            observed = resources.preflight(self.paths, **args)
        self.assertEqual(observed['filesystems'][0]['available_bytes'], 99*1024)
        self.assertFalse(observed['passed'])

    def test_distinct_filesystems_have_separate_free_pools_and_reserves(self):
        original_stat = Path.stat
        def filesystem_stat(path, *args, **kwargs):
            observed = original_stat(path, *args, **kwargs)
            return SimpleNamespace(st_dev=11 if path == self.paths[0] else 22,
                                   st_mode=observed.st_mode)
        with mock.patch.object(Path, 'stat', filesystem_stat):
            observed = self.run_check(disk_required_bytes=80*1024)
        self.assertTrue(observed['passed'])
        self.assertEqual(len(observed['filesystems']), 2)
        self.assertEqual({row['device'] for row in observed['filesystems']}, {11, 22})
        self.assertTrue(all(row['required_bytes'] == 80*1024 and
                            row['reserve_bytes'] == 20*1024
                            for row in observed['filesystems']))

    def test_memavailable_missing_duplicate_wrong_units_or_negative_rejected(self):
        for text in ('MemTotal: 4096 kB\n', 'MemAvailable: 4 MB\n',
                     'MemAvailable: -1 kB\n', 'MemAvailable: NaN kB\n',
                     'MemAvailable: 1 kB\nMemAvailable: 2 kB\n'):
            self.meminfo.write_text(text)
            with self.subTest(text=text), self.assertRaises(ValueError):
                self.run_check()

    def test_budget_types_and_roots_are_strict_no_directories_created(self):
        for key in ('memory_required_bytes', 'memory_reserve_bytes',
                    'disk_required_bytes', 'disk_reserve_bytes'):
            for value in (True, -1, 1.5, '1', None):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    self.run_check(**{key: value})
        for paths in ([], [self.paths[0], self.paths[0]], [self.meminfo]):
            old = self.paths
            self.paths = paths
            try:
                with self.assertRaises(ValueError):
                    self.run_check()
            finally:
                self.paths = old
        missing = self.root / 'not-created'
        self.paths = [missing]
        with self.assertRaises(FileNotFoundError):
            self.run_check()
        self.assertFalse(missing.exists())

    def test_invalid_statvfs_and_permission_failure_not_zero(self):
        for field, value in [('f_frsize', 0), ('f_bavail', -1)]:
            original = getattr(self.vfs, field)
            setattr(self.vfs, field, value)
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.run_check()
            setattr(self.vfs, field, original)
        with mock.patch.object(Path, 'read_text', side_effect=PermissionError('denied')):
            with self.assertRaises(PermissionError):
                self.run_check()


if __name__ == '__main__':
    unittest.main()
