"""Resource staircase contracts; fake metrics are not native RDMA evidence."""
from contextlib import ExitStack
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'deploy/validation'))
import run_resource_staircase as runner


def report(workers=1):
    events = []
    for turn in range(runner.ROUNDS):
        key = b'cold\0' + turn.to_bytes(8, 'big')
        digest = hashlib.sha256(hashlib.shake_256(key).digest(runner.SIZE)).hexdigest()
        for worker in range(workers):
            start = turn * 100 + worker + 1
            events.append(dict(round=turn, worker=worker, status='hit', returned_status='hit',
                error=None, payload_sha256=digest, abi_started_ns=start, abi_finished_ns=start + 20))
    return dict(passed=True, errors=[], workers=workers, rounds=runner.ROUNDS, size=runner.SIZE,
        native_get_attempts=workers * runner.ROUNDS, native_get_hits=workers * runner.ROUNDS,
        native_get_errors=0, seed_put_attempts=runner.ROUNDS, seed_put_acks=runner.ROUNDS,
        seed_put_bytes=runner.ROUNDS * runner.SIZE, abi_peak_overlap=workers, events=events,
        handles=[dict(worker=index, closed=True, before='raw', quiescent='raw') for index in range(workers)])


def metrics(row, initial=False):
    count = runner.ROUNDS * row['workers']
    values = dict(dfkv_cache_put_total=runner.ROUNDS, dfkv_bytes_written_total=runner.ROUNDS*runner.SIZE,
        dfkv_cache_hit_total=count, dfkv_cache_miss_total=0,
        dfkv_rdma_pull_requests_dispatched_total=count,
        dfkv_slab_lifetime_read_success_total=count if row['policy']=='lifetime' else 0,
        dfkv_uring_reads_total=runner.ROUNDS, dfkv_uring_completions_total=runner.ROUNDS,
        dfkv_errors_total=0, dfkv_slab_metadata_ops_errors_total=0, dfkv_uring_init_fallbacks_total=0,
        dfkv_read_coalesced_total=count-runner.ROUNDS if row['coalescer'] else 0,
        dfkv_read_coalesce_leaders_total=runner.ROUNDS if row['coalescer'] else 0,
        dfkv_read_coalesce_timeouts_total=0, dfkv_read_coalesce_recur_total=0)
    values.update({name:0 for name in runner.QUIESCENT_METRICS})
    followers = count-runner.ROUNDS if row['coalescer'] else 0
    physical = runner.ROUNDS if row['coalescer'] or row['ram'] else count
    values['dfkv_uring_reads_total'] = values['dfkv_uring_completions_total'] = physical
    ram_hits = count-physical if row['ram'] else 0
    if row['ram']: values['dfkv_ram_hit_total'] = ram_hits
    transport = dict(unclassified=0, ram_hit=ram_hits-followers if row['ram'] else 0,
        disk_staging=physical if not row['ram'] else 0,
        disk_to_ram=physical if row['ram'] else 0,
        published_follower=followers if row['ram'] else 0,
        synchronous_fallback=followers if not row['ram'] else 0)
    fallback = dict(unclassified=0, ram_hit=0, disk=0, copy_leader=0,
                    copy_follower=followers if not row['ram'] else 0)
    for prefix, fields in [('source_',runner.runtime.SOURCES),
                           ('transport_',runner.runtime.TRANSPORTS),('',runner.runtime.OUTCOMES),
                           ('transport_fallback_',runner.runtime.FALLBACKS)]:
        for field in fields:
            value = (transport[field] if prefix=='transport_' else fallback[field] if prefix=='transport_fallback_'
                     else count if field in ('transport_grant','applied') else 0)
            values['dfkv_slab_lifetime_read_'+prefix+field+'_total'] = value if row['policy']=='lifetime' else 0
    text = '\n'.join(name+' '+str(0 if initial else value) for name,value in values.items())+'\n'
    text += 'dfkv_rdma_pull_requests_terminal_total{path="uring",result="success_nonempty"} '+str(0 if initial else count)+'\n'
    text += 'dfkv_rdma_pull_requests_terminal_total{path="uring",result="not_found"} 0\n'
    text += 'dfkv_storage_healthy 1\ndfkv_slab_healthy 1\n'
    return text


class StaircaseTest(unittest.TestCase):
    def test_matrix_covers_full_cross_product(self):
        rows = runner.plan()
        self.assertEqual(len(rows),24)
        self.assertEqual([row['case_id'] for row in rows],list(range(24)))
        self.assertEqual(len({(r['workers'],r['ram'],r['coalescer'],r['policy']) for r in rows}),24)
        self.assertEqual(len(runner.plan((16,))),8)
        self.assertTrue(all(row['max_reads']==2 for row in rows if row['policy']=='lifetime'))

    def test_invalid_worker_levels_before_native_work(self):
        for workers in [(),(0,),(17,),(True,),(1,1),'8']:
            with self.subTest(workers=workers),self.assertRaises(ValueError):
                runner.plan(workers)

    def test_recounts_event_denominators_payloads_and_overlap(self):
        for workers in (1,8,16):
            result=runner.check_report(report(workers),dict(workers=workers))
            self.assertEqual(result['native_get_attempts'],workers*8)
            self.assertEqual(result['abi_peak_overlap'],workers)

    def test_invalid_or_incomplete_report_rejected(self):
        original=report()
        changes=[('passed',False),('errors',['fault']),('native_get_hits',True),
                 ('seed_put_acks',7),('abi_peak_overlap',2),('events',[]),('handles',[])]
        for key,value in changes:
            data=deepcopy(original);data[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):runner.check_report(data,dict(workers=1))
        for field,value in [('round',True),('round',8),('worker',1),('status','error'),
                ('returned_status','miss'),('payload_sha256','bad'),('abi_finished_ns',0),('error','fault')]:
            data=deepcopy(original);data['events'][0][field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):runner.check_report(data,dict(workers=1))
        data=deepcopy(original);data['events'][1]=data['events'][0]
        with self.assertRaises(ValueError):runner.check_report(data,dict(workers=1))
        data=deepcopy(original);data['handles'][0]['closed']=False
        with self.assertRaises(ValueError):runner.check_report(data,dict(workers=1))

    def test_metrics_all_configs_logical_physical_and_followers(self):
        for row in runner.plan():
            result=runner.check_metrics(metrics(row,True),metrics(row),row)
            self.assertEqual(result['physical_reads'],8 if row['coalescer'] or row['ram'] else row['workers']*8)
            self.assertEqual(result['followers_observed'],row['workers']>1 and row['coalescer'])
            if row['policy']=='lifetime':
                self.assertEqual(result['logical_heat']['outcome']['applied'],row['workers']*8)

    def test_missing_error_and_nonquiescent_metrics_rejected(self):
        row=runner.plan((8,))[3];before=metrics(row,True);after=metrics(row)
        for old,new in [('dfkv_errors_total 0','dfkv_errors_total 1'),
                        ('dfkv_uring_reads_total 8','dfkv_uring_reads_total 9'),
                        ('result="success_nonempty"','result="error"'),
                        ('dfkv_rdma_dynamic_get_mr_active 0',''),
                        ('dfkv_rdma_dynamic_get_bytes_active 0','dfkv_rdma_dynamic_get_bytes_active 1'),
                        ('dfkv_slab_lifetime_read_applied_total 64','dfkv_slab_lifetime_read_applied_total 63')]:
            self.assertIn(old,after)
            with self.subTest(old=old),self.assertRaises((ValueError, RuntimeError)):
                runner.check_metrics(before,after.replace(old,new),row)

    def test_coalescer_timeout_is_not_success(self):
        row=runner.plan((8,))[3]
        with self.assertRaises(ValueError):runner.check_metrics(metrics(row,True),
            metrics(row).replace('dfkv_read_coalesce_timeouts_total 0','dfkv_read_coalesce_timeouts_total 1'),row)

    def test_coalescer_recurrence_is_retained_not_an_error(self):
        row=runner.plan((8,))[3]
        result=runner.check_metrics(metrics(row,True),metrics(row).replace(
            'dfkv_read_coalesce_recur_total 0','dfkv_read_coalesce_recur_total 26'),row)
        self.assertEqual(result['convoy']['read_coalesce_recur'],26)

    def test_legal_copy_fallback_and_published_ram_followers(self):
        # Hand-transcribed historical probeR2 case3/7 totals; no dependency on
        # private artifacts. These are valid paths, not TCP or uring fallback.
        row=runner.plan((8,))[3]
        after=metrics(row)
        for old,new in [('dfkv_uring_reads_total 8','dfkv_uring_reads_total 53'),
                        ('dfkv_uring_completions_total 8','dfkv_uring_completions_total 53'),
                        ('transport_disk_staging_total 8','transport_disk_staging_total 53'),
                        ('transport_synchronous_fallback_total 56','transport_synchronous_fallback_total 11'),
                        ('transport_fallback_copy_leader_total 0','transport_fallback_copy_leader_total 1'),
                        ('transport_fallback_copy_follower_total 56','transport_fallback_copy_follower_total 10'),
                        ('dfkv_read_coalesced_total 56','dfkv_read_coalesced_total 10')]:
            self.assertIn(old,after);after=after.replace(old,new)
        result=runner.check_metrics(metrics(row,True),after,row)
        self.assertEqual(result['logical_heat']['fallback']['copy_leader'],1)
        self.assertEqual(result['physical_reads'],53)
        row=runner.plan((8,))[7]
        after=metrics(row).replace('transport_ram_hit_total 0','transport_ram_hit_total 53').replace(
            'transport_published_follower_total 56','transport_published_follower_total 3').replace(
            'dfkv_read_coalesced_total 56','dfkv_read_coalesced_total 3')
        result=runner.check_metrics(metrics(row,True),after,row)
        self.assertEqual(result['logical_heat']['transport']['ram_hit'],53)
        self.assertEqual(result['logical_heat']['transport']['published_follower'],3)

    def test_balanced_but_wrong_transport_partition_rejected(self):
        row=runner.plan((8,))[3]
        before,after=metrics(row,True),metrics(row)
        corrupted=after.replace('transport_disk_staging_total 8','transport_disk_staging_total 9').replace(
            'transport_synchronous_fallback_total 56','transport_synchronous_fallback_total 55')
        with self.assertRaises(ValueError):runner.check_metrics(before,corrupted,row)
        ram_row=runner.plan((8,))[7]
        with self.assertRaises(ValueError):runner.check_metrics(metrics(ram_row,True),metrics(ram_row).replace(
            'dfkv_ram_hit_total 56','dfkv_ram_hit_total 55'),ram_row)
        with self.assertRaises(ValueError):runner.check_metrics(before,after.replace(
            'transport_fallback_copy_follower_total 56','transport_fallback_copy_follower_total 55'),row)

    def test_sample_gaps_are_observed_not_target_period(self):
        result=runner.sampling_summary([dict(started_monotonic_sec=x) for x in (1,1.3,2)])
        self.assertAlmostEqual(result['max_observed_gap_sec'],.7)
        self.assertIsNone(runner.sampling_summary([dict(started_monotonic_sec=1)])['max_observed_gap_sec'])
        for starts in [[],[2,1],[float('nan')],[True]]:
            with self.assertRaises(ValueError):runner.sampling_summary([dict(started_monotonic_sec=x) for x in starts])

    def test_quiescent_wait_keeps_raw_and_is_bounded(self):
        text='\n'.join(name+' 0' for name in runner.QUIESCENT_METRICS)+'\n'
        busy=text.replace('dfkv_uring_inflight 0','dfkv_uring_inflight 1')
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(runner.runtime.baseline,'_scrape',side_effect=[busy,text]),mock.patch.object(runner.time,'sleep'):
                self.assertEqual(runner.quiescent_snapshot(Path(directory)),text)
            self.assertEqual((Path(directory)/'quiescent-000.prom').read_text(),busy)
            self.assertEqual((Path(directory)/'quiescent-001.prom').read_text(),text)
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(runner.runtime.baseline,'_scrape',return_value=busy),self.assertRaises(ValueError):
                runner.quiescent_snapshot(Path(directory),timeout=0)

    def test_invalid_arguments_never_launch_child(self):
        with mock.patch.object(runner.subprocess,'Popen') as popen:
            for kwargs in [dict(tag='bad/slash'),dict(tag='ok',workers=(0,))]:
                with self.assertRaises(ValueError):runner.run('/bad',[], '/bad',**kwargs)
            popen.assert_not_called()

    def test_client_failure_stops_owned_server_and_preserves_receipt(self):
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            root = Path(directory)
            build = root / 'build'; build.mkdir()
            for name in ('dfkv_server', 'libdfkv.so'):
                (build / name).write_text('binary')
            roots = [root / str(index) for index in range(3)]
            for path in roots: path.mkdir()
            output = root / 'output'
            row = runner.plan((1,))[0]
            server = mock.Mock(pid=123)
            server.poll.return_value = None
            def stop(child):
                self.assertIs(child, server)
                child.poll.return_value = 0
            def fail(command, env, log, sampler, **kwargs):
                kwargs['receipt'].update(state='failed_reaped', pid=456, exit=-15, reaped=True)
                raise TimeoutError('real client deadline represented by helper receipt')
            patches = [(runner, 'plan', dict(return_value=[row])),
                       (runner.runtime.common, 'guest_paths', dict(return_value=(roots, output))),
                       (runner.runtime, 'preflight', dict(return_value={'passed':True})),
                       (runner, '_tools', dict(return_value={'tool':'frozen'})),
                       (runner.runtime.quick, 'check_ports', dict(return_value=None)),
                       (runner.subprocess, 'Popen', dict(return_value=server)),
                       (runner.runtime.baseline, '_ready', dict(return_value='before')),
                       (runner.runtime, 'check_startup', dict(return_value=None)),
                       (runner.runtime, 'check_geometry', dict(return_value=None)),
                       (runner.runtime.matrix_resources, 'snapshot', dict(return_value={})),
                       (runner.runtime, 'Sampler', dict(return_value=mock.Mock())),
                       (runner.runtime.mixed, 'run_client', dict(side_effect=fail)),
                       (runner.runtime.common, 'stop_owned', dict(side_effect=stop))]
            for owner, name, kwargs in patches:
                stack.enter_context(mock.patch.object(owner, name, **kwargs))
            original_interval = runner.runtime.mixed.SAMPLE_INTERVAL_SEC
            result = runner.run(build, roots, output, 'test')
            self.assertEqual(runner.runtime.mixed.SAMPLE_INTERVAL_SEC, original_interval)
            self.assertFalse(result['passed'])
            self.assertEqual(row['state'],'failed')
            self.assertTrue(row['server_reaped'])
            self.assertTrue(row['client_process']['reaped'])
            self.assertIn('TimeoutError',result['errors'][0])
            saved = json.loads((output/'matrix.json').read_text())
            self.assertEqual(saved['cases'][0]['client_process']['exit'],-15)

    def test_real_sleeping_client_deadline_is_reaped(self):
        class Sampler:
            def sample(self):
                pass
        receipt = {}
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(TimeoutError):
                runner.runtime.mixed.run_client(
                    [sys.executable, '-c', 'import time; time.sleep(10)'],
                    os.environ.copy(), Path(directory)/'client.log', Sampler(),
                    timeout=.01, receipt=receipt)
        self.assertTrue(receipt['reaped'])
        self.assertIsNotNone(receipt['exit'])
        with self.assertRaises(ChildProcessError):
            os.waitpid(receipt['pid'], os.WNOHANG)

    def test_tool_drift_fails_before_first_spawn(self):
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            root = Path(directory); build = root / 'build'; build.mkdir()
            for name in ('dfkv_server', 'libdfkv.so'):
                (build/name).write_text('binary')
            roots = [root/str(index) for index in range(3)]
            for path in roots: path.mkdir()
            output = root/'output'
            stack.enter_context(mock.patch.object(runner, 'plan', return_value=runner.plan((1,))[:1]))
            stack.enter_context(mock.patch.object(runner.runtime.common, 'guest_paths', return_value=(roots,output)))
            stack.enter_context(mock.patch.object(runner.runtime, 'preflight', return_value={'passed':True}))
            stack.enter_context(mock.patch.object(runner, '_tools', side_effect=[{'tool':'old'},{'tool':'new'}]))
            popen = stack.enter_context(mock.patch.object(runner.subprocess,'Popen'))
            result = runner.run(build, roots, output, 'test')
            self.assertFalse(result['passed'])
            self.assertIn('drift',result['errors'][0])
            popen.assert_not_called()


if __name__=='__main__':
    unittest.main()
