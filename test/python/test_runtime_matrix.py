"""Runtime matrix contracts, native accounting and owned-process fail-stop tests."""
from contextlib import ExitStack
import json
from pathlib import Path
import os
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'deploy/validation'))
import run_runtime_matrix as runner
from test_prefix_mixed_runner import fixture as mixed_fixture


def row(ram=False, coalescer=False, policy='lifetime', reads=2):
    return dict(ram=ram, coalescer=coalescer, policy=policy,
                max_reads=reads if policy == 'lifetime' else None)


def startup(config):
    env = runner.environment(config)
    expected = dict(DFKV_PUT_ACK_MODE='disk', DFKV_SERVER_URING='on',
                    DFKV_RAM_TIER=env['DFKV_RAM_TIER'],
                    DFKV_READ_COALESCE='on' if config['coalescer'] else 'off',
                    DFKV_SLAB_RECLAIM_MS='0', DFKV_SLAB_EVICT_LOW_PCT='0',
                    DFKV_SLAB_EVICT_HIGH_PCT='0', disk_eviction_requested=config['policy'],
                    disk_eviction_effective=config['policy'])
    scores = dict(DFKV_SLAB_LIFE_BASE_SEC='604800', DFKV_SLAB_LIFE_READ_BONUS_SEC='302400',
                  DFKV_SLAB_LIFE_MAX_READS=str(config['max_reads']), DFKV_SLAB_PROTECT_SEC='180',
                  DFKV_SLAB_PROTECT_SLOWDOWN='4', DFKV_SLAB_KEEP_SCORE_SEC='475200',
                  DFKV_SLAB_BUCKET_SEC='400000', DFKV_SLAB_BUCKET_COUNT='64',
                  DFKV_SLAB_PROTECT_BOOST_SEC=str(604800+302400*(config['max_reads'] or 0)))
    expected.update({key: value if config['policy'] == 'lifetime' else 'inactive'
                     for key, value in scores.items()})
    if config['ram']:
        for key in ('DFKV_RAM_WRITE_MODE', 'DFKV_RAM_TIER_BYTES', 'DFKV_RAM_TIER_EXTENT_BYTES',
                    'DFKV_RAM_TIER_LARGE_RESERVE_BYTES', 'DFKV_RAM_RECLAIM_MS',
                    'DFKV_RAM_TIER_SHARDS', 'DFKV_RAM_FLUSH_THREADS'):
            expected[key] = env[key]
    return '\n'.join(key + ' = ' + value + ' (fixture)' for key, value in expected.items())


def metrics(config, dirs, initial=False, capacity_bytes=runner.CAPACITY_BYTES):
    text = mixed_fixture(config['policy'], dirs, 'class-pressure', initial)
    if capacity_bytes != runner.CAPACITY_BYTES:
        text = text.replace('} 4294967296\n', '} '+str(capacity_bytes//3)+'\n')
    physical = 12 if config['ram'] else 17
    for name in ('dfkv_uring_reads_total', 'dfkv_uring_completions_total'):
        if not initial:
            text = text.replace(name+' 17', name+' '+str(physical))
    extra = dict(dfkv_cache_hit_total=17, dfkv_cache_miss_total=3,
                 dfkv_rdma_pull_decided_responses_unposted_total=0,
                 dfkv_read_coalesce_leaders_total=physical if config['coalescer'] else 0,
                 dfkv_read_coalesced_total=0, dfkv_read_coalesce_timeouts_total=0,
                 dfkv_read_coalesce_recur_total=0)
    for source in runner.SOURCES:
        extra['dfkv_slab_lifetime_read_source_'+source+'_total'] = (
            17 if config['policy']=='lifetime' and source=='transport_grant' else 0)
    for source in runner.TRANSPORTS:
        value = (physical if source == ('disk_to_ram' if config['ram'] else 'disk_staging') else
                 5 if config['ram'] and source == 'ram_hit' else 0)
        extra['dfkv_slab_lifetime_read_transport_'+source+'_total'] = value if config['policy']=='lifetime' else 0
    for source in runner.OUTCOMES:
        extra['dfkv_slab_lifetime_read_'+source+'_total'] = (17 if source=='applied' and config['policy']=='lifetime' else 0)
    for source in runner.FALLBACKS:
        extra['dfkv_slab_lifetime_read_transport_fallback_'+source+'_total'] = 0
    for name, value in extra.items():
        text += name+' '+str(0 if initial else value)+'\n'
    # The existing fixture has per-path metadata errors but no independent
    # family header, which is legal Prometheus exposition for this oracle.
    if config['ram']:
        for name, value in dict(dfkv_ram_budget_bytes=runner.RAM_BYTES,
                                dfkv_ram_arena_bytes=runner.RAM_BYTES, dfkv_ram_large_budget_bytes=0,
                                dfkv_ram_healthy=1, dfkv_ram_dirty_objects=0,
                                dfkv_ram_flush_backlog=0).items():
            text += name+' '+str(value)+'\n'
        for name, value in [('dfkv_ram_hit_total',5), ('dfkv_ram_promoted_total',12)]:
            text += name+' '+str(0 if initial else value)+'\n'
    return text


class RuntimeMatrixTest(unittest.TestCase):
    def setUp(self):
        self.dirs = ['/data/disk'+str(i)+'/cases/a' for i in (1,2,3)]
        self.summary = dict(native=dict(get_hits=17, get_misses=3, get_attempts=20,
                            get_errors=0, get_unknown=0, put_acks=100, put_attempts=100,
                            put_errors=0, put_unknown=0, put_bytes=409600))

    def test_twenty_case_matrix_all_configs_and_reverse(self):
        rows = runner.plan()
        self.assertEqual(len(rows),20)
        self.assertEqual(len({(r['ram'],r['coalescer'],r['policy'],r['max_reads']) for r in rows}),20)
        self.assertEqual([r['max_reads'] for r in rows[:5]],[None,1,2,4,63])
        self.assertEqual([r['max_reads'] for r in runner.plan(reverse=True)[:5]],[63,4,2,1,None])
        self.assertEqual(len(runner.plan((2,),((True,False),))),2)
        self.assertEqual([r['case_id'] for r in rows],list(range(20)))

    def test_invalid_matrix_rejected(self):
        for kwargs in [dict(max_reads=()),dict(max_reads=(64,)),dict(combinations=()),
                       dict(combinations=((0,False),)),dict(combinations=((True,False),)*2),
                       dict(combinations=((False,),)),dict(reverse=1)]:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError): runner.plan(**kwargs)

    def test_isolated_environment_with_small_explicit_ram(self):
        with mock.patch.dict(runner.os.environ,{'DFKV_PUT_ACK_MODE':'ram','DFKV_SLAB_PROTECT_SEC':'1'},clear=True):
            env=runner.environment(row(True,True))
        self.assertEqual(env['DFKV_PUT_ACK_MODE'],'disk')
        self.assertEqual(env['DFKV_RAM_WRITE_MODE'],'writearound')
        self.assertEqual(env['DFKV_RAM_TIER_BYTES'],str(runner.RAM_BYTES))
        self.assertEqual(env['DFKV_RAM_TIER_SHARDS'],'1')
        self.assertEqual(env['DFKV_RDMA'],'1')
        self.assertNotIn('DFKV_SLAB_PROTECT_SEC',env)
        with self.assertRaises(ValueError):runner.environment(dict(row(),ram=1))

    def test_exact_startup_all_configs_no_canonicalization(self):
        for ram,coalescer in runner.COMBINATIONS:
            for policy in ('legacy','lifetime'):
                config=row(ram,coalescer,policy)
                text=startup(config)
                runner.check_startup(text,config)
                for key in ('DFKV_RAM_TIER','DFKV_READ_COALESCE','DFKV_SLAB_BUCKET_COUNT'):
                    with self.subTest(key=key),self.assertRaises(ValueError):
                        runner.check_startup(text.replace(key+' = ',key+' = WRONG'),config)
                with self.assertRaises(ValueError):runner.check_startup(text+'\nDFKV_RAM_TIER = off (duplicate)',config)

    def test_native_ram_and_physical_io_are_separate_denominators(self):
        for ram,coalescer in runner.COMBINATIONS:
            for policy in ('legacy','lifetime'):
                config=row(ram,coalescer,policy)
                result=runner.check_metrics(metrics(config,self.dirs,True),metrics(config,self.dirs),config,self.summary,self.dirs)
                self.assertEqual(result['physical_uring_reads'],12 if ram else 17)
                self.assertEqual(result['ram_hits'],5 if ram else 0)
                if policy=='lifetime':self.assertEqual(result['logical_heat']['sources']['transport_grant'],17)

    def test_invalid_native_terminal_denominators_rejected(self):
        config=row(True,True)
        before,after=metrics(config,self.dirs,True),metrics(config,self.dirs)
        for name,value in [('get_unknown',1),('get_attempts',21),('get_hits',True),('put_errors',1),('put_bytes',-1)]:
            bad=dict(native=dict(self.summary['native']));bad['native'][name]=value
            with self.subTest(name=name),self.assertRaises(ValueError):runner.check_metrics(before,after,config,bad,self.dirs)

    def test_wrong_source_heat_and_physical_partitions_rejected(self):
        config=row(True,True)
        before,after=metrics(config,self.dirs,True),metrics(config,self.dirs)
        for old,new in [('dfkv_uring_reads_total 12','dfkv_uring_reads_total 17'),
                        ('dfkv_ram_hit_total 5','dfkv_ram_hit_total 4'),
                        ('dfkv_slab_lifetime_read_transport_ram_hit_total 5','dfkv_slab_lifetime_read_transport_ram_hit_total 4'),
                        ('dfkv_slab_lifetime_read_source_transport_grant_total 17','dfkv_slab_lifetime_read_source_transport_grant_total 16'),
                        ('dfkv_slab_lifetime_read_transport_fallback_disk_total 0','dfkv_slab_lifetime_read_transport_fallback_disk_total 1')]:
            with self.subTest(old=old),self.assertRaises(ValueError):runner.check_metrics(before,after.replace(old,new),config,self.summary,self.dirs)

    def test_ram_effective_gauges_and_promotion_required(self):
        config=row(True,False)
        before,after=metrics(config,self.dirs,True),metrics(config,self.dirs)
        for old,new in [('dfkv_ram_budget_bytes 268435456','dfkv_ram_budget_bytes 1'),
                        ('dfkv_ram_healthy 1','dfkv_ram_healthy 0'),
                        ('dfkv_ram_dirty_objects 0','dfkv_ram_dirty_objects 1'),
                        ('dfkv_ram_promoted_total 12','dfkv_ram_promoted_total 0')]:
            with self.subTest(old=old),self.assertRaises(ValueError):runner.check_metrics(before,after.replace(old,new),config,self.summary,self.dirs)
        off=row()
        with self.assertRaises(ValueError):runner.check_metrics(metrics(off,self.dirs,True),metrics(off,self.dirs)+'dfkv_ram_arena_bytes 1\n',off,self.summary,self.dirs)

    def test_missing_duplicate_and_nonfinite_metric_rejected(self):
        config=row()
        before,after=metrics(config,self.dirs,True),metrics(config,self.dirs)
        for bad in [after.replace('dfkv_cache_hit_total 17\n',''),after+'dfkv_cache_hit_total 17\n',
                    after.replace('dfkv_cache_hit_total 17','dfkv_cache_hit_total NaN')]:
            with self.assertRaises((ValueError,RuntimeError)):runner.check_metrics(before,bad,config,self.summary,self.dirs)

    def test_disabled_coalescer_activity_and_enabled_no_leader_rejected(self):
        for enabled in (False,True):
            config=row(False,enabled)
            before,after=metrics(config,self.dirs,True),metrics(config,self.dirs)
            old='dfkv_read_coalesce_leaders_total '+('17' if enabled else '0')
            bad=after.replace(old,'dfkv_read_coalesce_leaders_total '+('0' if enabled else '1'))
            with self.assertRaises(ValueError):runner.check_metrics(before,bad,config,self.summary,self.dirs)

    def test_error_unposted_and_pressure_gate(self):
        config=row()
        before,after=metrics(config,self.dirs,True),metrics(config,self.dirs)
        for old,new in [('dfkv_errors_total 0','dfkv_errors_total 1'),
                        ('dfkv_rdma_pull_decided_responses_unposted_total 0','dfkv_rdma_pull_decided_responses_unposted_total 1'),
                        ('dfkv_evictions_total 64','dfkv_evictions_total 0'),
                        ('dfkv_slab_watermark_evictions_total 0','dfkv_slab_watermark_evictions_total 1')]:
            with self.subTest(old=old),self.assertRaises(ValueError):runner.check_metrics(before,after.replace(old,new),config,self.summary,self.dirs)

    def test_heat_outcomes_conserved_and_failures_not_applied(self):
        config=row(True,True)
        before,after=metrics(config,self.dirs,True),metrics(config,self.dirs)
        for old,new in [('dfkv_slab_lifetime_read_applied_total 17','dfkv_slab_lifetime_read_applied_total 16'),
                        ('dfkv_slab_lifetime_read_io_unhealthy_total 0','dfkv_slab_lifetime_read_io_unhealthy_total 1')]:
            with self.subTest(old=old),self.assertRaises(ValueError):runner.check_metrics(before,after.replace(old,new),config,self.summary,self.dirs)
        allowed=after.replace('dfkv_slab_lifetime_read_applied_total 17','dfkv_slab_lifetime_read_applied_total 16').replace('dfkv_slab_lifetime_read_race_lost_total 0','dfkv_slab_lifetime_read_race_lost_total 1')
        self.assertEqual(runner.check_metrics(before,allowed,config,self.summary,self.dirs)['logical_heat']['outcomes']['race_lost'],1)

    def test_mixed_actual_admission_bounds(self):
        config=row()
        before,after=metrics(config,self.dirs,True),metrics(config,self.dirs)
        with mock.patch.object(runner.mixed,'put_classes',return_value={1048576:60,2097152:40}):
            result=runner.check_admissions(before,after,{}, {})
            self.assertEqual(result['allocator_admissions'],{'1048576':60,'2097152':40})
            with self.assertRaises(ValueError):runner.check_admissions(before,after.replace('slot_size="1048576"} 60','slot_size="1048576"} 59'),{}, {})

    def test_sampler_preserves_raw_metric_identity_and_unknown_total_MR(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(runner.mixed,'Sampler') as metrics, \
                mock.patch.object(runner.matrix_resources,'snapshot',return_value={'total_mr_bytes':None}) as observe:
            metrics.return_value.rows=[{'file':'metrics-0000.prom','sha256':'actual-sha'}]
            (Path(tmp)/'metrics-0000.prom').write_text('raw fixture')
            sampler=runner.Sampler(tmp,os.getpid(),{'state':'exited'},True)
            sampler.sample()
            metrics.return_value.sample.assert_called_once()
            observe.assert_called_once_with('raw fixture',ram_enabled=True)
            record=json.loads((Path(tmp)/'registered-resource-samples.json').read_text())[0]
            self.assertIsNone(record['total_mr_bytes'])
            self.assertEqual(record['metrics_file'],'metrics-0000.prom')
            self.assertEqual(record['metrics_sha256'],'actual-sha')

    def _sampling_fixture(self, root, child):
        receipt={'state':'running','pid':child.pid}
        with mock.patch.object(runner.mixed,'Sampler') as metrics:
            metrics.return_value.rows=[{'file':'metrics-0000.prom','sha256':'actual-sha'}]
            (Path(root)/'metrics-0000.prom').write_text('raw fixture')
            sampler=runner.Sampler(root,os.getpid(),receipt,False)
        sampler.set_client_process(child)
        return sampler,receipt

    def _live_child(self, code='import time; time.sleep(60)'):
        child=subprocess.Popen([sys.executable,'-c',code],stdin=subprocess.DEVNULL,
                               stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        def cleanup():
            if child.poll() is None:child.terminate()
            child.wait(timeout=3)
        self.addCleanup(cleanup)
        return child

    def test_owned_client_exit_during_resource_read_is_recorded_not_zero(self):
        child=subprocess.Popen([sys.executable,'-c','import sys; sys.stdin.buffer.read(1)'],
                               stdin=subprocess.PIPE,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        def cleanup():
            child.stdin.close()
            if child.poll() is None:child.terminate()
            child.wait(timeout=3)
        self.addCleanup(cleanup)
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(runner.matrix_resources,'snapshot',return_value={'total_mr_bytes':None}):
            sampler,receipt=self._sampling_fixture(tmp,child)
            sampler.client=runner.resources.ProcessSampler(child.pid,'client')
            actual_sample=sampler.client.sample
            def exit_during_read():
                child.stdin.write(b'x');child.stdin.flush();child.wait(timeout=3)
                return actual_sample()
            sampler.client.sample=exit_during_read
            sampler.sample()
            self.assertEqual([r['role'] for r in sampler.rows],['server'])
            omission=receipt['resource_observation_omissions'][0]
            self.assertEqual(omission['pid'],child.pid)
            self.assertEqual(omission['observed_exit'],0)
            self.assertIn('error',omission)
            self.assertEqual(omission['scope'],'owned-client-exited-during-resource-observation-not-zero-usage')
            self.assertEqual(json.loads((Path(tmp)/'resource-samples.json').read_text()),sampler.rows)

    def test_alive_owned_client_resource_failure_still_fails_closed(self):
        child=self._live_child()
        with tempfile.TemporaryDirectory() as tmp:
            sampler,receipt=self._sampling_fixture(tmp,child)
            for error in (PermissionError('denied'),ValueError('owned process identity changed'),
                          RuntimeError('malformed /proc status')):
                sampler.client=SimpleNamespace(sample=mock.Mock(side_effect=error))
                with self.subTest(error=type(error).__name__),self.assertRaises(type(error)):sampler.sample()
            self.assertIsNone(child.poll())
            self.assertNotIn('resource_observation_omissions',receipt)
            self.assertEqual([r['role'] for r in sampler.rows],['server']*3)

    def test_live_owned_client_normal_resource_observation(self):
        child=self._live_child()
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(runner.matrix_resources,'snapshot',return_value={'total_mr_bytes':None}):
            sampler,receipt=self._sampling_fixture(tmp,child)
            sampler.sample()
            self.assertEqual([r['role'] for r in sampler.rows],['server','client'])
            self.assertEqual(sampler.rows[-1]['pid'],child.pid)
            self.assertNotIn('resource_observation_omissions',receipt)

    def test_owned_exit_after_valid_read_discards_uncommitted_resource_row(self):
        child=self._live_child()
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(runner.matrix_resources,'snapshot',return_value={'total_mr_bytes':None}):
            sampler,receipt=self._sampling_fixture(tmp,child)
            sampler.client=runner.resources.ProcessSampler(child.pid,'client')
            original=sampler.client.sample
            def valid_read_then_exit():
                value=original()
                child.terminate();child.wait(timeout=3)
                return value
            sampler.client.sample=valid_read_then_exit
            sampler.sample()
            self.assertEqual([r['role'] for r in sampler.rows],['server'])
            omission=receipt['resource_observation_omissions'][0]
            self.assertEqual(omission['observed_exit'],-15)
            self.assertEqual(omission['error'],'exit observed by postcheck; row conservatively omitted')

    def test_already_exited_owned_child_is_not_sampled_by_pid(self):
        child=self._live_child('raise SystemExit(0)')
        child.wait(timeout=3)
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(runner.matrix_resources,'snapshot',return_value={'total_mr_bytes':None}):
            sampler,receipt=self._sampling_fixture(tmp,child)
            sampler.client=SimpleNamespace(sample=mock.Mock())
            sampler.sample()
            sampler.client.sample.assert_not_called()
            self.assertEqual([r['role'] for r in sampler.rows],['server'])
            self.assertEqual(receipt['resource_observation_omissions'][0]['observed_exit'],0)

    def test_client_nonzero_exit_remains_failure_with_resource_omission(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(runner.mixed,'Sampler') as metrics, \
                mock.patch.object(runner.matrix_resources,'snapshot',return_value={'total_mr_bytes':None}):
            root=Path(tmp)
            metrics.return_value.rows=[{'file':'metrics-0000.prom','sha256':'actual-sha'}]
            (root/'metrics-0000.prom').write_text('raw fixture')
            receipt={}
            sampler=runner.Sampler(root,os.getpid(),receipt,False)
            process_factory=runner.resources.ProcessSampler
            def resource(pid,role):
                if role=='server':return process_factory(pid,role)
                def failure():
                    (root/'exit.flag').touch()
                    sampler.client_process.wait(timeout=3)
                    raise RuntimeError('owned client exited during observation')
                return SimpleNamespace(sample=failure,starttime_ticks=None)
            with mock.patch.object(runner.resources,'ProcessSampler',side_effect=resource):
                with self.assertRaises(subprocess.CalledProcessError):
                    runner.mixed.run_client([sys.executable,'-c',
                                             'import pathlib,time; p=pathlib.Path('+repr(str(Path(tmp)/'exit.flag'))+'); '
                                             '\nwhile not p.exists(): time.sleep(.01)\nraise SystemExit(7)'],
                                            os.environ.copy(),root/'client.log',sampler,receipt=receipt)
            self.assertEqual(receipt['exit'],7)
            self.assertTrue(receipt['reaped'])
            self.assertEqual(receipt['state'],'failed_exit')
            self.assertEqual(receipt['resource_observation_omissions'][0]['observed_exit'],7)

    def test_resource_preflight_pass_fail_and_explicit_budget(self):
        with mock.patch.object(runner.matrix_resources,'preflight',return_value={'passed':True}) as check:
            self.assertTrue(runner.preflight(self.dirs)['passed'])
            self.assertEqual(check.call_args.kwargs['disk_reserve_bytes'],6*1073741824)
            self.assertEqual(check.call_args.kwargs['memory_reserve_bytes'],2*1073741824)
        with mock.patch.object(runner.matrix_resources,'preflight',return_value={'passed':False}):
            with self.assertRaises(ValueError):runner.preflight(self.dirs)

    def test_invalid_run_never_touches_guest_or_process(self):
        with mock.patch.object(runner.common,'guest_paths') as paths:
            for kwargs in [dict(preset='bad'),dict(steps=0),dict(steps=True),dict(steps=1801)]:
                with self.subTest(kwargs=kwargs),self.assertRaises(ValueError):runner.run('/none',[],'/none','tag',**kwargs)
            with self.assertRaises(ValueError):runner.run('/none',[],'/none','../bad')
            paths.assert_not_called()

    def _run(self,failure=None,preset='smoke',capacity_bytes=runner.CAPACITY_BYTES):
        stack=ExitStack();self.addCleanup(stack.close)
        root=Path(stack.enter_context(tempfile.TemporaryDirectory()))
        build=root/'build';build.mkdir()
        for name in ('dfkv_server','libdfkv.so'):(build/name).write_bytes(b'fixture')
        roots=[root/str(i) for i in (1,2,3)]
        for path in roots:path.mkdir()
        output=root/'out'
        stack.enter_context(mock.patch.object(runner.common,'guest_paths',return_value=(roots,output)))
        stack.enter_context(mock.patch.object(runner.quick,'check_ports'))
        stack.enter_context(mock.patch.object(runner,'preflight',return_value=[]))
        stack.enter_context(mock.patch.object(runner,'check_geometry'))
        stack.enter_context(mock.patch.object(runner,'check_startup'))
        stack.enter_context(mock.patch.object(runner,'check_metrics',return_value={'physical':1}))
        stack.enter_context(mock.patch.object(runner,'check_admissions',return_value={'allocator_admissions':{}}))
        stack.enter_context(mock.patch.object(runner.baseline,'_ready',return_value='before'))
        stack.enter_context(mock.patch.object(runner.baseline,'_scrape',return_value='after'))
        stack.enter_context(mock.patch.object(runner.workload,'check',return_value=self.summary))
        stack.enter_context(mock.patch.object(runner,'_tools',return_value={'fixture':'same'}))
        sample=stack.enter_context(mock.patch.object(runner,'Sampler'))
        stack.enter_context(mock.patch.object(runner.matrix_resources,'snapshot',return_value={'total_mr_bytes':None}))
        sample.return_value.rows=[1];sample.return_value.metrics.rows=[1]
        stack.enter_context(mock.patch.object(runner.resources,'summarize',return_value={'roles':{'server':[1],'client':[] if failure=='resources' else [1]}}))
        processes=[]
        def spawn(command,**kwargs):
            child=mock.Mock(pid=101+len(processes),returncode=None)
            child.poll.side_effect=lambda:child.returncode
            def wait(timeout):child.returncode=0;return 0
            child.wait.side_effect=wait;processes.append(child);return child
        stack.enter_context(mock.patch.object(runner.subprocess,'Popen',side_effect=spawn))
        def client(command,env,log,sampler,*,timeout,receipt):
            frozen=json.loads((output/'frozen-matrix.json').read_text())
            self.assertTrue(all(r['state']=='not_attempted' for r in frozen['cases']))
            out=Path(command[command.index('--output')+1]);out.mkdir()
            (out/'report.json').write_text(json.dumps({'passed':True,'transport':'fake' if failure=='transport' else 'rdma'}))
            receipt.update(state='exited',pid=201,exit=0,reaped=True)
            if failure=='timeout':raise TimeoutError('fixture')
            if failure=='binary':(build/'libdfkv.so').write_bytes(b'changed')
            if failure=='matrix':(output/'frozen-matrix.json').write_text('{}')
            if failure=='early-exit':processes[-1].returncode=0
        clients=stack.enter_context(mock.patch.object(runner.mixed,'run_client',side_effect=client))
        result=runner.run(build,roots,output,'tag',preset=preset,capacity_bytes=capacity_bytes)
        return result,output,processes,clients

    def test_24GiB_actual_geometry_and_wrong_cap_rejected(self):
        config=row(True,True)
        capacity=2*runner.CAPACITY_BYTES
        before=metrics(config,self.dirs,True,capacity)
        after=metrics(config,self.dirs,False,capacity)
        result=runner.check_metrics(before,after,config,self.summary,self.dirs,capacity_bytes=capacity)
        self.assertEqual(result['physical_uring_reads'],12)
        runner.check_geometry(before,self.dirs,capacity,initial=True)
        for bad in [before.replace('} 8589934592\n','} 4294967296\n',1),
                    before.replace('dfkv_cache_put_total 0','dfkv_cache_put_total 1'),
                    before.replace('dfkv_disk_objects{disk="/data/disk1/cases/a"} 0','dfkv_disk_objects{disk="/data/disk1/cases/a"} 1')]:
            with self.assertRaises(ValueError):runner.check_geometry(bad,self.dirs,capacity,initial=True)
        with self.assertRaises(ValueError):runner.check_geometry(after,self.dirs,runner.CAPACITY_BYTES)
        self.assertEqual(runner.mixed.CAPACITY_BYTES,runner.CAPACITY_BYTES)

    def test_capacity_guard_and_24GiB_preflight_requirement(self):
        for value in (True,0,runner.CAPACITY_BYTES+1,3*runner.CAPACITY_BYTES):
            with self.assertRaises(ValueError):runner.check_capacity(value)
            with mock.patch.object(runner.common,'guest_paths') as guest,self.assertRaises(ValueError):
                runner.run('/none',[],'/none','tag',capacity_bytes=value)
            guest.assert_not_called()
        with mock.patch.object(runner.matrix_resources,'preflight',return_value={'passed':True}) as check:
            runner.preflight(self.dirs,2*runner.CAPACITY_BYTES)
            self.assertEqual(check.call_args.kwargs['disk_required_bytes'],8589934592)

    def test_24GiB_command_and_plan_frozen_before_native_spawn(self):
        result,output,processes,clients=self._run(capacity_bytes=2*runner.CAPACITY_BYTES)
        self.assertTrue(result['passed'])
        frozen=json.loads((output/'frozen-matrix.json').read_text())
        self.assertEqual(frozen['capacity_bytes'],25769803776)
        for config in result['cases']:
            self.assertEqual(config['command'][config['command'].index('--cap')+1],'25769803776')
        self.assertEqual(result['retained_capacity_upper_bound_per_disk'],20*8589934592)

    def test_complete_matrix_freeze_unique_dirs_and_owned_reap(self):
        result,output,processes,clients=self._run()
        self.assertTrue(result['passed']);self.assertFalse(result['formal_ab'])
        self.assertEqual(clients.call_count,20)
        self.assertEqual(len({p for r in result['cases'] for p in r['data_dirs']}),60)
        for config,child in zip(result['cases'],processes):
            self.assertEqual(config['state'],'passed');self.assertTrue(config['server_reaped'])
            self.assertEqual(config['server_exit'],0);child.terminate.assert_called_once()
        self.assertEqual(json.loads((output/'matrix.json').read_text()),result)

    def test_failed_case_preserved_future_cases_not_started(self):
        for failure in ('timeout','binary','matrix','transport','early-exit','resources'):
            with self.subTest(failure=failure):
                result,output,processes,clients=self._run(failure)
                self.assertFalse(result['passed']);self.assertEqual(clients.call_count,1)
                self.assertEqual(result['cases'][0]['state'],'failed')
                self.assertTrue(result['cases'][0]['server_reaped'])
                self.assertTrue(all(r['state']=='not_attempted' for r in result['cases'][1:]))
                if failure!='early-exit':self.assertTrue((output/'case-00-legacy/failure.prom').is_file())

    def test_long_profile_preserves_real_scoring_and_delay_windows(self):
        result,output,processes,clients=self._run(preset='long')
        self.assertTrue(result['passed']);self.assertEqual(result['steps'],1800)
        self.assertEqual(result['delays_sec'],[45,185,600])
        self.assertEqual(result['frozen_matrix_sha256'],runner.baseline.file_sha(output/'frozen-matrix.json'))
        self.assertTrue(all(r['client_timeout_sec']==2100 for r in result['cases']))
        self.assertTrue(all('DFKV_SLAB_PROTECT_SEC' not in r['environment'] for r in result['cases']))


if __name__=='__main__':unittest.main()
