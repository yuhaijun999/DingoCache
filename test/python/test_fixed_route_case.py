"""Single-case fixed routing contracts, without native cache pressure."""
from contextlib import ExitStack, redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import run_fixed_route_case as runner
from test_runtime_matrix import startup


class FixedCaseTest(unittest.TestCase):
    def test_one_explicit_config_and_frozen_weight(self):
        row=runner.config('lifetime',True,False)
        self.assertEqual(row['max_reads'],2)
        self.assertEqual(runner.environment(row)['DFKV_DISK_HASH_WEIGHT'],'10')
        text=startup(row)+'\nDFKV_DISK_HASH_WEIGHT = 10 (fixture)'
        runner.check_startup(text,row)
        with self.assertRaises(ValueError):runner.check_startup(text.replace('WEIGHT = 10','WEIGHT = 11'),row)
        for args in [('other',True,False),('legacy',1,False),('legacy',False,None)]:
            with self.assertRaises(ValueError):runner.config(*args)
    def test_default_protection_preserves_existing_config(self):
        for policy in ('legacy','lifetime'):
            row=runner.config(policy,False,False)
            self.assertEqual(row,runner.config(policy,False,False,protect_sec=None))
            self.assertNotIn('protect_sec',row)
            self.assertNotIn('protect_sec_scope',row)
            original=runner.runtime.environment(row);original['DFKV_DISK_HASH_WEIGHT']='10'
            self.assertEqual(runner.environment(row),original)
    def test_bounded_protection_override_and_environment(self):
        for seconds in (15,30,60,180):
            with self.subTest(seconds=seconds):
                row=runner.config('lifetime',False,False,protect_sec=seconds)
                self.assertEqual(row['protect_sec'],seconds)
                self.assertIn('first-early-read cutoff',row['protect_sec_scope'])
                self.assertEqual(runner.environment(row)['DFKV_SLAB_PROTECT_SEC'],str(seconds))
                original=runner.environment(runner.config('lifetime',False,False))
                original['DFKV_SLAB_PROTECT_SEC']=str(seconds)
                self.assertEqual(runner.environment(row),original)
        for seconds in (True,False,0,1,14,16,59,61,181,'60',60.0):
            with self.subTest(invalid=seconds),self.assertRaises(ValueError):
                runner.config('lifetime',False,False,protect_sec=seconds)
        for seconds in (15,30,60,180):
            with self.assertRaises(ValueError):runner.config('legacy',False,False,protect_sec=seconds)
    def test_override_startup_proves_selected_value_and_all_other_fields(self):
        for seconds in (15,30,60,180):
            row=runner.config('lifetime',False,False,protect_sec=seconds)
            text=startup(row)+'\nDFKV_DISK_HASH_WEIGHT = 10 (fixture)'
            text=text.replace('DFKV_SLAB_PROTECT_SEC = 180','DFKV_SLAB_PROTECT_SEC = '+str(seconds))
            runner.check_startup(text,row)
            for changed in (text.replace('DFKV_SLAB_PROTECT_SEC = '+str(seconds),'DFKV_SLAB_PROTECT_SEC = 99'),
                            text+'\nDFKV_SLAB_PROTECT_SEC = '+str(seconds)+' (duplicate)',
                            '\n'.join(line for line in text.splitlines() if 'DFKV_SLAB_PROTECT_SEC' not in line),
                            text.replace('DFKV_SLAB_LIFE_MAX_READS = 2','DFKV_SLAB_LIFE_MAX_READS = 4')):
                with self.assertRaises(ValueError):runner.check_startup(changed,row)
    def test_no_tag_or_output_in_business_client_namespace(self):
        a=runner.measurement_command(Path('/build'),Path('/out-A'))
        b=runner.measurement_command(Path('/build'),Path('/out-B'))
        self.assertNotIn('--namespace',a)
        self.assertEqual([x for x in a if 'out-' not in x],[x for x in b if 'out-' not in x])
    def test_route_contract_must_match_exact_paths_plan_and_weight(self):
        plan={'sha256':'a'*64};manifest={'plan_sha256':'a'*64,'server_visible_paths':['/a','/b','/c'],'weights':[10]*3}
        with mock.patch.object(runner.qualifier,'verify_route_files') as check:
            runner.check_routes(manifest,plan,list(map(Path,['/a','/b','/c'])),Path('/route'),Path('/helper'))
            check.assert_called_once()
            for changed in [dict(manifest,weights=[11]*3),dict(manifest,plan_sha256='b'*64),dict(manifest,server_visible_paths=['/c','/b','/a'])]:
                with self.assertRaises(ValueError):runner.check_routes(changed,plan,list(map(Path,['/a','/b','/c'])),Path('/route'),Path('/helper'))
    def test_bad_arguments_never_start_server(self):
        with mock.patch.object(runner.subprocess,'Popen') as child:
            with self.assertRaises(ValueError):runner.run('/build',[], '/out','bad/id', '/plan','/route','/reg',policy='legacy',ram=False,coalescer=False)
            with self.assertRaises(ValueError):runner.run('/build',[], '/out','case', '/plan','/route','/reg',policy='legacy',ram=False,coalescer=False,protect_sec=60)
            child.assert_not_called()

    def fake_case(self,*,client_timeout=False,server_exit=False,policy='legacy',protect_sec=None,qualification=True,interval_sec=1,repeated=False):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup);root=Path(temporary.name)
        build=root/'build';build.mkdir()
        server=build/'dfkv_server'
        server.write_text('#!/usr/bin/env python3\nimport os,signal,sys,time\nsignal.signal(signal.SIGTERM,lambda *_:sys.exit(0))\n'+
            'print("received protection="+os.environ.get("DFKV_SLAB_PROTECT_SEC","unset"),flush=True)\n'+
            ('sys.exit(7)\n' if server_exit else 'while True:time.sleep(.1)\n'))
        server.chmod(0o755)
        for name in ('libdfkv.so','dfkv_disk_route_probe'):(build/name).write_text('test binary only')
        dirs=[]
        for index in range(3):
            parent=root/str(index);parent.mkdir();dirs.append(parent/'fixed')
        output=root/'out';registration=root/'registration';source=root/'route';source.mkdir()
        extra=dict(repeat_offsets_sec=[0,30,120,300],repeat_cohort_stride=2) if repeated else {}
        plan=runner.runtime.workload.generate(**extra,sizes=[4096,1048577],due_first=True,prefill=12,steps=1,interval_sec=interval_sec,arrival_batch=24,delays_sec=[1,2,3])
        plan_path=root/'plan.json';plan_path.write_text(json.dumps(plan))
        manifest=dict(route_fingerprint='a'*64)
        for name in ('routes.json','identities.jsonl','routes.bin','oracle.stdout','oracle.stderr'):
            (source/name).write_text(json.dumps(manifest) if name=='routes.json' else '')
        healthy='dfkv_storage_healthy 1\ndfkv_slab_healthy 1\ndfkv_errors_total 0\ndfkv_uring_init_fallbacks_total 0\n'
        original_run_client=runner.runtime.mixed.run_client
        report=dict(passed=True,transport='rdma',qualification_only=True,business_requests=0,
                    puts=[dict(object_id=i) for i in range(9)],client_closed=True,route_fingerprint='a'*64)
        def client(command,env,log,sampler,**kwargs):
            self.assertEqual(kwargs['timeout'],120 if qualification else interval_sec+300)
            if repeated:
                self.assertEqual(command,runner.measurement_command(build,output))
            if client_timeout:code='import time;time.sleep(10)'
            else:
                code='import json,pathlib,time;time.sleep(.3);p=pathlib.Path('+repr(str(output/'client'))+');p.mkdir();(p/"report.json").write_text('+repr(json.dumps(report))+')'
            if repeated and not client_timeout:
                # The actual spawned fixture reads the handoff plan. It does
                # not run the native client or claim cache-business results.
                code+=';plan=json.loads(pathlib.Path('+repr(str(output/'plan.json'))+').read_text());'+\
                    'assert plan["schema"]=="dfkv-prefix-delayed-plan-v3";'+\
                    'assert plan["config"]["repeat_offsets_sec"]==[0,30,120,300];'+\
                    '(p/"received-plan-sha.txt").write_text(plan["sha256"])'
            return original_run_client([sys.executable,'-c',code],env,log,sampler,
                timeout=.01 if client_timeout else 3,receipt=kwargs['receipt'])
        patches=[(runner.runtime.common,'guest_paths',dict(return_value=([p.parent for p in dirs],output))),
            (runner.runtime,'preflight',dict(return_value={'passed':True,'fixture':'budget'})),
            (runner,'check_routes',dict(return_value=None)),(runner.lifecycle,'ensure_idle',dict(return_value=None)),
            (runner.lifecycle,'volume_snapshot',dict(return_value=[dict(marker='fixture')]*3)),
            (runner.runtime.baseline,'_ready',dict(return_value=healthy)),
            (runner.runtime.baseline,'_scrape',dict(return_value=healthy)),
            (runner.runtime,'check_geometry',dict(return_value=None)),(runner,'check_startup',dict(return_value=None)),
            (runner.runtime.matrix_resources,'snapshot',dict(return_value={})),
            (runner.runtime.mixed,'run_client',dict(side_effect=client)),
            (runner.runtime.quick,'check_ports',dict(return_value=None))]
        if not qualification:
            patches.extend([(runner.runtime.workload,'check',dict(return_value={})),
                (runner.runtime,'check_admissions',dict(return_value={})),
                (runner.runtime,'check_metrics',dict(return_value={}))])
        with ExitStack() as stack:
            for owner,name,kwargs in patches:stack.enter_context(mock.patch.object(owner,name,**kwargs))
            result=runner.run(build,dirs,output,'fixture',plan_path,source/'routes.json',registration,
                policy=policy,ram=False,coalescer=False,qualification=qualification,protect_sec=protect_sec)
        return result,dirs,output,registration

    def test_real_owned_fake_server_and_client_success_reap(self):
        result,dirs,output,registration=self.fake_case()
        self.assertTrue(result['passed'],result)
        self.assertTrue(result['server_reaped']);self.assertEqual(result['server_exit'],0)
        self.assertTrue(result['client_process']['reaped']);self.assertEqual(result['client_process']['exit'],0)
        self.assertIsInstance(result['client_process']['starttime_ticks'],int)
        self.assertEqual(result['initial_space']['fixture'],'budget')
        self.assertEqual(result['cases'][0]['space_preflight'],result['initial_space'])
        self.assertIsNone(result['previous_cleanup_receipt'])
        self.assertTrue(all(p.is_dir() for p in dirs))
        self.assertEqual(json.loads((registration/'state.json').read_text())['status'],'retained')
        for pid in [result['server_pid'],result['client_process']['pid']]:
            with self.assertRaises(ChildProcessError):os.waitpid(pid,os.WNOHANG)

    def test_actual_client_timeout_retains_data_and_closes_server(self):
        result,dirs,output,registration=self.fake_case(client_timeout=True)
        self.assertFalse(result['passed'])
        self.assertIn('TimeoutError',' '.join(result['errors']))
        self.assertTrue(result['server_reaped']);self.assertEqual(result['server_exit'],0)
        self.assertTrue(result['client_process']['reaped'])
        self.assertTrue(all(p.is_dir() for p in dirs))
        self.assertEqual(json.loads((registration/'state.json').read_text())['status'],'failed')

    def test_actual_child_receives_override_and_frozen_case_records_it(self):
        result,dirs,output,registration=self.fake_case(policy='lifetime',protect_sec=60)
        self.assertTrue(result['passed'],result)
        frozen=json.loads((output/'frozen-case.json').read_text())
        self.assertEqual(frozen['cases'][0]['protect_sec'],60)
        self.assertIn('not an isolated BOOST experiment',frozen['cases'][0]['protect_sec_scope'])
        self.assertEqual(frozen['cases'][0]['environment']['DFKV_SLAB_PROTECT_SEC'],'60')
        self.assertIn('received protection=60',(output/'server.log').read_text())
        self.assertTrue(result['server_reaped']);self.assertTrue(result['client_process']['reaped'])

    def test_sparse_measurement_child_budget_uses_duration_and_receives_p30(self):
        # This exercises real process creation/reaping, not cache business results.
        result,dirs,output,registration=self.fake_case(policy='lifetime',protect_sec=30,
            qualification=False,interval_sec=8)
        self.assertTrue(result['passed'],result)
        self.assertEqual(result['cases'][0]['client_timeout_sec'],308)
        self.assertIn('received protection=30',(output/'server.log').read_text())
        self.assertTrue(result['server_reaped']);self.assertTrue(result['client_process']['reaped'])
        self.assertEqual(json.loads((output/'plan.json').read_text())['config']['interval_sec'],8)

    def test_v3_round_plan_handoff_uses_same_client_and_duration_budget(self):
        result,dirs,output,registration=self.fake_case(policy='lifetime',protect_sec=180,
            qualification=False,interval_sec=8,repeated=True)
        self.assertTrue(result['passed'],result)
        self.assertEqual(result['cases'][0]['client_timeout_sec'],308)
        plan=json.loads((output/'plan.json').read_text())
        self.assertEqual(plan['schema'],'dfkv-prefix-delayed-plan-v3')
        self.assertEqual(plan['config']['repeat_cohort_stride'],2)
        self.assertEqual((output/'client/received-plan-sha.txt').read_text(),plan['sha256'])
        self.assertEqual(result['cases'][0]['client_command'],runner.measurement_command(output.parent/'build',output))
        self.assertTrue(result['server_reaped']);self.assertTrue(result['client_process']['reaped'])
        self.assertEqual(result['client_process']['exit'],0)

    def test_early_nonzero_fake_server_is_not_success(self):
        result,dirs,output,registration=self.fake_case(server_exit=True)
        self.assertFalse(result['passed']);self.assertTrue(result['server_reaped'])
        self.assertEqual(result['server_exit'],7)
        self.assertTrue(all(p.is_dir() for p in dirs))

    def cli(self,output,result,*,extra=(),policy='legacy'):
        args=['--build','/fixture-build','--plan','/fixture-plan','--routes','/fixture-routes',
            '--output',str(output),'--registration','/fixture-registration','--case-id','fixture',
            '--policy',policy,'--ram','off','--coalescer','off',
            '--dir','/fixture-disk1','--dir','/fixture-disk2','--dir','/fixture-disk3']
        args.extend(extra)
        stream=io.StringIO()
        with mock.patch.object(runner,'run',return_value=result) as run,redirect_stdout(stream):code=runner.main(args)
        self.assertEqual(run.call_args.kwargs['protect_sec'],int(extra[1]) if extra else None)
        return code,json.loads(stream.getvalue())

    def test_cli_passes_explicit_override_and_rejects_out_of_range(self):
        code,summary=self.cli(Path('/not-needed'),dict(passed=True,route_fingerprint='a'*64),
            extra=('--protect-sec','60'),policy='lifetime')
        self.assertEqual(code,0);self.assertTrue(summary['passed'])
        with mock.patch.object(runner,'run') as run,redirect_stdout(io.StringIO()),redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as error:
                runner.main(['--build','/build','--plan','/plan','--routes','/routes','--output','/out',
                             '--protect-sec','61'])
        self.assertEqual(error.exception.code,2);run.assert_not_called()

    def test_qualification_client_rejects_server_override_before_loading(self):
        with mock.patch.object(runner.runtime.workload,'load') as load,redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as error:
                runner.main(['--build','/build','--plan','/plan','--routes','/routes','--output','/out',
                             '--client-qualification','--protect-sec','60'])
        self.assertEqual(error.exception.code,2);load.assert_not_called()

    def test_failed_cli_has_bounded_errors_and_two_log_tails(self):
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory)
            for name in ('client.log','server.log'):(output/name).write_bytes(b'prefix-secret'+b'x'*20000+b'final failure line')
            code,summary=self.cli(output,dict(passed=False,route_fingerprint='a'*64,
                errors=['error-'+str(i)+'-'+'x'*10000 for i in range(20)]))
            self.assertEqual(code,1);self.assertFalse(summary['passed'])
            self.assertEqual(summary['error_count'],20);self.assertEqual(len(summary['errors']),8)
            self.assertTrue(all(len(message.encode('utf-8'))<=2048 for message in summary['errors']))
            self.assertEqual(summary['errors_omitted'],12)
            for name in ('client.log','server.log'):
                observed=summary['failure_log_tails'][name]
                self.assertLessEqual(observed['bytes_read'],16384)
                self.assertLessEqual(len(observed['tail'].encode('utf-8')),16384)
                self.assertTrue(observed['tail'].endswith('final failure line'))
                self.assertNotIn('prefix-secret',observed['tail']);self.assertTrue(observed['truncated'])

    def test_failed_cli_does_not_follow_symlink_or_open_fifo(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);output=root/'case';output.mkdir();secret=root/'secret';secret.write_text('DO-NOT-READ-THIS')
            (output/'client.log').symlink_to(secret);os.mkfifo(output/'server.log')
            code,summary=self.cli(output,dict(passed=False,route_fingerprint='a'*64,errors=['failure']))
            self.assertEqual(code,1);self.assertNotIn('DO-NOT-READ-THIS',json.dumps(summary))
            self.assertTrue(all('unavailable' in value for value in summary['failure_log_tails'].values()))
            alias=root/'alias';alias.symlink_to(output,target_is_directory=True)
            _,through_alias=self.cli(alias,dict(passed=False,route_fingerprint='a'*64,errors=['failure']))
            self.assertTrue(all('unavailable' in value for value in through_alias['failure_log_tails'].values()))

    def test_successful_cli_stays_short_and_never_reads_logs(self):
        with mock.patch.object(runner,'_diagnostic_tail',side_effect=AssertionError('success must not inspect logs'),create=True) as tail:
            code,summary=self.cli(Path('/not-needed'),dict(passed=True,route_fingerprint='a'*64,errors=[]))
        self.assertEqual(code,0);tail.assert_not_called()
        self.assertEqual(summary,dict(passed=True,output='/not-needed',route_fingerprint='a'*64))

if __name__=='__main__':unittest.main()
