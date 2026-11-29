"""Single-case fixed routing contracts, without native cache pressure."""
from contextlib import ExitStack, redirect_stdout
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
            child.assert_not_called()

    def fake_case(self,*,client_timeout=False,server_exit=False):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup);root=Path(temporary.name)
        build=root/'build';build.mkdir()
        server=build/'dfkv_server'
        server.write_text('#!/usr/bin/env python3\nimport signal,sys,time\nsignal.signal(signal.SIGTERM,lambda *_:sys.exit(0))\n'+
            ('sys.exit(7)\n' if server_exit else 'while True:time.sleep(.1)\n'))
        server.chmod(0o755)
        for name in ('libdfkv.so','dfkv_disk_route_probe'):(build/name).write_text('test binary only')
        dirs=[]
        for index in range(3):
            parent=root/str(index);parent.mkdir();dirs.append(parent/'fixed')
        output=root/'out';registration=root/'registration';source=root/'route';source.mkdir()
        plan=runner.runtime.workload.generate(sizes=[4096,1048577],due_first=True,prefill=12,steps=1,arrival_batch=24,delays_sec=[1,2,3])
        plan_path=root/'plan.json';plan_path.write_text(json.dumps(plan))
        manifest=dict(route_fingerprint='a'*64)
        for name in ('routes.json','identities.jsonl','routes.bin','oracle.stdout','oracle.stderr'):
            (source/name).write_text(json.dumps(manifest) if name=='routes.json' else '')
        healthy='dfkv_storage_healthy 1\ndfkv_slab_healthy 1\ndfkv_errors_total 0\ndfkv_uring_init_fallbacks_total 0\n'
        original_run_client=runner.runtime.mixed.run_client
        report=dict(passed=True,transport='rdma',qualification_only=True,business_requests=0,
                    puts=[dict(object_id=i) for i in range(9)],client_closed=True,route_fingerprint='a'*64)
        def client(command,env,log,sampler,**kwargs):
            if client_timeout:code='import time;time.sleep(10)'
            else:
                code='import json,pathlib,time;time.sleep(.3);p=pathlib.Path('+repr(str(output/'client'))+');p.mkdir();(p/"report.json").write_text('+repr(json.dumps(report))+')'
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
        with ExitStack() as stack:
            for owner,name,kwargs in patches:stack.enter_context(mock.patch.object(owner,name,**kwargs))
            result=runner.run(build,dirs,output,'fixture',plan_path,source/'routes.json',registration,
                policy='legacy',ram=False,coalescer=False,qualification=True)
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

    def test_early_nonzero_fake_server_is_not_success(self):
        result,dirs,output,registration=self.fake_case(server_exit=True)
        self.assertFalse(result['passed']);self.assertTrue(result['server_reaped'])
        self.assertEqual(result['server_exit'],7)
        self.assertTrue(all(p.is_dir() for p in dirs))

    def cli(self,output,result):
        args=['--build','/fixture-build','--plan','/fixture-plan','--routes','/fixture-routes',
            '--output',str(output),'--registration','/fixture-registration','--case-id','fixture',
            '--policy','legacy','--ram','off','--coalescer','off',
            '--dir','/fixture-disk1','--dir','/fixture-disk2','--dir','/fixture-disk3']
        stream=io.StringIO()
        with mock.patch.object(runner,'run',return_value=result),redirect_stdout(stream):code=runner.main(args)
        return code,json.loads(stream.getvalue())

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
