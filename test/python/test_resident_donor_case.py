"""Single-store entry contracts and real owned fixture process failure/reaping."""
from contextlib import ExitStack,redirect_stdout
import io
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import run_resident_donor_case as runner
from test_resident_donor import metrics


class ResidentCaseTest(unittest.TestCase):
    def fake_case(self,*,qualification=False,hot_mode='mixed',timeout=False,early_exit=False,failure_scrape_error=False,metric_gap=False,capture=False,observer=None):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup);root=Path(temporary.name)
        build=root/'build';build.mkdir();parent=root/'data';parent.mkdir();store=parent/'fixed';output=root/'out';registration=root/'registration'
        header=struct.pack('=IIQQI',0x424C534D,3,runner.workload.EXTENT,runner.workload.A_SLOT,12)+bytes(36)
        script=build/'dfkv_server';script.write_text('#!/usr/bin/env python3\nimport signal,sys,time\nfrom pathlib import Path\n'+
            'signal.signal(signal.SIGTERM,lambda *_:sys.exit(0))\n'+
            'p=Path(sys.argv[sys.argv.index("--dir")+1]);(p/"slab_meta").write_bytes('+repr(header)+')\n'+
            ('sys.exit(7)\n' if early_exit else 'while True:time.sleep(.05)\n'));script.chmod(0o755)
        for name in ('libdfkv.so','dfkv_disk_route_probe'):(build/name).write_text('fixture only')
        if capture:
            source=str(Path(__file__).resolve().parents[2]/'src/transport/rdma_transport.cc')
            rows=[dict(directory=str(build),file=source,arguments=['c++','-g','-o',
                'CMakeFiles/'+target+'.dir/src/transport/rdma_transport.cc.o','-c',source])
                for target in ('dfkv_core','dfkv')]
            (build/'compile_commands.json').write_text(json.dumps(rows))
        plan=runner.workload.generate(hot_mode=hot_mode);plan_path=root/'plan.json';runner.workload.write(plan_path,plan)
        routes=root/'routes';routes.mkdir();manifest=dict(route_fingerprint='a'*64)
        for name in ('routes.json','identities.jsonl','oracle.stdout','oracle.stderr'):
            (routes/name).write_text(json.dumps(manifest) if name=='routes.json' else '')
        before=metrics(a=0,a_ext=0,pool=12,store=str(store))
        def ready(server,*unused):
            import time
            deadline=time.monotonic()+1
            while time.monotonic()<deadline and not (store/'slab_meta').exists():time.sleep(.01)
            return before
        original=runner.runtime.mixed.run_client
        client_failed=False
        fetch_count=0
        def scrape(*unused):
            nonlocal fetch_count
            fetch_count+=1
            if metric_gap and fetch_count==1:raise runner.runtime.baseline.MetricFetchTimeout('injected periodic gap')
            if failure_scrape_error and client_failed:raise RuntimeError('diagnostic scrape failed')
            return before
        def client(command,env,log,sampler,**kwargs):
            nonlocal client_failed
            self.assertTrue(sampler.isolate_metric_fetch_errors)
            self.assertEqual('--qualification' in command,qualification)
            self.assertEqual(command[command.index('--policy')+1],'legacy' if capture else 'lifetime')
            self.assertEqual(command[command.index('--store')+1],str(store))
            self.assertEqual(kwargs['timeout'],600 if qualification else 1200+185+900)
            report=dict(passed=True,transport='rdma',qualification_only=qualification)
            if timeout:code='import time;time.sleep(10)'
            else:
                code=('import json,time,sys;from pathlib import Path;time.sleep(.3);'+
                    'plan=json.loads(Path(sys.argv[sys.argv.index("--plan")+1]).read_text());'+
                    'assert plan["config"]["hot_mode"]=='+repr(hot_mode)+';'+
                    'out=Path(sys.argv[sys.argv.index("--output")+1]);out.mkdir();'+
                    '(out/"received-plan-sha.txt").write_text(plan["sha256"]);'+
                    '(out/"report.json").write_text('+repr(json.dumps(report))+')')
            try:
                return original([sys.executable,'-c',code,*command[2:]],env,log,sampler,
                    timeout=.02 if timeout else 3,receipt=kwargs['receipt'])
            except Exception:
                client_failed=True
                raise
        patches=[(runner,'check_paths',dict(return_value=None)),(runner,'preflight',dict(return_value=dict(passed=True))),
            (runner.workload,'verify_routes',dict(return_value=None)),(runner.lifecycle,'ensure_idle',dict(return_value=None)),
            (runner.lifecycle,'volume_snapshot',dict(return_value=[dict(marker='single-fixture')])),
            (runner.runtime.baseline,'_ready',dict(side_effect=ready)),(runner.runtime.baseline,'_scrape',dict(side_effect=scrape)),
            (runner.profiles,'check_startup',dict(return_value=None)),(runner.runtime.matrix_resources,'snapshot',dict(return_value={})),
            (runner.runtime.mixed,'run_client',dict(side_effect=client)),(runner.workload,'check',dict(return_value=dict(native={}))),
            (runner,'audit_phases',dict(return_value={})),(runner.workload,'check_native_counters',dict(return_value={})),
            (runner.runtime.quick,'check_ports',dict(return_value=None))]
        with ExitStack() as stack:
            for owner,name,kwargs in patches:stack.enter_context(mock.patch.object(owner,name,**kwargs))
            if observer is not None:stack.enter_context(mock.patch('native_wait_capture.Capture',return_value=observer))
            result=runner.run(build,store,output,registration,'fixture',plan_path,routes/'routes.json',policy='legacy' if capture else 'lifetime',qualification=qualification,capture=capture)
        return result,output,store

    def test_opt_in_capture_attaches_real_owned_children_and_closes_before_server(self):
        observer=mock.Mock();observer.close.return_value={'diagnostic_only':True,'passed':True}
        def close():
            server=observer.start_server.call_args.args[0]
            self.assertIsNone(server.poll())
            return {'diagnostic_only':True,'passed':True}
        observer.close.side_effect=close
        result,output,store=self.fake_case(qualification=True,capture=True,observer=observer)
        self.assertTrue(result['passed'],result)
        observer.start_server.assert_called_once();observer.start_client.assert_called_once()
        observer.close.assert_called_once();self.assertGreater(observer.check.call_count,0)
        self.assertEqual(observer.start_client.call_args.args[0].pid,result['client_process']['pid'])
        self.assertTrue(result['cases'][0]['native_capture_enabled'])
        frozen=json.loads((output/'frozen-case.json').read_text())
        self.assertTrue(frozen['cases'][0]['native_capture_enabled'])
        self.assertEqual(set(frozen['cases'][0]['native_build_contract']['targets']),{'dfkv_core','dfkv'})
        self.assertTrue(result['cases'][0]['native_capture_receipt']['diagnostic_only'])

    def test_incomplete_capture_cannot_pass_successful_business_fixture(self):
        observer=mock.Mock();observer.close.return_value={'passed':False,'reason':'missing windows'}
        result,output,store=self.fake_case(qualification=True,capture=True,observer=observer)
        self.assertFalse(result['passed'])
        self.assertIn('native capture incomplete',result['errors'])
        self.assertTrue(json.loads((output/'client/report.json').read_text())['passed'])
        self.assertTrue(result['client_process']['reaped']);self.assertTrue(result['server_reaped'])

    def test_capture_cleanup_error_does_not_replace_original_client_timeout(self):
        observer=mock.Mock();observer.close.side_effect=RuntimeError('detach unavailable')
        result,output,store=self.fake_case(qualification=True,capture=True,observer=observer,timeout=True)
        self.assertFalse(result['passed'])
        self.assertTrue(any('TimeoutError' in error for error in result['errors']))
        self.assertTrue(any('native capture cleanup: detach unavailable' in error for error in result['errors']))
        self.assertTrue(result['client_process']['reaped']);self.assertTrue(result['server_reaped'])
        observer.close.assert_called_once()

    def test_capture_build_contract_rejects_optimized_target_before_case_open(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source=str(Path(__file__).resolve().parents[2]/'src/transport/rdma_transport.cc')
            rows=[dict(directory=str(root),file=source,arguments=['c++','-g','-O2','-o',
                'CMakeFiles/'+target+'.dir/rdma_transport.cc.o','-c',source])for target in ('dfkv_core','dfkv')]
            (root/'compile_commands.json').write_text(json.dumps(rows))
            with mock.patch.object(runner.lifecycle,'Case')as case,self.assertRaisesRegex(ValueError,'capture compile contract'):
                runner.run(root,runner.STORE,Path('/data/disk1/results/nope'),Path('/missing'),
                    'fixture',Path('/missing'),Path('/missing'),policy='legacy',qualification=True,capture=True)
            case.assert_not_called()

    def test_capture_rejects_unbounded_scope_before_open(self):
        for capture,qualification,policy in [('yes',True,'legacy'),(True,False,'legacy'),(True,True,'lifetime')]:
            with self.subTest(capture=capture,qualification=qualification,policy=policy):
                with mock.patch.object(runner.lifecycle,'Case') as case,self.assertRaises(ValueError):
                    runner.run(Path('/missing'),runner.STORE,Path('/data/disk1/results/nope'),Path('/missing'),
                        'fixture',Path('/missing'),Path('/missing'),policy=policy,
                        capture=capture,qualification=qualification)
                case.assert_not_called()

    def test_actual_owned_children_receive_mode_plan_and_single_store_scope(self):
        for qualification,mode in [(True,'cold'),(False,'mixed')]:
            result,output,store=self.fake_case(qualification=qualification,hot_mode=mode)
            self.assertTrue(result['passed'],result)
            self.assertEqual(result['cases'][0]['metric_observation_gap_count'],0)
            self.assertIn('transport-fetch-gaps-recorded',result['cases'][0]['periodic_observation'])
            self.assertNotIn('failure_metrics',result['cases'][0]);self.assertFalse((output/'failure.prom').exists())
            self.assertEqual(result['volume_count'],1);self.assertEqual(len(result['volume_identities']),1)
            self.assertEqual(result['server_visible_paths'],[str(store)])
            self.assertTrue(result['server_reaped']);self.assertEqual(result['server_exit'],0)
            self.assertTrue(result['client_process']['reaped']);self.assertEqual(result['client_process']['exit'],0)
            plan=json.loads((output/'plan.json').read_text())
            self.assertEqual((output/'client/received-plan-sha.txt').read_text(),plan['sha256'])
            self.assertEqual((output/'slab_meta.bin').stat().st_size,64)
            for pid in (result['server_pid'],result['client_process']['pid']):
                with self.assertRaises(ChildProcessError):os.waitpid(pid,os.WNOHANG)

    def test_periodic_fetch_gap_preserves_controller_client_terminal_and_required_evidence(self):
        result,output,_=self.fake_case(qualification=True,metric_gap=True)
        self.assertTrue(result['passed'],result['errors'])
        self.assertEqual(result['cases'][0]['metric_observation_gap_count'],1)
        self.assertEqual(result['client_process']['exit'],0)
        self.assertTrue(result['client_process']['reaped']);self.assertTrue(result['server_reaped'])
        self.assertTrue((output/'client/report.json').is_file())
        gap=json.loads((output/'metric-observation-gaps.json').read_text())[0]
        self.assertIsNone(gap['metrics']);self.assertTrue((output/'after.prom').is_file())

    def test_actual_client_timeout_is_failure_and_server_is_reaped(self):
        result,output,store=self.fake_case(timeout=True)
        self.assertFalse(result['passed']);self.assertIn('TimeoutError',' '.join(result['errors']))
        self.assertTrue(result['server_reaped']);self.assertTrue(result['client_process']['reaped'])
        self.assertTrue(store.exists());self.assertTrue((output/'case.json').exists())

    def test_early_owned_server_exit_is_not_success(self):
        result,_,_=self.fake_case(early_exit=True)
        self.assertFalse(result['passed']);self.assertEqual(result['server_exit'],7);self.assertTrue(result['server_reaped'])

    def test_failure_metrics_saved_before_owned_server_stop(self):
        result,output,_=self.fake_case(timeout=True)
        self.assertFalse(result['passed'])
        observation=result['cases'][0]['failure_metrics']
        self.assertTrue(observation['passed'],observation)
        data=(output/observation['file']).read_bytes()
        self.assertEqual(observation['bytes'],len(data))
        self.assertEqual(observation['sha256'],runner.hashlib.sha256(data).hexdigest())
        self.assertGreaterEqual(observation['finished_monotonic_sec'],observation['started_monotonic_sec'])
        self.assertIn('TimeoutError',' '.join(result['errors']))
        self.assertTrue(result['server_reaped']);self.assertTrue(result['client_process']['reaped'])

    def test_diagnostic_scrape_error_never_masks_original_timeout(self):
        result,output,_=self.fake_case(timeout=True,failure_scrape_error=True)
        self.assertFalse(result['passed']);self.assertIn('TimeoutError',' '.join(result['errors']))
        observation=result['cases'][0]['failure_metrics']
        self.assertFalse(observation['passed']);self.assertIn('diagnostic scrape failed',observation['error'])
        self.assertFalse((output/'failure.prom').exists());self.assertTrue(result['server_reaped'])

    def test_persisted_actual_extent_granularity_count_are_checked(self):
        with tempfile.TemporaryDirectory() as root:
            store=Path(root);path=store/'slab_meta'
            for extent,granularity,count in [(1<<30,1<<20,12),(1<<29,1<<20,12),(1<<30,4096,12),(1<<30,1<<20,4)]:
                path.write_bytes(struct.pack('=IIQQI',0x424C534D,3,extent,granularity,count)+bytes(36))
                if (extent,granularity,count)==(1<<30,1<<20,12):self.assertEqual(len(runner.geometry_header(store)),64)
                else:
                    with self.assertRaises(ValueError):runner.geometry_header(store)
            path.write_bytes(b'truncated')
            with self.assertRaises(ValueError):runner.geometry_header(store)

    def test_wrong_scope_or_profile_rejected_before_server(self):
        with self.assertRaises(ValueError):runner.check_paths('/mnt/disk2/store','/data/disk1/results/out')
        with self.assertRaises(ValueError):runner.check_paths(runner.STORE,'/tmp/out')
        for policy,profile in [('other','class-default'),('legacy','combined-default')]:
            with self.assertRaises(ValueError):runner.row_config(policy,profile)
        with mock.patch.object(runner.subprocess,'Popen') as child:
            with self.assertRaises(ValueError):runner.run('/missing','/bad','/bad','/bad','id','/bad','/bad',policy='legacy')
            child.assert_not_called()


if __name__=='__main__':unittest.main()
