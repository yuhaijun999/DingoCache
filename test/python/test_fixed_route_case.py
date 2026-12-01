"""Single-case fixed routing contracts, without native cache pressure."""
from contextlib import ExitStack, redirect_stderr, redirect_stdout
import io
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import run_fixed_route_case as runner
from test_runtime_matrix import startup, metrics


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
    def test_qualification_command_carries_only_explicit_profile_and_policy(self):
        build=Path('/build');plan=Path('/plan');routes=Path('/routes');output=Path('/output')
        historical=[sys.executable,str(Path(runner.__file__)),'--client-qualification',
            '--build','/build','--plan','/plan','--routes','/routes','--output','/output']
        for policy in ('legacy','lifetime'):
            row=runner.config(policy,False,False)
            self.assertEqual(runner.qualification_command(build,plan,routes,output,row),historical)
            for profile in runner.profiles.PROFILES:
                row=runner.config(policy,False,False,validation_profile=profile)
                self.assertEqual(runner.qualification_command(build,plan,routes,output,row),
                    historical+['--validation-profile',profile,'--policy',policy])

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

    def fake_case(self,*,client_timeout=False,server_exit=False,policy='legacy',protect_sec=None,qualification=True,interval_sec=1,repeated=False,validation_profile=None):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup);root=Path(temporary.name)
        build=root/'build';build.mkdir()
        server=build/'dfkv_server'
        server.write_text('#!/usr/bin/env python3\nimport os,signal,sys,time\nsignal.signal(signal.SIGTERM,lambda *_:sys.exit(0))\n'+
            'print("received protection="+os.environ.get("DFKV_SLAB_PROTECT_SEC","unset"),flush=True)\n'+
            'print("received buckets="+os.environ.get("DFKV_SLAB_BUCKET_COUNT","unset"),flush=True)\n'+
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
        def ready(server,port,log,policy):
            # Match real startup semantics: do not launch a .01s client until
            # the fixture installed its SIGTERM handler and published ready.
            # A mocked immediate readiness used to race Python process startup.
            deadline=time.monotonic()+3
            while time.monotonic()<deadline:
                if log.exists() and 'received buckets=' in log.read_text():return healthy
                if server.poll() is not None:raise RuntimeError('fixture server exited before ready')
                time.sleep(.005)
            raise TimeoutError('fixture server readiness deadline')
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
            (runner.runtime.baseline,'_ready',dict(side_effect=ready)),
            (runner.runtime.baseline,'_scrape',dict(return_value=healthy)),
            (runner.runtime,'check_geometry',dict(return_value=None)),
            (runner.profiles,'check_geometry',dict(return_value=None)),(runner,'check_startup',dict(return_value=None)),
            (runner.runtime.matrix_resources,'snapshot',dict(return_value={})),
            (runner.runtime.mixed,'run_client',dict(side_effect=client)),
            (runner.runtime.quick,'check_ports',dict(return_value=None))]
        if not qualification:
            patches.extend([(runner.runtime.workload,'check',dict(return_value={})),
                (runner.runtime,'check_admissions',dict(return_value={})),
                (runner.runtime,'check_metrics',dict(return_value={})),
                (runner.profiles,'check_metrics',dict(return_value=dict(correctness_passed=True,coverage_passed=False,required_missing=['watermark'])))])
        with ExitStack() as stack:
            for owner,name,kwargs in patches:stack.enter_context(mock.patch.object(owner,name,**kwargs))
            result=runner.run(build,dirs,output,'fixture',plan_path,source/'routes.json',registration,
                policy=policy,ram=False,coalescer=False,qualification=qualification,protect_sec=protect_sec,validation_profile=validation_profile)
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


    def test_default_profiles_reach_real_owned_children_and_timeout_still_fails(self):
        for profile in runner.profiles.PROFILES:
            result,dirs,output,registration=self.fake_case(policy='lifetime',validation_profile=profile)
            self.assertTrue(result['passed'],result)
            frozen=json.loads((output/'frozen-case.json').read_text())['cases'][0]
            self.assertEqual(frozen['validation_profile'],profile)
            self.assertEqual(frozen['environment']['DFKV_SLAB_BUCKET_COUNT'],'24')
            self.assertIn('received buckets=24',(output/'server.log').read_text())
            self.assertTrue(result['server_reaped']);self.assertTrue(result['client_process']['reaped'])
        result,_,_,_=self.fake_case(policy='lifetime',validation_profile='combined-default',client_timeout=True)
        self.assertFalse(result['passed']);self.assertIn('TimeoutError',' '.join(result['errors']))
        self.assertTrue(result['server_reaped']);self.assertTrue(result['client_process']['reaped'])

    def test_actual_correct_measurement_with_missing_branch_is_not_failed(self):
        result,_,output,_=self.fake_case(policy='lifetime',validation_profile='combined-default',qualification=False)
        self.assertTrue(result['passed']);self.assertTrue(result['correctness_passed'])
        self.assertFalse(result['coverage_passed']);self.assertEqual(result['required_missing'],['watermark'])
        stored=json.loads((output/'case.json').read_text())
        self.assertTrue(stored['correctness_passed']);self.assertFalse(stored['coverage_passed'])
        self.assertEqual(stored['required_missing'],['watermark'])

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



    def test_cli_profile_handoff_and_qualification_option_rejection(self):
        args=['--build','/build','--plan','/plan','--routes','/routes','--output','/out',
              '--registration','/reg','--case-id','case','--policy','lifetime','--ram','off',
              '--coalescer','off','--dir','/a','--dir','/b','--dir','/c',
              '--validation-profile','combined-default']
        with mock.patch.object(runner,'run',return_value=dict(passed=True,route_fingerprint='a'*64)) as call,redirect_stdout(io.StringIO()):
            self.assertEqual(runner.main(args),0)
        self.assertEqual(call.call_args.kwargs['validation_profile'],'combined-default')
        without_policy=list(args);index=without_policy.index('--policy');del without_policy[index:index+2]
        with mock.patch.object(runner.runtime.workload,'load') as load,redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as caught:runner.main(without_policy+['--client-qualification'])
        self.assertEqual(caught.exception.code,2);load.assert_not_called()

class DefaultProfileTest(unittest.TestCase):
    dirs=['/data/disk'+str(i)+'/cases/a' for i in (1,2,3)]
    summary=dict(native=dict(get_hits=17,get_misses=3,get_attempts=20,get_errors=0,get_unknown=0,
        put_acks=100,put_attempts=100,put_errors=0,put_unknown=0,put_bytes=409600))

    def row(self,profile='combined-default',policy='lifetime'):
        return runner.config(policy,False,False,validation_profile=profile)

    def startup(self,row):
        env=runner.environment(row)
        values=dict(DFKV_PUT_ACK_MODE='disk',DFKV_SERVER_URING='on',DFKV_RAM_TIER='off',
            DFKV_READ_COALESCE='off',disk_eviction_requested=row['policy'],disk_eviction_effective=row['policy'])
        for key in ('DFKV_SLAB_EVICT_LOW_PCT','DFKV_SLAB_EVICT_HIGH_PCT','DFKV_SLAB_RECLAIM_MS','DFKV_DISK_HASH_WEIGHT',
                    'DFKV_SLAB_EVICT_MAX_VICTIMS_PER_TICK'):
            values[key]=env[key]
        values.update({key:value if row['policy']=='lifetime' else 'inactive'
            for key,value in runner.profiles.SCORES.items()})
        return '\n'.join(key+' = '+value+' (fixture)' for key,value in values.items())

    def prom(self,row,initial=False,*,watermark=0,background=0,class_victims=0):
        text=metrics(row,self.dirs,initial=initial)
        low,high,reclaim=runner.profiles.settings(row)
        for suffix,value in [('watermark_high_bytes',4294967296//100*high),
                             ('watermark_low_bytes',4294967296//100*low),('reclaim_interval_ms',reclaim)]:
            text=re.sub(r'(dfkv_slab_disk_'+suffix+r'\{[^\n]*\}) 0',lambda m:m[1]+' '+str(value),text)
        replacements=dict(dfkv_slab_watermark_evictions_total=watermark,dfkv_slab_reclaimed_total=background)
        for key,value in replacements.items():
            text=re.sub(r'^'+key+r' [^\n]*',key+' '+str(0 if initial else value),text,flags=re.M)
        text+='dfkv_slab_lifetime_class_victims_total '+str(0 if initial else class_victims)+'\n'
        return text

    def test_profiles_use_default_scores_and_only_named_branch_overrides(self):
        for profile in runner.profiles.PROFILES:
            for policy in ('legacy','lifetime'):
                row=self.row(profile,policy);env=runner.environment(row)
                self.assertEqual(env['DFKV_SLAB_BUCKET_COUNT'],'24')
                self.assertEqual(env['DFKV_SLAB_BUCKET_SEC'],'43200')
                self.assertEqual(env['DFKV_SLAB_PROTECT_SEC'],'180')
                self.assertEqual(env['DFKV_SLAB_RECLAIM_MS'],'0' if profile=='class-default' else '50')
                runner.check_startup(self.startup(row),row)
                runner.profiles.check_geometry(self.prom(row,True),self.dirs,row,initial=True)
        for kwargs in [dict(validation_profile='unknown'),dict(validation_profile='combined-default',protect_sec=180)]:
            with self.assertRaises(ValueError):runner.config('lifetime',False,False,**kwargs)
        for ram,coal in [(True,False),(False,True)]:
            with self.assertRaises(ValueError):runner.config('lifetime',ram,coal,validation_profile='combined-default')

    def test_every_wrong_missing_or_duplicate_startup_field_fails(self):
        for profile in runner.profiles.PROFILES:
            for policy in ('legacy','lifetime'):
                row=self.row(profile,policy);text=self.startup(row)
                for line in text.splitlines():
                    key=line.split(' = ')[0]
                    for changed in (text.replace(line,key+' = wrong (fixture)'),text+'\n'+line,
                                    '\n'.join(item for item in text.splitlines() if item!=line)):
                        with self.subTest(profile=profile,policy=policy,key=key),self.assertRaises(ValueError):
                            runner.check_startup(changed,row)

    def test_native_counters_heat_and_original_metrics_are_validated(self):
        for policy in ('legacy','lifetime'):
            for profile in runner.profiles.PROFILES:
                row=self.row(profile,policy);before=self.prom(row,True)
                after=self.prom(row,watermark=0 if profile=='class-default' else 2)
                result=runner.profiles.check_metrics(before,after,row,self.summary,self.dirs)
                self.assertEqual(result['logical']['dfkv_cache_hit_total'],17)
                for changed in (after.replace('dfkv_cache_hit_total 17','dfkv_cache_hit_total 16'),
                                after.replace('dfkv_uring_completions_total 17','dfkv_uring_completions_total 16'),
                                after.replace('dfkv_storage_healthy 1','dfkv_storage_healthy 0'),
                                after.replace('dfkv_errors_total 0','dfkv_errors_total 1'),
                                after.replace('dfkv_slab_disk_reclaim_interval_ms','bad_metric')):
                    self.assertNotEqual(changed,after)
                    with self.assertRaises((ValueError,RuntimeError)):runner.profiles.check_metrics(before,changed,row,self.summary,self.dirs)
                if policy=='lifetime':
                    changed=after.replace('dfkv_slab_lifetime_read_applied_total 17','dfkv_slab_lifetime_read_applied_total 16')
                    with self.assertRaises((ValueError,RuntimeError)):runner.profiles.check_metrics(before,changed,row,self.summary,self.dirs)

    def test_branch_evidence_not_profile_name_controls_isolation(self):
        for policy in ('legacy','lifetime'):
            row=self.row('watermark-default',policy);before=self.prom(row,True)
            uncovered=runner.profiles.check_metrics(before,self.prom(row),row,self.summary,self.dirs)
            self.assertTrue(uncovered['correctness_passed']);self.assertFalse(uncovered['coverage_passed'])
            self.assertEqual(uncovered['required_missing'],['watermark'])
            result=runner.profiles.check_metrics(before,self.prom(row,watermark=2,background=1),row,self.summary,self.dirs)
            self.assertEqual(result['watermark_isolation'],'mixed')
            row=self.row('class-default',policy);before=self.prom(row,True)
            for after in (self.prom(row,watermark=1),self.prom(row,background=1)):
                with self.assertRaises(ValueError):runner.profiles.check_metrics(before,after,row,self.summary,self.dirs)

    def test_no_eviction_preserves_correctness_but_fails_required_coverage(self):
        for profile in runner.profiles.PROFILES:
            row=self.row(profile);before=self.prom(row,True);after=self.prom(row)
            after=re.sub(r'^dfkv_evictions_total [^\n]*','dfkv_evictions_total 0',after,flags=re.M)
            result=runner.profiles.check_metrics(before,after,row,self.summary,self.dirs)
            self.assertTrue(result['correctness_passed']);self.assertFalse(result['coverage_passed'])
            self.assertEqual(result['required_missing'],['any_eviction']+([] if profile=='class-default' else ['watermark']))
            self.assertIn('background',result['optional_missing'])
            # A failed conservation proof is still an error, not low coverage.
            with self.assertRaises(ValueError):
                runner.profiles.check_metrics(before,after.replace('dfkv_cache_hit_total 17','dfkv_cache_hit_total 16'),row,self.summary,self.dirs)

    def test_wrong_geometry_disk_identity_or_reclaim_is_rejected(self):
        row=self.row();text=self.prom(row,True)
        for changed in (text.replace('reclaim_interval_ms{','wrong_interval{'),
                        text.replace('} 50','} 0'),text.replace(self.dirs[0],'/wrong-disk'),
                        text.replace(str(4294967296//100*92),str(4294967296//100*92+1))):
            with self.assertRaises((ValueError,RuntimeError)):runner.profiles.check_geometry(changed,self.dirs,row,initial=True)

if __name__=='__main__':unittest.main()
