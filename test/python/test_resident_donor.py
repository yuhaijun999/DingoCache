"""Resident donor planning, fake scheduling and exact raw-metric eligibility."""
import copy
import ctypes as ct
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import subprocess
import unittest
from unittest import mock
from types import SimpleNamespace

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import resident_donor as donor
from prefix_chain import _seal


class Clock:
    def __init__(self):self.now=100*donor.NS
    def clock(self):return self.now
    def sleep(self,seconds):self.now+=round(seconds*donor.NS)


class Backend:
    transport='fake-rdma-test'
    def __init__(self,clock,*,miss=None,fail=None,get_ns=1000):
        self.clock=clock;self.miss=miss;self.fail=fail;self.calls=0;self.get_ns=get_ns
    def put_many(self,objects,values):
        self.calls+=1;self.clock.now+=1000
        return 'unknown' if self.fail==self.calls else 'ack'
    def get(self,obj,expected):
        self.calls+=1;self.clock.now+=self.get_ns
        if self.fail==self.calls:return 'error',None
        return ('miss',None) if obj['object_id']==self.miss else ('hit',expected)


def metrics(*,a=12288,a_ext=12,b=0,b_ext=0,steals=0,released=0,policy='lifetime',pool=0,store='/data/disk1/cases/fixed-resident-donor-v1'):
    labels='{disk='+json.dumps(store)+',disk_index="0"}'
    lines=['dfkv_slab_disk_'+name+labels+' '+str(value) for name,value in dict(
        capacity_bytes=donor.CAPACITY,watermark_low_bytes=0,watermark_high_bytes=0,reclaim_interval_ms=0).items()]
    lines+=['dfkv_disk_objects{disk='+json.dumps(store)+'} '+str(a+b)]
    values=dict(dfkv_slab_capacity_bytes=donor.CAPACITY,dfkv_storage_healthy=1,dfkv_slab_healthy=1,
        dfkv_uring_init_fallbacks_total=0,dfkv_cache_put_total=0,dfkv_cache_hit_total=0,dfkv_cache_miss_total=0,dfkv_evictions_total=0,dfkv_uring_reads_total=0,dfkv_slab_watermark_evictions_total=0,
        dfkv_slab_reclaimed_total=0,dfkv_slab_pool_extents=pool,dfkv_slab_extent_steals_total=steals,
        dfkv_slab_cold_steals_total=0)
    for name in donor.SCALARS:values.setdefault(name,0)
    for key,value in dict(released_residents=released,freed_slot_bytes=released*donor.A_SLOT,
                          freed_payload_bytes=released*4096,protected_victims=released,
                          coarse_extents=steals*12,precise_residents=steals*8192).items():
        values['dfkv_slab_lifetime_donor_'+key+'_total']=value if policy=='lifetime' else 0
    lines.extend(name+' '+str(value) for name,value in values.items())
    for slot,resident,extents in [(donor.A_SLOT,a,a_ext),(donor.B_SLOT,b,b_ext)]:
        label='{slot_size="'+str(slot)+'"}'
        fields=dict(extents=extents,resident_objects=resident,free_slots=extents*donor.EXTENT//slot-resident,
            allocated_bytes=resident*slot,useful_bytes=resident*(4096 if slot==donor.A_SLOT else 1048577))
        lines.extend('dfkv_slab_class_'+key+label+' '+str(value) for key,value in fields.items())
    lines.extend('dfkv_errors_total'+label+' 0' for label in
        ('{op="put",status="io"}','{op="get",status="io"}','{op="any",status="invalid"}'))
    for path in donor.METADATA_PATHS:
        lines.extend('dfkv_slab_metadata_ops_'+counter+'_total{path="'+path+'"} '+str(steals if counter=='completed' and path in ('donor_bind','donor_sync') else 0)
                     for counter in ('attempts','completed','bytes','errors','elapsed_ns'))
    for path in donor.RDMA_PATHS:
        for suffix in ('requests_dispatched','decided_responses_unposted'):
            lines.append('dfkv_rdma_pull_'+suffix+'_total{path="'+path+'"} 0')
        for result in donor.RDMA_RESULTS:
            lines.append('dfkv_rdma_pull_requests_terminal_total{path="'+path+'",result="'+result+'"} 0')
    return '\n'.join(lines)+'\n'


class ResidentDonorTest(unittest.TestCase):
    def run_plan(self,*,hot_mode='mixed',qualification=False,**kwargs):
        plan=donor.generate(a_count=64,b_count=8,hot_mode=hot_mode)
        clock=Clock();backend=Backend(clock,**kwargs)
        report=donor.replay(plan,backend,qualification=qualification,clock=clock.clock,sleep=clock.sleep)
        return plan,report,clock

    def test_plan_keys_payloads_do_not_depend_on_mode_duration_or_tag(self):
        plans=[donor.generate(hot_mode=mode,duration_sec=duration) for mode in ('cold','mixed') for duration in (1200,3600)]
        for plan in plans:
            donor.validate(plan);self.assertEqual(plan['probe_offsets_sec'][-1],plan['config']['duration_sec']-120)
            self.assertEqual(donor.object_for(plan,0),donor.object_for(plans[0],0))
            self.assertEqual(donor.payload(plan,donor.object_for(plan,12288)),donor.payload(plans[0],donor.object_for(plans[0],12288)))
        for config in [dict(hot_mode='other'),dict(duration_sec=1199),dict(a_count=65),dict(b_count=0),dict(seed=True)]:
            with self.assertRaises(ValueError):donor.generate(**config)
        with self.assertRaises(ValueError):donor.native_shape(donor.generate(a_count=64,b_count=8))

    def test_metric_presence_labels_integer_and_finite_contracts(self):
        text=metrics();donor.check_geometry(text,'/data/disk1/cases/fixed-resident-donor-v1')
        for line in text.splitlines():
            # Every used family/required label is independently indispensable.
            changed=text.replace(line+'\n','')
            with self.assertRaises((ValueError,RuntimeError),msg=line):
                if line.startswith('dfkv_slab_class_'):
                    name=line.split('{')[0].removeprefix('dfkv_slab_class_');slot=int(line.split('slot_size="')[1].split('"')[0]);donor._class(changed,name,slot)
                else:donor.check_geometry(changed,'/data/disk1/cases/fixed-resident-donor-v1')
        for old,new in [('dfkv_slab_pool_extents 0','dfkv_slab_pool_extents{x="bad"} 0'),
                        ('dfkv_slab_pool_extents 0','dfkv_slab_pool_extents NaN'),
                        ('dfkv_slab_pool_extents 0','dfkv_slab_pool_extents -1'),
                        ('dfkv_slab_pool_extents 0','dfkv_slab_pool_extents 0.5')]:
            with self.assertRaises((ValueError,RuntimeError)):donor.check_geometry(text.replace(old,new),'/data/disk1/cases/fixed-resident-donor-v1')

    def test_qualification_has_full_fixed_puts_but_no_wait_or_get(self):
        plan,report,clock=self.run_plan(qualification=True)
        self.assertTrue(report['passed']);self.assertEqual(report['summary']['native']['get_attempts'],0)
        self.assertEqual(report['summary']['native']['put_acks'],72)
        self.assertEqual(report['requests'],[]);self.assertLess(clock.now,101*donor.NS)
        self.assertEqual(donor.check(plan,report),report['summary'])

    def test_actual_fake_schedule_waits185_keeps_hot_and_full_block_probes(self):
        plan,report,_=self.run_plan(miss=None)
        self.assertTrue(report['passed'],report['failure']);self.assertEqual(donor.check(plan,report),report['summary'])
        anchors=report['anchors'];origin=max(anchors['a_ack_ns'],anchors['initial_warm_finished_ns'])
        self.assertGreaterEqual(anchors['b_first_started_ns']-origin,185*donor.NS)
        self.assertEqual(anchors['cutoff_ns']-anchors['b_ack_ns'],1200*donor.NS)
        self.assertEqual(report['summary']['completed_probes'],32)
        self.assertTrue(all(row['state']=='completed' and row['overflow'] is False for row in report['probe_windows']))
        hot=[row for row in report['requests'] if row['kind']=='hot']
        self.assertTrue(hot);self.assertEqual(len(hot)%8,0)
        self.assertEqual(len({(row['due_ns'],row['chain_index']) for row in hot}),len(hot))
        self.assertEqual({tuple(row['object_ids']) for row in hot},{tuple(ids) for ids in plan['hot_chains']})

    def test_miss_does_not_skip_remaining_blocks_or_add_refill(self):
        plan,report,_=self.run_plan(hot_mode='cold',miss=1)
        self.assertTrue(report['passed']);donor.check(plan,report)
        probes=[row for row in report['requests'] if row['kind']=='probe']
        self.assertEqual(len(probes),32);self.assertTrue(all(len(row['statuses'])==8 for row in probes))
        self.assertEqual([row['usable_tokens'] for row in probes if row['chain_index']==0],[16]*4)
        self.assertEqual(report['summary']['native']['get_attempts'],64*4)
        self.assertEqual(report['summary']['native']['put_acks'],72)

    def test_failed_native_call_and_late_hot_preserve_unattempted_work(self):
        plan,report,_=self.run_plan(fail=1)
        self.assertFalse(report['passed']);self.assertTrue(report['unattempted_put_batches'])
        self.assertEqual(report['summary']['planned_probes'],32)
        self.assertEqual(len([row for row in report['requests'] if row['kind']=='probe']),32)
        donor.check(plan,report)
        plan,report,_=self.run_plan(get_ns=donor.NS)
        self.assertFalse(report['passed']);self.assertEqual(report['failure']['reason'],'schedule_lateness')
        self.assertTrue(any(row['state']!='completed' for row in report['requests']));donor.check(plan,report)

    def test_full_probe_overflow_is_recorded_and_fails(self):
        plan,report,_=self.run_plan(hot_mode='cold',get_ns=20*donor.NS)
        self.assertFalse(report['passed']);self.assertEqual(report['failure']['reason'],'probe_cutoff_overflow')
        self.assertTrue(report['probe_windows'][0]['overflow']);self.assertGreater(report['summary']['requests_finishing_after_cutoff'],0)
        donor.check(plan,report)

    def test_resealed_payload_timing_and_accounting_tampering_rejected(self):
        plan,report,_=self.run_plan(hot_mode='cold')
        for kind in ('payload','time','summary','ack_error'):
            changed=copy.deepcopy(report)
            if kind=='payload':next(row for row in changed['events'] if row['op']=='get')['observed_sha256']='0'*64
            elif kind=='time':changed['events'][0]['finished_ns']=0
            elif kind=='ack_error':changed['events'][0]['error']='IOError cannot be ACK'
            else:changed['summary']['native']['get_attempts']-=1
            with self.assertRaises(ValueError):donor.check(plan,_seal(changed))

    def test_real_resident_bytes_are_required_not_coarse_visits_or_bound_only(self):
        before=metrics();after=metrics(a=8192,a_ext=8,b=2048,b_ext=4,steals=4,released=4096)
        gate=donor.donor_gate(before,after,'lifetime');self.assertEqual(gate['residents'],4096)
        donor.phase_gate('after_a',before,{},'/data/disk1/cases/fixed-resident-donor-v1','lifetime')
        for bad in (metrics(a=9000),after.replace('dfkv_slab_lifetime_donor_released_residents_total 4096','dfkv_slab_lifetime_donor_released_residents_total 0'),
                    after.replace('dfkv_slab_cold_steals_total 0','dfkv_slab_cold_steals_total 1')):
            with self.assertRaises(ValueError):donor.donor_gate(before,bad,'lifetime')
        with self.assertRaises(ValueError):donor.phase_gate('after_a',metrics(a=9000),{},'/data/disk1/cases/fixed-resident-donor-v1','lifetime')
        legacy=donor.donor_gate(metrics(policy='legacy'),metrics(a=8192,a_ext=8,b=2048,b_ext=4,steals=4,released=4096,policy='legacy'),'legacy')
        self.assertIsNone(legacy['lifetime_internal'])

    def test_native_counter_paths_outcomes_and_denominators(self):
        before=metrics(a=0,a_ext=0,pool=12)
        for policy in ('legacy','lifetime'):
            after=metrics(policy=policy)
            replacements={'dfkv_cache_put_total':3,'dfkv_bytes_written_total':99,
                'dfkv_cache_hit_total':2,'dfkv_cache_miss_total':1,'dfkv_uring_reads_total':2,
                'dfkv_uring_completions_total':2,'dfkv_rdma_pull_requests_dispatched_total{path="uring"}':3,
                'dfkv_rdma_pull_requests_terminal_total{path="uring",result="success_nonempty"}':2,
                'dfkv_rdma_pull_requests_terminal_total{path="uring",result="not_found"}':1,
                'dfkv_slab_lifetime_read_success_total':2 if policy=='lifetime' else 0,
                'dfkv_slab_lifetime_read_applied_total':2 if policy=='lifetime' else 0}
            for name,value in replacements.items():after=after.replace(name+' 0\n',name+' '+str(value)+'\n')
            summary=dict(native=dict(put_acks=3,put_bytes=99,get_hits=2,get_misses=1,get_attempts=3))
            donor.check_native_counters(before,after,summary,policy,'/data/disk1/cases/fixed-resident-donor-v1')
            for old,new in [('dfkv_cache_hit_total 2','dfkv_cache_hit_total 3'),
                ('path="uring",result="not_found"} 1','path="uring",result="not_found"} 0'),
                ('dfkv_rdma_pull_decided_responses_unposted_total{path="uring"} 0','dfkv_rdma_pull_decided_responses_unposted_total{path="uring"} 1'),
                ('dfkv_slab_lifetime_read_io_unhealthy_total 0','dfkv_slab_lifetime_read_io_unhealthy_total 1')]:
                with self.assertRaises(ValueError):donor.check_native_counters(before,after.replace(old,new),summary,policy,'/data/disk1/cases/fixed-resident-donor-v1')

    def test_writer_has_own128MiB_contract_and_exclusive_output(self):
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)/'report.json';donor.write(path,dict(data='x'*(17*1024*1024)))
            self.assertGreater(path.stat().st_size,16*1024*1024)
            with self.assertRaises(FileExistsError):donor.write(path,{})

    def test_actual_cpp_one_store_route_keys_equal_across_plans(self):
        helper=os.environ.get('DFKV_ROUTE_PROBE')
        if helper is None:self.skipTest('actual C++ probe supplied by CTest/explicit environment')
        store='/data/disk1/cases/fixed-resident-donor-v1'
        with tempfile.TemporaryDirectory() as root:
            plan=donor.generate(a_count=64,b_count=8)
            manifest=donor.freeze_routes(helper,plan,store,Path(root)/'cold')
            other=donor.generate(a_count=64,b_count=8,hot_mode='mixed',duration_sec=3600)
            newer=donor.freeze_routes(helper,other,store,Path(root)/'mixed')
            self.assertEqual(manifest,newer);donor.verify_routes(manifest,other,store,Path(root)/'cold',helper)
            inputs=''.join(donor.object_for(plan,i)['namespace_hex']+' '+donor.object_for(plan,i)['key_hex']+'\n'
                for i in range(72))
            old_three=[helper]+[item for path in ('/data/disk1/old','/data/disk2/old','/data/disk3/old') for item in (path,'10')]
            checked=subprocess.run(old_three,input=inputs,text=True,capture_output=True,timeout=10)
            self.assertEqual(checked.returncode,0,checked.stderr)
            single=(Path(root)/'cold/oracle.stdout').read_text().splitlines()
            self.assertEqual([line.split()[1] for line in checked.stdout.splitlines()],[line.split()[1] for line in single])
            self.assertTrue(all(line.split()[0] in ('0','1','2') for line in checked.stdout.splitlines()))
            for command in ([helper,store,'0'],[helper,store,'65'],[helper,store,'10suffix'],
                            [helper,store,'10','/another','10'],[helper,store,'10',store,'10','/another','10']):
                self.assertNotEqual(subprocess.run(command,input=inputs,text=True,capture_output=True,timeout=10).returncode,0)
            (Path(root)/'cold/identities.jsonl').write_bytes(b'changed')
            with self.assertRaises(ValueError):donor.verify_routes(manifest,plan,store,Path(root)/'cold',helper)


class PhaseEvidenceTest(unittest.TestCase):
    def test_sidecar_precedes_next_phase_and_survives_fetch_failure(self):
        with tempfile.TemporaryDirectory() as root:
            with mock.patch.object(donor.runtime.baseline,'_scrape',return_value='raw phase metrics'), \
                 mock.patch.object(donor,'phase_gate',return_value={'passed':True}):
                prior={};row=donor.capture_phase_snapshot(root,'initial','/store','lifetime',prior)
                self.assertEqual(json.loads((Path(root)/'phase-initial.json').read_text()),row)
                self.assertEqual(row['sha256'],hashlib.sha256((Path(root)/row['file']).read_bytes()).hexdigest())
                with self.assertRaises(FileExistsError):donor.capture_phase_snapshot(root,'initial','/store','lifetime',prior)
            with mock.patch.object(donor.runtime.baseline,'_scrape',side_effect=TimeoutError('required phase timeout')):
                with self.assertRaises(TimeoutError):donor.capture_phase_snapshot(root,'after_a','/store','lifetime',prior)
            self.assertFalse((Path(root)/'phase-after_a.json').exists())
            self.assertTrue((Path(root)/'phase-initial.json').is_file())
            self.assertEqual(set(prior),{'initial'})

    def test_unsafe_name_and_failed_gate_cannot_claim_success(self):
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaises(ValueError):donor.capture_phase_snapshot(root,'../escape','/store','legacy',{})
            with mock.patch.object(donor.runtime.baseline,'_scrape',return_value='bad metrics'), \
                 mock.patch.object(donor,'phase_gate',side_effect=ValueError('unhealthy')):
                row=donor.capture_phase_snapshot(root,'initial','/store','legacy',{})
            self.assertFalse(row['gate']['passed']);self.assertIn('unhealthy',row['gate']['error'])


class NativeClientMetricsTest(unittest.TestCase):
    def library(self,events,*,size=None,data=b'dfkv_rdma_client_completion_timeouts_total 1\n'):
        signature=ct.CFUNCTYPE(ct.c_uint64,ct.c_void_p,ct.c_void_p,ct.c_uint64)
        def snapshot(handle,buffer,capacity):
            self.assertEqual(handle,101);self.assertNotIn('close',events)
            events.append('snapshot');ct.memmove(buffer,data,min(len(data),capacity-1))
            return len(data) if size is None else size
        # The stats path crosses the real ctypes C ABI signature, not a mocked
        # successful snapshot. Other callbacks only create a test handle.
        return SimpleNamespace(dfkv_stats_snapshot=signature(snapshot),dfkv_open_v2=lambda options:101,
            dfkv_transport_mode=lambda handle:b'rdma',dfkv_get_auto_status=lambda *args:None,
            dfkv_close=lambda handle:events.append('close'))

    def test_ctypes_snapshot_bytes_and_exclusive_ordinary_file(self):
        events=[];library=self.library(events)
        backend=SimpleNamespace(client=SimpleNamespace(lib=library,handle=101))
        with tempfile.TemporaryDirectory() as root:
            donor.capture_client_metrics(backend,root)
            path=Path(root)/'client-metrics.prom';self.assertTrue(path.is_file());self.assertFalse(path.is_symlink())
            self.assertEqual(path.read_bytes(),b'dfkv_rdma_client_completion_timeouts_total 1\n')
            donor.capture_client_metrics(backend,root)
            self.assertTrue((Path(root)/'client-metrics-error.json').is_file())
            self.assertEqual(path.read_bytes(),b'dfkv_rdma_client_completion_timeouts_total 1\n')

    def test_zero_truncated_huge_nonascii_and_nul_snapshots_rejected_bounded(self):
        for options in (dict(size=0),dict(size=65536),dict(size=(1<<64)-1),dict(data=b'bad\xff'),dict(data=b'bad\0text')):
            with self.subTest(options=options),tempfile.TemporaryDirectory() as root:
                backend=SimpleNamespace(client=SimpleNamespace(lib=self.library([],**options),handle=101))
                donor.capture_client_metrics(backend,root)
                self.assertFalse((Path(root)/'client-metrics.prom').exists())
                error=Path(root)/'client-metrics-error.json';self.assertLess(error.stat().st_size,4096)
                self.assertIn('error',json.loads(error.read_text()))

    def test_native_main_success_and_failed_report_snapshot_before_real_client_close(self):
        import disk_scenarios
        for passed in (True,False):
            events=[];library=self.library(events)
            report=dict(passed=passed,summary=dict(put_unknown=0 if passed else 64))
            with tempfile.TemporaryDirectory() as root:
                root=Path(root);plan=root/'plan.json';donor.write(plan,donor.generate())
                output=root/'out'
                argv=['run','--plan',str(plan),'--lib','fake-native-library','--members','n=127.0.0.1:12001',
                    '--output',str(output),'--store','/data/disk1/cases/fixed-resident-donor-v1','--policy','legacy','--qualification']
                with mock.patch.object(disk_scenarios,'load_library',return_value=library),mock.patch.object(donor,'replay',return_value=report):
                    self.assertEqual(donor.main(argv),0 if passed else 1)
                self.assertEqual(events,['snapshot','close'])
                self.assertEqual(json.loads((output/'report.json').read_text()),report)
                self.assertTrue((output/'client-metrics.prom').is_file())

    def test_snapshot_error_never_masks_original_replay_exception(self):
        import disk_scenarios
        events=[];library=self.library(events)
        def broken_snapshot(*args):events.append('snapshot-error');raise RuntimeError('stats error '+('x'*2000))
        library.dfkv_stats_snapshot=broken_snapshot
        with tempfile.TemporaryDirectory() as root:
            root=Path(root);plan=root/'plan.json';donor.write(plan,donor.generate());output=root/'out'
            argv=['run','--plan',str(plan),'--lib','fake-native-library','--members','n=127.0.0.1:12001',
                '--output',str(output),'--store','/data/disk1/cases/fixed-resident-donor-v1','--policy','legacy','--qualification']
            with mock.patch.object(disk_scenarios,'load_library',return_value=library),mock.patch.object(donor,'replay',side_effect=RuntimeError('original PUT uncertainty')):
                with self.assertRaisesRegex(RuntimeError,'original PUT uncertainty'):donor.main(argv)
            self.assertEqual(events,['snapshot-error','close'])
            error=json.loads((output/'client-metrics-error.json').read_text())
            self.assertLessEqual(len(error['error']),512);self.assertFalse((output/'report.json').exists())

    def test_capture_barrier_runs_after_handle_open_before_business(self):
        import disk_scenarios
        events=[];library=self.library(events)
        library.dfkv_open_v2=lambda options:events.append('open') or 101
        report=dict(passed=True,summary={})
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);plan=root/'plan.json';donor.write(plan,donor.generate());output=root/'out'
            argv=['run','--plan',str(plan),'--lib','fake-native-library','--members','n=127.0.0.1:12001',
                '--output',str(output),'--store','/data/disk1/cases/fixed-resident-donor-v1',
                '--policy','legacy','--qualification','--capture-dir',str(root/'capture')]
            def business(*args,**kwargs):
                events.append('business');return report
            with mock.patch.object(disk_scenarios,'load_library',return_value=library),mock.patch.object(donor,'replay',side_effect=business),mock.patch('native_wait_capture.before_replay',side_effect=lambda directory:events.append('barrier')):
                self.assertEqual(donor.main(argv),0)
            self.assertEqual(events,['open','barrier','business','snapshot','close'])

    def test_capture_barrier_failure_closes_handle_and_never_replays(self):
        import disk_scenarios
        events=[];library=self.library(events)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);plan=root/'plan.json';donor.write(plan,donor.generate());output=root/'out'
            argv=['run','--plan',str(plan),'--lib','fake-native-library','--members','n=127.0.0.1:12001',
                '--output',str(output),'--store','/data/disk1/cases/fixed-resident-donor-v1',
                '--policy','legacy','--qualification','--capture-dir',str(root/'capture')]
            with mock.patch.object(disk_scenarios,'load_library',return_value=library),mock.patch.object(donor,'replay') as replay,mock.patch('native_wait_capture.before_replay',side_effect=RuntimeError('capture not ready')):
                with self.assertRaisesRegex(RuntimeError,'capture not ready'):donor.main(argv)
                replay.assert_not_called()
            self.assertEqual(events,['snapshot','close'])
            self.assertFalse((output/'report.json').exists())

    def test_capture_cli_rejects_lifetime_before_output_creation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);plan=root/'plan.json';donor.write(plan,donor.generate());output=root/'out'
            argv=['run','--plan',str(plan),'--lib','missing','--members','n=127.0.0.1:12001',
                '--output',str(output),'--store','/data/disk1/cases/fixed-resident-donor-v1',
                '--policy','lifetime','--qualification','--capture-dir',str(root/'capture')]
            with self.assertRaisesRegex(ValueError,'legacy PUT-only'):donor.main(argv)
            self.assertFalse(output.exists())


if __name__=='__main__':unittest.main()
