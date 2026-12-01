"""Clock-driven synthetic adapters only; no service or accelerated production ages."""
import copy
import contextlib
import io
import json
import tempfile
from unittest import mock
from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import prefix_delayed as delayed
from prefix_chain import _seal


class Clock:
    def __init__(self):
        self.now=100*delayed.NS
    def clock(self):
        return self.now
    def sleep(self,seconds):
        self.now+=round(seconds*delayed.NS)


class Backend:
    transport='fake-rdma-test'
    def __init__(self,clock,fail=None,capacity=None):
        self.clock=clock
        self.values={}
        self.fail=fail
        self.capacity=capacity
        self.calls=0
    def put_many(self,objects,values):
        self.calls+=1
        self.clock.now+=1000
        if self.fail==('put',self.calls):
            return 'unknown'
        for obj,value in zip(objects,values):
            self.values[obj['key_hex']]=value
            if self.capacity is not None and len(self.values)>self.capacity:
                del self.values[next(iter(self.values))]
        return 'ack'
    def get(self,obj,expected):
        self.calls+=1
        self.clock.now+=1000
        if self.fail==('get',self.calls):
            return 'error',None
        value=self.values.get(obj['key_hex'])
        return ('miss',None) if value is None else ('hit',value)


class DelayedTest(unittest.TestCase):
    def plan(self,**kwargs):
        return delayed.generate(**dict(dict(prefill=24,steps=12,arrival_batch=24,
                                             delays_sec=[1,3,7],hot_interval_sec=2,length=32),**kwargs))
    def run_plan(self,plan=None,**backend_args):
        plan=plan or self.plan()
        clock=Clock()
        backend=Backend(clock,**backend_args)
        report=delayed.replay(plan,backend,clock=clock.clock,sleep=clock.sleep)
        return plan,report,backend
    def test_deterministic_strict_plan(self):
        plan=self.plan()
        self.assertEqual(plan,self.plan())
        delayed.validate(plan)
        for field,value in [('steps',True),('arrival_batch',23),('delays_sec',[1,1,2]),('interval_sec',9)]:
            with self.assertRaises(ValueError):
                self.plan(**{field:value})
        altered=copy.deepcopy(plan)
        altered['config']['extra']=1
        with self.assertRaises(ValueError):
            delayed.validate(_seal(altered))
    def test_full_enrollment_ack_due_censor_and_hot_denominators(self):
        plan,report,backend=self.run_plan()
        self.assertTrue(report['passed'])
        summary=delayed.check(plan,report)
        self.assertEqual(summary['planned_chains'],36)
        self.assertEqual(summary['enrolled_chains'],36)
        self.assertEqual(summary['arrival_batches_acked'],12)
        self.assertEqual(summary['planned_requests'],54)
        self.assertEqual(summary['by_kind']['hot-long']['planned'],6)
        self.assertEqual(summary['by_delay']['1']['completed'],11)
        self.assertEqual(summary['by_delay']['3']['completed'],9)
        self.assertEqual(summary['by_delay']['7']['completed'],5)
        self.assertEqual(summary['censored_chains'],11)
        for row in report['requests']:
            if row['kind']=='delayed' and row['state']=='completed':
                self.assertGreaterEqual(row['age_ns'],row['delay_sec']*delayed.NS)
                self.assertLessEqual(row['age_ns'],(row['delay_sec']+2)*delayed.NS)
                self.assertEqual(row['age_ns'],row['started_ns']-row['ack_ns'])
        self.assertEqual(summary['native']['get_errors'],0)
        self.assertEqual(summary['native']['put_bytes'],summary['native']['put_acks']*32)
    def test_first_prefix_freezes_before_refill(self):
        plan,report,_=self.run_plan(capacity=24)
        self.assertTrue(report['passed'])
        delayed.check(plan,report)
        rows=[row for row in report['requests'] if row['kind'].startswith('hot-') and row.get('refill_put_acks')]
        self.assertTrue(rows)
        for row in rows:
            self.assertLess(row['usable_tokens'],row['target_tokens'])
            self.assertEqual(row['refill_put_acks'],len(row['object_ids'])-row['first_unconfirmed_block'])
            self.assertEqual(row['outcomes'][row['first_unconfirmed_block']],'miss')
    def test_unknown_batch_aborts_and_preserves_fixed_denominators(self):
        plan,report,backend=self.run_plan(fail=('put',1))
        self.assertFalse(report['passed'])
        summary=delayed.check(plan,report)
        self.assertEqual(backend.calls,1)
        self.assertEqual(summary['native']['put_unknown'],24)
        self.assertEqual(summary['native']['put_acks'],0)
        self.assertEqual(summary['planned_requests'],54)
        self.assertEqual(summary['by_kind']['delayed']['not_attempted'],36)
        self.assertEqual(summary['by_kind']['hot-long']['not_attempted'],6)
        self.assertIsNone(summary['by_kind']['hot-long']['token_reuse_ratio'])
    def test_get_error_not_cache_miss(self):
        plan,report,_=self.run_plan(fail=('get',2))
        self.assertFalse(report['passed'])
        summary=delayed.check(plan,report)
        self.assertEqual(summary['native']['get_errors'],1)
        self.assertEqual(summary['native']['get_misses'],0)
    def test_warmup_native_error_or_unknown_preserves_first_failure(self):
        for status in ('error','unknown'):
            with self.subTest(status=status):
                clock=Clock()
                backend=Backend(clock)
                def failed_get(obj,expected):
                    backend.calls+=1
                    return status,None
                backend.get=failed_get
                plan=self.plan()
                report=delayed.replay(plan,backend,clock=clock.clock,sleep=clock.sleep)
                self.assertFalse(report['passed'])
                delayed.check(plan,report)
                self.assertEqual(report['failure'],dict(reason='native_failure',event_index=1,status=status))
                self.assertEqual(backend.calls,2)
                self.assertEqual(len(report['events']),2)
                self.assertEqual(report['events'][-1]['kind'],'warmup')
    def test_genuine_warmup_miss_still_fails_without_refill(self):
        clock=Clock()
        backend=Backend(clock)
        def missing_get(obj,expected):
            backend.calls+=1
            return 'miss',None
        backend.get=missing_get
        plan=self.plan()
        report=delayed.replay(plan,backend,clock=clock.clock,sleep=clock.sleep)
        self.assertFalse(report['passed'])
        delayed.check(plan,report)
        self.assertEqual(report['failure'],dict(reason='warmup_miss'))
        self.assertEqual(backend.calls,2)
        self.assertEqual([event['op'] for event in report['events']],['put','get'])
        self.assertEqual(report['requests'][0]['refill_put_acks'],0)
    def test_late_first_get_native_error_or_unknown_remains_original_cause(self):
        for status in ('error','unknown'):
            with self.subTest(status=status):
                clock=Clock()
                backend=Backend(clock)
                put=backend.put_many
                get=backend.get
                def slow_second_arrival(objects,values):
                    result=put(objects,values)
                    if objects[0]['object_id']==48:
                        clock.now+=3*delayed.NS
                    return result
                def failed_new_get(obj,expected):
                    if obj['object_id']>=24:
                        backend.calls+=1
                        return status,None
                    return get(obj,expected)
                backend.put_many=slow_second_arrival
                backend.get=failed_new_get
                plan=self.plan()
                report=delayed.replay(plan,backend,clock=clock.clock,sleep=clock.sleep)
                self.assertFalse(report['passed'])
                delayed.check(plan,report)
                self.assertEqual(report['failure'],dict(reason='native_failure',event_index=len(report['events'])-1,status=status))
                self.assertEqual(report['events'][-1]['kind'],'delayed')
                self.assertEqual(len(report['events']),backend.calls)
                rows=[row for row in report['requests'] if row['kind']=='delayed' and row['state']=='failed']
                self.assertEqual(len(rows),1)
                self.assertGreater(rows[0]['age_ns'],(rows[0]['delay_sec']+2)*delayed.NS)
                self.assertEqual(rows[0]['event_end']-rows[0]['event_start'],1)
                self.assertEqual(rows[0]['outcomes'][0],status)
                self.assertIsNone(rows[0]['usable_tokens'])
    def test_wrong_payload_fails_closed(self):
        clock=Clock()
        backend=Backend(clock)
        backend.get=lambda obj,expected:('hit',b'x')
        plan=self.plan()
        report=delayed.replay(plan,backend,clock=clock.clock,sleep=clock.sleep)
        self.assertFalse(report['passed'])
        self.assertEqual(delayed.check(plan,report)['native']['get_errors'],1)
    def test_missed_tick_is_failure_not_reduced_successful_load(self):
        clock=Clock()
        backend=Backend(clock)
        def late_sleep(seconds):
            clock.now+=round((seconds+4)*delayed.NS)
        plan=self.plan()
        report=delayed.replay(plan,backend,clock=clock.clock,sleep=late_sleep)
        self.assertFalse(report['passed'])
        self.assertEqual(report['failure']['reason'],'arrival_deadline')
        summary=delayed.check(plan,report)
        self.assertEqual(summary['planned_requests'],54)
        self.assertLess(summary['arrival_batches_acked'],12)
    def test_rehashed_raw_and_accounting_tamper_rejected(self):
        plan,report,_=self.run_plan()
        changes=[lambda r:r['events'][0].update(ids=[999]),
                 lambda r:r['events'][0].update(finished_ns=0),
                 lambda r:r['events'][0]['ids'].__setitem__(0,False),
                 lambda r:r['controls'][1].update(index=False),
                 lambda r:r['events'][1].update(status='miss'),
                 lambda r:r['controls'][1].update(target_ns=0),
                 lambda r:r['requests'][3].update(target_tokens=1),
                 lambda r:r['summary']['native'].update(put_acks=1),
                 lambda r:r['summary'].update(censored_chains=0)]
        for change in changes:
            value=copy.deepcopy(report)
            change(value)
            value=_seal(value)
            with self.assertRaises(ValueError):
                delayed.check(plan,value)
    def test_plan_lists_do_not_alias_defaults(self):
        plan=delayed.generate()
        plan['config']['delays_sec'][0]=2
        self.assertEqual(delayed.generate()['config']['delays_sec'],[45,185,600])
    def test_actual_ack_edge_changes_censor_not_planned_enrollment(self):
        plan=self.plan()
        _,report,_=self.run_plan(plan)
        self.assertEqual(report['summary']['by_delay']['1']['due'],11)
        self.assertEqual(report['summary']['by_delay']['1']['planned'],12)
        self.assertEqual(report['summary']['by_delay']['1']['planned_target_tokens'],12*160)
        self.assertEqual(report['summary']['by_delay']['1']['censored_target_tokens'],160)
        self.assertEqual(report['summary']['by_delay']['1']['full_prefix_count'],11)
    def test_late_reuse_stops_after_first_observation(self):
        clock=Clock()
        backend=Backend(clock)
        original=backend.put_many
        def slow_third_arrival(objects,values):
            status=original(objects,values)
            if objects[0]['object_id']==72:
                clock.now+=3*delayed.NS
            return status
        backend.put_many=slow_third_arrival
        plan=self.plan()
        report=delayed.replay(plan,backend,clock=clock.clock,sleep=clock.sleep)
        self.assertFalse(report['passed'])
        delayed.check(plan,report)
        self.assertEqual(report['failure']['reason'],'reuse_deadline')
        self.assertEqual(report['events'][-1]['kind'],'delayed')
        failed=[row for row in report['requests'] if row['kind']=='delayed' and row['state']=='failed']
        self.assertEqual(len(failed),1)
        self.assertEqual(failed[0]['event_end']-failed[0]['event_start'],1)
        self.assertIsNone(failed[0]['usable_tokens'])
        self.assertEqual(failed[0]['confirmed_prefix_tokens'],8)
    def test_unknown_suffix_put_aborts_without_ack_or_later_calls(self):
        clock=Clock()
        backend=Backend(clock,capacity=24)
        original=backend.put_many
        def fail_suffix(objects,values):
            if objects[0]['object_id']==0:
                backend.calls+=1
                return 'unknown'
            return original(objects,values)
        backend.put_many=fail_suffix
        plan=self.plan()
        report=delayed.replay(plan,backend,clock=clock.clock,sleep=clock.sleep)
        self.assertFalse(report['passed'])
        summary=delayed.check(plan,report)
        self.assertEqual(report['events'][-1]['kind'],'refill-hot-long')
        self.assertEqual(report['events'][-1]['status'],'unknown')
        self.assertEqual(summary['native']['put_unknown'],8)
        self.assertEqual(summary['by_kind']['hot-long']['refill_put_acks'],0)
        self.assertEqual(len(report['events']),backend.calls)
    def test_actual_native_batch_adapter_passes_every_key_and_value(self):
        adapter=object.__new__(delayed.RdmaBackend)
        adapter.client=mock.Mock()
        plan=self.plan()
        objects=[delayed.object_for(plan,index) for index in (3,4,5)]
        values=[delayed.payload(plan,obj) for obj in objects]
        self.assertEqual(adapter.put_many(objects,values),'ack')
        adapter.client.put.assert_called_once_with([bytes.fromhex(obj['key_hex']) for obj in objects],values)
        adapter.client.put.side_effect=RuntimeError('native failed')
        with self.assertRaises(RuntimeError):
            adapter.put_many(objects,values)
    def test_loader_duplicate_nonfinite_bound_and_cli_exclusive_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            path=root/'input.json'
            for data in ('{"x":1,"x":2}','{"x":NaN}'):
                path.write_text(data)
                with self.assertRaises(ValueError):
                    delayed.load(path)
            path.write_bytes(b'x'*100)
            with mock.patch.object(delayed,'MAX_FILE_BYTES',16):
                with self.assertRaises(ValueError):
                    delayed.load(path)
            plan=self.plan()
            plan_path=root/'plan.json'
            delayed._write(plan_path,plan)
            clock=Clock()
            backend=Backend(clock)
            backend.close=mock.Mock()
            replay=delayed.replay
            output=root/'result'
            sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'integration/common/src'))
            import disk_scenarios
            with contextlib.redirect_stdout(io.StringIO()),contextlib.redirect_stderr(io.StringIO()), \
                    mock.patch.object(delayed,'RdmaBackend',return_value=backend), \
                    mock.patch.object(disk_scenarios,'load_library',return_value=object()), \
                    mock.patch.object(delayed,'replay',side_effect=lambda p,b:replay(p,b,clock=clock.clock,sleep=clock.sleep)):
                argv=['run','--lib','unused','--members','n=127.0.0.1:12001','--plan',str(plan_path),'--output',str(output)]
                self.assertEqual(delayed.main(argv),0)
                backend.close.assert_called_once()
                self.assertEqual(delayed.main(argv),1)
                self.assertEqual(delayed.main(['check','--plan',str(plan_path),'--ledger',str(output/'report.json')]),0)
            delayed.check(plan,delayed.load(output/'report.json'))
    def test_transport_has_no_tcp_fallback(self):
        clock=Clock()
        backend=Backend(clock)
        backend.transport='tcp'
        with self.assertRaises(ValueError):
            delayed.replay(self.plan(),backend,clock=clock.clock,sleep=clock.sleep)
    def test_default_no_sleep_clock_simulation_bounded_size(self):
        plan=delayed.generate()
        _,report,_=self.run_plan(plan)
        self.assertTrue(report['passed'])
        delayed.check(plan,report)
        self.assertLess(len(delayed.encode(report)),delayed.MAX_FILE_BYTES)
        self.assertEqual(report['summary']['enrolled_chains'],2700)
        self.assertEqual(report['summary']['planned_requests'],3240)


class MixedDelayedTest(unittest.TestCase):
    run_plan = DelayedTest.run_plan
    def plan(self, **kwargs):
        return delayed.generate(**dict(dict(prefill=24, steps=12, arrival_batch=24,
                                             delays_sec=[1, 3, 7], hot_interval_sec=2,
                                             sizes=[4096, 16384, 65536]), **kwargs))

    def test_mixed_size_identity_payload_and_no_alias(self):
        plan = self.plan()
        self.assertEqual(plan['schema'], 'dfkv-prefix-delayed-plan-v2')
        lengths = [delayed.object_for(plan, index)['length'] for index in range(12)]
        self.assertEqual(lengths, [4096, 16384, 65536] * 4)
        for index in range(12):
            obj = delayed.object_for(plan, index)
            self.assertEqual(len(delayed.payload(plan, obj)), obj['length'])
        plan['config']['sizes'][0] = 1
        self.assertEqual(self.plan()['config']['sizes'], [4096, 16384, 65536])
        self.assertEqual(delayed.generate()['schema'], 'dfkv-prefix-delayed-plan-v1')
        self.assertNotIn('sizes', delayed.generate()['config'])
        scalar = delayed.object_for(delayed.generate(), 0)
        mixed = delayed.object_for(self.plan(), 0)
        self.assertNotEqual(mixed['namespace_hex'], scalar['namespace_hex'])
        self.assertNotEqual(mixed['key_hex'], scalar['key_hex'])
        self.assertEqual(delayed.generate()['sha256'], '280a04bbd7ff58fd7dcd4d7fc6e998f8cce9c5099af08cc5b48957d3506b86a8')

    def test_mixed_byte_accounting_and_enrollment_bins(self):
        plan, report, _ = self.run_plan(capacity=24)
        self.assertTrue(report['passed'])
        self.assertEqual(report['schema'], 'dfkv-prefix-delayed-ledger-v2')
        summary = delayed.check(plan, report)
        put_bytes = sum(sum(delayed.object_for(plan, index)['length'] for index in event['ids'])
                        for event in report['events'] if event['op'] == 'put' and event['status'] == 'ack')
        self.assertEqual(summary['native']['put_bytes'], put_bytes)
        for row in report['requests']:
            if row.get('refill_put_acks'):
                suffix = row['object_ids'][-row['refill_put_acks']:]
                self.assertEqual(row['refill_payload_bytes'], sum(delayed.object_for(plan, index)['length'] for index in suffix))
        business = [row for row in report['requests'] if row['kind'] != 'warmup']
        self.assertEqual(sum(row['planned'] for row in summary['by_enrollment_window'].values()), len(business))
        self.assertEqual(summary['by_enrollment_window']['0']['planned'], len(business))
        self.assertEqual(summary['enrollment_window_sec'], 300)
        # Size summaries describe native objects, not business prefix hit ratios.
        for length in ('4096', '16384', '65536'):
            native = summary['native_by_size'][length]
            self.assertEqual(native['put_bytes'], native['put_acks'] * int(length))
        self.assertEqual(sum(row['put_bytes'] for row in summary['native_by_size'].values()), put_bytes)

    def test_mixed_cli_opens_matching_namespace(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan = self.plan(steps=1)
            delayed._write(root / 'plan.json', plan)
            clock = Clock()
            backend = Backend(clock)
            backend.close = mock.Mock()
            replay = delayed.replay
            import disk_scenarios
            with contextlib.redirect_stdout(io.StringIO()), \
                    mock.patch.object(delayed, 'RdmaBackend', return_value=backend) as constructor, \
                    mock.patch.object(disk_scenarios, 'load_library', return_value='library'), \
                    mock.patch.object(delayed, 'replay', side_effect=lambda p, b: replay(p, b, clock=clock.clock, sleep=clock.sleep)):
                self.assertEqual(delayed.main(['run', '--lib', 'unused', '--members', 'n=127.0.0.1:12001',
                                               '--plan', str(root / 'plan.json'), '--output', str(root / 'result')]), 0)
            constructor.assert_called_once_with('library', 'n=127.0.0.1:12001', b'prefix-mixed-v2\x00')
            backend.close.assert_called_once()
            delayed.check(plan, delayed.load(root / 'result/report.json'))

    def test_mixed_invalid_sizes_and_batch_memory_bound(self):
        for sizes in ([], [4096, 4096], [16384, 4096], [4096, True], [8192], (4096,), None):
            with self.subTest(sizes=sizes), self.assertRaises(ValueError):
                self.plan(sizes=sizes)
        for kwargs in (dict(length=32), dict(arrival_batch=65), dict(steps=1801)):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.plan(**kwargs)

    def test_mixed_rehashed_byte_or_segment_tamper_rejected(self):
        plan, report, _ = self.run_plan(capacity=24)
        changes = [lambda row: row['summary']['native_by_size']['4096'].update(put_bytes=1),
                   lambda row: row['summary']['by_enrollment_window']['0'].update(planned=1),
                   lambda row: row['summary'].update(enrollment_window_sec=1)]
        for change in changes:
            altered = copy.deepcopy(report)
            change(altered)
            with self.assertRaises(ValueError):
                delayed.check(plan, _seal(altered))

    def test_payload_sizes_cross_default_slot_boundary_and_warmup_miss(self):
        # The fixture evicts by object count, not production extent geometry.
        plan = self.plan(sizes=[4096, 1048577], steps=3)
        _, report, _ = self.run_plan(plan, capacity=8)
        self.assertTrue(report['passed'])
        delayed.check(plan, report)
        warmup = [row for row in report['requests'] if row['kind'] == 'warmup']
        self.assertEqual(len(warmup), 3)
        self.assertTrue(any(row['usable_tokens'] != row['target_tokens'] for row in warmup))
        self.assertTrue(all(row['refill_put_acks'] == 0 for row in warmup))
        self.assertEqual([delayed.object_for(plan, index)['length'] for index in range(4)],
                         [4096, 1048577, 4096, 1048577])

    def test_mixed_unknown_put_or_native_error_preserves_fixed_plan(self):
        for failure in (('put', 1), ('get', 2)):
            with self.subTest(failure=failure):
                plan, report, _ = self.run_plan(fail=failure)
                self.assertFalse(report['passed'])
                summary = delayed.check(plan, report)
                self.assertEqual(report['failure']['reason'], 'native_failure')
                self.assertEqual(sum(row['planned'] for row in summary['by_enrollment_window'].values()), 54)
                self.assertEqual(summary['native']['get_misses'], 0)
                self.assertEqual(summary['native']['put_bytes'], 0 if failure[0] == 'put' else 24 * (4096 + 16384 + 65536) // 3)

    def test_long_clock_1800_seconds_preserves_all_planned_bins(self):
        plan = self.plan(steps=1800, sizes=[4096], hot_interval_sec=30,
                         delays_sec=[45, 185, 600])
        _, report, _ = self.run_plan(plan, capacity=24)
        self.assertTrue(report['passed'])
        summary = delayed.check(plan, report)
        self.assertEqual(summary['planned_chains'], 5400)
        self.assertEqual(summary['planned_requests'], 5580)
        self.assertEqual(set(summary['by_enrollment_window']), {'0', '300', '600', '900', '1200', '1500'})
        self.assertEqual(sum(row['planned'] for row in summary['by_enrollment_window'].values()), 5580)
        self.assertEqual(summary['by_delay']['600']['due'], 1200)
        self.assertEqual(summary['by_delay']['600']['censored'], 600)
        self.assertEqual(report['cutoff_ns'] - report['measurement_started_ns'], 1800 * delayed.NS)
        self.assertLess(len(delayed.encode(report)), delayed.MAX_FILE_BYTES)


class DueFirstTest(unittest.TestCase):
    def scenario(self, due_first=None, *, slow_first_get=False, busy_seconds=1.5, failure=None, tick_slip=0):
        config = dict(prefill=24, steps=8, arrival_batch=24, delays_sec=[1, 3, 5],
                      hot_interval_sec=30, sizes=[4096])
        if due_first is not None:
            config['due_first'] = due_first
        plan = delayed.generate(**config)
        clock = Clock()
        backend = Backend(clock, fail=failure)
        original_put, original_get = backend.put_many, backend.get
        first_query = True
        def put(objects, values):
            status = original_put(objects, values)
            index = objects[0]['object_id']
            if index == 24:
                clock.now += delayed.NS // 10
            elif index == 48:
                clock.now += delayed.NS // 1000
            elif index == 72:
                clock.now += round(busy_seconds * delayed.NS)
            return status
        def get(obj, expected):
            nonlocal first_query
            result = original_get(obj, expected)
            if slow_first_get and obj['object_id'] == 24 and first_query:
                clock.now += round(float(slow_first_get) * delayed.NS)
                first_query = False
            return result
        backend.put_many, backend.get = put, get
        sleep = clock.sleep
        def shifted_sleep(seconds):
            nonlocal tick_slip
            sleep(seconds + tick_slip)
            tick_slip = 0
        report = delayed.replay(plan, backend, clock=clock.clock, sleep=shifted_sleep)
        delayed.check(plan, report)
        return plan, report

    def test_busy_arrival_old_late_and_due_first_timely(self):
        _, old = self.scenario()
        self.assertFalse(old['passed'])
        self.assertEqual(old['failure']['reason'], 'reuse_deadline')
        first = next(row for row in old['requests'] if row['kind'] == 'delayed')
        self.assertGreater(first['age_ns'], 3 * delayed.NS)
        _, current = self.scenario(True)
        self.assertTrue(current['passed'])
        first = next(row for row in current['requests'] if row['kind'] == 'delayed')
        self.assertLessEqual(first['age_ns'], 3 * delayed.NS)
        self.assertEqual(current['summary']['planned_requests'], old['summary']['planned_requests'])
        self.assertEqual(current['summary']['arrival_batches_acked'], 8)

    def test_due_horizon_refreshes_between_requests_before_busy_arrival(self):
        _, report = self.scenario(True, slow_first_get=.2)
        self.assertTrue(report['passed'])
        events = report['events']
        first = next(index for index, event in enumerate(events) if event['kind'] == 'delayed' and event['ids'] == [24])
        second = next(index for index, event in enumerate(events) if event['kind'] == 'delayed' and event['ids'] == [48])
        third_arrival = next(index for index, event in enumerate(events) if event['kind'] == 'arrival' and event['ids'][0] == 72)
        self.assertLess(first, second)
        self.assertLess(second, third_arrival)
        # The second chain becomes eligible during the first chain's GETs.
        second_row = next(row for row in report['requests'] if row['kind'] == 'delayed' and row['step'] == 1 and row['delay_sec'] == 1)
        self.assertGreater(events[first]['started_ns'], second_row['ack_ns'])
        self.assertLess(events[first]['started_ns'], second_row['ack_ns'] + delayed.NS)
        self.assertGreaterEqual(events[second]['started_ns'], second_row['ack_ns'] + delayed.NS)

    def test_strict_flag_only_v2_and_default_absent(self):
        for value in (0, 1, None, 'true', [], {}):
            with self.subTest(value=value), self.assertRaises(ValueError):
                delayed.generate(sizes=[4096], due_first=value)
        for value in (False, True):
            with self.assertRaises(ValueError):
                delayed.generate(due_first=value)
        plan, absent = self.scenario()
        self.assertNotIn('due_first', plan['config'])
        explicit_plan, explicit_false = self.scenario(False)
        self.assertNotEqual(plan['sha256'], explicit_plan['sha256'])
        # Explicit false changes plan identity only, not schedule/outcomes.
        explicit_false['plan_sha256'] = absent['plan_sha256']
        self.assertEqual(delayed.encode(_seal(explicit_false)), delayed.encode(absent))
        self.assertEqual(delayed.generate()['sha256'], '280a04bbd7ff58fd7dcd4d7fc6e998f8cce9c5099af08cc5b48957d3506b86a8')

    def test_old_v1_and_v2_reference_ledgers_remain_byte_compatible(self):
        # Frozen pre-repair a0c01406 client, small deterministic fixture ledgers.
        expected = ['3a8c190af35259ca50f82d35a21af87b26f413c4a1e0912de89c13a1f3ab5601', '6f3a2757892e6a25ea885fc9840539385a64aee0ea8a4b4d2a733539a7b1ab52']
        for mixed, digest in zip((False, True), expected):
            config = dict(prefill=24, steps=4, arrival_batch=24, delays_sec=[1, 2, 3], hot_interval_sec=30)
            config.update(sizes=[4096]) if mixed else config.update(length=32)
            plan = delayed.generate(**config)
            clock = Clock()
            report = delayed.replay(plan, Backend(clock), clock=clock.clock, sleep=clock.sleep)
            self.assertEqual(report['sha256'], digest)
            self.assertTrue(report['passed'])
            delayed.check(plan, report)

    def test_predrain_past_tick_budget_stops_before_new_arrival(self):
        _, report = self.scenario(True, slow_first_get=3, tick_slip=.2)
        self.assertFalse(report['passed'])
        self.assertEqual(report['failure'], dict(reason='arrival_deadline', step=1))
        self.assertEqual(report['summary']['arrival_batches_acked'], 1)
        self.assertEqual(report['summary']['native']['get_errors'], 0)
        self.assertFalse(any(event['op'] == 'put' and event['kind'] == 'arrival' and event['ids'][0] == 48
                             for event in report['events']))

    def test_due_first_does_not_relax_deadline_or_hide_native_failure(self):
        _, report = self.scenario(True, busy_seconds=4)
        self.assertFalse(report['passed'])
        self.assertEqual(report['failure']['reason'], 'reuse_deadline')
        self.assertEqual(report['summary']['native']['get_errors'], 0)
        for failure in (('put', 1), ('get', 2)):
            _, failed = self.scenario(True, failure=failure)
            self.assertFalse(failed['passed'])
            self.assertEqual(failed['failure']['reason'], 'native_failure')
            self.assertEqual(failed['summary']['planned_requests'], 27)
            self.assertEqual(failed['summary']['enrolled_chains'], 0)


class SparseArrivalTest(unittest.TestCase):
    run_plan = DelayedTest.run_plan

    def plan(self, **kwargs):
        return delayed.generate(**dict(dict(prefill=24, steps=4, interval_sec=8,
            arrival_batch=64, delays_sec=[1, 3, 7], hot_interval_sec=5,
            sizes=[4096], due_first=True), **kwargs))

    def test_sparse_arrival_keeps_one_second_due_and_five_second_hot_clocks(self):
        for interval in (2, 4, 8):
            for due_first in (False, True):
                with self.subTest(interval=interval, due_first=due_first):
                    plan, report, _ = self.run_plan(self.plan(interval_sec=interval, due_first=due_first))
                    self.assertTrue(report['passed'], report['failure'])
                    summary = delayed.check(plan, report)
                    duration = 4 * interval
                    start = report['measurement_started_ns']
                    ticks = [row for row in report['controls'] if row['kind'] == 'tick']
                    self.assertEqual([row['index'] for row in ticks], list(range(duration)))
                    self.assertEqual([row['target_ns'] - start for row in ticks],
                                     [second * delayed.NS for second in range(duration)])
                    self.assertEqual(report['cutoff_ns'] - start, duration * delayed.NS)
                    arrivals = [event for event in report['events'] if event['kind'] == 'arrival']
                    self.assertEqual(len(arrivals), 4)
                    self.assertEqual([event['ids'][0] for event in arrivals], [24, 88, 152, 216])
                    for row, event in enumerate(arrivals):
                        lateness = event['started_ns'] - start - row * interval * delayed.NS
                        self.assertGreaterEqual(lateness, 0)
                        self.assertLess(lateness, 100000)
                    hot = [row for row in report['requests'] if row['kind'] == 'hot-long']
                    self.assertEqual([row['step'] for row in hot], list(range(0, duration, 5)))
                    for row in hot:
                        self.assertLess(abs(row['started_ns'] - start - row['step'] * delayed.NS), 100000)
                    for row in report['requests']:
                        if row['kind'] == 'delayed' and row['state'] == 'completed':
                            self.assertGreaterEqual(row['age_ns'], row['delay_sec'] * delayed.NS)
                            self.assertLessEqual(row['age_ns'], (row['delay_sec'] + 2) * delayed.NS)
                    self.assertEqual(summary['planned_requests'], 12 + 3 * len(hot))
                    self.assertEqual(summary['planned_chains'], 12)
                    self.assertEqual(summary['arrival_batches_acked'], 4)
                    self.assertEqual(summary['by_kind']['delayed']['not_attempted'], 0)
                    for delay in (1, 3, 7):
                        expected = sum(step * interval + delay < duration for step in range(4))
                        self.assertEqual(summary['by_delay'][str(delay)]['completed'], expected)
                        self.assertEqual(summary['by_delay'][str(delay)]['censored'], 4 - expected)

    def test_duration_bound_and_rehashed_sparse_tamper(self):
        for interval in (True, 0, 9, 1.0, '2'):
            with self.subTest(interval=interval), self.assertRaises(ValueError):
                self.plan(interval_sec=interval)
        self.plan(steps=225, interval_sec=8)
        with self.assertRaises(ValueError):
            self.plan(steps=226, interval_sec=8)
        plan, report, _ = self.run_plan()
        for change in (lambda r: r['controls'][2].update(target_ns=0),
                       lambda r: r['summary']['by_kind']['hot-long'].update(planned=1),
                       lambda r: next(row for row in r['requests'] if row['kind'] == 'hot-long').update(step=1)):
            altered = copy.deepcopy(report)
            change(altered)
            with self.assertRaises(ValueError):
                delayed.check(plan, _seal(altered))

    def test_sparse_scheduler_gap_aborts_without_skipping_arrivals(self):
        clock = Clock()
        backend = Backend(clock)
        plan = self.plan()
        def late_sleep(seconds):
            clock.now += round((seconds + 4) * delayed.NS)
        report = delayed.replay(plan, backend, clock=clock.clock, sleep=late_sleep)
        self.assertFalse(report['passed'])
        self.assertEqual(report['failure']['reason'], 'arrival_deadline')
        summary = delayed.check(plan, report)
        self.assertEqual(summary['arrival_batches_acked'], 1)
        self.assertEqual(summary['planned_chains'], 12)
        self.assertEqual(summary['by_kind']['hot-long']['planned'], 7)
        self.assertGreater(summary['by_kind']['hot-long']['not_attempted'], 0)

    def test_full_1800_second_sparse_pressure_has_all_delays_and_fixed_denominators(self):
        plan, report, _ = self.run_plan(self.plan(steps=225, interval_sec=8,
            delays_sec=[45,185,600]), capacity=24)
        self.assertTrue(report['passed'], report['failure'])
        summary = delayed.check(plan, report)
        self.assertEqual(report['cutoff_ns'] - report['measurement_started_ns'], 1800 * delayed.NS)
        self.assertEqual(summary['arrival_batches_acked'], 225)
        self.assertEqual(summary['planned_requests'], 1755)
        self.assertEqual(summary['by_kind']['hot-long']['planned'], 360)
        for delay, completed in ((45,220),(185,202),(600,150)):
            self.assertEqual(summary['by_delay'][str(delay)]['completed'], completed)
            self.assertEqual(summary['by_delay'][str(delay)]['censored'], 225-completed)
        self.assertEqual([row['planned'] for row in summary['by_enrollment_window'].values()],
                         [294,291,294,291,294,291])
        self.assertLess(len(delayed.encode(report)), delayed.MAX_FILE_BYTES)

    def test_actual_monotonic_sparse_schedule_with_fake_backend(self):
        # Real wall-clock scheduling, still no native client, VM or service.
        plan = self.plan(steps=2, interval_sec=2, hot_interval_sec=1,
                         delays_sec=[1,2,3])
        backend = Backend(Clock())
        report = delayed.replay(plan, backend)
        self.assertTrue(report['passed'], report['failure'])
        summary = delayed.check(plan, report)
        self.assertEqual(summary['arrival_batches_acked'], 2)
        self.assertEqual(summary['by_kind']['hot-long']['completed'], 4)
        self.assertEqual(report['cutoff_ns'] - report['measurement_started_ns'], 4 * delayed.NS)
        self.assertGreaterEqual(report['controls'][-1]['time_ns'], report['cutoff_ns'])
        self.assertLessEqual(report['controls'][-1]['time_ns'], report['cutoff_ns'] + 2*delayed.NS)

    def test_sparse_hot_and_delayed_enrollment_bins_use_their_own_time_units(self):
        plan, report, _ = self.run_plan(self.plan(steps=76, interval_sec=8, hot_interval_sec=5))
        self.assertTrue(report['passed'], report['failure'])
        summary = delayed.check(plan, report)
        bins = summary['by_enrollment_window']
        self.assertEqual(set(bins), {'0', '300', '600'})
        self.assertEqual([bins[key]['planned'] for key in ('0', '300', '600')],
                         [38 * 3 + 60 * 3, 37 * 3 + 60 * 3, 1 * 3 + 2 * 3])
        self.assertEqual(sum(row['planned'] for row in bins.values()), summary['planned_requests'])


class RepeatedReuseTest(unittest.TestCase):
    run_plan = DelayedTest.run_plan

    def plan(self, **kwargs):
        return delayed.generate(**dict(dict(prefill=24, steps=12, arrival_batch=24,
            delays_sec=[1,3,7], hot_interval_sec=2, sizes=[4096],
            repeat_offsets_sec=[0,2,4], repeat_cohort_stride=2), **kwargs))

    def test_opt_in_schema_bounds_copy_and_default_preservation(self):
        plan = self.plan()
        self.assertEqual(plan['schema'], 'dfkv-prefix-delayed-plan-v3')
        delayed.validate(plan)
        plan['config']['repeat_offsets_sec'][1] = 1
        self.assertEqual(self.plan()['config']['repeat_offsets_sec'], [0,2,4])
        implicit = self.plan(repeat_cohort_stride=1)
        config = dict(implicit['config'])
        del config['repeat_cohort_stride']
        self.assertEqual(delayed.generate(**config), implicit)
        for value in ([], [1], [0,0], [0,2,1], [0,True], [0,601], [0,1,2,3,4,5], (0,1), None):
            with self.subTest(offsets=value), self.assertRaises(ValueError):
                self.plan(repeat_offsets_sec=value)
        for value in (False, 0, 3, 1.0, '2'):
            with self.subTest(stride=value), self.assertRaises(ValueError):
                self.plan(repeat_cohort_stride=value)
        with self.assertRaises(ValueError):
            delayed.generate(repeat_offsets_sec=[0,1])
        with self.assertRaises(ValueError):
            delayed.generate(sizes=[4096], repeat_cohort_stride=2)
        self.assertNotIn('repeat_offsets_sec', delayed.generate()['config'])
        self.assertNotIn('repeat_cohort_stride', delayed.generate(sizes=[4096])['config'])

    def test_all_planned_rounds_same_ids_absolute_ages_and_single_cohorts(self):
        plan, report, _ = self.run_plan()
        self.assertTrue(report['passed'], report['failure'])
        self.assertEqual(report['schema'], 'dfkv-prefix-delayed-ledger-v3')
        summary = delayed.check(plan, report)
        rows = [row for row in report['requests'] if row['kind'] == 'delayed']
        identities = {(row['step'],row['delay_sec'],row['round_index']) for row in rows}
        expected = {(step,delay,round_index) for step in range(12) for delay in (1,3,7)
                    for round_index in range(3 if step % 2 == 0 else 1)}
        self.assertEqual(identities, expected)
        self.assertEqual(len(rows), len(expected))
        self.assertEqual(summary['planned_delayed_requests'], 72)
        self.assertEqual(summary['enrolled_chains'], 36)
        self.assertEqual(summary['planned_chains'], 36)
        self.assertEqual(summary['by_reuse_group']['single']['planned'], 18)
        self.assertEqual(summary['by_reuse_group']['repeated']['planned'], 54)
        self.assertEqual(summary['by_round']['0']['completed'], 25)
        self.assertEqual(summary['by_round']['1']['completed'], 11)
        self.assertEqual(summary['by_round']['2']['completed'], 8)
        self.assertEqual(summary['censored_delayed_requests'], 28)
        self.assertEqual(summary['by_prior_refill']['prior_refill']['planned'], 0)
        for step in range(12):
            for delay in (1,3,7):
                chain = [row for row in rows if row['step'] == step and row['delay_sec'] == delay]
                self.assertEqual(len({tuple(row['object_ids']) for row in chain}), 1)
                self.assertEqual(len({row['ack_ns'] for row in chain}), 1)
                for row in chain:
                    self.assertEqual(row['scheduled_due_ns'], row['ack_ns'] +
                                     (delay + row['repeat_offset_sec']) * delayed.NS)
                    self.assertEqual(row['reuse_group'], 'repeated' if step % 2 == 0 else 'single')
                    if row['state'] == 'completed':
                        self.assertGreaterEqual(row['started_ns'], row['scheduled_due_ns'])
                        self.assertLessEqual(row['started_ns'], row['scheduled_due_ns'] + 2 * delayed.NS)
                        self.assertEqual(row['age_ns'], row['started_ns'] - row['ack_ns'])
                        self.assertEqual(row['prior_rounds_completed'], row['round_index'])
                        self.assertEqual(row['prior_refill_put_acks'], 0)
                    else:
                        self.assertEqual(row['state'], 'censored')
                        self.assertGreater(row['scheduled_due_ns'], report['cutoff_ns'])
                        self.assertIsNone(row['prior_rounds_completed'])

    def test_suffix_refill_recorded_without_rescheduling_or_generation_claim(self):
        plan = self.plan()
        clock = Clock()
        backend = Backend(clock)
        original = backend.get
        removed = False
        def get(obj, expected):
            nonlocal removed
            if obj['object_id'] == 26 and not removed:
                del backend.values[obj['key_hex']]
                removed = True
            return original(obj, expected)
        backend.get = get
        report = delayed.replay(plan, backend, clock=clock.clock, sleep=clock.sleep)
        self.assertTrue(report['passed'], report['failure'])
        summary = delayed.check(plan, report)
        rows = sorted((row for row in report['requests'] if row['kind'] == 'delayed' and
                       row['step'] == 0 and row['delay_sec'] == 1), key=lambda row: row['round_index'])
        self.assertEqual([row['refill_put_acks'] for row in rows], [6,0,0])
        self.assertEqual([row['prior_refill_put_acks'] for row in rows], [0,6,6])
        self.assertEqual([row['prior_refill_rounds'] for row in rows], [0,1,1])
        self.assertEqual([row['prior_rounds_completed'] for row in rows], [0,1,2])
        self.assertEqual([row['scheduled_due_ns'] - row['ack_ns'] for row in rows],
                         [delayed.NS, 3 * delayed.NS, 5 * delayed.NS])
        self.assertEqual(rows[0]['first_unconfirmed_block'], 2)
        self.assertEqual(rows[0]['event_end'] - rows[0]['event_start'], 4)
        self.assertEqual([row['usable_tokens'] for row in rows], [24,160,160])
        self.assertEqual(summary['by_prior_refill']['prior_refill']['completed'], 2)
        self.assertEqual(summary['by_prior_refill']['prior_refill']['full_prefix_count'], 2)
        self.assertEqual(len(report['events']), backend.calls)
        self.assertTrue(all(delayed.object_for(plan,index)['generation'] == 0 for index in rows[0]['object_ids']))

    def test_rehashed_round_schedule_history_and_summary_tamper_rejected(self):
        plan, report, _ = self.run_plan()
        def first(report):
            return next(row for row in report['requests'] if row['kind'] == 'delayed')
        changes = [lambda r: first(r).update(round_index=1),
                   lambda r: first(r).update(scheduled_due_ns=0),
                   lambda r: first(r).update(prior_refill_put_acks=8),
                   lambda r: first(r).update(prior_rounds_completed=1),
                   lambda r: first(r).update(reuse_group='single'),
                   lambda r: r['summary']['by_round']['1'].update(planned=0),
                   lambda r: r['summary']['by_prior_refill']['prior_refill'].update(full_prefix_count=1),
                   lambda r: r['summary'].update(censored_delayed_requests=0),
                   lambda r: r['requests'].pop()]
        for change in changes:
            altered = copy.deepcopy(report)
            change(altered)
            with self.assertRaises(ValueError):
                delayed.check(plan, _seal(altered))

    def test_native_failure_preserves_every_round_and_no_false_censor_or_miss(self):
        for failure in (('put',1), ('get',2)):
            with self.subTest(failure=failure):
                plan, report, backend = self.run_plan(fail=failure)
                self.assertFalse(report['passed'])
                summary = delayed.check(plan, report)
                self.assertEqual(summary['planned_delayed_requests'], 72)
                self.assertEqual(summary['by_round']['0']['planned'], 36)
                self.assertEqual(summary['by_round']['1']['planned'], 18)
                self.assertEqual(summary['censored_delayed_requests'], 0)
                self.assertEqual(summary['by_prior_refill']['unobserved']['planned'], 72)
                self.assertEqual(summary['native']['get_misses'], 0)
                self.assertEqual(len(report['events']), backend.calls)

    def test_later_round_native_error_aborts_without_refill_or_followup(self):
        plan=self.plan()
        clock=Clock()
        backend=Backend(clock)
        original=backend.get
        calls=0
        def get(obj,expected):
            nonlocal calls
            result=original(obj,expected)
            if obj['object_id']==24:
                calls+=1
                if calls==2:
                    return 'error',None
            return result
        backend.get=get
        report=delayed.replay(plan,backend,clock=clock.clock,sleep=clock.sleep)
        self.assertFalse(report['passed'])
        summary=delayed.check(plan,report)
        rows=sorted((row for row in report['requests'] if row['kind']=='delayed' and
                     row['step']==0 and row['delay_sec']==1),key=lambda row:row['round_index'])
        self.assertEqual([row['state'] for row in rows],['completed','failed','not_attempted'])
        self.assertEqual(rows[1]['prior_rounds_completed'],1)
        self.assertEqual(rows[1]['event_end']-rows[1]['event_start'],1)
        self.assertEqual(rows[1]['refill_put_acks'],0)
        self.assertEqual(summary['planned_delayed_requests'],72)
        self.assertEqual(summary['native']['get_errors'],1)
        self.assertEqual(summary['native']['get_misses'],0)
        self.assertEqual(len(report['events']),backend.calls)

    def test_sparse_intervals_keep_round_due_independent_of_arrival(self):
        for interval in (2,4,8):
            for due_first in (False,True):
                with self.subTest(interval=interval, due_first=due_first):
                    plan, report, _ = self.run_plan(self.plan(steps=4, interval_sec=interval, due_first=due_first))
                    self.assertTrue(report['passed'], report['failure'])
                    summary = delayed.check(plan, report)
                    self.assertEqual(summary['planned_delayed_requests'], 24)
                    self.assertEqual(summary['arrival_batches_acked'], 4)
                    for row in report['requests']:
                        if row['kind'] == 'delayed' and row['state'] == 'completed':
                            self.assertGreaterEqual(row['started_ns'], row['scheduled_due_ns'])
                            self.assertLessEqual(row['started_ns'], row['scheduled_due_ns'] + 2 * delayed.NS)

    def test_cli_requires_explicit_sizes_and_accepts_opt_in(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'plan.json'
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(delayed.main(['generate','--output',str(path),
                    '--repeat-offsets-sec','0','30','120','300']), 1)
                self.assertFalse(path.exists())
                self.assertEqual(delayed.main(['generate','--output',str(path),'--sizes','4096',
                    '--repeat-offsets-sec','0','30','120','300','--repeat-cohort-stride','2']), 0)
            plan = delayed.load(path)
            delayed.validate(plan)
            self.assertEqual(plan['schema'], 'dfkv-prefix-delayed-plan-v3')
            self.assertEqual(plan['config']['repeat_offsets_sec'], [0,30,120,300])
            self.assertEqual(plan['config']['repeat_cohort_stride'], 2)

    def test_full_1800_second_round_plan_preserves_censor_and_file_bounds(self):
        plan, report, _ = self.run_plan(self.plan(steps=225, interval_sec=8,
            arrival_batch=64, delays_sec=[45,185,600], hot_interval_sec=5,
            repeat_offsets_sec=[0,30,120,300]))
        self.assertTrue(report['passed'],report['failure'])
        summary=delayed.check(plan,report)
        self.assertEqual(summary['planned_delayed_requests'],225*3+113*3*3)
        self.assertEqual(summary['enrolled_chains'],225*3)
        self.assertEqual(summary['by_reuse_group']['single']['planned'],112*3)
        self.assertEqual(summary['by_reuse_group']['repeated']['planned'],113*3*4)
        self.assertEqual(report['cutoff_ns']-report['measurement_started_ns'],1800*delayed.NS)
        for delay in (45,185,600):
            for index,offset in enumerate((0,30,120,300)):
                steps=range(225) if index==0 else range(0,225,2)
                expected=sum(step*8+delay+offset<1800 for step in steps)
                group=summary['by_delay_round'][str(delay)][str(index)]
                self.assertEqual(group['completed'],expected)
                self.assertEqual(group['censored'],group['planned']-expected)
                self.assertEqual(group['not_attempted'],0)
        self.assertLess(len(delayed.encode(report)),delayed.MAX_FILE_BYTES)

    def test_extended_duration_is_explicit_strict_and_versioned(self):
        for value in (True, 1800, 7199, 7201, 7200.0, '7200', None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.plan(extended_duration_sec=value)
        for config in (dict(extended_duration_sec=7200),
                       dict(sizes=[4096], extended_duration_sec=7200)):
            with self.assertRaises(ValueError):
                delayed.generate(**config)
        with self.assertRaises(ValueError):
            self.plan(steps=901, interval_sec=8, extended_duration_sec=7200)
        with self.assertRaises(ValueError):
            self.plan(steps=900, interval_sec=8)
        plan = self.plan(steps=900, interval_sec=8, extended_duration_sec=7200)
        self.assertEqual(plan['schema'], 'dfkv-prefix-delayed-plan-v4')
        delayed.validate(plan)
        old = self.plan()
        self.assertNotIn('extended_duration_sec', old['config'])
        self.assertEqual(old['schema'], 'dfkv-prefix-delayed-plan-v3')
        changed = copy.deepcopy(plan)
        del changed['config']['extended_duration_sec']
        with self.assertRaises(ValueError):
            delayed.validate(_seal(changed))

    def test_extended_failure_keeps_all_planned_requests(self):
        plan = self.plan(steps=3, extended_duration_sec=7200)
        _, report, _ = self.run_plan(plan, fail=('put',1))
        self.assertFalse(report['passed'])
        summary = delayed.check(plan, report)
        self.assertEqual(summary['arrival_batches_acked'], 0)
        self.assertEqual(summary['planned_chains'], 9)
        self.assertEqual(summary['completed_requests'], 0)
        self.assertGreater(summary['by_kind']['delayed']['not_attempted'], 0)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'plan.json'
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertNotEqual(delayed.main(['generate','--output',str(path),
                    '--extended-duration-sec','7200']), 0)
                self.assertFalse(path.exists())
                self.assertEqual(delayed.main(['generate','--output',str(path),
                    '--sizes','4096','--repeat-offsets-sec','0','30',
                    '--extended-duration-sec','7200']), 0)
            self.assertEqual(delayed.load(path)['schema'], 'dfkv-prefix-delayed-plan-v4')

    def test_extended_7200_seconds_replays_full_schedule_and_censor(self):
        # A fake clock advances the actual scheduler through every second;
        # this is not native two-hour hardware/stability evidence.
        plan, report, _ = self.run_plan(self.plan(steps=1800, interval_sec=4,
            arrival_batch=64, delays_sec=[45,185,600], hot_interval_sec=5,
            repeat_offsets_sec=[0,30,120,300], extended_duration_sec=7200),
            capacity=24)
        self.assertTrue(report['passed'], report['failure'])
        self.assertEqual(report['schema'], 'dfkv-prefix-delayed-ledger-v4')
        summary = delayed.check(plan, report)
        self.assertEqual(report['cutoff_ns']-report['measurement_started_ns'],
                         7200*delayed.NS)
        self.assertEqual(summary['arrival_batches_acked'], 1800)
        self.assertEqual(summary['by_kind']['hot-long']['planned'], 1440)
        self.assertEqual(len(summary['by_enrollment_window']), 24)
        for delay in (45,185,600):
            for index, offset in enumerate((0,30,120,300)):
                steps = range(1800) if index == 0 else range(0,1800,2)
                expected = sum(step*4+delay+offset < 7200 for step in steps)
                group = summary['by_delay_round'][str(delay)][str(index)]
                self.assertEqual(group['completed'], expected)
                self.assertEqual(group['censored'], group['planned']-expected)
                self.assertEqual(group['not_attempted'], 0)
        self.assertLess(len(delayed.encode(report)), delayed.MAX_FILE_BYTES)
        altered = copy.deepcopy(report)
        altered['schema'] = 'dfkv-prefix-delayed-ledger-v3'
        with self.assertRaises(ValueError):
            delayed.check(plan, _seal(altered))

    def test_actual_monotonic_rounds_use_original_enrollment_ack(self):
        # Actual scheduler clock; fake payload backend, no service or real disk.
        plan = self.plan(steps=2, interval_sec=2, delays_sec=[1,2,3],
                         repeat_offsets_sec=[0,1,2], hot_interval_sec=1)
        report = delayed.replay(plan, Backend(Clock()))
        self.assertTrue(report['passed'], report['failure'])
        summary = delayed.check(plan, report)
        rows = [row for row in report['requests'] if row['kind'] == 'delayed' and row['step'] == 0 and row['delay_sec'] == 1]
        self.assertEqual([row['round_index'] for row in rows], [0,1,2])
        self.assertEqual(len({row['ack_ns'] for row in rows}), 1)
        self.assertEqual(summary['by_round']['2']['completed'], 1)
        for row in rows:
            self.assertGreaterEqual(row['started_ns'], row['scheduled_due_ns'])
            self.assertLessEqual(row['started_ns'], row['scheduled_due_ns'] + 2 * delayed.NS)


if __name__=='__main__':
    unittest.main()
