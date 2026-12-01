"""Conservative raw-counter timeline diagnostics, never a qualification oracle."""
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import donor_observation as observation


def metrics(completed,elapsed,selection=0):
    return ('dfkv_slab_metadata_ops_attempts_total{path="donor_sync"} '+str(completed)+'\n'+
            'dfkv_slab_metadata_ops_completed_total{path="donor_sync"} '+str(completed)+'\n'+
            'dfkv_slab_metadata_ops_errors_total{path="donor_sync"} 0\n'+
            'dfkv_slab_metadata_ops_elapsed_ns_total{path="donor_sync"} '+str(elapsed)+'\n'+
            'dfkv_slab_lifetime_donor_selection_ns_total '+str(selection)+'\n')


class ObservationTest(unittest.TestCase):
    def fixture(self,root,*,report=True):
        client=root/'client';client.mkdir()
        (root/'case.json').write_text(json.dumps(dict(passed=False,cases=[dict(policy='lifetime')],
            server_pid=17,client_process=dict(state='failed_exit',exit=1,reaped=True))))
        rows=[]
        for i,(count,elapsed) in enumerate(((1,9000000),(2,16009000000))):
            name='b_'+str(512*(i+1));data=metrics(count,elapsed,i*4000000);filename='phase-'+name+'.prom'
            (client/filename).write_text(data)
            row=dict(name=name,file=filename,sha256=hashlib.sha256(data.encode()).hexdigest(),
                started_ns=(i+1)*1000000000,finished_ns=(i+1)*1000000000+1000,gate=dict(passed=True))
            (client/('phase-'+name+'.json')).write_text(json.dumps(row));rows.append(row)
        if report:(client/'report.json').write_text(json.dumps(dict(passed=False,failure={'reason':'unknown'},snapshots=rows,events=[])))
        return rows

    def test_missing_terminal_stays_unknown_and_counter_delta_not_exact_trace(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.fixture(root,report=False)
            result=observation.analyze(root)
            self.assertFalse(result['qualification_verdict_available']);self.assertFalse(result['release_approved'])
            self.assertIsNone(result['client_report_passed']);self.assertEqual(len(result['snapshots']),2)
            delta=result['intervals'][0]
            self.assertEqual(delta['counter_deltas']['donor_sync_elapsed_ns'],16000000000)
            self.assertTrue(delta['one_settled_completion_observed'])
            self.assertFalse(delta['exact_operation_timestamps_available'])
            self.assertIsNone(delta['counter_deltas']['donor_persistence_ns'])

    def test_phase_hash_duplicates_and_counter_reset_are_rejected(self):
        for mutation in ('hash','duplicate','reset'):
            with self.subTest(mutation=mutation),tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp);rows=self.fixture(root)
                if mutation=='hash':(root/'client'/rows[0]['file']).write_text('bad')
                elif mutation=='duplicate':
                    data=metrics(1,9000000)*2;(root/'client'/rows[0]['file']).write_text(data)
                    rows[0]['sha256']=hashlib.sha256(data.encode()).hexdigest()
                    (root/'client/phase-b_512.json').write_text(json.dumps(rows[0]))
                    report=json.loads((root/'client/report.json').read_text());report['snapshots']=rows
                    (root/'client/report.json').write_text(json.dumps(report))
                else:
                    data=metrics(0,1);(root/'client'/rows[1]['file']).write_text(data)
                    rows[1]['sha256']=hashlib.sha256(data.encode()).hexdigest()
                    (root/'client/phase-b_1024.json').write_text(json.dumps(rows[1]))
                    report=json.loads((root/'client/report.json').read_text());report['snapshots']=rows
                    (root/'client/report.json').write_text(json.dumps(report))
                with self.assertRaises(ValueError):observation.analyze(root)

    def test_gap_and_failed_report_cannot_become_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.fixture(root)
            (root/'metric-observation-gaps.json').write_text(json.dumps([dict(server_pid=17,
                started_monotonic_sec=1.1,finished_monotonic_sec=1.2,reason='MetricFetchTimeout',metrics=None)]))
            result=observation.analyze(root)
            self.assertFalse(result['client_report_passed']);self.assertEqual(result['metric_gap_count'],1)
            self.assertEqual(result['metric_gaps'][0]['metrics'],None)
            self.assertFalse(result['release_approved'])

    def test_legacy_internal_zero_is_not_measured_zero_cost(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.fixture(root)
            case=json.loads((root/'case.json').read_text());case['cases'][0]['policy']='legacy';(root/'case.json').write_text(json.dumps(case))
            result=observation.analyze(root)
            self.assertIsNone(result['intervals'][0]['counter_deltas']['donor_selection_ns'])


    def test_table_sync_deltas_keep_inflight_endpoints_and_not_single_call(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);rows=self.fixture(root)
            for row,attempts,completed,elapsed in zip(rows,(55,58),(54,57),(9290376516,21173365199)):
                path=root/'client'/row['file']
                text=path.read_text()
                for field,value in (('attempts',attempts),('completed',completed),('errors',0),('elapsed_ns',elapsed)):
                    text+='dfkv_slab_metadata_ops_'+field+'_total{path="table_sync"} '+str(value)+'\n'
                path.write_text(text);row['sha256']=hashlib.sha256(text.encode()).hexdigest()
                (root/'client'/('phase-'+row['name']+'.json')).write_text(json.dumps(row))
            report=json.loads((root/'client/report.json').read_text());report['snapshots']=rows
            (root/'client/report.json').write_text(json.dumps(report))
            result=observation.analyze(root);delta=result['intervals'][0]
            # This existing flag is donor-specific, not a table-sync claim.
            self.assertTrue(delta['one_settled_completion_observed'])
            self.assertTrue(any('donor_sync only' in item for item in result['limitations']))
            self.assertEqual(delta['counter_deltas']['table_sync_completed'],3)
            self.assertEqual(delta['counter_deltas']['table_sync_elapsed_ns'],11882988683)
            for snapshot in result['snapshots']:
                values=snapshot['counters']
                self.assertEqual(values['table_sync_attempts']-values['table_sync_completed'],1)
            self.assertFalse(delta['exact_operation_timestamps_available'])
            self.assertFalse(result['release_approved'])

    def test_other_metadata_paths_preserve_legacy_values_and_missing_unknowns(self):
        text='dfkv_slab_metadata_ops_elapsed_ns_total{path="record_write"} 17\n'
        text+='dfkv_slab_metadata_ops_elapsed_ns_total{path="bind_sync"} 19\n'
        values=observation.counters(text,'legacy')
        self.assertEqual(values['record_write_elapsed_ns'],17)
        self.assertEqual(values['bind_sync_elapsed_ns'],19)
        self.assertIsNone(values['table_sync_elapsed_ns'])
        self.assertIsNone(values['donor_selection_ns'])

    def test_table_sync_duplicate_and_noninteger_are_rejected(self):
        name='dfkv_slab_metadata_ops_attempts_total{path="table_sync"}'
        for text in (name+' 1\n'+name+' 2\n',name+' NaN\n',name+' -1\n'):
            with self.subTest(text=text),self.assertRaises(ValueError):
                observation.counters(text,'legacy')


if __name__=='__main__':unittest.main()
