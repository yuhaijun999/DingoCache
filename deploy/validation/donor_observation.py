#!/usr/bin/env python3
"""Conservative resident-donor observation timeline; never a pass/fail oracle."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re

LIMIT=128*1024**2
COUNTERS={
    # All four paths are enabled in legacy as well. They are independent
    # cumulative observations, not nested costs to sum or single-call timers.
    **{path+'_'+field:'dfkv_slab_metadata_ops_'+field+'_total{path="'+path+'"}'
       for path in ('donor_sync','table_sync','bind_sync','record_write')
       for field in ('attempts','completed','errors','elapsed_ns')},
    'donor_selection_ns':'dfkv_slab_lifetime_donor_selection_ns_total',
    'donor_persistence_ns':'dfkv_slab_lifetime_donor_persistence_ns_total',
    'donor_released_residents':'dfkv_slab_lifetime_donor_released_residents_total',
    'allocate_lock_wait_ns':'dfkv_slab_lifetime_reclaim_lock_wait_ns_total{path="allocate"}',
    'allocate_lock_held_ns':'dfkv_slab_lifetime_reclaim_lock_held_ns_total{path="allocate"}',
    'donor_lock_wait_ns':'dfkv_slab_lifetime_reclaim_lock_wait_ns_total{path="donor"}',
    'donor_lock_held_ns':'dfkv_slab_lifetime_reclaim_lock_held_ns_total{path="donor"}',
    'read_lock_wait_ns':'dfkv_slab_lifetime_read_lock_wait_ns_total',
    'service_puts':'dfkv_cache_put_total'}


def unique_object(pairs):
    result={}
    for key,value in pairs:
        if key in result:raise ValueError('duplicate JSON field: '+key)
        result[key]=value
    return result


def read(root,relative):
    path=Path(relative)
    if path.is_absolute() or '..' in path.parts:raise ValueError('unsafe observation path')
    current=root
    for part in path.parts:
        current=current/part
        if current.is_symlink():raise ValueError('symlink observation input')
    if not current.is_file() or current.stat().st_size>LIMIT:raise ValueError('ordinary bounded input required')
    return current.read_bytes()


def load(root,relative):
    return json.loads(read(root,relative),object_pairs_hook=unique_object)


def optional(root,relative):
    path=root/relative
    if path.is_symlink():raise ValueError('symlink optional input')
    return load(root,relative) if path.exists() else None


def stamp(value):
    if type(value) not in (int,float) or not math.isfinite(value) or value<0:raise ValueError('invalid monotonic stamp')
    return round(value*10**9)


def counters(text,policy):
    result={}
    for short,name in COUNTERS.items():
        matches=re.findall(r'^'+re.escape(name)+r'\s+(\S+)\s*$',text,re.M)
        if len(matches)>1:raise ValueError('duplicate metric: '+name)
        if matches and re.fullmatch(r'[0-9]+',matches[0]) is None:raise ValueError('non-integer metric: '+name)
        result[short]=int(matches[0]) if matches else None
        if policy=='legacy' and name.startswith('dfkv_slab_lifetime_'):result[short]=None
    return result


def analyze(directory):
    root=Path(directory)
    if root.is_symlink() or not root.is_dir():raise ValueError('ordinary case directory required')
    case=load(root,'case.json');policy=case['cases'][0]['policy']
    if policy not in ('legacy','lifetime'):raise ValueError('unknown actual policy')
    report=optional(root,'client/report.json');sources=[];phase_rows=[]
    sidecars=sorted((root/'client').glob('phase-*.json'))
    if len(sidecars)>512:raise ValueError('too many phase snapshots')
    for path in sidecars:
        row=load(root,path.relative_to(root));phase_rows.append(row)
        if report is not None and json.dumps(row,sort_keys=True,allow_nan=False) not in [json.dumps(item,sort_keys=True,allow_nan=False) for item in report['snapshots']]:raise ValueError('phase sidecar differs from ledger')
    if sidecars and report is not None and len(phase_rows)!=len(report['snapshots']):raise ValueError('incomplete sidecar/ledger correspondence')
    if not sidecars and report is not None:phase_rows=report['snapshots']
    for row in phase_rows:
        if (Path(row['file']).name!=row['file'] or row['file']!='phase-'+row['name']+'.prom'
                or type(row['started_ns']) is not int or type(row['finished_ns']) is not int
                or not 0<=row['started_ns']<=row['finished_ns']):raise ValueError('invalid phase identity/timing')
        sources.append(dict(file='client/'+row['file'],sha256=row['sha256'],started_ns=row['started_ns'],
            finished_ns=row['finished_ns'],kind='sequential_phase',name=row['name']))
    for row in optional(root,'metrics-samples.json') or []:
        if Path(row['file']).name!=row['file'] or row['server_pid']!=case['server_pid']:raise ValueError('periodic sample identity')
        sources.append(dict(file=row['file'],sha256=row['sha256'],started_ns=stamp(row['started_monotonic_sec']),
            finished_ns=stamp(row['finished_monotonic_sec']),kind='periodic',name=row['file']))
    failure=case['cases'][0].get('failure_metrics')
    if failure and failure['passed']:
        if failure['file']!='failure.prom':raise ValueError('failure snapshot identity')
        sources.append(dict(file='failure.prom',sha256=failure['sha256'],started_ns=stamp(failure['started_monotonic_sec']),
            finished_ns=stamp(failure['finished_monotonic_sec']),kind='failure_after_client_terminal',name='failure'))
    snapshots=[];seen=set();budget=0
    for row in sorted(sources,key=lambda row:(row['started_ns'],row['file'])):
        if row['file'] in seen or row['finished_ns']<row['started_ns']:raise ValueError('duplicate/unordered observation')
        seen.add(row['file']);data=read(root,row['file']);budget+=len(data)
        if budget>256*1024**2:raise ValueError('raw metric total exceeds256MiB')
        if hashlib.sha256(data).hexdigest()!=row['sha256']:raise ValueError('raw snapshot hash drift')
        snapshots.append(dict(row,counters=counters(data.decode(),policy)))
    intervals=[]
    # Only nonoverlapping sequential client phases are compared. Periodic or
    # failure samples may straddle work and remain raw points, not exact timers.
    sequential=[row for row in snapshots if row['kind']=='sequential_phase']
    for before,after in zip(sequential,sequential[1:]):
        if before['finished_ns']>after['started_ns']:raise ValueError('overlapping sequential phases')
        delta={}
        for name in COUNTERS:
            a,b=before['counters'][name],after['counters'][name]
            if a is not None and b is not None and b<a:raise ValueError('counter regression: '+name)
            delta[name]=b-a if a is not None and b is not None else None
        settled=all(row['counters']['donor_sync_attempts'] is not None and
            row['counters']['donor_sync_attempts']==row['counters']['donor_sync_completed'] and
            row['counters']['donor_sync_errors']==0 for row in (before,after))
        events=[] if report is None else [dict(op=e['op'],kind=e['kind'],status=e['status'],
            started_ns=e['started_ns'],finished_ns=e['finished_ns'],logical_items=len(e['ids']))
            for e in report['events'] if e['started_ns']<after['finished_ns'] and e['finished_ns']>before['started_ns']]
        intervals.append(dict(before=before['name'],after=after['name'],counter_deltas=delta,
            one_settled_completion_observed=settled and delta['donor_sync_completed']==delta['donor_sync_attempts']==1,
            exact_operation_timestamps_available=False,overlapping_client_calls=events))
    gaps=optional(root,'metric-observation-gaps.json') or []
    for row in gaps:
        if row['server_pid']!=case['server_pid'] or row['metrics'] is not None or stamp(row['finished_monotonic_sec'])<stamp(row['started_monotonic_sec']):raise ValueError('invalid observation gap')
    return dict(schema='resident-donor-observation-v1',diagnostic_only=True,release_approved=False,
        qualification_verdict_available=False,policy=policy,case_passed=case['passed'],
        client_process=case.get('client_process'),client_report_passed=None if report is None else report['passed'],
        client_failure=None if report is None else report.get('failure'),metric_gap_count=len(gaps),metric_gaps=gaps,
        snapshots=snapshots,intervals=intervals,limitations=[
            'Missing report, counter, lock sample or metric is unknown, never zero or an ACK.',
            'Prom counters are nontransactional; settled sequential phases support elapsed deltas, not reconstructed per-operation start/finish or exact HTTP cause.',
            'The one_settled_completion_observed flag describes donor_sync only, not table_sync, bind_sync or record_write settlement.',
            'Nested allocator-held/persistence/sync elapsed intervals must not be added or labeled CPU/device latency.',
            'Service PUT counters are not the client ACK ledger. This tool never replaces independent workload/accounting/qualification gates.'])


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('case',type=Path);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();result=analyze(args.case)
    with args.output.open('x') as stream:json.dump(result,stream,indent=2);stream.write('\n')


if __name__=='__main__':main()
