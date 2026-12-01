#!/usr/bin/env python3
"""Single-store resident-donor membership diagnostic, not equal-cost or TTFT.

Full eight-block probes continue after misses and never refill. Hot due times are
absolute and are not dropped/caught up after lateness. Qualification is PUT-only.
"""
import argparse
from collections import Counter
import ctypes as ct
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import time

sys.path.insert(0,str(Path(__file__).resolve().parent))
from eviction_trace import encode
from prefix_chain import _integer, _seal
import prefix_delayed
import run_runtime_matrix as runtime

NS=1000000000
CAPACITY=12*(1<<30)
EXTENT=1<<30
A_SLOT=1<<20
B_SLOT=2<<20
DEFAULTS=dict(seed=0xD1A60091,a_count=12288,b_count=2048,hot_mode='cold',duration_sec=1200)
MAX_BYTES=128*1024*1024


def generate(**kwargs):
    if set(kwargs)-set(DEFAULTS):raise ValueError('unknown resident-donor plan option')
    config=dict(DEFAULTS,**kwargs)
    _integer(config['seed'],'seed',0,2**64-1)
    _integer(config['a_count'],'a_count',64,12288)
    _integer(config['b_count'],'b_count',1,2048)
    if config['a_count']%8 or config['hot_mode'] not in ('cold','mixed') or config['duration_sec'] not in (1200,3600):
        raise ValueError('invalid fixed chain/hot/duration shape')
    return _seal(dict(schema='dfkv-resident-donor-plan-v1',synthetic=True,config=config,
        capacity_bytes=CAPACITY,extent_bytes=EXTENT,granularity=A_SLOT,stripe_floor=8,
        batch_size=64,wait_sec=185,hot_interval_sec=5,max_lateness_sec=2,
        hot_chains=[list(range(i,i+8)) for i in range(0,64,8)] if config['hot_mode']=='mixed' else [],
        probe_offsets_sec=[45,185,600,config['duration_sec']-120],
        probe_scope='all A keys, eight GETs per chain even after miss; no refill'))


def validate(plan):
    if not isinstance(plan,dict) or not isinstance(plan.get('config'),dict) or encode(plan)!=encode(generate(**plan['config'])):
        raise ValueError('plan differs from deterministic sealed shape')
    return plan['config']


def native_shape(plan):
    config=validate(plan)
    if config['a_count']!=12288 or config['b_count']!=2048:
        raise ValueError('native resident gate requires exactly12288 A and2048 B objects')


def object_for(plan,index):
    config=plan['config'];_integer(index,'object index',0,config['a_count']+config['b_count']-1)
    return dict(object_id=index,namespace_hex=b'resident-donor-v1\x00'.hex(),
        key_hex=(b'rd\x00'+config['seed'].to_bytes(8,'big')+index.to_bytes(8,'big')).hex(),
        generation=0,length=4096 if index<config['a_count'] else 1048577,tokens=16)


def payload(plan,obj):
    return hashlib.shake_256(encode(dict(seed=plan['config']['seed'],object=obj))).digest(obj['length'])


class Stopped(Exception):pass


def _execute(plan,invoke,control,snapshot,transport,qualification):
    config=validate(plan);events=[];controls=[];requests=[];snapshots=[];probe_windows=[];counts=Counter();failure=None
    anchors=dict(a_ack_ns=None,initial_warm_finished_ns=None,b_first_started_ns=None,b_ack_ns=None,cutoff_ns=None)
    hot_next=None;hot_start=None;hot_seen=set();warm_seen=set();probe_seen=set();puts_seen=set()
    def stop(reason,**details):
        nonlocal failure
        failure=dict(reason=reason,**details);raise Stopped()
    def at(kind,target=0,strict=False):
        row=control(kind,target);controls.append(row)
        if strict and row['time_ns']-target>plan['max_lateness_sec']*NS:
            stop('schedule_lateness',kind=kind,target_ns=target,actual_ns=row['time_ns'])
        return row['time_ns']
    def snap(name):
        row=snapshot(name);snapshots.append(row)
        if row['gate'].get('passed') is not True:stop('phase_eligibility_missing',phase=name,gate=row['gate'])
    def call(op,ids,kind):
        event=invoke(op,ids,kind);events.append(event)
        counts[op+'_attempts']+=len(ids)
        field=({'ack':'put_acks','error':'put_errors','unknown':'put_unknown'} if op=='put' else
               {'hit':'get_hits','miss':'get_misses','error':'get_errors','unknown':'get_unknown'})[event['status']]
        counts[field]+=len(ids)
        if op=='put' and event['status']=='ack':counts['put_bytes']+=sum(object_for(plan,i)['length'] for i in ids)
        if op=='put':puts_seen.add((kind,ids[0]))
        if op=='put' and kind=='b_shift' and anchors['b_first_started_ns'] is None:
            anchors['b_first_started_ns']=event['started_ns']
        if event['status'] in ('error','unknown'):stop('native_failure',event_index=len(events)-1,status=event['status'])
        return event
    def request(ids,kind,due,chain,probe_index=None):
        row=dict(kind=kind,due_ns=due,chain_index=chain,object_ids=ids,event_start=len(events),
                 event_end=None,started_ns=None,finished_ns=None,state='not_attempted',statuses=[],usable_tokens=None,target_tokens=128)
        if probe_index is not None:row['probe_index']=probe_index
        requests.append(row)
        try:
            if due is not None and kind!='probe':at(kind,due,True)
            row['state']='running'
            for index in ids:
                if kind=='probe':hot_due(at('probe_between_blocks'))
                event=call('get',[index],kind)
                if row['started_ns'] is None:row['started_ns']=event['started_ns']
                row['finished_ns']=event['finished_ns'];row['statuses'].append(event['status'])
            prefix=0
            for status in row['statuses']:
                if status!='hit':break
                prefix+=16
            row.update(state='completed',usable_tokens=prefix)
        finally:
            row['event_end']=len(events)
            if row['state']=='running':row['state']='failed'
    def hot_due(now):
        nonlocal hot_next
        if qualification or hot_next is None:return
        cutoff=anchors['cutoff_ns']
        while hot_next<=now and (cutoff is None or hot_next<cutoff):
            due=hot_next;hot_next+=plan['hot_interval_sec']*NS
            for chain,ids in enumerate(plan['hot_chains']):
                hot_seen.add((due,chain));request(ids,'hot',due,chain)
            now=at('after_hot')
    try:
        snap('initial')
        for start in range(0,config['a_count'],64):
            event=call('put',list(range(start,min(start+64,config['a_count']))),'a_fill')
        anchors['a_ack_ns']=event['finished_ns'];snap('after_a')
        if not qualification:
            if plan['hot_chains']:
                for chain,ids in enumerate(plan['hot_chains']):
                    warm_seen.add(chain);request(ids,'warm_hot',None,chain)
                anchors['initial_warm_finished_ns']=requests[-1]['finished_ns']
                if any(row['statuses']!=['hit']*8 for row in requests if row['kind']=='warm_hot'):
                    stop('hot_not_acquired',scope='fixed initial64 keys; no replacement keys')
                hot_start=anchors['initial_warm_finished_ns']+5*NS;hot_next=hot_start
            wait_anchor=max(anchors['a_ack_ns'],anchors['initial_warm_finished_ns'] or 0)
            deadline=wait_anchor+185*NS
            while True:
                now=at('waiting_observe');hot_due(now)
                if now>=deadline:break
                at('waiting_until',min(deadline,hot_next) if hot_next is not None else deadline)
        snap('before_b')
        for start in range(config['a_count'],config['a_count']+config['b_count'],64):
            hot_due(at('before_b_batch'))
            event=call('put',list(range(start,min(start+64,config['a_count']+config['b_count']))),'b_shift')
            last_b_ack=event['finished_ns'];snap('b_'+str(start-config['a_count']+len(event['ids'])))
        anchors['b_ack_ns']=last_b_ack
        snap('after_b')
        if not qualification:
            anchors['cutoff_ns']=anchors['b_ack_ns']+config['duration_sec']*NS
            for probe,offset in enumerate(plan['probe_offsets_sec']):
                due=anchors['b_ack_ns']+offset*NS
                while True:
                    now=at('retention_observe');hot_due(now)
                    if now>=due:break
                    at('retention_until',min(due,hot_next) if hot_next is not None else due)
                # A full probe starts at this due time. Its remaining chains
                # are fixed ordered work, not independently overdue events.
                began=at('probe_due',due,True)
                window=dict(probe_index=probe,due_ns=due,started_ns=began,finished_ns=None,cutoff_ns=anchors['cutoff_ns'],state='incomplete',overflow=None)
                probe_windows.append(window)
                for chain,start in enumerate(range(0,config['a_count'],8)):
                    probe_seen.add((probe,chain))
                    request(list(range(start,start+8)),'probe',due,chain,probe)
                finished=at('probe_complete')
                window.update(finished_ns=finished,state='completed',overflow=finished>anchors['cutoff_ns'])
                snap('probe_'+str(probe))
                if window['overflow']:stop('probe_cutoff_overflow',probe_index=probe,finished_ns=finished,cutoff_ns=anchors['cutoff_ns'])
            while True:
                now=at('finishing_observe');hot_due(now)
                if now>=anchors['cutoff_ns']:break
                at('finishing_until',min(anchors['cutoff_ns'],hot_next) if hot_next is not None else anchors['cutoff_ns'])
        snap('final')
    except Stopped:pass
    # Preserve every declared business probe after early failure. Missing hot
    # obligations are enumerable only once the real retention cutoff exists.
    if not qualification:
        for probe,offset in enumerate(plan['probe_offsets_sec']):
            for chain,start in enumerate(range(0,config['a_count'],8)):
                if (probe,chain) not in probe_seen:
                    requests.append(dict(kind='probe',due_ns=None if anchors['b_ack_ns'] is None else anchors['b_ack_ns']+offset*NS,
                        probe_index=probe,chain_index=chain,object_ids=list(range(start,start+8)),state='not_attempted',statuses=[],
                        usable_tokens=None,target_tokens=128,started_ns=None,finished_ns=None,event_start=None,event_end=None))
        for chain,ids in enumerate(plan['hot_chains']):
            if chain not in warm_seen:
                requests.append(dict(kind='warm_hot',due_ns=None,chain_index=chain,object_ids=ids,state='not_attempted',statuses=[],
                    usable_tokens=None,target_tokens=128,started_ns=None,finished_ns=None,event_start=None,event_end=None))
        hot_end=anchors['cutoff_ns']
        if hot_end is None and failure is not None:
            hot_end=max([row['time_ns'] for row in controls]+[row['finished_ns'] for row in events]+[0])+1
        if hot_start is not None and hot_end is not None:
            for due in range(hot_start,hot_end,5*NS):
                for chain,ids in enumerate(plan['hot_chains']):
                    if (due,chain) not in hot_seen:
                        requests.append(dict(kind='hot',due_ns=due,chain_index=chain,object_ids=ids,state='not_attempted',statuses=[],
                            usable_tokens=None,target_tokens=128,started_ns=None,finished_ns=None,event_start=None,event_end=None))
    fields=('get_hits','get_misses','get_errors','get_unknown','get_attempts','put_acks','put_bytes','put_errors','put_unknown','put_attempts')
    counts={name:counts[name] for name in fields}
    for row in requests:
        row['overflow']=None if row['finished_ns'] is None or anchors['cutoff_ns'] is None else row['finished_ns']>anchors['cutoff_ns']
    completed=[row for row in requests if row['state']=='completed' and row['kind']=='probe']
    return _seal(dict(schema='dfkv-resident-donor-ledger-v1',plan_sha256=plan['sha256'],transport=transport,
        qualification_only=qualification,passed=failure is None,failure=failure,anchors=anchors,
        controls=controls,events=events,requests=requests,snapshots=snapshots,probe_windows=probe_windows,
        unattempted_put_batches=[dict(kind=kind,start=start) for kind,lo,hi in (
            ('a_fill',0,config['a_count']),('b_shift',config['a_count'],config['a_count']+config['b_count']))
            for start in range(lo,hi,64) if (kind,start) not in puts_seen],
        summary=dict(native=counts,requests_finishing_after_cutoff=sum(row['overflow'] is True for row in requests),planned_probe_target_tokens=0 if qualification else config['a_count']//8*4*128,completed_probes=len(completed),planned_probes=0 if qualification else config['a_count']//8*4,
            usable_tokens=sum(row['usable_tokens'] for row in completed),target_tokens=sum(row['target_tokens'] for row in completed),
            full_prefixes=sum(row['usable_tokens']==128 for row in completed),
            hot_requests=sum(row['kind']=='hot' and row['state']=='completed' for row in requests))))


def replay(plan,backend,*,qualification=False,clock=time.monotonic_ns,sleep=time.sleep,snapshot=None):
    validate(plan)
    if backend.transport=='rdma':native_shape(plan)
    if backend.transport not in ('rdma','fake-rdma-test'):raise ValueError('RDMA required')
    def control(kind,target):
        now=clock()
        if now<target:sleep((target-now)/NS)
        return dict(kind=kind,target_ns=target,time_ns=clock())
    def invoke(op,ids,kind):
        objects=[object_for(plan,i) for i in ids];values=[payload(plan,obj) for obj in objects]
        start=clock();actual=None;error=None
        try:
            if op=='put':
                status=backend.put_many(objects,values)
                if status not in ('ack','error','unknown'):raise ValueError('invalid PUT status')
            else:
                status,actual=backend.get(objects[0],values[0])
                if status not in ('hit','miss','error','unknown'):raise ValueError('invalid GET status')
                if status=='hit' and (type(actual) is not bytes or actual!=values[0]):status,error='error','wrong payload'
                if status!='hit' and actual is not None:status,error='error','unexpected non-hit payload'
        except Exception as caught:status='unknown' if op=='put' else 'error';error=f'{type(caught).__name__}: {caught}'[:512]
        return dict(op=op,ids=ids,kind=kind,status=status,started_ns=start,finished_ns=clock(),
                    observed_sha256=hashlib.sha256(actual).hexdigest() if type(actual) is bytes else None,
                    observed_length=len(actual) if type(actual) is bytes else 0,error=error)
    if snapshot is None:
        if backend.transport=='rdma':raise ValueError('native phase snapshot callback required')
        snapshot=lambda name:dict(name=name,gate=dict(passed=True))
    report=_execute(plan,invoke,control,snapshot,backend.transport,qualification)
    if len(encode(report))>MAX_BYTES:raise ValueError('ledger exceeds128MiB')
    return report


def check(plan,report):
    if report.get('transport') not in ('rdma','fake-rdma-test') or type(report.get('qualification_only')) is not bool:
        raise ValueError('invalid replay mode/transport')
    events=iter(report['events']);controls=iter(report['controls']);snapshots=iter(report['snapshots']);previous=0
    def invoke(op,ids,kind):
        nonlocal previous
        event=next(events,None)
        fields={'op','ids','kind','status','started_ns','finished_ns','observed_sha256','observed_length','error'}
        if not isinstance(event,dict) or set(event)!=fields or (event.get('op'),event.get('ids'),event.get('kind'))!=(op,ids,kind):raise ValueError('event identity/order')
        _integer(event['started_ns'],'started',previous);_integer(event['finished_ns'],'finished',event['started_ns']);previous=event['finished_ns']
        _integer(event['observed_length'],'observed length')
        if event['error'] is not None and (type(event['error']) is not str or len(event['error'])>512):raise ValueError('invalid diagnostic error')
        if event['status'] not in (('ack','error','unknown') if op=='put' else ('hit','miss','error','unknown')):raise ValueError('invalid status')
        if op=='get' and event['status']=='hit':
            value=payload(plan,object_for(plan,ids[0]))
            if event['observed_length']!=len(value) or event['observed_sha256']!=hashlib.sha256(value).hexdigest() or event['error'] is not None:raise ValueError('unchecked payload')
        elif op=='put' or event['status']=='miss':
            if event['observed_length'] or event['observed_sha256'] is not None or event['error'] is not None:raise ValueError('unexpected successful payload/error')
        return event
    def control(kind,target):
        nonlocal previous
        row=next(controls,None)
        if not isinstance(row,dict) or set(row)!={'kind','target_ns','time_ns'} or row.get('kind')!=kind or row.get('target_ns')!=target:raise ValueError('control identity/order')
        _integer(row['time_ns'],'time',max(previous,target));previous=row['time_ns'];return row
    def snapshot(name):
        nonlocal previous
        row=next(snapshots,None)
        if not isinstance(row,dict) or row.get('name')!=name:raise ValueError('snapshot identity/order')
        if report['transport']=='rdma' or 'started_ns' in row:
            _integer(row['started_ns'],'snapshot start',previous);_integer(row['finished_ns'],'snapshot finish',row['started_ns']);previous=row['finished_ns']
        return row
    expected=_execute(plan,invoke,control,snapshot,report['transport'],report['qualification_only'])
    if next(events,None) is not None or next(controls,None) is not None or next(snapshots,None) is not None or encode(expected)!=encode(report):
        raise ValueError('changed ledger/accounting')
    return expected['summary']


METADATA_PATHS=('record_write','foreground_evict','background_evict','watermark_evict',
                'extent_bind','donor_bind','table_sync','bind_sync','donor_sync')
RDMA_PATHS=('sync','uring')
RDMA_RESULTS=('success_nonempty','success_empty','not_found','invalid','cache_full',
              'io_error','admission_refused','cancelled','other')
DONOR_FIELDS=('released_residents','freed_slot_bytes','freed_payload_bytes','protected_victims','coarse_extents','precise_residents')
SCALARS=('dfkv_slab_capacity_bytes','dfkv_storage_healthy','dfkv_slab_healthy',
         'dfkv_uring_init_fallbacks_total','dfkv_cache_put_total','dfkv_cache_hit_total',
         'dfkv_cache_miss_total','dfkv_bytes_written_total','dfkv_evictions_total',
         'dfkv_uring_reads_total','dfkv_uring_completions_total','dfkv_slab_watermark_evictions_total',
         'dfkv_slab_reclaimed_total','dfkv_slab_pool_extents','dfkv_slab_extent_steals_total',
         'dfkv_slab_cold_steals_total','dfkv_slab_lifetime_read_success_total')+tuple(
         'dfkv_slab_lifetime_read_'+key+'_total' for key in runtime.OUTCOMES)+tuple(
         'dfkv_slab_lifetime_donor_'+key+'_total' for key in DONOR_FIELDS)


def _rows(text,name):
    values=runtime.mixed._rows(text,name)
    if not values or any(not value.is_integer() for value in values.values()):
        raise ValueError('missing/noninteger metric: '+name)
    return values


def _value(text,name):
    values=_rows(text,name)
    if set(values)!={''}:raise ValueError('expected scalar metric: '+name)
    return int(values[''])


def _family(text,name,labels):
    values=_rows(text,name)
    if set(values)!=set(labels):raise ValueError('metric label contract: '+name)
    return values


def metric_contract(text):
    # A disabled legacy counter is an observed zero, never an absent family.
    for name in SCALARS:_value(text,name)
    errors=_family(text,'dfkv_errors_total',('{op="put",status="io"}',
        '{op="get",status="io"}','{op="any",status="invalid"}'))
    if any(errors.values()):raise ValueError('native error')
    for counter in ('attempts','completed','bytes','errors','elapsed_ns'):
        values=_family(text,'dfkv_slab_metadata_ops_'+counter+'_total',
                       ('{path="'+path+'"}' for path in METADATA_PATHS))
        if counter=='errors' and any(values.values()):raise ValueError('metadata error')
    for suffix in ('requests_dispatched','decided_responses_unposted'):
        _family(text,'dfkv_rdma_pull_'+suffix+'_total',('{path="'+path+'"}' for path in RDMA_PATHS))
    _family(text,'dfkv_rdma_pull_requests_terminal_total',
            ('{path="'+path+'",result="'+result+'"}' for path in RDMA_PATHS for result in RDMA_RESULTS))


def _class(text,name,slot):
    values=_rows(text,'dfkv_slab_class_'+name);label='{slot_size="'+str(slot)+'"}'
    if label not in values or not values[label].is_integer():raise ValueError('missing/inexact class observation: '+name)
    return int(values[label])


def check_geometry(text,store,*,initial=False):
    metric_contract(text)
    labels='{disk='+json.dumps(str(store))+',disk_index="0"}'
    for suffix,wanted in [('capacity_bytes',CAPACITY),('watermark_low_bytes',0),('watermark_high_bytes',0),('reclaim_interval_ms',0)]:
        if _rows(text,'dfkv_slab_disk_'+suffix)!={labels:float(wanted)}:raise ValueError('single-store geometry mismatch: '+suffix)
    if _value(text,'dfkv_slab_capacity_bytes')!=CAPACITY:raise ValueError('aggregate capacity mismatch')
    if set(_rows(text,'dfkv_disk_objects'))!={'{disk='+json.dumps(str(store))+'}'}:raise ValueError('disk identity changed')
    for name in ('dfkv_storage_healthy','dfkv_slab_healthy'):
        if _rows(text,name)!={'':1.0}:raise ValueError('unhealthy store')
    if _value(text,'dfkv_uring_init_fallbacks_total'):raise ValueError('native io_uring fallback')
    if _value(text,'dfkv_slab_watermark_evictions_total') or _value(text,'dfkv_slab_reclaimed_total'):
        raise ValueError('competing global/background reclaim in class-only study')
    if initial:
        if _value(text,'dfkv_slab_pool_extents')!=12:raise ValueError('initial pool must contain12 extents')
        for name in ('dfkv_cache_put_total','dfkv_cache_hit_total','dfkv_cache_miss_total','dfkv_evictions_total','dfkv_uring_reads_total'):
            if _value(text,name):raise ValueError('nonempty initial service')


def donor_gate(before,after,policy):
    loss=_class(before,'resident_objects',A_SLOT)-_class(after,'resident_objects',A_SLOT)
    slot_loss=_class(before,'allocated_bytes',A_SLOT)-_class(after,'allocated_bytes',A_SLOT)
    payload_loss=_class(before,'useful_bytes',A_SLOT)-_class(after,'useful_bytes',A_SLOT)
    steals=runtime._delta(before,after,'dfkv_slab_extent_steals_total')
    cold=runtime._delta(before,after,'dfkv_slab_cold_steals_total')
    if (loss!=4096 or slot_loss!=4*EXTENT or payload_loss!=4096*4096 or steals!=4 or cold!=0 or
            _class(after,'extents',A_SLOT)!=8 or _class(after,'extents',B_SLOT)!=4 or
            _class(after,'resident_objects',B_SLOT)!=2048 or _class(after,'free_slots',A_SLOT) or
            _class(after,'free_slots',B_SLOT) or _value(after,'dfkv_slab_pool_extents')!=0):
        raise ValueError('four occupied bootstrap transfers / eight-extent floor not observed')
    evidence=dict(passed=True,residents=loss,slot_bytes=slot_loss,payload_bytes=payload_loss,
                  steals=steals,cold_steals=cold,scope='class-only A membership/bytes loss; no A writes/removes during B')
    for name in ('donor_bind','donor_sync'):
        values=_rows(after,'dfkv_slab_metadata_ops_completed_total');old=_rows(before,'dfkv_slab_metadata_ops_completed_total')
        label='{path="'+name+'"}'
        if label not in values or label not in old or values[label]-old[label]<=0:raise ValueError('donor persistence path absent')
    specific={key:runtime._delta(before,after,'dfkv_slab_lifetime_donor_'+key+'_total') for key in
              ('released_residents','freed_slot_bytes','freed_payload_bytes','protected_victims','coarse_extents','precise_residents')}
    if policy=='lifetime':
        if (specific['released_residents']!=loss or specific['freed_slot_bytes']!=slot_loss or
                specific['freed_payload_bytes']!=payload_loss or any(specific[key]<=0 for key in
                ('released_residents','freed_slot_bytes','freed_payload_bytes'))):
            raise ValueError('lifetime donor resident/slot/payload accounting absent or inconsistent')
        evidence['lifetime_internal']=specific
    elif policy=='legacy':
        if any(specific.values()):raise ValueError('legacy lifetime-only metrics must be disabled')
        evidence['lifetime_internal']=None
    else:raise ValueError('explicit policy required')
    return evidence


def phase_gate(name,text,prior,store,policy):
    check_geometry(text,store,initial=name=='initial')
    if name in ('after_a','before_b'):
        if (_class(text,'extents',A_SLOT)!=12 or _class(text,'resident_objects',A_SLOT)!=12288 or
                _class(text,'allocated_bytes',A_SLOT)!=CAPACITY or _class(text,'useful_bytes',A_SLOT)!=12288*4096 or
                _class(text,'free_slots',A_SLOT)!=0 or _class(text,'resident_objects',B_SLOT)!=0 or
                _class(text,'extents',B_SLOT)!=0 or _value(text,'dfkv_slab_pool_extents')!=0):
            raise ValueError('A is not actually full in all12 resident extents')
    if name=='after_b':return donor_gate(prior['before_b'],text,policy)
    if name.startswith('probe_') or name=='final':
        if 'after_b' in prior:
            for slot in (A_SLOT,B_SLOT):
                for field in ('extents','resident_objects','allocated_bytes','useful_bytes'):
                    if _class(text,field,slot)!=_class(prior['after_b'],field,slot):raise ValueError('membership changed in retention-only phase')
            if runtime._delta(prior['after_b'],text,'dfkv_slab_extent_steals_total'):
                raise ValueError('unexpected further migration in no-write retention phase')
    return dict(passed=True)


def check_native_counters(before,after,summary,policy,store):
    check_geometry(before,store,initial=True);check_geometry(after,store)
    native=summary['native']
    names=dict(dfkv_cache_put_total='put_acks',dfkv_bytes_written_total='put_bytes',dfkv_cache_hit_total='get_hits',
               dfkv_cache_miss_total='get_misses',dfkv_rdma_pull_requests_dispatched_total='get_attempts',
               dfkv_rdma_pull_requests_terminal_total='get_attempts')
    values={name:runtime._delta(before,after,name) for name in names}
    if any(values[name]!=native[key] for name,key in names.items()):raise ValueError('native logical denominator mismatch')
    physical=runtime._delta(before,after,'dfkv_uring_reads_total')
    if physical!=native['get_hits'] or runtime._delta(before,after,'dfkv_uring_completions_total')!=physical:
        raise ValueError('serial physical io_uring/hit denominator mismatch')
    if runtime._delta(before,after,'dfkv_slab_lifetime_read_success_total')!=(native['get_hits'] if policy=='lifetime' else 0):
        raise ValueError('logical heat denominator mismatch')
    dispatched=_rows(after,'dfkv_rdma_pull_requests_dispatched_total');old_dispatched=_rows(before,'dfkv_rdma_pull_requests_dispatched_total')
    if dispatched['{path="sync"}']!=old_dispatched['{path="sync"}']:raise ValueError('unexpected synchronous RDMA request path')
    terminal=_rows(after,'dfkv_rdma_pull_requests_terminal_total');old_terminal=_rows(before,'dfkv_rdma_pull_requests_terminal_total')
    for label,value in terminal.items():
        expected=(native['get_hits'] if label=='{path="uring",result="success_nonempty"}' else
                  native['get_misses'] if label=='{path="uring",result="not_found"}' else 0)
        if value-old_terminal[label]!=expected:raise ValueError('RDMA terminal outcome partition mismatch')
    if runtime._delta(before,after,'dfkv_rdma_pull_decided_responses_unposted_total'):
        raise ValueError('unposted RDMA response')
    outcomes={key:runtime._delta(before,after,'dfkv_slab_lifetime_read_'+key+'_total') for key in runtime.OUTCOMES}
    if (sum(outcomes.values())!=(native['get_hits'] if policy=='lifetime' else 0) or
            any(outcomes[key] for key in ('clock_hard_exhausted','io_unhealthy','state_unavailable'))):
        raise ValueError('heat outcome conservation/state mismatch')
    return dict(logical=values,physical_uring_reads=physical,heat_outcomes=outcomes)


def write(path,value):
    data=encode(value)+b'\n'
    if len(data)>MAX_BYTES:raise ValueError('resident report exceeds actual128MiB file bound')
    with Path(path).open('xb') as stream:stream.write(data)


def freeze_routes(helper,plan,store,output):
    validate(plan);output=Path(output);output.mkdir(exist_ok=False)
    helper=Path(helper).resolve(strict=True);store=str(store)
    if not Path(store).is_absolute() or '..' in Path(store).parts or ',' in store:raise ValueError('canonical fixed store path required')
    objects=[object_for(plan,i) for i in range(plan['config']['a_count']+plan['config']['b_count'])]
    identities=b''.join(encode(obj)+b'\n' for obj in objects)
    source=''.join(obj['namespace_hex']+' '+obj['key_hex']+'\n' for obj in objects)
    helper_sha=hashlib.sha256(helper.read_bytes()).hexdigest()
    result=subprocess.run([str(helper),store,'10'],input=source,text=True,capture_output=True,timeout=60)
    if result.returncode or result.stderr or hashlib.sha256(helper.read_bytes()).hexdigest()!=helper_sha:raise ValueError('actual single-store C++ oracle failed')
    lines=result.stdout.splitlines()
    if len(lines)!=len(objects) or any(re.fullmatch(r'0 [0-9a-f]{48}',line) is None for line in lines) or len(set(lines))!=len(lines):
        raise ValueError('full one-store map has invalid/duplicate rows')
    (output/'identities.jsonl').write_bytes(identities);(output/'oracle.stdout').write_text(result.stdout);(output/'oracle.stderr').write_text(result.stderr)
    contract=dict(schema='dfkv-resident-donor-route-v1',server_visible_paths=[store],weights=[10],
        object_count=len(objects),helper_sha256=helper_sha,key_identity_sha256=hashlib.sha256(identities).hexdigest(),
        oracle_stdout_sha256=hashlib.sha256(result.stdout.encode()).hexdigest(),
        scope='route-only fingerprint independent of hot mode/duration/tag; plan SHA recorded separately')
    contract['route_fingerprint']=hashlib.sha256(encode(contract)).hexdigest();write(output/'routes.json',contract)
    return contract


def verify_routes(manifest,plan,store,directory,helper):
    # Re-run the actual oracle into memory and compare every immutable identity.
    validate(plan);directory=Path(directory);helper=Path(helper).resolve(strict=True)
    objects=[object_for(plan,i) for i in range(plan['config']['a_count']+plan['config']['b_count'])]
    identities=b''.join(encode(obj)+b'\n' for obj in objects)
    source=''.join(obj['namespace_hex']+' '+obj['key_hex']+'\n' for obj in objects)
    result=subprocess.run([str(helper),str(store),'10'],input=source,text=True,capture_output=True,timeout=60)
    contract={k:v for k,v in manifest.items() if k!='route_fingerprint'}
    if (manifest.get('route_fingerprint')!=hashlib.sha256(encode(contract)).hexdigest() or
            manifest.get('server_visible_paths')!=[str(store)] or manifest.get('weights')!=[10] or manifest.get('object_count')!=len(objects) or
            manifest.get('helper_sha256')!=hashlib.sha256(helper.read_bytes()).hexdigest() or
            identities!=(directory/'identities.jsonl').read_bytes() or manifest.get('key_identity_sha256')!=hashlib.sha256(identities).hexdigest() or
            result.returncode or result.stderr or result.stdout!=(directory/'oracle.stdout').read_text() or (directory/'oracle.stderr').read_text() or
            manifest.get('oracle_stdout_sha256')!=hashlib.sha256(result.stdout.encode()).hexdigest() or
            prefix_delayed.load(directory/'routes.json')!=manifest):
        raise ValueError('single-store full route/identity/helper contract changed')


def capture_phase_snapshot(directory,name,store,policy,prior):
    """Persist each phase's timing/hash before another business call starts.

    This diagnostic sidecar survives a later missing report; it is not a
    replacement for the sealed workload ledger or a qualification verdict.
    """
    if re.fullmatch(r'[a-z0-9_]{1,64}',name) is None:
        raise ValueError('unsafe phase snapshot name')
    began=time.monotonic_ns();text=runtime.baseline._scrape(12010)
    filename='phase-'+name+'.prom';directory=Path(directory)
    with (directory/filename).open('x') as stream:stream.write(text)
    try:gate=phase_gate(name,text,prior,store,policy)
    except (ValueError,RuntimeError) as error:gate=dict(passed=False,error=f'{type(error).__name__}: {error}')
    prior[name]=text
    row=dict(name=name,file=filename,sha256=hashlib.sha256(text.encode()).hexdigest(),
        started_ns=began,finished_ns=time.monotonic_ns(),gate=gate)
    write(directory/('phase-'+name+'.json'),row)
    return row


def capture_client_metrics(backend,directory):
    # Diagnostics must happen while the C handle is live. A failed snapshot
    # cannot replace the original replay exception or turn an unknown PUT ACK
    # into a known verdict; keep the ledger and workload timing untouched.
    try:
        buffer=ct.create_string_buffer(65536)
        size=backend.client.lib.dfkv_stats_snapshot(backend.client.handle,buffer,ct.sizeof(buffer))
        if type(size) is not int or not 0<size<ct.sizeof(buffer):
            raise ValueError('incomplete/bounded client metrics snapshot')
        data=buffer.raw[:size];data.decode('ascii')
        if b'\0' in data:raise ValueError('embedded NUL in client metrics snapshot')
        with (Path(directory)/'client-metrics.prom').open('xb') as stream:stream.write(data)
    except Exception as error:
        # The directory is a fresh owned output. Even a diagnostic write error
        # must not mask a workload failure or an owned-close exception.
        try:write(Path(directory)/'client-metrics-error.json',dict(error=f'{type(error).__name__}: {error}'[:512],scope='diagnostic-only-not-a-PUT-verdict'))
        except Exception:pass


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__);commands=parser.add_subparsers(dest='command',required=True)
    generator=commands.add_parser('plan');generator.add_argument('--output',type=Path,required=True)
    generator.add_argument('--hot-mode',choices=('cold','mixed'),default='cold');generator.add_argument('--duration-sec',type=int,choices=(1200,3600),default=1200)
    route=commands.add_parser('freeze-routes');route.add_argument('--helper',type=Path,required=True);route.add_argument('--plan',type=Path,required=True);route.add_argument('--dir',type=Path,required=True);route.add_argument('--output',type=Path,required=True)
    checker=commands.add_parser('check');checker.add_argument('--plan',type=Path,required=True);checker.add_argument('--report',type=Path,required=True)
    runner=commands.add_parser('run');runner.add_argument('--plan',type=Path,required=True);runner.add_argument('--lib',type=Path,required=True);runner.add_argument('--members',required=True);runner.add_argument('--output',type=Path,required=True);runner.add_argument('--store',type=Path,required=True);runner.add_argument('--policy',choices=('legacy','lifetime'),required=True);runner.add_argument('--qualification',action='store_true');runner.add_argument('--capture-dir',type=Path)
    args=parser.parse_args(argv)
    if args.command=='plan':write(args.output,generate(hot_mode=args.hot_mode,duration_sec=args.duration_sec));return 0
    plan=prefix_delayed.load(args.plan);validate(plan)
    if args.command=='freeze-routes':freeze_routes(args.helper,plan,args.dir,args.output);return 0
    if args.command=='check':print(json.dumps(check(plan,prefix_delayed.load(args.report)),sort_keys=True));return 0
    if args.capture_dir is not None and (not args.qualification or args.policy!='legacy'):
        raise ValueError('capture is limited to legacy PUT-only diagnostics')
    native_shape(plan);args.output.mkdir(exist_ok=False);prior={}
    def snapshot(name):
        return capture_phase_snapshot(args.output,name,args.store,args.policy,prior)
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'integration/common/src'))
    from disk_scenarios import load_library
    backend=None
    try:
        backend=prefix_delayed.RdmaBackend(load_library(str(args.lib)),args.members,bytes.fromhex(object_for(plan,0)['namespace_hex']))
        try:
            if args.capture_dir is not None:
                from native_wait_capture import before_replay
                before_replay(args.capture_dir)
            report=replay(plan,backend,qualification=args.qualification,snapshot=snapshot)
        finally:capture_client_metrics(backend,args.output)
        backend.close();backend=None;write(args.output/'report.json',report)
        print(json.dumps(dict(passed=report['passed'],summary=report['summary'])),flush=True)
        return 0 if report['passed'] else 1
    finally:
        if backend is not None:backend.close()


if __name__=='__main__':sys.exit(main())
