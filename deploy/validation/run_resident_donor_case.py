#!/usr/bin/env python3
"""One guest-only single-store resident-donor case; no automatic cleanup/retry."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import struct
import subprocess
import sys
import time

sys.path.insert(0,str(Path(__file__).resolve().parent))
import fixed_route_lifecycle as lifecycle
import fixed_route_profiles as profiles
import prefix_delayed
import resident_donor as workload
import run_runtime_matrix as runtime

STORE=Path('/data/disk1/cases/fixed-resident-donor-v1')


class CapturedSampler(runtime.Sampler):
    """Keep opt-in native observers separate from periodic HTTP sampling."""
    def __init__(self,directory,server_pid,receipt,observer):
        super().__init__(directory,server_pid,receipt,False,isolate_metric_fetch_errors=True)
        self.observer=observer

    def set_client_process(self,child):
        super().set_client_process(child)
        self.observer.start_client(child)

    def sample(self):
        self.observer.check()
        super().sample()
        self.observer.check()


def row_config(policy,profile):
    if policy not in ('legacy','lifetime') or profile!='class-default':raise ValueError('explicit policy and class-default required')
    return dict(policy=policy,validation_profile=profile,max_reads=2 if policy=='lifetime' else None,
                ram=False,coalescer=False,state='not_attempted')


def client_command(build,output,store,policy,qualification):
    command=[sys.executable,str(Path(workload.__file__)),'run','--plan',str(output/'plan.json'),
        '--lib',str(build/'libdfkv.so'),'--members','n=127.0.0.1:12001','--output',str(output/'client'),
        '--store',str(store),'--policy',policy]
    if qualification:command.append('--qualification')
    return command


def geometry_header(store):
    fd=os.open(Path(store)/'slab_meta',os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        info=os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size!=64:raise ValueError('slab_meta must be an ordinary64-byte file')
        data=os.read(fd,64)
    finally:os.close(fd)
    if struct.unpack_from('=IIQQI',data)!=(0x424C534D,3,workload.EXTENT,workload.A_SLOT,12):
        raise ValueError('actual persisted extent/granularity/count differs from1GiB/1MiB/12')
    return data


def check_paths(store,output):
    if Path(store)!=STORE:raise ValueError('requires the exact preregistered single-store path')
    Path(output).relative_to(Path('/data/disk1/results'))


def preflight(store):
    result=runtime.matrix_resources.preflight([Path(store).parent],memory_required_bytes=2*(1<<30),
        memory_reserve_bytes=2*(1<<30),disk_required_bytes=workload.CAPACITY,disk_reserve_bytes=6*(1<<30))
    if result['passed'] is not True:raise ValueError('single-store guest resource budget insufficient')
    return result


def tools():
    return dict(runtime._tools(),**runtime.mixed._hashes([Path(__file__),Path(workload.__file__),
        Path(lifecycle.__file__),Path(profiles.__file__),
        Path(__file__).with_name('donor_observation.py'),
        Path(__file__).with_name('native_wait_capture.py'),
        Path(__file__).with_name('gdb_completion_capture.py'),
        Path(__file__).with_name('native_build_contract.py')]))


def audit_phases(plan,report,directory,store,policy):
    prior={};gates={}
    for row in report['snapshots']:
        filename=row['file']
        if filename!='phase-'+row['name']+'.prom' or Path(filename).name!=filename:raise ValueError('unsafe phase file identity')
        path=Path(directory)/filename
        if path.is_symlink() or not path.is_file():raise ValueError('phase file must be ordinary')
        text=path.read_text()
        if hashlib.sha256(text.encode()).hexdigest()!=row['sha256']:raise ValueError('phase bytes differ')
        gate=workload.phase_gate(row['name'],text,prior,store,policy)
        if gate!=row['gate']:raise ValueError('phase gate differs from original raw metrics')
        prior[row['name']]=text;gates[row['name']]=gate
    if report['passed'] is True and ('after_b' not in gates or 'final' not in gates):raise ValueError('required resident transfer/final evidence absent')
    if report['passed'] and not report['qualification_only']:
        anchors=report['anchors'];origin=max(anchors['a_ack_ns'],anchors['initial_warm_finished_ns'] or 0)
        if anchors['b_first_started_ns']-origin<185*workload.NS:raise ValueError('B started before real185-second age')
        if anchors['cutoff_ns']-anchors['b_ack_ns']!=plan['config']['duration_sec']*workload.NS:raise ValueError('retention window differs')
        if any(row['overflow'] is not False or row['state']!='completed' for row in report['probe_windows']):raise ValueError('probe incomplete/overflow')
    return dict(donor=gates.get('after_b'),phase_gates=gates,
        scope='four initial resident transfers followed by no-write membership retention; not continuous migration')


def run(build,store,output,registration,case_id,plan_path,routes_path,*,policy,profile='class-default',qualification=False,capture=False):
    row=row_config(policy,profile);store=Path(store);output=Path(output)
    check_paths(store,output)
    if type(qualification) is not bool:raise ValueError('explicit qualification boolean required')
    if type(capture) is not bool:raise ValueError('explicit capture boolean required')
    if capture and (not qualification or policy!='legacy'):
        raise ValueError('native capture is limited to a legacy PUT-only diagnostic')
    row['native_capture_enabled']=capture
    build=Path(build).resolve(strict=True)
    if capture:
        from native_build_contract import analyze
        database=build/'compile_commands.json'
        if database.is_symlink() or not database.is_file() or database.stat().st_size>16*1024**2:
            raise ValueError('bounded ordinary capture compile database required')
        row['native_build_contract']=analyze(json.loads(database.read_text()),
            str(Path(__file__).resolve().parents[2]/'src/transport/rdma_transport.cc'))
        if row['native_build_contract']['passed'] is not True:
            raise ValueError('capture compile contract: '+str(row['native_build_contract']['errors']))
    binaries=[build/name for name in ('dfkv_server','libdfkv.so','dfkv_disk_route_probe')]
    plan=prefix_delayed.load(plan_path);workload.native_shape(plan)
    routes_path=Path(routes_path);manifest=prefix_delayed.load(routes_path)
    workload.verify_routes(manifest,plan,store,routes_path.parent,binaries[2])
    initial_space=preflight(store)
    with lifecycle.Case(registration,[store],output,case_id,manifest['route_fingerprint'],volume_count=1) as instance:
        local_plan=output/'plan.json';workload.write(local_plan,plan);route_dir=output/'route';route_dir.mkdir()
        for name in ('routes.json','identities.jsonl','oracle.stdout','oracle.stderr'):
            path=routes_path.parent/name
            if path.is_symlink() or not path.is_file():raise ValueError('route asset must be ordinary')
            (route_dir/name).write_bytes(path.read_bytes())
        workload.verify_routes(manifest,plan,store,route_dir,binaries[2])
        frozen=tools();frozen_build=runtime.mixed._hashes(binaries)
        frozen_assets=runtime.mixed._hashes([local_plan,*route_dir.iterdir()])
        row.update(periodic_observation='transport-fetch-gaps-recorded; mandatory evidence remains strict',
            data_dirs=[str(store)],environment={k:v for k,v in profiles.environment(row).items() if k.startswith('DFKV_')},client_process={})
        result=dict(model='resident-donor-case-v1',formal_ab=False,passed=False,errors=[],cases=[row],
            qualification_only=qualification,capacity_bytes=workload.CAPACITY,volume_count=1,
            plan_document_sha256=plan['sha256'],plan_sha256=runtime.baseline.file_sha(local_plan),
            route_manifest=manifest,route_fingerprint=manifest['route_fingerprint'],
            initial_space=initial_space,tools_sha256=frozen,build_sha256=frozen_build,
            source_scope='default scoring with class-only0/0/0 overrides, one real store; HOST backing/thermal external')
        workload.write(output/'frozen-case.json',result);frozen_case_sha=runtime.baseline.file_sha(output/'frozen-case.json')
        def check_frozen():
            if (tools()!=frozen or runtime.mixed._hashes(binaries)!=frozen_build or
                runtime.mixed._hashes([local_plan,*route_dir.iterdir()])!=frozen_assets or
                runtime.baseline.file_sha(output/'frozen-case.json')!=frozen_case_sha):raise ValueError('source/build/plan/full-map drift')
        command=[str(binaries[0]),'--dir',str(store),'--cap',str(workload.CAPACITY),'--store-engine','slab',
            '--slab-write','buffered','--slab-eviction-policy',policy,'--disk-hash-weight','10',
            '--port','12000','--rdma-port','12001','--rdma-dev','rxe0','--max-msg','2097152',
            '--metrics-port','12010','--metrics-bind','127.0.0.1']
        client=client_command(build,output,store,policy,qualification)
        if capture:client+=['--capture-dir',str(output/'native-capture')]
        timeout=600 if qualification else plan['config']['duration_sec']+185+900
        row.update(command=command,client_command=client,client_timeout_sec=timeout,state='running')
        server=None;sampler=None;observer=None
        try:
            check_frozen()
            with (output/'server.log').open('x') as log:
                server=subprocess.Popen(command,env=profiles.environment(row),stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT)
                row['server_pid']=server.pid;row['server_starttime_ticks']=runtime.resources.ProcessSampler(server.pid,'server').starttime_ticks
                before=runtime.baseline._ready(server,12010,output/'server.log',policy)
                (output/'before.prom').write_text(before);workload.check_geometry(before,store,initial=True)
                profiles.check_startup((output/'server.log').read_text(),row)
                header=geometry_header(store);(output/'slab_meta.bin').write_bytes(header)
                row['persisted_geometry_sha256']=hashlib.sha256(header).hexdigest()
                if capture:
                    from native_wait_capture import Capture
                    observer=Capture(output/'native-capture')
                    observer.start_server(server)
                    sampler=CapturedSampler(output,server.pid,row['client_process'],observer)
                else:
                    sampler=runtime.Sampler(output,server.pid,row['client_process'],False,
                        isolate_metric_fetch_errors=True)
                runtime.mixed.run_client(client,profiles.environment(row),output/'client.log',sampler,timeout=timeout,receipt=row['client_process'])
                check_frozen();after=runtime.baseline._scrape(12010);(output/'after.prom').write_text(after)
                report=prefix_delayed.load(output/'client/report.json')
                if report['passed'] is not True or report['transport']!='rdma' or report['qualification_only']!=qualification:raise ValueError('successful actual RDMA report required')
                summary=workload.check(plan,report)
                row.update(summary=summary,resident_evidence=audit_phases(plan,report,output/'client',store,policy),
                    server_delta=workload.check_native_counters(before,after,summary,policy,store),
                    resource_summary=runtime.resources.summarize(sampler.rows),client_report_sha256=runtime.baseline.file_sha(output/'client/report.json'))
                if geometry_header(store)!=header:raise ValueError('persisted geometry changed')
                if any(not row['resource_summary']['roles'][role] for role in ('server','client')):raise ValueError('both process resource roles required')
                row['state']='passed'
        except BaseException as error:
            row.update(state='failed',error=f'{type(error).__name__}: {error}');result['errors'].append(row['error'])
            # Failure-only observation, before stopping the owned server. This
            # cannot convert unknown PUTs to ACKs or change the original error.
            observation=dict(started_monotonic_sec=time.monotonic(),passed=False)
            try:
                if server is None or server.poll() is not None:
                    raise RuntimeError('owned server is not running')
                text=runtime.baseline._scrape(12010)
                data=text.encode()
                if len(data)>4*1024**2:raise ValueError('failure metrics exceeds4MiB')
                with (output/'failure.prom').open('xb') as metrics:metrics.write(data)
                observation.update(passed=True,file='failure.prom',bytes=len(data),
                    sha256=hashlib.sha256(data).hexdigest())
            except Exception as diagnostic_error:
                observation['error']=f'{type(diagnostic_error).__name__}: {diagnostic_error}'
            observation['finished_monotonic_sec']=time.monotonic()
            row['failure_metrics']=observation
            if not isinstance(error,Exception):raise
        finally:
            if observer is not None:
                try:
                    row['native_capture_receipt']=observer.close()
                    if row['native_capture_receipt'].get('passed') is not True:
                        row['state']='failed';result['errors'].append('native capture incomplete')
                except Exception as error:
                    row['state']='failed';result['errors'].append('native capture cleanup: '+str(error))
            if sampler is not None:
                row['metric_observation_gap_count']=len(sampler.metric_gaps)
                if sampler.client is not None:row['client_process']['starttime_ticks']=sampler.client.starttime_ticks
            if server is not None:
                try:
                    if server.poll() is not None:raise RuntimeError('owned server exited before requested stop')
                    runtime.common.stop_owned(server)
                except BaseException as error:row['state']='failed';result['errors'].append(str(error))
                finally:row.update(server_exit=server.poll(),server_reaped=server.poll() is not None)
            result.update(server_pid=row.get('server_pid'),server_starttime_ticks=row.get('server_starttime_ticks'),
                server_exit=row.get('server_exit'),server_reaped=row.get('server_reaped',False),client_process=row['client_process'])
            if not result['errors'] and row['state']=='passed':
                try:runtime.quick.check_ports();check_frozen();result['passed']=True
                except BaseException as error:result['errors'].append(str(error));row['state']='failed'
            result=instance.finish(result)
        return result


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('build','dir','output','registration','plan','routes'):parser.add_argument('--'+name,type=Path,required=True)
    parser.add_argument('--case-id',required=True);parser.add_argument('--policy',choices=('legacy','lifetime'),required=True)
    parser.add_argument('--profile',choices=('class-default',),default='class-default');parser.add_argument('--qualification',action='store_true');parser.add_argument('--capture',action='store_true')
    args=parser.parse_args(argv);result=run(args.build,args.dir,args.output,args.registration,args.case_id,args.plan,args.routes,
        policy=args.policy,profile=args.profile,qualification=args.qualification,capture=args.capture)
    print(json.dumps(dict(passed=result['passed'],errors=result['errors'],output=str(args.output))),flush=True)
    return 0 if result['passed'] else 1


if __name__=='__main__':sys.exit(main())
