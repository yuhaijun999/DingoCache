#!/usr/bin/env python3
"""One serial fixed-route RDMA case; never auto-cleans or advances after failure.

A frozen route directory from qualify_disk_routes is required before native IO.
The host owns backing/thermal safety. Qualification is a separate fresh case and
never contributes PUTs/GETs to a measurement denominator. Old runners are intact.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
import fixed_route_lifecycle as lifecycle
import fixed_route_profiles as profiles
import qualify_disk_routes as qualifier
import run_runtime_matrix as runtime


def config(policy,ram,coalescer,*,protect_sec=None,validation_profile=None):
    if policy not in ('legacy','lifetime') or type(ram) is not bool or type(coalescer) is not bool:
        raise ValueError('one explicit policy/RAM/coalescer combination required')
    if protect_sec is not None and (policy!='lifetime' or type(protect_sec) is not int or protect_sec not in (15,30,60,180)):
        raise ValueError('protect_sec override requires lifetime and exactly 15, 30, 60 or 180 seconds')
    row=dict(case_id=0,route='class-pressure',policy=policy,max_reads=2 if policy=='lifetime' else None,
             ram=ram,coalescer=coalescer,state='not_attempted')
    if protect_sec is not None:
        row.update(protect_sec=protect_sec,
            protect_sec_scope='P also changes the first-early-read cutoff; not an isolated BOOST experiment')
    if validation_profile is not None:
        row['validation_profile']=validation_profile
        profiles.settings(row)
    return row


def environment(row):
    if 'validation_profile' in row:return profiles.environment(row)
    env=runtime.environment(row);env['DFKV_DISK_HASH_WEIGHT']='10'
    if 'protect_sec' in row:env['DFKV_SLAB_PROTECT_SEC']=str(row['protect_sec'])
    return env


def check_startup(text,row):
    if 'validation_profile' in row:return profiles.check_startup(text,row)
    if 'protect_sec' in row:
        pattern=r'(\bDFKV_SLAB_PROTECT_SEC\s*=\s*)(\S+)(\s+\([^\n]*\))'
        matches=list(re.finditer(pattern,text))
        if len(matches)!=1 or matches[0].group(2)!=str(row['protect_sec']):
            raise ValueError('effective protection period does not match the frozen override')
        # The shared oracle expects P=180. Canonicalize only after proving the
        # explicit value exactly once; all its other startup checks still run.
        text=re.sub(pattern,lambda match:match.group(1)+'180'+match.group(3),text)
    runtime.check_startup(text,row)
    if re.findall(r'\bDFKV_DISK_HASH_WEIGHT\s*=\s*(\S+)\s+\([^\n]*\)',text)!=['10']:
        raise ValueError('effective disk hash weight must be exactly 10')


def measurement_command(build,output):
    # Namespace/key/generation are produced by the frozen workload, not by the
    # artifact tag. Output identity must never perturb ToBlockKey's input bytes.
    return [sys.executable,str(Path(__file__).with_name('prefix_delayed.py')),'run',
        '--lib',str(build/'libdfkv.so'),'--members','n=127.0.0.1:12001',
        '--plan',str(output/'plan.json'),'--output',str(output/'client')]


def qualification_command(build,plan,routes,output,row):
    """The child must validate the same explicit geometry as its parent case."""
    command=[sys.executable,str(Path(__file__)),'--client-qualification','--build',str(build),
             '--plan',str(plan),'--routes',str(routes),'--output',str(output)]
    if 'validation_profile' in row:
        command.extend(['--validation-profile',row['validation_profile'],'--policy',row['policy']])
    return command


def check_routes(manifest,plan,dirs,directory,helper):
    if (manifest.get('server_visible_paths')!=list(map(str,dirs)) or manifest.get('weights')!=[10]*3 or
            manifest.get('plan_sha256')!=plan.get('sha256')):
        raise ValueError('fixed path/plan/hash-weight route contract changed')
    qualifier.verify_route_files(manifest,plan,directory,helper)


def _tools():
    paths=[Path(__file__),Path(__file__).with_name('fixed_route_lifecycle.py'),
           Path(__file__).with_name('qualify_disk_routes.py')]
    paths.append(Path(profiles.__file__))
    return dict(runtime._tools(),**runtime.mixed._hashes(paths))


def run(build,dirs,output,case_id,plan_path,routes_path,registration,*,policy,ram,coalescer,qualification=False,protect_sec=None,validation_profile=None):
    row=config(policy,ram,coalescer,protect_sec=protect_sec,validation_profile=validation_profile)
    if type(case_id) is not str or re.fullmatch(r'[A-Za-z0-9_-]{1,64}',case_id) is None or type(qualification) is not bool:
        raise ValueError('invalid case ID/qualification mode')
    if len(dirs)!=3 or any(',' in str(path) for path in dirs):raise ValueError('three fixed dirs required')
    dirs=list(map(Path,dirs));output=Path(output)
    # Use the existing mount/guest/output boundary, without deriving store IDs
    # from case_id. The latter is used solely for artifacts and lifecycle state.
    token=hashlib.sha256(case_id.encode()).hexdigest()[:16]
    roots,output=runtime.common.guest_paths([p.parent for p in dirs],output,'fixed-'+token)
    if [p.parent for p in dirs]!=roots:raise ValueError('fixed paths are not canonical guest children')
    build=Path(build).resolve(strict=True)
    binaries=[build/name for name in ('dfkv_server','libdfkv.so','dfkv_disk_route_probe')]
    if any(not path.is_file() for path in binaries):raise ValueError('RDMA build/server/library/route helper required')
    document=runtime.workload.load(plan_path);runtime.workload.validate(document)
    if document['config'].get('sizes')!=[4096,1048577] or document['config'].get('due_first') is not True:
        raise ValueError('fixed runtime oracle requires the mixed due-first workload')
    routes_path=Path(routes_path);manifest=runtime.workload.load(routes_path)
    check_routes(manifest,document,dirs,routes_path.parent,binaries[2])
    initial_space=runtime.preflight(roots)
    with lifecycle.Case(registration,dirs,output,case_id,manifest['route_fingerprint']) as instance:
        route_dir=output/'route';route_dir.mkdir()
        for name in ('routes.json','identities.jsonl','routes.bin','oracle.stdout','oracle.stderr'):
            source=routes_path.parent/name
            if source.is_symlink() or not source.is_file():raise ValueError('route assets must be ordinary files')
            (route_dir/name).write_bytes(source.read_bytes())
        local_plan=output/'plan.json';local_plan.write_text(json.dumps(document,sort_keys=True,allow_nan=False)+'\n')
        check_routes(manifest,document,dirs,route_dir,binaries[2])
        frozen_tools=_tools();frozen_build=runtime.mixed._hashes(binaries)
        frozen_assets=runtime.mixed._hashes([local_plan,*route_dir.iterdir()])
        row.update(data_dirs=list(map(str,dirs)),space_preflight=initial_space,environment={k:v for k,v in environment(row).items() if k.startswith('DFKV_')},client_process={})
        result=dict(model='fixed-route-runtime-case-v1',formal_ab=False,passed=False,errors=[],cases=[row],
            qualification_only=qualification,plan_document_sha256=document['sha256'],
            plan_sha256=runtime.baseline.file_sha(local_plan),capacity_bytes=runtime.CAPACITY_BYTES,
            steps=document['config']['steps'],delays_sec=document['config']['delays_sec'],
            ram_budget_bytes=runtime.RAM_BYTES,initial_space=initial_space,
            previous_cleanup_receipt=instance.previous_cleanup,build_sha256=frozen_build,tools_sha256=frozen_tools,
            route_manifest=manifest,route_fingerprint=manifest['route_fingerprint'],
            server_visible_paths=list(map(str,dirs)),case_directory_instances=instance.instances,
            route_assets_sha256=frozen_assets,host_safety='external-fresh-backing-and-live-thermal-watchdog-required',
            scope='fixed-route-mechanism-and-prefix-proxy-not-formal-AB-or-engine-adoption')
        frozen=output/'frozen-case.json';frozen.write_text(json.dumps(result,indent=2,allow_nan=False)+'\n')
        result['frozen_case_sha256']=runtime.baseline.file_sha(frozen)
        def check_frozen():
            if (_tools()!=frozen_tools or runtime.mixed._hashes(binaries)!=frozen_build or
                    runtime.mixed._hashes([local_plan,*route_dir.iterdir()])!=frozen_assets or
                    runtime.baseline.file_sha(frozen)!=result['frozen_case_sha256']):
                raise ValueError('source/build/plan/full-route-map/case drift')
        command=[str(binaries[0]),'--dir',','.join(map(str,dirs)),'--cap',str(runtime.CAPACITY_BYTES),
            '--store-engine','slab','--slab-write','buffered','--slab-eviction-policy',policy,
            '--disk-hash-weight','10','--port','12000','--rdma-port','12001','--rdma-dev','rxe0',
            '--max-msg','2097152','--metrics-port','12010','--metrics-bind','127.0.0.1']
        client=measurement_command(build,output)
        if qualification:
            client=qualification_command(build,local_plan,route_dir/'routes.json',output/'client',row)
        timeout=120 if qualification else document['config']['steps']*document['config']['interval_sec']+300
        row.update(state='running',command=command,client_command=client,client_timeout_sec=timeout)
        server=None;sampler=None
        try:
            check_frozen()
            with (output/'server.log').open('x') as log:
                server=subprocess.Popen(command,env=environment(row),stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT)
                row['server_pid']=server.pid
                row['server_starttime_ticks']=runtime.resources.ProcessSampler(server.pid,'server').starttime_ticks
                before=runtime.baseline._ready(server,12010,output/'server.log',policy)
                (output/'before.prom').write_text(before)
                (profiles.check_geometry(before,row['data_dirs'],row,initial=True)
                 if validation_profile is not None else runtime.check_geometry(before,row['data_dirs'],initial=True))
                check_startup((output/'server.log').read_text(),row)
                row['registered_resources_before']=runtime.matrix_resources.snapshot(before,ram_enabled=ram)
                sampler=runtime.Sampler(output,server.pid,row['client_process'],ram)
                runtime.mixed.run_client(client,environment(row),output/'client.log',sampler,timeout=timeout,receipt=row['client_process'])
                check_frozen()
                after=runtime.baseline._scrape(12010);(output/'after.prom').write_text(after)
                row['registered_resources_after']=runtime.matrix_resources.snapshot(after,ram_enabled=ram)
                report_path=output/'client/report.json';report=runtime.workload.load(report_path)
                if report.get('passed') is not True or report.get('transport')!='rdma':raise ValueError('passed real RDMA report required')
                if qualification:
                    if (report.get('qualification_only') is not True or report.get('business_requests')!=0 or
                            len(report.get('puts',[]))!=9 or report.get('client_closed') is not True or
                            report.get('route_fingerprint')!=manifest['route_fingerprint']):
                        raise ValueError('invalid separate route qualification report')
                    row['qualification_report']=report
                    (profiles.check_geometry(after,row['data_dirs'],row)
                     if validation_profile is not None else runtime.check_geometry(after,row['data_dirs']))
                else:
                    summary=runtime.workload.check(document,report)
                    row.update(summary=summary,class_admissions=runtime.check_admissions(before,after,document,report),
                        server_delta=(profiles.check_metrics if validation_profile is not None else runtime.check_metrics)(
                            before,after,row,summary,row['data_dirs']))
                row['resource_summary']=runtime.resources.summarize(sampler.rows)
                if any(not row['resource_summary']['roles'][role] for role in ('server','client')):
                    raise ValueError('both actual process resource roles required')
                row.update(sample_count=len(sampler.metrics.rows),client_report_sha256=runtime.baseline.file_sha(report_path),state='passed')
        except BaseException as error:
            row.update(state='failed',error=f'{type(error).__name__}: {error}');result['errors'].append(row['error'])
            if not isinstance(error,Exception):raise
        finally:
            if sampler is not None and sampler.client is not None:
                row['client_process']['starttime_ticks']=sampler.client.starttime_ticks
            if server is not None:
                try:
                    if server.poll() is not None:raise RuntimeError('owned server exited before requested stop')
                    runtime.common.stop_owned(server)
                except BaseException as error:
                    row['state']='failed';result['errors'].append(f'{type(error).__name__}: {error}')
                finally:row.update(server_exit=server.poll(),server_reaped=server.poll() is not None)
            result.update(server_pid=row.get('server_pid'),server_starttime_ticks=row.get('server_starttime_ticks'),
                server_exit=row.get('server_exit'),server_reaped=row.get('server_reaped',False),client_process=row['client_process'])
            if not result['errors'] and row['state']=='passed':
                try:runtime.quick.check_ports();check_frozen();result['passed']=True
                except BaseException as error:row['state']='failed';result['errors'].append(str(error))
            if validation_profile is not None:
                coverage=row.get('server_delta',{})
                result.update(correctness_passed=result['passed'],
                    coverage_passed=(None if qualification else coverage.get('coverage_passed',False))
                                    if result['passed'] else False,
                    required_missing=coverage.get('required_missing',[]),
                    coverage_scope='qualification_not_measured' if qualification else 'measured_branches_separate_from_correctness')
            result=instance.finish(result)
        return result


ERROR_LIMIT = 8
ERROR_TEXT_BYTES = 2048
LOG_TAIL_BYTES = 16384


def _diagnostic_tail(path):
    """Bounded regular-file tail; no symlink component or FIFO may be read."""
    directory_fd=None
    try:
        path=Path(path).absolute()
        if '..' in path.parts:raise ValueError('noncanonical diagnostic path')
        directory_fd=os.open(path.anchor,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        for component in path.parts[1:-1]:
            child_fd=os.open(component,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=directory_fd)
            os.close(directory_fd);directory_fd=child_fd
        fd=os.open(path.name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory_fd)
        try:
            info=os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):raise ValueError('diagnostic log is not a regular file')
            os.lseek(fd,max(0,info.st_size-LOG_TAIL_BYTES),os.SEEK_SET)
            data=os.read(fd,LOG_TAIL_BYTES)
            encoded=data.decode('utf-8','replace').encode('utf-8')
            tail=encoded[-LOG_TAIL_BYTES:].decode('utf-8','ignore')
            return dict(tail=tail,bytes_read=len(data),limit_bytes=LOG_TAIL_BYTES,
                        truncated=info.st_size>len(data) or len(encoded)>LOG_TAIL_BYTES)
        finally:os.close(fd)
    except (OSError,ValueError) as error:
        return dict(unavailable=type(error).__name__,limit_bytes=LOG_TAIL_BYTES)
    finally:
        if directory_fd is not None:os.close(directory_fd)


def _failure_diagnostics(result,output):
    errors=result.get('errors',[])
    if not isinstance(errors,list):errors=[errors]
    messages=[]
    for error in errors[:ERROR_LIMIT]:
        text=error if isinstance(error,str) else 'non-string error omitted'
        messages.append(text[:ERROR_TEXT_BYTES].encode('utf-8')[:ERROR_TEXT_BYTES].decode('utf-8','ignore'))
    return dict(errors=messages,error_count=len(errors),errors_omitted=max(0,len(errors)-ERROR_LIMIT),
                failure_log_tails={name:_diagnostic_tail(Path(output)/name) for name in ('client.log','server.log')})


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build',type=Path,required=True);parser.add_argument('--plan',type=Path,required=True)
    parser.add_argument('--routes',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--client-qualification',action='store_true')
    parser.add_argument('--dir',type=Path,action='append');parser.add_argument('--registration',type=Path)
    parser.add_argument('--case-id');parser.add_argument('--policy',choices=('legacy','lifetime'))
    parser.add_argument('--ram',choices=('on','off'));parser.add_argument('--coalescer',choices=('on','off'))
    parser.add_argument('--qualification',action='store_true')
    parser.add_argument('--protect-sec',type=int,choices=(15,30,60,180))
    parser.add_argument('--validation-profile',choices=profiles.PROFILES)
    args=parser.parse_args(argv)
    if args.client_qualification:
        if args.protect_sec is not None:
            parser.error('--protect-sec belongs to the server case, not the qualification client')
        options={}
        if args.validation_profile is not None:
            if args.policy is None:parser.error('qualification profile requires explicit --policy')
            row=config(args.policy,False,False,validation_profile=args.validation_profile)
            def check_geometry(text,dirs,**kwargs):
                return profiles.check_geometry(text,dirs,row,**kwargs)
            options['geometry_check']=check_geometry
        plan=runtime.workload.load(args.plan);manifest=runtime.workload.load(args.routes)
        report=qualifier.qualify(args.build/'libdfkv.so','n=127.0.0.1:12001',plan,manifest,args.output,
            routes_directory=args.routes.parent,**options)
        return 0 if report['passed'] else 1
    if any(value is None for value in (args.dir,args.registration,args.case_id,args.policy,args.ram,args.coalescer)):
        parser.error('single case requires dirs, registration, case ID and explicit policy/RAM/coalescer')
    result=run(args.build,args.dir,args.output,args.case_id,args.plan,args.routes,args.registration,
        policy=args.policy,ram=args.ram=='on',coalescer=args.coalescer=='on',qualification=args.qualification,
        protect_sec=args.protect_sec,validation_profile=args.validation_profile)
    summary=dict(passed=result['passed'],output=str(args.output),route_fingerprint=result['route_fingerprint'])
    if not result['passed']:summary.update(_failure_diagnostics(result,args.output))
    print(json.dumps(summary),flush=True)
    return 0 if result['passed'] else 1


if __name__=='__main__':sys.exit(main())
