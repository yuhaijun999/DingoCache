#!/usr/bin/env python3
"""Serial fixed-path validation instances; cleanup requires external archive/audit.

The gate consumes the controller's archive/audit commitments. It does not claim
that a guest JSON receipt independently verifies a host-side archive or reviewer.
No retries, glob deletion, mounting or automatic failed-case recovery are used.
"""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import struct
import uuid
import zlib

import quick_eviction


def require(value, message):
    if not value: raise ValueError(message)


def file_sha(path):
    digest=hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda:stream.read(1048576),b''):digest.update(block)
    return digest.hexdigest()


def _plain_path(path, *, leaf_missing=False):
    path=Path(path)
    require(path.is_absolute() and '..' not in path.parts,'canonical absolute path required')
    for parent in reversed([path,*path.parents]):
        if leaf_missing and parent==path and not os.path.lexists(parent):continue
        info=parent.lstat()
        require(stat.S_ISDIR(info.st_mode),'directory path contains symlink/non-directory')
    return path


def _write(path, value):
    path=Path(path);temporary=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    with temporary.open('x') as stream:json.dump(value,stream,indent=2,allow_nan=False);stream.write('\n')
    os.replace(temporary,path)


def _read(path):
    info=Path(path).lstat();require(stat.S_ISREG(info.st_mode),'state must be an ordinary file')
    return json.loads(Path(path).read_text())


@contextmanager
def locked(registration):
    registration=_plain_path(registration,leaf_missing=True)
    if not registration.exists():registration.mkdir()
    fd=os.open(registration/'serial.lock',os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
    try:
        try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as error:raise ValueError('another fixed-route case holds the serial lock') from error
        yield registration
    finally:os.close(fd)


def ensure_idle():
    require(Path('/etc/dfkv-validation-guest').is_file(),'requires disposable validation guest')
    quick_eviction.check_ports()
    for path in Path('/proc').iterdir():
        if not path.name.isdigit():continue
        try:command=(path/'cmdline').read_bytes().split(b'\0')
        except FileNotFoundError:continue
        require(not(command and Path(os.fsdecode(command[0])).name=='dfkv_server'),'another disk server is still alive')


def volume_snapshot(paths, *, volume_count=3):
    require(type(volume_count) is int and volume_count in (1,3) and len(paths)==volume_count,
            'explicit one or three ordered guest volumes required')
    result=[]
    for index,path in enumerate(paths,1):
        mount=Path('/data/disk'+str(index));path=Path(path)
        require(mount in path.parents and os.path.ismount(mount),'fixed path not on expected mounted guest volume')
        root=mount.stat();require(path.parent.stat().st_dev==root.st_dev,'fixed parent crosses volume')
        marker=mount/'.dfkv-validation-volume';info=marker.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_dev==root.st_dev,'missing/unsafe guest volume marker')
        data=marker.read_bytes();require(data and len(data)<=4096,'invalid volume marker')
        result.append(dict(mount=str(mount),dev=root.st_dev,inode=root.st_ino,marker=str(marker),
            marker_inode=info.st_ino,marker_sha256=hashlib.sha256(data).hexdigest()))
    require(len({r['dev'] for r in result})==volume_count,'distinct guest volumes required')
    return result


def ensure_no_open_files(trees):
    identities={(row['dev'],row['inode']) for tree in trees for row in tree}
    for process in Path('/proc').iterdir():
        if not process.name.isdigit():continue
        try:fds=list((process/'fd').iterdir())
        except FileNotFoundError:continue
        for fd in fds:
            try:info=fd.stat()
            except FileNotFoundError:continue
            require((info.st_dev,info.st_ino) not in identities,'store still has an open process FD')


def _tree(root):
    root=_plain_path(root);device=root.stat().st_dev;rows=[]
    def failed_walk(error):raise error
    for folder,dirs,files in os.walk(root,followlinks=False,onerror=failed_walk):
        dirs.sort()
        for name in ['.']+sorted(dirs)+sorted(files):
            path=Path(folder) if name=='.' else Path(folder)/name
            if name!='.' and name in dirs:continue  # Recorded when visited, not twice.
            info=path.lstat()
            require(info.st_dev==device and (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)),
                    'tree contains symlink, special file or cross-device entry')
            require(not stat.S_ISREG(info.st_mode) or info.st_nlink==1,'hard-linked files are not owned cleanup data')
            rows.append(dict(path=str(path),dev=info.st_dev,inode=info.st_ino,mode=info.st_mode,size=info.st_size))
        # os.walk does not descend into a symlink directory, so inspect all dirs.
        for name in dirs:
            info=(Path(folder)/name).lstat()
            require(stat.S_ISDIR(info.st_mode) and info.st_dev==device,'unsafe child directory')
    return rows


def file_inventory(root):
    root=Path(root);return {str(Path(row['path']).relative_to(root)):file_sha(row['path'])
        for row in _tree(root) if stat.S_ISREG(row['mode'])}


def _state_clean(root):
    data=(Path(root)/'slab_state').read_bytes()
    require(len(data)==64,'invalid slab_state size')
    magic,version,epoch,clean=struct.unpack_from('<IIQI',data)
    require(magic==0x53424C53 and version==3 and clean==1 and epoch>0 and
            struct.unpack_from('<I',data,60)[0]==zlib.crc32(data[:60]),'dirty/invalid clean-v3 CRC')
    return hashlib.sha256(data).hexdigest()


class Case:
    """The lock remains held throughout caller-owned server/client execution."""
    def __init__(self, registration, dirs, output, case_id, fingerprint, *, volume_count=3):
        require(type(case_id) is str and re.fullmatch(r'[A-Za-z0-9_-]{1,64}',case_id),'invalid unique case ID')
        require(type(fingerprint) is str and re.fullmatch(r'[0-9a-f]{64}',fingerprint),'invalid route fingerprint')
        self.registration=Path(registration);self.dirs=list(map(Path,dirs));self.output=Path(output)
        require(type(volume_count) is int and volume_count in (1,3),'volume count must be exactly one or three')
        self.volume_count=volume_count
        require(len(self.dirs)==volume_count and len(set(map(str,self.dirs)))==volume_count,'ordered distinct paths must match explicit volume count')
        self.case_id=case_id;self.fingerprint=fingerprint;self.finished=False;self.lock=None
        self.instance_id=uuid.uuid4().hex;self.instances=[];self.previous_cleanup=None
    def __enter__(self):
        self.lock=locked(self.registration);self.registration=self.lock.__enter__()
        try:
            ensure_idle()
            for path in self.dirs:_plain_path(path,leaf_missing=True)
            volumes=(volume_snapshot(self.dirs) if self.volume_count==3 else
                     volume_snapshot(self.dirs,volume_count=self.volume_count))
            _plain_path(self.output.parent)
            require(not os.path.lexists(self.output),'case output already exists')
            require(all(not os.path.lexists(path) for path in self.dirs),'fixed store exists; no pre-delete or recovery')
            locations=[self.registration,self.output,*self.dirs]
            require(all(a!=b and a not in b.parents and b not in a.parents
                        for i,a in enumerate(locations) for b in locations[i+1:]),'state/output/data locations overlap')
            state_path=self.registration/'state.json'
            self.state=_read(state_path) if os.path.lexists(state_path) else dict(schema='dfkv-fixed-route-lifecycle-v1',
                registration_id=uuid.uuid4().hex,server_visible_paths=list(map(str,self.dirs)),
                route_fingerprint=self.fingerprint,volume_identities=volumes,status='registered',case_ids=[])
            if not os.path.lexists(state_path) and self.volume_count==1:self.state['volume_count']=1
            require(type(self.state.get('volume_count',3)) is int and
                    self.state.get('volume_count',3)==self.volume_count,'registered volume count changed')
            require(self.state['server_visible_paths']==list(map(str,self.dirs)) and
                    self.state['route_fingerprint']==self.fingerprint and self.state['volume_identities']==volumes,
                    'registered paths/route/volumes changed')
            require(self.state['status'] in ('registered','cleaned'),'prior case not successfully archived/audited/cleaned')
            require(self.case_id not in self.state['case_ids'],'case ID already used')
            if self.state['status']=='cleaned':
                receipt=self.registration/self.state['cleanup_receipt']
                previous=_read(receipt)
                require(file_sha(receipt)==self.state['cleanup_receipt_sha256'] and previous['passed'] is True and
                        previous['case_id']==self.state['case_id'] and previous['instance_id']==self.state['instance_id'] and
                        previous['route_fingerprint']==self.fingerprint,'cleanup chain receipt changed')
                self.previous_cleanup=dict(name=receipt.name,sha256=file_sha(receipt),case_id=previous['case_id'],
                    instance_id=previous['instance_id'],copy_file='previous-cleanup.json')
            self.output.mkdir()
            if self.previous_cleanup is not None:
                (self.output/'previous-cleanup.json').write_bytes((self.registration/self.previous_cleanup['name']).read_bytes())
            self.state.update(status='running',case_id=self.case_id,instance_id=self.instance_id,output=str(self.output),case_directory_instances=self.instances)
            self.state['case_ids'].append(self.case_id);_write(state_path,self.state)
            for path in self.dirs:
                path.mkdir();info=path.stat()
                self.instances.append(dict(path=str(path),dev=info.st_dev,inode=info.st_ino,
                    parent_dev=path.parent.stat().st_dev,parent_inode=path.parent.stat().st_ino,
                    instance_id=self.instance_id,initially_empty=not any(path.iterdir())))
                _write(state_path,self.state)
            return self
        except BaseException:
            if hasattr(self,'state') and self.state.get('status')=='running':
                self.state['status']='creation_failed';_write(self.registration/'state.json',self.state)
            self.lock.__exit__(None,None,None);self.lock=None;raise
    def finish(self,result):
        require(not self.finished,'case result already finalized')
        result=dict(result,case_id=self.case_id,instance_id=self.instance_id,server_visible_paths=list(map(str,self.dirs)),
                    case_directory_instances=self.instances,route_fingerprint=self.fingerprint,
                    registration_id=self.state['registration_id'],volume_identities=self.state['volume_identities'],
                    previous_cleanup_receipt=self.previous_cleanup)
        if self.volume_count==1:result['volume_count']=1
        _write(self.output/'case.json',result)
        self.state.update(status='retained' if result.get('passed') is True else 'failed',
                          case_json_sha256=file_sha(self.output/'case.json'))
        _write(self.registration/'state.json',self.state);self.finished=True
        return result
    def __exit__(self,kind,error,traceback):
        try:
            if not self.finished:self.finish(dict(passed=False,error=f'{kind.__name__}: {error}' if kind else 'caller did not finalize'))
        finally:
            if self.lock is not None:self.lock.__exit__(kind,error,traceback)


def cleanup(registration,gate_path):
    """Remove only exact recorded clean trees after controller-supplied gates."""
    with locked(registration) as registration:
        ensure_idle();state=_read(registration/'state.json');gate=_read(gate_path)
        require(state['status']=='retained','only a successful retained case may be cleaned')
        count=state.get('volume_count',3)
        require(type(count) is int and count in (1,3) and len(state['server_visible_paths'])==count,'registered volume count invalid')
        volumes=(volume_snapshot(state['server_visible_paths']) if count==3 else
                 volume_snapshot(state['server_visible_paths'],volume_count=count))
        require(volumes==state['volume_identities'],'guest volumes changed')
        output=_plain_path(state['output']);result=_read(output/'case.json')
        require(type(result.get('volume_count',3)) is int and result.get('volume_count',3)==count,'case volume count differs from registration')
        require(gate.get('schema')=='dfkv-fixed-route-cleanup-gate-v1' and gate.get('passed') is True,'archive/audit gate missing')
        for name in ('case_id','route_fingerprint','case_json_sha256'):
            require(gate.get(name)==state[name],'cleanup gate identity/hash mismatch '+name)
        require(file_sha(output/'case.json')==state['case_json_sha256'],'case result changed after finish')
        require(all(type(gate.get(name)) is str and re.fullmatch(r'[0-9a-f]{64}',gate[name]) for name in ('archive_sha256','audit_sha256')),'archive/audit commitments missing')
        require(gate.get('output_files_sha256')==file_inventory(output),'archive/audit output inventory differs')
        require(result.get('passed') is True and result.get('server_exit')==0 and result.get('server_reaped') is True,'server lifecycle is not closed')
        client=result.get('client_process',{})
        require(client.get('reaped') is True and client.get('exit')==0 and type(client.get('pid')) is int and
                type(client.get('starttime_ticks')) is int,'client lifecycle is not closed')
        client_proc=Path('/proc')/str(client['pid'])/'stat'
        if client_proc.exists():
            fields=client_proc.read_text().rsplit(')',1)[1].split()
            require(int(fields[19])!=client['starttime_ticks'],'owned client identity still exists, including an unreaped zombie')
        proc=Path('/proc')/str(result['server_pid'])/'stat'
        if proc.exists():
            fields=proc.read_text().rsplit(')',1)[1].split()
            require(int(fields[19])!=result['server_starttime_ticks'],'owned server identity still exists, including an unreaped zombie')
        trees=[];headers=[]
        for item in state['case_directory_instances']:
            root=_plain_path(item['path']);info=root.stat();parent=root.parent.stat()
            require((info.st_dev,info.st_ino)==(item['dev'],item['inode']) and
                    (parent.st_dev,parent.st_ino)==(item['parent_dev'],item['parent_inode']),'directory instance replaced')
            trees.append(_tree(root));headers.append(_state_clean(root))
        ensure_no_open_files(trees)
        receipt=dict(schema='dfkv-fixed-route-cleanup-receipt-v1',passed=False,case_id=state['case_id'],
            instance_id=state['instance_id'],route_fingerprint=state['route_fingerprint'],server_visible_paths=state['server_visible_paths'],
            case_directory_instances=state['case_directory_instances'],case_json_sha256=state['case_json_sha256'],
            previous_cleanup_receipt=result['previous_cleanup_receipt'],
            archive_sha256=gate['archive_sha256'],audit_sha256=gate['audit_sha256'],gate_sha256=file_sha(gate_path),removed=[])
        if count==1:receipt['volume_count']=1
        state['status']='cleaning';_write(registration/'state.json',state)
        receipt_path=registration/('cleanup-'+state['instance_id']+'.json');_write(receipt_path,receipt)
        try:
            for item,tree,header in zip(state['case_directory_instances'],trees,headers):
                require(_tree(item['path'])==tree and _state_clean(item['path'])==header,'tree changed before deletion')
                for row in sorted(tree,key=lambda r:len(Path(r['path']).parts),reverse=True):
                    path=Path(row['path']);info=path.lstat()
                    require((info.st_dev,info.st_ino,info.st_mode)==(row['dev'],row['inode'],row['mode']),'tree identity changed during deletion')
                    if stat.S_ISDIR(info.st_mode):path.rmdir()
                    else:path.unlink()
                receipt['removed'].append(item['path']);_write(receipt_path,receipt)
            receipt['passed']=True;_write(receipt_path,receipt)
            state.update(status='cleaned',cleanup_receipt=receipt_path.name,cleanup_receipt_sha256=file_sha(receipt_path))
            _write(registration/'state.json',state)
        except BaseException as error:
            receipt['error']=f'{type(error).__name__}: {error}';_write(receipt_path,receipt)
            state['status']='cleanup_failed';_write(registration/'state.json',state);raise
        return receipt


def main():
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--registration',type=Path,required=True)
    parser.add_argument('--gate',type=Path,required=True)
    args=parser.parse_args();print(json.dumps(cleanup(args.registration,args.gate)))


if __name__=='__main__':main()
