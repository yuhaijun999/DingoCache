"""Fixed route instances and fail-closed cleanup; temporary files only."""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import time
import sys
import tempfile
import unittest
from unittest import mock
import zlib


sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'deploy/validation'))
import fixed_route_lifecycle as lifecycle

REAL_VOLUME_SNAPSHOT=lifecycle.volume_snapshot
REAL_IDLE=lifecycle.ensure_idle
REAL_FD_CHECK=lifecycle.ensure_no_open_files


def clean_state():
    data=bytearray(64);struct.pack_into('<IIQI',data,0,0x53424C53,3,1,1)
    struct.pack_into('<I',data,60,zlib.crc32(data[:60]));return data


class LifecycleTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.make_paths()
        self.idle=mock.patch.object(lifecycle,'ensure_idle');self.idle.start();self.addCleanup(self.idle.stop)
        for name,value in [('volume_snapshot',[dict(marker='test-volume-'+str(i)) for i in range(3)]),('ensure_no_open_files',None)]:
            patch=mock.patch.object(lifecycle,name,return_value=value);patch.start();self.addCleanup(patch.stop)
    def make_paths(self):
        self.root=Path(self.temp.name)/('trial-'+str(len(list(Path(self.temp.name).iterdir()))));self.root.mkdir();self.dirs=[]
        for index in range(3):
            p=self.root/str(index);p.mkdir();self.dirs.append(p/'fixed-store')
        self.registration=self.root/'registration';self.output=self.root/'case-a';self.fingerprint='a'*64
    def case(self,case_id='a',output=None):
        return lifecycle.Case(self.registration,self.dirs,output or self.output,case_id,self.fingerprint)
    def complete(self):
        with self.case() as case:
            for p in self.dirs:(p/'slab_state').write_bytes(clean_state())
            case.finish(dict(passed=True,server_pid=999999,server_starttime_ticks=1,server_exit=0,server_reaped=True,
                client_process=dict(pid=999998,starttime_ticks=1,exit=0,reaped=True)))
        result=json.loads((self.output/'case.json').read_text())
        gate=dict(schema='dfkv-fixed-route-cleanup-gate-v1',passed=True,case_id='a',route_fingerprint=self.fingerprint,
            case_json_sha256=lifecycle.file_sha(self.output/'case.json'),archive_sha256='b'*64,audit_sha256='c'*64,
            output_files_sha256=lifecycle.file_inventory(self.output))
        path=self.root/'gate.json';path.write_text(json.dumps(gate));return result,path
    def test_existing_directory_rejected_without_deletion(self):
        self.dirs[1].mkdir();(self.dirs[1]/'keep').write_text('keep')
        with self.assertRaises(ValueError):
            with self.case():self.fail('entered')
        self.assertTrue((self.dirs[1]/'keep').exists())
    def test_case_output_and_fixed_paths_have_separate_identity(self):
        result,gate=self.complete()
        self.assertEqual(result['server_visible_paths'],list(map(str,self.dirs)))
        self.assertEqual(len(result['case_directory_instances']),3)
        self.assertTrue(all(i['initially_empty'] for i in result['case_directory_instances']))
        with self.assertRaises(ValueError):
            with self.case('b',self.root/'case-b'):self.fail('uncleaned')
        receipt=lifecycle.cleanup(self.registration,gate)
        self.assertTrue(receipt['passed']);self.assertFalse(any(p.exists() for p in self.dirs))
        self.assertTrue((self.output/'case.json').is_file())
        with self.case('b',self.root/'case-b') as second:
            self.assertNotEqual(second.instance_id,result['instance_id'])
            second.finish(dict(passed=False,error='test retention'))
    def test_dirty_crc_inode_swap_and_wrong_gate_fail_without_cleanup(self):
        for defect in ('dirty','crc','inode','gate'):
            with self.subTest(defect=defect):
                self.make_paths();result,gate=self.complete()
                if defect in ('dirty','crc'):
                    data=bytearray((self.dirs[0]/'slab_state').read_bytes());data[16]=0
                    if defect=='dirty':struct.pack_into('<I',data,60,zlib.crc32(data[:60]))
                    (self.dirs[0]/'slab_state').write_bytes(data)
                elif defect=='inode':
                    self.dirs[0].rename(self.dirs[0].with_name('old'));self.dirs[0].mkdir()
                    (self.dirs[0]/'slab_state').write_bytes(clean_state())
                else:
                    g=json.loads(gate.read_text());g['archive_sha256']='bad';gate.write_text(json.dumps(g))
                with self.assertRaises(ValueError):lifecycle.cleanup(self.registration,gate)
                self.assertTrue(all(p.exists() for p in self.dirs))
    def test_symlink_tree_or_unarchived_file_rejected(self):
        result,gate=self.complete();(self.dirs[0]/'alias').symlink_to(self.root/'gate.json')
        with self.assertRaises(ValueError):lifecycle.cleanup(self.registration,gate)
        (self.dirs[0]/'alias').unlink();(self.output/'unarchived').write_text('new')
        with self.assertRaises(ValueError):lifecycle.cleanup(self.registration,gate)
        self.assertTrue(all(p.exists() for p in self.dirs))
    def test_lock_is_exclusive_and_failure_retains_paths(self):
        with self.case() as first:
            with self.assertRaises(ValueError):
                with self.case('b',self.root/'case-b'):self.fail('parallel')
            first.finish(dict(passed=False,error='simulated native failure'))
        with self.assertRaises(ValueError):
            with self.case('b',self.root/'case-b'):self.fail('failed prior')
    def test_live_port_or_process_refuses_before_creating(self):
        with mock.patch.object(lifecycle,'ensure_idle',side_effect=ValueError('busy')):
            with self.assertRaises(ValueError):
                with self.case():self.fail('busy')
        self.assertFalse(any(p.exists() for p in self.dirs))

    def test_partial_mkdir_or_cleanup_failure_cannot_advance(self):
        original_mkdir=Path.mkdir
        def mkdir(path,*args,**kwargs):
            if path==self.dirs[1]:raise OSError('injected mkdir failure')
            return original_mkdir(path,*args,**kwargs)
        with mock.patch.object(Path,'mkdir',mkdir),self.assertRaises(OSError):
            with self.case():self.fail('partial create')
        self.assertTrue(self.dirs[0].exists())
        self.assertEqual(json.loads((self.registration/'state.json').read_text())['status'],'creation_failed')
        self.make_paths();result,gate=self.complete();original_unlink=Path.unlink
        def unlink(path,*args,**kwargs):
            if path==self.dirs[1]/'slab_state':raise OSError('injected unlink failure')
            return original_unlink(path,*args,**kwargs)
        with mock.patch.object(Path,'unlink',unlink),self.assertRaises(OSError):lifecycle.cleanup(self.registration,gate)
        self.assertEqual(json.loads((self.registration/'state.json').read_text())['status'],'cleanup_failed')
        self.assertTrue(self.dirs[1].exists())
        with self.assertRaises(ValueError):
            with self.case('b',self.root/'case-b'):self.fail('partial cleanup cannot advance')

    def test_new_creation_instance_allows_numerically_reused_inodes(self):
        old,gate=self.complete();lifecycle.cleanup(self.registration,gate)
        original_stat=Path.stat;old_inodes={Path(i['path']):i['inode'] for i in old['case_directory_instances']}
        def same_inode(path,*args,**kwargs):
            info=original_stat(path,*args,**kwargs)
            if path in old_inodes:
                values=list(info);values[1]=old_inodes[path];return os.stat_result(values)
            return info
        with mock.patch.object(Path,'stat',same_inode):
            with self.case('b',self.root/'case-b') as fresh:
                self.assertNotEqual(fresh.instance_id,old['instance_id'])
                self.assertEqual([i['inode'] for i in fresh.instances],[i['inode'] for i in old['case_directory_instances']])
                fresh.finish(dict(passed=False,error='test ends with retained new instance'))

    def test_changed_cleanup_receipt_or_volume_cannot_advance(self):
        result,gate=self.complete();lifecycle.cleanup(self.registration,gate)
        with mock.patch.object(lifecycle,'volume_snapshot',return_value=[dict(marker='changed')]),self.assertRaises(ValueError):
            with self.case('b',self.root/'case-b'):self.fail('volume changed')
        state=json.loads((self.registration/'state.json').read_text());(self.registration/state['cleanup_receipt']).write_text('{}')
        with self.assertRaises(ValueError):
            with self.case('b',self.root/'case-b'):self.fail('receipt changed')
        self.assertFalse(any(p.exists() for p in self.dirs))

    def test_real_open_fd_and_unreadable_proc_are_not_ignored(self):
        self.dirs[0].mkdir();path=self.dirs[0]/'file';path.write_text('data');tree=lifecycle._tree(self.dirs[0])
        original_iter=Path.iterdir;pid=Path('/proc')/str(os.getpid())
        def current_only(directory):
            if directory==Path('/proc'):return iter([pid])
            return original_iter(directory)
        with path.open('rb'),mock.patch.object(Path,'iterdir',current_only),self.assertRaises(ValueError):REAL_FD_CHECK([tree])
        def unreadable(directory):
            if directory==Path('/proc'):return iter([pid])
            if directory==pid/'fd':raise PermissionError('unreadable process FDs')
            return original_iter(directory)
        with mock.patch.object(Path,'iterdir',unreadable),self.assertRaises(PermissionError):REAL_FD_CHECK([tree])
        with mock.patch.object(Path,'is_file',return_value=True),mock.patch.object(lifecycle.quick_eviction,'check_ports'),mock.patch.object(Path,'iterdir',return_value=iter([pid])),mock.patch.object(Path,'read_bytes',side_effect=PermissionError('unreadable process')),self.assertRaises(PermissionError):REAL_IDLE()

    def test_unclosed_client_prevents_cleaning(self):
        result,gate=self.complete();case_path=self.output/'case.json';result['client_process']['reaped']=False
        case_path.write_text(json.dumps(result));state=json.loads((self.registration/'state.json').read_text())
        state['case_json_sha256']=lifecycle.file_sha(case_path);(self.registration/'state.json').write_text(json.dumps(state))
        g=json.loads(gate.read_text());g['case_json_sha256']=state['case_json_sha256'];g['output_files_sha256']=lifecycle.file_inventory(self.output);gate.write_text(json.dumps(g))
        with self.assertRaises(ValueError):lifecycle.cleanup(self.registration,gate)
        self.assertTrue(all(p.exists() for p in self.dirs))

    def test_real_unreaped_zombie_refuses_cleanup_until_wait(self):
        for role in ('server','client'):
            with self.subTest(role=role):
                self.make_paths();result,gate=self.complete()
                child=subprocess.Popen([sys.executable,'-c','pass'],stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                try:
                    proc=Path('/proc')/str(child.pid)/'stat';deadline=time.monotonic()+3
                    while True:
                        fields=proc.read_text().rsplit(')',1)[1].split()
                        if fields[0]=='Z':break
                        if time.monotonic()>=deadline:self.fail('child did not exit into unreaped Z state')
                        time.sleep(.01)
                    # Do not call poll(): Popen.poll would itself reap the child
                    # and make this regression exercise a different condition.
                    self.assertIsNone(child.returncode)
                    if role=='server':result.update(server_pid=child.pid,server_starttime_ticks=int(fields[19]))
                    else:result['client_process'].update(pid=child.pid,starttime_ticks=int(fields[19]))
                    case_path=self.output/'case.json';case_path.write_text(json.dumps(result))
                    state=json.loads((self.registration/'state.json').read_text())
                    state['case_json_sha256']=lifecycle.file_sha(case_path)
                    (self.registration/'state.json').write_text(json.dumps(state))
                    g=json.loads(gate.read_text());g['case_json_sha256']=state['case_json_sha256']
                    g['output_files_sha256']=lifecycle.file_inventory(self.output);gate.write_text(json.dumps(g))
                    with self.assertRaises(ValueError):lifecycle.cleanup(self.registration,gate)
                    self.assertTrue(all(path.exists() for path in self.dirs))
                    self.assertEqual(child.wait(timeout=3),0)
                    self.assertTrue(lifecycle.cleanup(self.registration,gate)['passed'])
                finally:child.wait(timeout=3)

class SingleVolumeLifecycleTest(unittest.TestCase):
    # Share fixture helpers without rerunning inherited historical test methods.
    setUp=LifecycleTest.setUp
    make_paths=LifecycleTest.make_paths
    case=LifecycleTest.case
    complete=LifecycleTest.complete
    def test_explicit_single_volume_registration_cleanup_and_chain(self):
        self.dirs=self.dirs[:1]
        with mock.patch.object(lifecycle,'volume_snapshot',return_value=[dict(marker='single')]):
            with lifecycle.Case(self.registration,self.dirs,self.output,'a',self.fingerprint,volume_count=1) as case:
                (self.dirs[0]/'slab_state').write_bytes(clean_state())
                result=case.finish(dict(passed=True,server_pid=999999,server_starttime_ticks=1,server_exit=0,server_reaped=True,
                    client_process=dict(pid=999998,starttime_ticks=1,exit=0,reaped=True)))
            self.assertEqual(result['volume_count'],1)
            state=json.loads((self.registration/'state.json').read_text());self.assertEqual(state['volume_count'],1)
            gate=dict(schema='dfkv-fixed-route-cleanup-gate-v1',passed=True,case_id='a',route_fingerprint=self.fingerprint,
                case_json_sha256=lifecycle.file_sha(self.output/'case.json'),archive_sha256='b'*64,audit_sha256='c'*64,
                output_files_sha256=lifecycle.file_inventory(self.output))
            path=self.root/'single-gate.json';path.write_text(json.dumps(gate))
            original=json.loads((self.registration/'state.json').read_text())
            for altered in (dict(original,volume_count=3),dict(original,volume_count=True),
                            {k:v for k,v in original.items() if k!='volume_count'}):
                (self.registration/'state.json').write_text(json.dumps(altered))
                with self.assertRaisesRegex(ValueError,'registered volume count invalid'):lifecycle.cleanup(self.registration,path)
                self.assertTrue(self.dirs[0].exists())
            (self.registration/'state.json').write_text(json.dumps(original))
            receipt=lifecycle.cleanup(self.registration,path);self.assertEqual(receipt['volume_count'],1)
            self.assertFalse(self.dirs[0].exists())
            with lifecycle.Case(self.registration,self.dirs,self.root/'next','b',self.fingerprint,volume_count=1) as second:
                self.assertIsNotNone(second.previous_cleanup);second.finish(dict(passed=False))

    def test_invalid_volume_count_and_persisted_count_tampering_fail_closed(self):
        for count in (0,2,4,True,'1'):
            with self.assertRaises(ValueError):lifecycle.Case(self.registration,self.dirs,self.output,'a',self.fingerprint,volume_count=count)
        for count in (1,3):
            with self.assertRaises(ValueError):REAL_VOLUME_SNAPSHOT([],volume_count=count)
        self.dirs=self.dirs[:1]
        with mock.patch.object(lifecycle,'volume_snapshot',return_value=[dict(marker='single')]):
            with lifecycle.Case(self.registration,self.dirs,self.output,'a',self.fingerprint,volume_count=1) as case:case.finish(dict(passed=False))
            state=json.loads((self.registration/'state.json').read_text())
            held=self.dirs[0].with_name('held-store');self.dirs[0].rename(held)
            for changed in (True,3,None):
                value=dict(state,volume_count=changed);(self.registration/'state.json').write_text(json.dumps(value))
                with self.assertRaisesRegex(ValueError,'registered volume count changed'):
                    with lifecycle.Case(self.registration,self.dirs,self.root/'other','b',self.fingerprint,volume_count=1):self.fail('entered tampered scope')
                self.assertTrue(held.exists());self.assertFalse(self.dirs[0].exists())
            held.rename(self.dirs[0])

    def test_historical_default_three_state_does_not_gain_single_scope(self):
        result,gate=self.complete()
        self.assertNotIn('volume_count',result)
        self.assertNotIn('volume_count',json.loads((self.registration/'state.json').read_text()))
        with self.assertRaises(ValueError):lifecycle.Case(self.registration,self.dirs,self.root/'other','b',self.fingerprint,volume_count=1)


if __name__=='__main__':unittest.main()
