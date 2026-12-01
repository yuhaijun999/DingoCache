"""Owned external observer controls; real local C++/GDB, never cache TCP/RDMA."""
import json
import os
import platform
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'deploy/validation'))
import native_wait_capture as capture


class CaptureTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def child(self, code):
        process = subprocess.Popen([sys.executable, '-c', code], stdin=subprocess.DEVNULL,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(self.reap, process)
        return process

    @staticmethod
    def reap(process):
        if process.poll() is None:process.terminate()
        try:process.wait(timeout=3)
        except subprocess.TimeoutExpired:process.kill();process.wait(timeout=3)

    def test_identity_and_mismatch_never_signal_unowned_pid(self):
        process = self.child('import time;time.sleep(20)')
        expected = capture.identity(process.pid)
        self.assertTrue(capture.same_process(expected))
        wrong = dict(expected, starttime=str(int(expected['starttime']) + 1))
        self.assertFalse(capture.same_process(wrong))
        with self.assertRaisesRegex(RuntimeError, 'refusing signal'):
            capture.stop_owned(process, wrong)
        self.assertIsNone(process.poll())
        receipt = capture.stop_owned(process, expected, first_signal=signal.SIGTERM)
        self.assertTrue(receipt['reaped']);self.assertEqual(receipt['exit'], -signal.SIGTERM)
        with self.assertRaises(ChildProcessError):os.waitpid(process.pid, os.WNOHANG)

    def test_thread_snapshot_has_adjacent_clock_anchors_and_explicit_errors(self):
        expected = capture.identity(os.getpid());row = capture.thread_snapshot(expected)
        anchor = row['clock_anchor']
        self.assertLessEqual(anchor['monotonic_before_ns'], anchor['monotonic_after_ns'])
        self.assertTrue(row['threads']);self.assertLessEqual(len(row['threads']),64)
        self.assertEqual(set(row['threads'][0]['fields']), set(capture.FIELDS))
        missing = capture.read_field(self.root / 'absent')
        self.assertIn('error',missing);self.assertNotIn('value',missing)
        (self.root / 'large').write_bytes(b'x' * 9)
        self.assertTrue(capture.read_field(self.root / 'large',8)['truncated'])

    def test_fd_snapshot_retains_file_identity(self):
        path = self.root / 'payload'
        with path.open('w') as stream:
            row = next(item for item in capture.fd_snapshot(capture.identity(os.getpid()))['fds']
                       if item['fd'] == stream.fileno())
            self.assertEqual(row['inode'],path.stat().st_ino)
            self.assertEqual(row['device'],path.stat().st_dev)
            self.assertTrue(row['regular'])

    def test_partial_thread_attachment_is_not_ready(self):
        expected = capture.identity(os.getpid())
        import threading
        event = threading.Event();worker = threading.Thread(target=event.wait)
        worker.start()
        try:
            with mock.patch.object(capture,'tracer_pid',side_effect=lambda tid:123 if tid==os.getpid() else 0):
                state = capture.attachment_state(expected,123)
            self.assertGreaterEqual(len(state['threads']),2)
            self.assertFalse(state['complete'])
        finally:event.set();worker.join(timeout=3)

    def test_line_limit_does_not_write_partial_json(self):
        path = self.root / 'rows.jsonl';writer = capture.JsonLines(path,20)
        writer.append(dict(a=1))
        with self.assertRaisesRegex(RuntimeError, 'byte limit'):
            writer.append(dict(a='x' * 30))
        writer.close()
        self.assertEqual([json.loads(line) for line in path.read_text().splitlines()],[dict(a=1)])

    def test_limits_reject_bool_unbounded_and_nonfinite(self):
        for options in (dict(duration_sec=True),dict(duration_sec=0),dict(duration_sec=601),
                        dict(duration_sec=float('nan')),dict(max_bytes=True),dict(max_bytes=1023),
                        dict(max_bytes=17*1024**2)):
            with self.subTest(options=options),self.assertRaises(ValueError):
                capture.Capture(self.root / 'capture', **options)

    def test_before_replay_uses_real_child_ready_and_matching_release(self):
        directory = self.root / 'capture';directory.mkdir()
        capture.write_json(directory / 'capture-contract.json',dict(token='unit-token'),exclusive=True)
        module = str(Path(capture.__file__).parent)
        process = self.child('import sys;sys.path.insert(0,'+repr(module)+');'
                             'from native_wait_capture import before_replay;before_replay('+repr(str(directory))+')')
        deadline = time.monotonic() + 3
        while not (directory / 'client-ready.json').exists():
            self.assertIsNone(process.poll());self.assertLess(time.monotonic(),deadline);time.sleep(.01)
        ready = capture.read_json(directory / 'client-ready.json')
        self.assertFalse(ready['business_calls_started']);self.assertEqual(ready['identity'],capture.identity(process.pid))
        self.assertIsNone(process.poll())
        capture.write_json(directory / 'client-release.json',dict(identity=ready['identity'],token='unit-token'),exclusive=True)
        self.assertEqual(process.wait(timeout=3),0)

    def test_before_replay_timeout_and_mismatched_release(self):
        directory = self.root / 'capture';directory.mkdir()
        capture.write_json(directory / 'capture-contract.json',dict(token='unit-token'),exclusive=True)
        with mock.patch.object(capture.time,'monotonic',side_effect=(0,31)):
            with self.assertRaises(TimeoutError):capture.before_replay(directory)
        (directory / 'client-ready.json').unlink()
        capture.write_json(directory / 'client-release.json',dict(identity={}),exclusive=True)
        with self.assertRaisesRegex(RuntimeError,'identity mismatch'):capture.before_replay(directory)

    def test_check_rejects_stale_missing_and_failed_progress(self):
        directory = self.root / 'capture';directory.mkdir()
        capture.write_json(directory / 'capture-contract.json',dict(token='unit-token'),exclusive=True);probe = capture.Capture(directory)
        probe.started = time.monotonic()
        with self.assertRaises(ValueError):probe.check()
        for row in (dict(passed=False,monotonic_ns=time.monotonic_ns()),
                    dict(passed=True,monotonic_ns=time.monotonic_ns()-6_000_000_000)):
            capture.write_json(directory / 'server-health.json',row)
            with self.assertRaisesRegex(RuntimeError,'stale or failed'):probe.check()

    def test_atomic_health_temp_disappearing_does_not_break_bounds_scan(self):
        directory = self.root/'capture';directory.mkdir()
        temporary = directory/'server-health.json.tmp';temporary.write_text('{}')
        probe = capture.Capture(directory)
        original = Path.lstat
        def vanish(path):
            if path == temporary and path.exists():path.unlink()
            return original(path)
        with mock.patch.object(Path,'lstat',vanish):probe._check_limits()

    def test_json_symlink_and_oversize_are_rejected(self):
        path = self.root / 'row';path.write_text('{}');link = self.root / 'link';link.symlink_to(path)
        with self.assertRaises(ValueError):capture.read_json(link)
        path.write_text(' ' * 65537)
        with self.assertRaises(ValueError):capture.read_json(path)

    def test_collector_identity_failure_retains_failure_receipt(self):
        directory = self.root / 'capture';directory.mkdir()
        capture.write_json(directory / 'capture-contract.json',dict(token='unit-token'),exclusive=True)
        expected = dict(capture.identity(os.getpid()), starttime='wrong')
        self.assertEqual(capture.collect(directory,expected,1,1024),1)
        receipt = capture.read_json(directory / 'server-collector-receipt.json')
        self.assertFalse(receipt['passed']);self.assertIn('identity changed',receipt['error'])

    def cpp_fixture(self):
        source = self.root / 'rdma_transport.cc'
        source.write_text('''#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>
#include <stdexcept>
bool ReapPosted(int& ep, size_t posted, size_t slot_count,
                std::vector<uint32_t>* rbytes, int timeout_ms,
                bool* timed_out, int* worst_status, bool* had_completions,
                void* completion_fault) {
  if (timed_out) *timed_out = false;
  if (worst_status) *worst_status = 0;
  if (had_completions) *had_completions = false;
  rbytes->assign(slot_count, 0);
  if (ep == 2) throw std::runtime_error("intentional unwind");
  if (ep == 3) std::this_thread::sleep_for(std::chrono::milliseconds(500));
  if (ep == 4) { int nested = 0;ReapPosted(nested,posted,slot_count,rbytes,timeout_ms,timed_out,worst_status,had_completions,nullptr); }
  if (ep == 5) rbytes->resize(257);
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  if (timed_out) *timed_out = ep == 1;
  if (had_completions) *had_completions = true;
  (*rbytes)[0] = 64;
  return ep != 1;
}
extern "C" int run_special(int number) {
  std::vector<uint32_t> bytes;bool timeout = false;int status = 0;bool had = false;
  try { ReapPosted(number,4,4,&bytes,5000,&timeout,&status,&had,nullptr); } catch (const std::exception&) {}
  return 0;
}
extern "C" int run_windows() {
  auto work = [](int number) {
    for (int index = 0; index < 3; ++index) {
      std::vector<uint32_t> bytes;bool timeout = false;int status = 0;bool had = false;
      ReapPosted(number, 4, 4, &bytes, 5000, &timeout, &status, &had, nullptr);
    }
  };
  std::thread first(work, 0);std::thread second(work, 1);first.join();second.join();return 0;
}
''')
        library = self.root / 'libdfkv.so'
        subprocess.run(['c++','-std=c++17','-g','-O0','-shared','-fPIC','-pthread',str(source),'-o',str(library)],
                       check=True,capture_output=True,timeout=20)
        return source,library

    def real_probe(self, *, special=None, strip_debug=False, kill_tracer=False,
                   kill_strace_terminal=False, fsize_strace_terminal=False):
        if sys.platform != 'linux' or platform.machine().lower() not in ('x86_64','amd64'):
            self.skipTest('completion register probe supports Linux x86-64 SysV only')
        if not (shutil.which('gdb') and shutil.which('strace') and shutil.which('c++')):
            self.skipTest('local gdb/strace/C++ compiler required; not a hardware substitute')
        source,library = self.cpp_fixture()
        if strip_debug:
            subprocess.run(['strip','--strip-debug',str(library)],check=True,capture_output=True,timeout=5)
        server_ready = self.root/'server-fixture-ready';trigger = self.root/'trigger-writes'
        server_code = ('import os,time,threading\nfrom pathlib import Path\n'
                       'for _ in range(2):threading.Thread(target=time.sleep,args=(30,),daemon=True).start()\n'
                       'fd=os.open('+repr(str(self.root/'payload'))+',os.O_CREAT|os.O_RDWR,0o600)\n'
                       'Path('+repr(str(server_ready))+').write_text("ready")\n'
                       'while not Path('+repr(str(trigger))+').exists():time.sleep(.01)\n'
                       'for _ in range(1000):os.pwrite(fd,b"x",0)\n'
                       'time.sleep(30)\n')
        server = self.child(server_code)
        deadline = time.monotonic()+3
        while not server_ready.exists():
            self.assertLess(time.monotonic(),deadline);time.sleep(.01)
        directory = self.root / 'capture';probe = capture.Capture(directory,source,duration_sec=30)
        client = None;setup_error = None;check_error = None
        try:
            probe.start_server(server)
            self.assertGreaterEqual(len(capture.read_json(directory/'server-ready.json')['initial_threads']),3)
            module = str(Path(capture.__file__).parent)
            invoke = 'lib.run_windows()' if special is None else 'lib.run_special('+str(special)+')'
            client = self.child('import sys,ctypes;sys.path.insert(0,'+repr(module)+');'
                                'from native_wait_capture import before_replay;'
                                'lib=ctypes.CDLL('+repr(str(library))+');before_replay('+repr(str(directory))+');'
                                'assert '+invoke+'==0')
            try:probe.start_client(client)
            except RuntimeError as error:
                if not strip_debug:raise
                setup_error = str(error)
            if setup_error is None:
                if kill_tracer:
                    deadline = time.monotonic()+3
                    while not (directory/'client-windows.jsonl').exists() or not (directory/'client-windows.jsonl').read_text():
                        self.assertLess(time.monotonic(),deadline);time.sleep(.01)
                    tracer = next(child for child,owner,name in probe.children if name=='gdb.log')
                    tracer.kill();tracer.wait(timeout=3)
                    with self.assertRaises(RuntimeError) as observed:probe.check()
                    check_error = str(observed.exception)
                client_exit = client.wait(timeout=15)
                if not kill_tracer:self.assertEqual(client_exit,0)
                if kill_strace_terminal or fsize_strace_terminal:
                    tracer = next(child for child,owner,name in probe.children if name=='strace.stderr')
                    if fsize_strace_terminal:
                        import resource
                        resource.prlimit(tracer.pid,resource.RLIMIT_FSIZE,(1024,1024))
                        trigger.write_text('write')
                    else:
                        old = capture.read_json(directory/'server-health.json')['monotonic_ns']
                        deadline = time.monotonic()+3
                        while capture.read_json(directory/'server-health.json')['monotonic_ns']==old:
                            self.assertLess(time.monotonic(),deadline);time.sleep(.001)
                        tracer.kill()
                    tracer.wait(timeout=3)
        finally:
            receipt = probe.close()
            if client is not None and client.poll() is None:
                if setup_error is not None:client.wait(timeout=3)
                else:self.reap(client)
            pointer = Path('.omx/evidence/native-timeout-capture-current-path.txt')
            if pointer.exists():
                evidence = Path(pointer.read_text().strip())/'tests/native-capture-fixtures'/self._testMethodName/str(time.time_ns())
                evidence.mkdir(parents=True)
                shutil.copytree(directory,evidence/'capture')
                shutil.copyfile(source,evidence/'rdma_transport.cc')
                shutil.copyfile(library,evidence/'libdfkv.so')
                import hashlib
                (evidence/'fixture.json').write_text(json.dumps(dict(library_sha256=hashlib.sha256(library.read_bytes()).hexdigest(),
                    special=special,strip_debug=strip_debug,kill_tracer=kill_tracer,
                    kill_strace_terminal=kill_strace_terminal,fsize_strace_terminal=fsize_strace_terminal,setup_error=setup_error,check_error=check_error,client_exit=None if client is None else client.poll())))
        self.assertEqual(capture.tracer_pid(server.pid),0)
        self.assertIsNone(server.poll())
        rows = [] if not (directory/'client-windows.jsonl').exists() else [json.loads(line) for line in (directory/'client-windows.jsonl').read_text().splitlines()]
        return receipt,rows,setup_error,check_error

    def test_real_multithread_cpp_windows_and_observer_detach(self):
        receipt,rows,_,_ = self.real_probe()
        self.assertTrue(receipt['passed'],receipt)
        entries = {row['sequence']:row for row in rows if row['kind']=='window_entry'}
        exits = {row['sequence']:row for row in rows if row['kind']=='window_exit'}
        self.assertEqual(len(entries),6);self.assertEqual(set(entries),set(exits))
        self.assertGreaterEqual(len({row['thread'] for row in entries.values()}),2)
        self.assertEqual({row['timeout_ms'] for row in entries.values()},{5000})
        self.assertEqual(sum(row['timed_out'] for row in exits.values()),3)
        for sequence,row in exits.items():
            self.assertEqual(row['reply_bytes'],[64,0,0,0]);self.assertNotIn('reply_read_error',row)
            self.assertGreaterEqual(row['monotonic_ns'],entries[sequence]['monotonic_ns'])
            self.assertEqual(row['return_pc'],entries[sequence]['caller_pc'])
            self.assertGreater(entries[sequence]['caller_line'],0)
            self.assertEqual(Path(entries[sequence]['caller_file']).name,'rdma_transport.cc')
        for row in receipt['processes']:
            self.assertTrue(row['reaped'])
            with self.assertRaises(ChildProcessError):os.waitpid(row['identity']['pid'],os.WNOHANG)

    def test_real_cpp_unwind_stays_unmatched_and_failed(self):
        receipt,rows,_,_ = self.real_probe(special=2)
        self.assertFalse(receipt['passed'])
        self.assertEqual([row['kind'] for row in rows],['window_entry'])
        self.assertTrue(any('unmatched' in error for error in receipt['client-tracer-receipt.json']['errors']))

    def test_real_cpp_recursive_entry_does_not_reuse_stale_return(self):
        receipt,rows,_,_ = self.real_probe(special=4)
        self.assertFalse(receipt['passed'])
        self.assertEqual([row['kind'] for row in rows],['window_entry'])
        self.assertTrue(any('unmatched prior' in error for error in receipt['client-tracer-receipt.json']['errors']))

    def test_real_missing_debug_symbols_prevent_release(self):
        receipt,rows,setup_error,_ = self.real_probe(strip_debug=True)
        self.assertFalse(receipt['passed']);self.assertTrue(setup_error);self.assertEqual(rows,[])
        self.assertFalse((self.root/'capture/client-release.json').exists())

    def test_real_owned_tracer_termination_is_incomplete_not_pass(self):
        receipt,rows,_,check_error = self.real_probe(special=3,kill_tracer=True)
        self.assertFalse(receipt['passed']);self.assertTrue(check_error)
        self.assertEqual([row['kind'] for row in rows],['window_entry'])
        self.assertIn('client-tracer-receipt.json',receipt['missing_receipts'])

    @unittest.skipUnless(shutil.which('strace'),'local strace required')
    def test_killed_collector_cannot_orphan_parent_owned_strace(self):
        server = self.child('import time;time.sleep(30)')
        directory = self.root/'capture'
        probe = capture.Capture(directory,source_file=capture.__file__,duration_sec=30)
        try:
            probe.start_server(server)
            collector = next(child for child,owner,name in probe.children if name=='collector.log')
            collector.kill();collector.wait(timeout=3)
            with self.assertRaises(RuntimeError):probe.check()
        finally:receipt = probe.close()
        self.assertFalse(receipt['passed'])
        self.assertIn('server-collector-receipt.json',receipt['missing_receipts'])
        self.assertEqual(capture.tracer_pid(server.pid),0);self.assertIsNone(server.poll())
        self.assertEqual({row['name'] for row in receipt['processes']},{'collector.log','strace.stderr'})
        for row in receipt['processes']:
            self.assertTrue(row['reaped'])
            with self.assertRaises(ChildProcessError):os.waitpid(row['identity']['pid'],os.WNOHANG)

    def test_slow_cooperative_collector_closes_without_interrupting_finally(self):
        directory = self.root/'capture';directory.mkdir()
        probe = capture.Capture(directory,source_file=capture.__file__)
        code = ('import signal,time,json\nfrom pathlib import Path\n'
                'signal.signal(signal.SIGINT,lambda *_:exit(9))\n'
                'd=Path('+repr(str(directory))+')\n'
                'while not (d / "stop").exists():time.sleep(.01)\n'
                'time.sleep(.25)\n(d/"server-collector-receipt.json").write_text(json.dumps({"passed":True}))\n')
        child,owner = probe._spawn([sys.executable,'-c',code],'collector.log')
        receipt = probe.close()
        row = next(item for item in receipt['processes'] if item['name']=='collector.log')
        self.assertEqual(row['exit'],0);self.assertTrue(row['reaped'])
        self.assertTrue(receipt['server-collector-receipt.json']['passed'])

    def test_real_terminal_strace_exit_cannot_become_success(self):
        receipt,rows,_,_ = self.real_probe(kill_strace_terminal=True)
        self.assertFalse(receipt['passed'])
        tracer = next(row for row in receipt['processes'] if row['name']=='strace.stderr')
        self.assertEqual(tracer['exit'],-signal.SIGKILL)

    def test_real_terminal_strace_fsize_cannot_become_success(self):
        receipt,rows,_,_ = self.real_probe(fsize_strace_terminal=True)
        self.assertFalse(receipt['passed'])
        tracer = next(row for row in receipt['processes'] if row['name']=='strace.stderr')
        self.assertEqual(tracer['exit'],-signal.SIGXFSZ)

    def test_real_unsupported_reply_vector_is_failed_observation(self):
        receipt,rows,_,_ = self.real_probe(special=5)
        self.assertFalse(receipt['passed'])
        exits = [row for row in rows if row['kind']=='window_exit']
        self.assertEqual(len(exits),1);self.assertIn('reply_read_error',exits[0])


if __name__ == '__main__':unittest.main()
