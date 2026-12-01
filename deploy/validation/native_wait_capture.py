#!/usr/bin/env python3
"""Bounded opt-in external syscall/thread observation; never a workload oracle."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import secrets
import signal
import stat
import subprocess
import sys
import time

MAX_DURATION = 600
MAX_BYTES = 16 * 1024**2
FIELDS = ('comm', 'wchan', 'syscall', 'stack', 'schedstat')


def identity(pid):
    if type(pid) is not int or pid <= 0:
        raise ValueError('positive process PID required')
    root = Path('/proc') / str(pid)
    tail = (root / 'stat').read_text().rsplit(')', 1)[1].split()
    return dict(pid=pid, starttime=tail[19], uid=root.stat().st_uid)


def same_process(expected):
    try:
        return identity(expected['pid']) == expected
    except (OSError, ValueError, IndexError):
        return False


def tracer_pid(pid):
    for line in (Path('/proc') / str(pid) / 'status').read_text().splitlines():
        if line.startswith('TracerPid:'):
            return int(line.split()[1])
    raise ValueError('TracerPid missing')


def attachment_state(expected, tracer):
    """All current task identities, not merely the main thread attachment."""
    if not same_process(expected):raise RuntimeError('server identity changed during attach')
    paths = sorted((Path('/proc') / str(expected['pid']) / 'task').iterdir(), key=lambda path:int(path.name))
    if len(paths) > 64:raise RuntimeError('attach thread count exceeds64 bound')
    rows = []
    for path in paths:
        tid = int(path.name)
        row = identity(tid)
        row['tracer_pid'] = tracer_pid(tid)
        rows.append(row)
    if not same_process(expected):raise RuntimeError('server identity changed after attach scan')
    return dict(threads=rows, complete=bool(rows) and all(row['tracer_pid']==tracer for row in rows))


def write_json(path, value, *, exclusive=False):
    path = Path(path)
    data = json.dumps(value) + '\n'
    if len(data.encode()) > 65536:raise ValueError('metadata JSON exceeds64KiB bound')
    if exclusive:
        with path.open('x') as stream:
            stream.write(data)
    else:
        temporary = path.with_name(path.name + '.tmp')
        with temporary.open('w') as stream:
            stream.write(data)
        temporary.replace(path)


def read_json(path):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
        raise ValueError('bounded ordinary JSON required: ' + str(path))
    return json.loads(path.read_text())


def read_field(path, limit=4096):
    try:
        with Path(path).open('rb') as stream:
            data = stream.read(limit + 1)
        if len(data) > limit:
            return dict(error='field exceeds bound', truncated=True)
        return dict(value=data.decode('utf-8', errors='replace'))
    except OSError as error:
        return dict(error=type(error).__name__ + ': ' + str(error)[:200], errno=error.errno)


def thread_snapshot(expected):
    began = time.monotonic_ns()
    if not same_process(expected):
        raise RuntimeError('target identity changed or target exited')
    root = Path('/proc') / str(expected['pid'])
    tids = sorted((root / 'task').iterdir(), key=lambda path:int(path.name))
    if len(tids) > 64:
        raise RuntimeError('thread count exceeds64 bound')
    rows = []
    for path in tids:
        rows.append(dict(tid=int(path.name), fields={name:read_field(path / name) for name in FIELDS}))
    # These adjacent anchor reads describe their own uncertainty. They are not
    # a permission to subtract HOST and guest clocks or assume no wall jumps.
    anchor_before = time.monotonic_ns()
    realtime = time.time_ns()
    anchor_after = time.monotonic_ns()
    return dict(identity=expected, started_monotonic_ns=began,
                finished_monotonic_ns=time.monotonic_ns(), threads=rows,
                clock_anchor=dict(monotonic_before_ns=anchor_before,
                                  realtime_ns=realtime, monotonic_after_ns=anchor_after))


def fd_snapshot(expected):
    if not same_process(expected):
        raise RuntimeError('fd target identity changed')
    rows = []
    paths = list((Path('/proc') / str(expected['pid']) / 'fd').iterdir())
    if len(paths) > 256:
        raise RuntimeError('fd count exceeds256 bound')
    for path in sorted(paths, key=lambda path:int(path.name)):
        try:
            value = path.stat()
            rows.append(dict(fd=int(path.name), target=os.readlink(path)[:1024],
                             device=value.st_dev, inode=value.st_ino,
                             regular=stat.S_ISREG(value.st_mode)))
        except OSError as error:
            rows.append(dict(fd=int(path.name), error=str(error)[:200], errno=error.errno))
    return dict(identity=expected, monotonic_ns=time.monotonic_ns(), fds=rows)


class JsonLines:
    def __init__(self, path, maximum):
        self.stream = Path(path).open('x')
        self.maximum = maximum
        self.bytes = 0
        self.rows = 0

    def append(self, value):
        line = json.dumps(value, separators=(',', ':')) + '\n'
        size = len(line.encode())
        if self.bytes + size > self.maximum:
            raise RuntimeError('observation byte limit reached; incomplete capture')
        self.stream.write(line);self.stream.flush()
        self.bytes += size;self.rows += 1

    def close(self):
        self.stream.close()


def stop_owned(child, expected, *, first_signal=signal.SIGINT):
    if child.poll() is None:
        if not same_process(expected):
            raise RuntimeError('observer identity changed; refusing signal')
        child.send_signal(first_signal)
        try:
            child.wait(timeout=3)
        except subprocess.TimeoutExpired:
            if not same_process(expected):
                raise RuntimeError('observer identity lost before terminate')
            child.terminate()
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                if not same_process(expected):
                    raise RuntimeError('observer identity lost before kill')
                child.kill();child.wait(timeout=3)
    else:
        child.wait(timeout=1)
    return dict(identity=expected, exit=child.returncode, reaped=True)


def file_limit(maximum):
    # This applies only to a newly spawned observer, never to the business PID.
    resource.setrlimit(resource.RLIMIT_FSIZE, (maximum, maximum))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def collect(directory, expected, duration, maximum, strace_owner=None):
    # Capture's parent owns strace directly. This helper never owns a nested
    # tracer, so a killed/stuck sampler cannot orphan the server's ptracer.
    directory = Path(directory);writer = None
    result = dict(passed=False, target=expected, scope='external observer, not server health')
    started = time.monotonic();reason = None
    try:
        if not same_process(expected):raise RuntimeError('server identity changed before attach')
        if strace_owner is None or not same_process(strace_owner):raise RuntimeError('owned strace identity missing')
        write_json(directory / 'server-fds-initial.json', fd_snapshot(expected), exclusive=True)
        deadline = time.monotonic() + 5;previous = None
        while True:
            if not same_process(strace_owner):raise RuntimeError('strace exited before attach')
            if time.monotonic() >= deadline:raise RuntimeError('all-thread strace attach timeout')
            try:attached = attachment_state(expected, strace_owner['pid'])
            except FileNotFoundError:attached = dict(threads=[], complete=False)
            if attached['complete'] and attached['threads'] == previous:break
            previous = attached['threads'] if attached['complete'] else None
            time.sleep(.02)
        write_json(directory / 'server-ready.json', dict(observer=strace_owner, target=expected,
                   monotonic_ns=time.monotonic_ns(), attached=True,
                   initial_threads=attached['threads'], stable_scans=2,
                   strace_owner='Capture parent Popen'), exclusive=True)
        writer = JsonLines(directory / 'server-threads.jsonl', maximum)
        while not (directory / 'stop').exists():
            if not same_process(expected):reason = 'target_exited';break
            if time.monotonic() - started >= duration:
                raise RuntimeError('observer duration limit reached; incomplete capture')
            if not same_process(strace_owner):raise RuntimeError('strace identity lost during capture')
            for name in ('server-syscalls.log', 'strace.stderr'):
                if (directory / name).stat().st_size >= maximum:
                    raise RuntimeError(name + ' byte limit reached; incomplete capture')
            writer.append(thread_snapshot(expected))
            write_json(directory / 'server-health.json', dict(passed=True,
                       monotonic_ns=time.monotonic_ns(), target=expected, observer=strace_owner,
                       scope='observer progress only; not storage/server health'))
            time.sleep(.1)
        result['passed'] = True
        result['reason'] = reason or 'requested_stop'
    except BaseException as error:
        result['error'] = type(error).__name__ + ': ' + str(error)
    finally:
        if writer is not None:
            result.update(sample_rows=writer.rows, sample_bytes=writer.bytes);writer.close()
        result['finished_monotonic_ns'] = time.monotonic_ns()
        write_json(directory / 'server-collector-receipt.json', result, exclusive=True)
    return 0 if result['passed'] else 1


def before_replay(directory):
    """Pause only before business calls, after the C ABI/backend is initialized."""
    directory = Path(directory)
    if directory.is_symlink() or not directory.is_dir():raise ValueError('ordinary capture directory required')
    contract = read_json(directory / 'capture-contract.json')
    current = identity(os.getpid())
    write_json(directory / 'client-ready.json', dict(identity=current, token=contract['token'],
               monotonic_ns=time.monotonic_ns(), business_calls_started=False), exclusive=True)
    deadline = time.monotonic() + 30
    while not (directory / 'client-release.json').exists():
        if (directory / 'abort.json').exists():raise RuntimeError('external capture setup aborted')
        if time.monotonic() >= deadline:raise TimeoutError('capture setup barrier exceeded30sec')
        time.sleep(.02)
    release = read_json(directory / 'client-release.json')
    if release.get('identity') != current or release.get('token') != contract['token']:raise RuntimeError('capture release identity mismatch')


class Capture:
    def __init__(self, directory, source_file='/opt/dfkv/src/transport/rdma_transport.cc',
                 duration_sec=600, max_bytes=MAX_BYTES):
        if type(duration_sec) not in (int, float) or not 0 < duration_sec <= MAX_DURATION:
            raise ValueError('capture duration must be in(0,600]')
        if type(max_bytes) is not int or not 1024 <= max_bytes <= MAX_BYTES:
            raise ValueError('capture maximum must be1024..16MiB')
        self.directory = Path(directory)
        self.source_file = str(source_file)
        self.duration = duration_sec;self.maximum = max_bytes
        self.children = [];self.client = None;self.server = None;self.started = None;self.closed = False
        self.logs = []
        self.token = secrets.token_hex(16)

    def _spawn(self, command, name, *, env=None):
        log = (self.directory / name).open('xb');self.logs.append(log)
        child = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log,
                                 stderr=subprocess.STDOUT, env=env,
                                 preexec_fn=lambda:file_limit(self.maximum))
        owner = identity(child.pid);self.children.append((child, owner, name))
        return child, owner

    def _await(self, path, child, deadline):
        while not path.exists():
            if child.poll() is not None:raise RuntimeError('observer exited before readiness: ' + path.name)
            if time.monotonic() >= deadline:raise TimeoutError('observer readiness timeout: ' + path.name)
            time.sleep(.02)
        return read_json(path)

    def start_server(self, server):
        if self.started is not None:raise RuntimeError('capture already started')
        self.directory.mkdir(exist_ok=False)
        if self.directory.is_symlink():raise ValueError('ordinary capture directory required')
        expected = identity(server.pid)
        if server.poll() is not None:raise RuntimeError('owned server already exited')
        self.started = time.monotonic()
        write_json(self.directory / 'capture-contract.json',
                   dict(token=self.token, directory=str(self.directory.resolve()),
                        source_file=self.source_file,
                        source_sha256=hashlib.sha256(Path(self.source_file).read_bytes()).hexdigest(),
                        duration_sec=self.duration, per_file_bytes=self.maximum,
                        aggregate_bytes=6*self.maximum+1024**2), exclusive=True)
        self.server = expected
        with (self.directory / 'server-syscalls.log').open('xb'):pass
        tracer, tracer_owner = self._spawn(['strace','-f','-qq','-ttt','-T','-yy','-s','0','-e',
            'trace=pwrite64,fdatasync,futex,poll,ppoll,epoll_wait,epoll_pwait',
            '-o',str(self.directory/'server-syscalls.log'),'-p',str(server.pid)], 'strace.stderr')
        child, owner = self._spawn([sys.executable, str(Path(__file__).resolve()), '_collect',
            '--directory', str(self.directory), '--identity', json.dumps(expected),
            '--strace-identity',json.dumps(tracer_owner),
            '--duration', str(self.duration), '--max-bytes', str(self.maximum)], 'collector.log')
        ready = self._await(self.directory / 'server-ready.json', child, time.monotonic() + 8)
        if (ready['target'] != expected or ready['observer'] != tracer_owner
                or not same_process(tracer_owner) or tracer_pid(server.pid) != tracer.pid):
            raise RuntimeError('server tracer readiness mismatch')
        self._await(self.directory / 'server-health.json', child, time.monotonic() + 3)
        self.check()

    def start_client(self, client):
        self.client = identity(client.pid)
        ready_path = self.directory / 'client-ready.json'
        deadline = time.monotonic() + 30
        while not ready_path.exists():
            if client.poll() is not None:raise RuntimeError('client exited before capture barrier')
            self.check()
            if time.monotonic() >= deadline:raise TimeoutError('client capture barrier readiness timeout')
            time.sleep(.02)
        ready = read_json(ready_path)
        if ready['identity'] != self.client or ready['business_calls_started'] is not False or ready['token'] != self.token:
            raise RuntimeError('client capture barrier identity mismatch')
        if tracer_pid(client.pid) != 0:raise RuntimeError('client already traced')
        mapped = set()
        for line in (Path('/proc') / str(client.pid) / 'maps').read_text().splitlines():
            parts = line.split()
            if len(parts) == 6 and Path(parts[-1]).name == 'libdfkv.so':mapped.add(parts[-1])
        if len(mapped) != 1:raise RuntimeError('one mapped libdfkv.so required before tracing')
        library = Path(mapped.pop()).resolve(strict=True)
        library_sha = hashlib.sha256(library.read_bytes()).hexdigest()
        environment = dict(os.environ, DFKV_CAPTURE_LIBRARY=str(library),
                           DFKV_CAPTURE_LIBRARY_SHA=library_sha, DFKV_CAPTURE_DIR=str(self.directory),
                           DFKV_CAPTURE_SOURCE=self.source_file,
                           DFKV_CAPTURE_MAX_BYTES=str(self.maximum))
        child, owner = self._spawn(['gdb', '-q', '-nx', '-batch', '-p', str(client.pid),
            '-x', str(Path(__file__).with_name('gdb_completion_capture.py').resolve())],
            'gdb.log', env=environment)
        traced = self._await(self.directory / 'client-tracer-ready.json', child, deadline)
        if (traced['target_identity'] != self.client or traced['tracer_pid'] != child.pid
                or traced['token'] != self.token or traced['library_sha256'] != library_sha
                or traced['library_file'] != str(library) or tracer_pid(client.pid) != child.pid):
            raise RuntimeError('client tracer identity mismatch')
        write_json(self.directory / 'client-release.json', dict(identity=self.client, token=self.token,
                   monotonic_ns=time.monotonic_ns()), exclusive=True)

    def _check_limits(self):
        paths = list(self.directory.iterdir())
        if len(paths) > 32:raise RuntimeError('capture file count exceeds32 bound')
        large = {'strace.stderr','collector.log','server-syscalls.log',
                 'server-threads.jsonl','gdb.log','client-windows.jsonl'}
        total = 0
        for path in paths:
            try:info = path.lstat()
            except FileNotFoundError:
                # The sampler atomically replaces this one owned metadata
                # temporary. Its disappearance is not an observation gap.
                if path.name == 'server-health.json.tmp':continue
                raise
            if not stat.S_ISREG(info.st_mode):raise RuntimeError('nonregular capture output: '+path.name)
            bound = self.maximum if path.name in large else 65536
            if info.st_size >= bound:raise RuntimeError('capture output bound reached: '+path.name)
            total += info.st_size
        if total > 6*self.maximum+1024**2:raise RuntimeError('aggregate capture byte bound reached')

    def check(self):
        if self.started is None:raise RuntimeError('capture not started')
        if time.monotonic() - self.started >= self.duration:raise RuntimeError('capture duration exhausted')
        health_path = self.directory / 'server-health.json'
        health = read_json(health_path)
        if not health['passed'] or time.monotonic_ns() - health['monotonic_ns'] > 5_000_000_000:
            raise RuntimeError('external observer progress stale or failed')
        for child, owner, name in self.children:
            code = child.poll()
            if code is not None:
                # GDB naturally exits when the original owned client exits.
                if name == 'gdb.log' and self.client is not None and not same_process(self.client) and code == 0:
                    continue
                raise RuntimeError('external observer exited: ' + name + ' code=' + str(code))
            if not same_process(owner):raise RuntimeError('external observer identity changed')
            if (self.directory / name).stat().st_size >= self.maximum:
                raise RuntimeError('external observer output bound reached: ' + name)
        self._check_limits()
        error_path = self.directory / 'client-tracer-error.json'
        if error_path.exists():raise RuntimeError('client tracer reported error: ' + str(read_json(error_path)))

    def close(self):
        if self.closed:raise RuntimeError('capture already closed')
        self.closed = True
        result = dict(passed=True, processes=[], diagnostic_only=True, missing_receipts=[])
        # The final business poll may bypass another sampler callback. Check
        # observer liveness, health and bytes BEFORE requesting their stop.
        if self.started is not None:
            try:self.check();result['pre_stop_check'] = dict(passed=True, monotonic_ns=time.monotonic_ns())
            except Exception as error:
                result.update(passed=False, pre_stop_check=dict(passed=False,error=str(error),monotonic_ns=time.monotonic_ns()))
        if self.directory.exists():
            write_json(self.directory / 'stop', dict(monotonic_ns=time.monotonic_ns()), exclusive=True)
            if not (self.directory / 'client-release.json').exists():
                write_json(self.directory / 'abort.json', dict(reason='capture closing before release'), exclusive=True)
        for child, owner, name in reversed(self.children):
            try:
                # All three observers are direct children. Even a killed
                # sampler cannot strand strace; each tracer is reaped here.
                if name == 'gdb.log' and self.client is not None and not same_process(self.client):
                    try:child.wait(timeout=3)
                    except subprocess.TimeoutExpired:pass
                if name == 'collector.log':
                    try:child.wait(timeout=12)
                    except subprocess.TimeoutExpired:pass
                row = dict(name=name, **stop_owned(child, owner))
                result['processes'].append(row)
                expected_exits = (0, -signal.SIGINT, 128+signal.SIGINT) if name == 'strace.stderr' else (0,)
                if row['exit'] not in expected_exits:result['passed'] = False
            except Exception as error:result.update(passed=False, cleanup_error=str(error))
        for stream in self.logs:stream.close()
        if self.server is not None and same_process(self.server):
            try:
                result['server_tracer_after'] = tracer_pid(self.server['pid'])
                if result['server_tracer_after'] != 0:result.update(passed=False, detach_error='server remains traced')
            except OSError as error:result.update(passed=False, detach_error=str(error))
        for name in ('server-collector-receipt.json', 'client-tracer-receipt.json'):
            path = self.directory / name
            if path.exists():
                receipt = read_json(path);result[name] = receipt
                if receipt.get('passed') is not True:result['passed'] = False
            elif self.children:
                result['passed'] = False;result['missing_receipts'].append(name)
        if self.client is not None and same_process(self.client):
            result['client_tracer_after'] = tracer_pid(self.client['pid'])
            status = read_field(Path('/proc') / str(self.client['pid']) / 'status')
            result['client_status_after'] = status
            if result['client_tracer_after'] != 0 or '\nState:\tt' in status.get('value', '') or '\nState:\tT' in status.get('value', ''):
                result.update(passed=False, detach_error='live client remains traced or stopped')
        if self.directory.exists():
            try:self._check_limits();result['final_output_bounds_passed'] = True
            except Exception as error:result.update(passed=False, final_output_bounds_passed=False, output_bound_error=str(error))
            write_json(self.directory / 'capture-receipt.json', result, exclusive=True)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('_collect',))
    parser.add_argument('--directory', type=Path, required=True)
    parser.add_argument('--identity', type=json.loads, required=True)
    parser.add_argument('--strace-identity', type=json.loads, required=True)
    parser.add_argument('--duration', type=float, required=True)
    parser.add_argument('--max-bytes', type=int, required=True)
    args = parser.parse_args()
    if not 0 < args.duration <= MAX_DURATION or not 1024 <= args.max_bytes <= MAX_BYTES:
        raise ValueError('collector limits outside contract')
    return collect(args.directory, args.identity, args.duration, args.max_bytes,args.strace_identity)


if __name__ == '__main__':sys.exit(main())
