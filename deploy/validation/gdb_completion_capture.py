"""Loaded only by an opt-in attached GDB; no inferior function calls."""
import hashlib
import json
import os
from pathlib import Path
import time

import gdb

DIRECTORY = Path(os.environ['DFKV_CAPTURE_DIR'])
MAXIMUM = int(os.environ['DFKV_CAPTURE_MAX_BYTES'])
STREAM = (DIRECTORY / 'client-windows.jsonl').open('x')
WRITTEN = 0
EVENTS = 0
WINDOWS = 0
ERRORS = []
PENDING = None
ACTIVE = {}


def monotonic_ns():
    # GDB12 on this host embeds Python3.6, without time.monotonic_ns. Both
    # this clock and the Python3 client use the guest CLOCK_MONOTONIC domain.
    return round(time.clock_gettime(time.CLOCK_MONOTONIC) * 1000000000)


def document(name, value):
    data = json.dumps(value) + '\n'
    if len(data.encode()) > 65536:raise RuntimeError('tracer metadata bound reached')
    with (DIRECTORY / name).open('x') as stream:
        stream.write(data)


def emit(value):
    global WRITTEN, EVENTS
    line = json.dumps(value, separators=(',', ':')) + '\n'
    size = len(line.encode())
    if EVENTS >= 16384 or WRITTEN + size > MAXIMUM:
        raise RuntimeError('completion trace byte/event bound reached')
    STREAM.write(line);STREAM.flush();WRITTEN += size;EVENTS += 1


def failed(error):
    message = type(error).__name__ + ': ' + str(error)[:512]
    ERRORS.append(message)
    path = DIRECTORY / 'client-tracer-error.json'
    if not path.exists():document(path.name, dict(error=message, monotonic_ns=monotonic_ns()))


def pointer_value(pointer):
    return None if int(pointer) == 0 else int(pointer.dereference())


class Finished(gdb.Breakpoint):
    def __init__(self, frame, sequence, started, thread):
        caller = frame.older()
        if caller is None:raise RuntimeError('completion caller frame missing')
        self.return_pc = caller.pc()
        self.caller_sp = int(caller.read_register('sp'))
        super().__init__('*' + hex(self.return_pc), internal=True, temporary=True)
        self.thread = thread.global_num
        self.native_tid = thread.ptid[1]
        self.silent = True
        self.sequence = sequence;self.started = started
        self.timed_out = frame.read_var('timed_out')
        self.worst = frame.read_var('worst_status')
        self.had = frame.read_var('had_completions')
        self.replies = frame.read_var('rbytes')
        self.slot_count = int(frame.read_var('slot_count'))

    def stop(self):
        global PENDING
        try:
            frame = gdb.newest_frame();thread = gdb.selected_thread()
            if (thread.global_num != self.thread or thread.ptid[1] != self.native_tid
                    or frame.pc() != self.return_pc or int(frame.read_register('sp')) != self.caller_sp):
                raise RuntimeError('return breakpoint caller/thread/stack fingerprint mismatch')
            # This diagnostic explicitly supports Linux x86-64 SysV only.
            # bool results are read from low AL, never by calling the inferior.
            raw_bool = int(gdb.parse_and_eval('$rax')) & 255
            if raw_bool not in (0,1):raise RuntimeError('noncanonical bool return in AL')
            row = dict(kind='window_exit', sequence=self.sequence,
                       monotonic_ns=monotonic_ns(), entry_monotonic_ns=self.started,
                       thread=thread.ptid[1], debugger_thread=thread.global_num,
                       return_pc=self.return_pc, caller_sp=self.caller_sp, returned=bool(raw_bool),
                       timed_out=pointer_value(self.timed_out),
                       worst_status=pointer_value(self.worst), had_completions=pointer_value(self.had))
            try:
                implementation = self.replies.dereference()['_M_impl']
                start = implementation['_M_start'];finish = implementation['_M_finish']
                length = int(finish - start)
                if not 0 <= length <= 256 or length != self.slot_count:
                    raise ValueError('reply slot count outside bound or differs from window')
                row['reply_bytes'] = [int((start + index).dereference()) for index in range(length)]
            except Exception as error:
                row['reply_read_error'] = type(error).__name__ + ': ' + str(error)[:256]
            emit(row)
            PENDING = ('finish', self.sequence)
            if 'reply_read_error' in row:failed(RuntimeError('required reply vector unavailable: ' + row['reply_read_error']))
            return True
        except Exception as error:
            failed(error);return True


class Entered(gdb.Breakpoint):
    def stop(self):
        global WINDOWS, PENDING
        try:
            frame = gdb.newest_frame()
            if 'ReapPosted' not in frame.name():raise RuntimeError('breakpoint did not resolve to ReapPosted')
            thread = gdb.selected_thread()
            if any(item.native_tid == thread.ptid[1] for item in ACTIVE.values()):
                raise RuntimeError('new completion entry with unmatched prior window on same thread')
            caller = frame.older()
            if caller is None:raise RuntimeError('completion caller missing')
            caller_line = gdb.find_pc_line(caller.pc())
            if caller_line.symtab is None or caller_line.line <= 0:
                raise RuntimeError('completion caller source line unavailable')
            WINDOWS += 1;started = monotonic_ns()
            emit(dict(kind='window_entry', sequence=WINDOWS, monotonic_ns=started,
                      thread=gdb.selected_thread().ptid[1], posted=int(frame.read_var('posted')),
                      slot_count=int(frame.read_var('slot_count')), timeout_ms=int(frame.read_var('timeout_ms')),
                      endpoint_address=str(frame.read_var('ep').address),
                      caller=caller.name(), caller_pc=caller.pc(),
                      caller_file=caller_line.symtab.fullname(), caller_line=caller_line.line,
                      debugger_thread=thread.global_num,
                      caller_sp=None if frame.older() is None else int(frame.older().read_register('sp'))))
            # No breakpoint mutation or execution changes inside stop().
            # The outer command loop creates the return breakpoint afterward.
            PENDING = ('entry', frame, WINDOWS, started, gdb.selected_thread())
            return True
        except Exception as error:
            failed(error);return True


passed = False
try:
    gdb.execute('set pagination off')
    gdb.execute('set confirm off')
    gdb.execute('set debuginfod enabled off')
    gdb.execute('set print thread-events off')
    source = Path(os.environ['DFKV_CAPTURE_SOURCE'])
    lines = source.read_text().splitlines();start = next(index for index, line in enumerate(lines) if line.startswith('bool ReapPosted('))
    line = next(index + 1 for index in range(start, min(start + 20, len(lines))) if 'if (timed_out) *timed_out = false;' in lines[index])
    contract = json.loads((DIRECTORY / 'capture-contract.json').read_text())
    if hashlib.sha256(source.read_bytes()).hexdigest() != contract['source_sha256']:
        raise RuntimeError('capture source hash changed')
    architecture = gdb.newest_frame().architecture().name()
    if architecture != 'i386:x86-64':raise RuntimeError('only Linux x86-64 SysV capture is supported')
    breakpoint = Entered(str(source) + ':' + str(line), internal=True)
    breakpoint.silent = True
    if breakpoint.pending or not breakpoint.is_valid():raise RuntimeError('completion breakpoint unresolved')
    unparsed, locations = gdb.decode_line(str(source) + ':' + str(line))
    addresses = set(location.pc for location in (locations or ()) if location.pc)
    if unparsed or len(addresses) != 1:raise RuntimeError('one resolved completion location required')
    address = addresses.pop()
    block = gdb.block_for_pc(address)
    while block is not None and block.function is None:block = block.superblock
    if block is None or 'ReapPosted' not in block.function.name:
        raise RuntimeError('completion source location has wrong function')
    argument_names = sorted(symbol.name for symbol in block if symbol.is_argument)
    if not {'ep','posted','slot_count','rbytes','timeout_ms','timed_out','worst_status','had_completions'} <= set(argument_names):
        raise RuntimeError('completion debug arguments are missing')
    library = Path(gdb.solib_name(address)).resolve(strict=True)
    library_sha = hashlib.sha256(library.read_bytes()).hexdigest()
    if str(library) != os.environ['DFKV_CAPTURE_LIBRARY'] or library_sha != os.environ['DFKV_CAPTURE_LIBRARY_SHA']:
        raise RuntimeError('completion location library identity/hash mismatch')
    target_pid = gdb.selected_inferior().pid
    proc = Path('/proc') / str(target_pid)
    target_identity = dict(pid=target_pid, starttime=(proc/'stat').read_text().rsplit(')',1)[1].split()[19], uid=proc.stat().st_uid)
    document('client-tracer-ready.json', dict(target_identity=target_identity,
             tracer_pid=os.getpid(), token=contract['token'], monotonic_ns=monotonic_ns(),
             source=str(source), source_sha256=contract['source_sha256'], line=line,
             breakpoint_resolved=True, location_count=1, argument_names=argument_names,
             architecture=architecture, return_probe='thread-specific returnPC/callerSP, bool lowAL',
             library_file=str(library), library_sha256=library_sha,
             clock_api='CLOCK_MONOTONIC float seconds rounded to ns', inferior_function_calls=False))
    while not ERRORS and gdb.selected_inferior().pid:
        PENDING = None
        gdb.execute('continue')
        if PENDING is not None and PENDING[0] == 'finish':ACTIVE.pop(PENDING[1], None)
        if not gdb.selected_inferior().pid:
            break
        if ERRORS:
            break
        if PENDING is None:
            if (DIRECTORY / 'stop').exists():
                break
            raise RuntimeError('inferior stopped outside completion trace breakpoint')
        if PENDING[0] == 'entry':
            _, frame, sequence, began, thread = PENDING
            thread.switch()
            frame.select()
            ACTIVE[sequence] = Finished(frame, sequence, began, thread)
        else:
            ACTIVE.pop(PENDING[1], None)
    if WINDOWS == 0:raise RuntimeError('no completion windows observed')
    if ACTIVE:
        raise RuntimeError('completion windows remain unmatched at tracer exit')
    passed = not ERRORS
except BaseException as error:
    failed(error)
finally:
    try:
        if gdb.selected_inferior().pid:gdb.execute('detach')
    except Exception as error:failed(error)
    STREAM.close()
    document('client-tracer-receipt.json', dict(passed=passed and not ERRORS, windows=WINDOWS,
             events=EVENTS, bytes=WRITTEN, errors=ERRORS, diagnostic_only=True,
             stopped_monotonic_ns=monotonic_ns(), inferior_function_calls=False,
             limitations=['Debugger breakpoints perturb scheduling; not performance evidence.',
                          'Observer callback timestamps bound stops, not exact uninstrumented instruction times.',
                          'Entry stop precedes CompletionDeadline construction after request posting; all-stop may give server extra time and MASK a timeout.']))
