#!/usr/bin/env python3
"""Bounded cold same-key RDMA probe; caller owns process timeout and server.

Overlapping native calls do not prove shared-flight followers. Compare the
separate server coalescing counters. Snapshots are per-handle observations;
shared-PD gauges must not be summed as independent registered physical bytes.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))


def probe(factory, snapshot, *, workers=8, rounds=8, size=1048576):
    for name, value, low, high in [('workers', workers, 1, 16),
                                   ('rounds', rounds, 1, 32),
                                   ('size', size, 1, 1048576)]:
        if type(value) is not int or not low <= value <= high:
            raise ValueError('invalid ' + name)
    result = dict(passed=False, events=[], handles=[], errors=[], workers=workers,
                  rounds=rounds, size=size, seed_put_attempts=0, seed_put_acks=0,
                  seed_put_bytes=0, scope='cold-same-key-not-prefix-benefit')
    backends = []
    try:
        for index in range(workers):
            backend = factory(index)
            backends.append(backend)
            if backend.transport != 'rdma':
                raise ValueError('RDMA required')
            result['handles'].append(dict(worker=index, before=snapshot(backend), closed=False))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for turn in range(rounds):
                obj = {'key_hex': (b'cold\0' + turn.to_bytes(8, 'big')).hex()}
                value = hashlib.shake_256(bytes.fromhex(obj['key_hex'])).digest(size)
                result['seed_put_attempts'] += 1
                if backends[0].put(obj, value) != 'ack':
                    raise ValueError('seed PUT did not ACK')
                result['seed_put_acks'] += 1
                result['seed_put_bytes'] += size
                barrier = threading.Barrier(workers)

                def get(index):
                    backend = backends[index]
                    event = dict(worker=index, round=turn, status='not_attempted',
                                 abi_started_ns=None, abi_finished_ns=None, error=None)
                    try:
                        barrier.wait(timeout=10)
                        backend.reset_call_timing()
                        event['status'] = 'error'
                        status, actual = backend.get(obj, value)
                        event['returned_status'] = status
                        if status != 'hit' or actual != value:
                            raise ValueError('cold probe GET did not return exact payload')
                        timing = backend.last_call_timing
                        if (not isinstance(timing, tuple) or len(timing) != 2 or
                                any(type(t) is not int for t in timing) or not 0 < timing[0] < timing[1]):
                            raise ValueError('missing native call timing')
                        event.update(status='hit', abi_started_ns=timing[0], abi_finished_ns=timing[1],
                                     payload_sha256=hashlib.sha256(actual).hexdigest())
                    except Exception as error:
                        event['error'] = f'{type(error).__name__}: {error}'
                        timing = backend.last_call_timing
                        if (isinstance(timing, tuple) and len(timing) == 2 and
                                all(type(t) is int for t in timing) and 0 < timing[0] < timing[1]):
                            event.update(abi_started_ns=timing[0], abi_finished_ns=timing[1])
                    return event

                futures = [pool.submit(get, index) for index in range(workers)]
                # External process deadline is mandatory: a stuck native call
                # cannot safely be cancelled by Python's thread executor.
                result['events'].extend(future.result() for future in futures)
                if any(event['error'] for event in result['events']):
                    raise ValueError('cold probe worker failure; all terminal events retained')
        for row, backend in zip(result['handles'], backends):
            row['quiescent'] = snapshot(backend)
        edges = [(event['abi_started_ns'], 1) for event in result['events']]
        edges += [(event['abi_finished_ns'], -1) for event in result['events']]
        active = peak = 0
        for _, delta in sorted(edges):
            active += delta
            peak = max(peak, active)
        result.update(abi_peak_overlap=peak, passed=True)
    except Exception as error:
        result['errors'].append(f'{type(error).__name__}: {error}')
    finally:
        result['native_get_attempts'] = sum(event['status'] != 'not_attempted' for event in result['events'])
        result['native_get_hits'] = sum(event['status'] == 'hit' for event in result['events'])
        result['native_get_errors'] = sum(event['status'] == 'error' for event in result['events'])
        for index, backend in enumerate(backends):
            try:
                backend.close()
                # Construction/snapshot failures can precede a handle row.
                if index < len(result['handles']):
                    result['handles'][index]['closed'] = True
            except Exception as error:
                result['passed'] = False
                result['errors'].append(f'close: {type(error).__name__}: {error}')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lib', required=True)
    parser.add_argument('--members', required=True)
    parser.add_argument('--namespace', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--workers', type=int, default=8)
    parser.add_argument('--rounds', type=int, default=8)
    args = parser.parse_args()
    if not args.namespace.isascii() or not 1 <= len(args.namespace) <= 80:
        raise ValueError('bounded ASCII namespace required')
    args.output.mkdir(exist_ok=False)
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]/'integration/common/src'))
    from disk_scenarios import load_library
    from prefix_concurrent import NativeBackend
    from dfkv_common.client_metrics import read_native_snapshot
    library = load_library(args.lib)

    def snapshot(backend):
        raw = read_native_snapshot(library, backend.client.handle)
        if not raw:
            raise ValueError('empty client MR snapshot')
        return raw

    result = probe(lambda _: NativeBackend(library, args.members, args.namespace.encode('ascii')),
                   snapshot, workers=args.workers, rounds=args.rounds)
    (args.output/'report.json').write_text(json.dumps(result, indent=2)+'\n')
    print(json.dumps(dict(passed=result['passed'], errors=result['errors'])), flush=True)
    return 0 if result['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
