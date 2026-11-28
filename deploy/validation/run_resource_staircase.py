#!/usr/bin/env python3
"""Guest-only cold-key RDMA resource staircase, not a throughput/benefit test.

Fresh host backing proof and a live thermal watchdog are external prerequisites.
Three guest filesystems need not represent three physical disks. No data is
removed. Per-handle MR observations overlap and are not total MR accounting.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_runtime_matrix as runtime

CLIENT_TIMEOUT_SEC = 120
SAMPLE_TARGET_SEC = .2
QUIESCENT_METRICS = ('dfkv_uring_inflight', 'dfkv_rdma_dynamic_get_active',
                     'dfkv_rdma_dynamic_get_mr_active', 'dfkv_rdma_dynamic_get_bytes_active',
                     'dfkv_rdma_leaseput_bytes_active')
ROUNDS = 8
SIZE = 1048576


def plan(workers=(1, 8, 16)):
    if (type(workers) not in (tuple, list) or not workers or
            any(type(value) is not int or not 1 <= value <= 16 for value in workers) or
            len(set(workers)) != len(workers)):
        raise ValueError('distinct worker levels in 1..16 required')
    rows = [dict(row, workers=count) for count in workers for row in runtime.plan((2,))]
    for index, row in enumerate(rows):
        row['case_id'] = index
    return rows


def check_report(report, row):
    """Recount each native terminal event, not just client summary totals."""
    workers = row['workers']
    wanted = workers * ROUNDS
    expected = dict(workers=workers, rounds=ROUNDS, size=SIZE,
                    native_get_attempts=wanted, native_get_hits=wanted, native_get_errors=0,
                    seed_put_attempts=ROUNDS, seed_put_acks=ROUNDS, seed_put_bytes=ROUNDS * SIZE)
    if (report.get('passed') is not True or report.get('errors') != [] or
            any(type(report.get(key)) is not int or report[key] != value
                for key, value in expected.items())):
        raise ValueError('invalid probe terminal denominator')
    handles = report.get('handles')
    if (type(handles) is not list or len(handles) != workers or
            [handle.get('worker') for handle in handles] != list(range(workers)) or
            any(handle.get('closed') is not True for handle in handles)):
        raise ValueError('every client handle must be closed')
    events = report.get('events')
    if type(events) is not list or len(events) != wanted:
        raise ValueError('missing native terminal events')
    identities, edges = set(), []
    for event in events:
        worker, turn = event.get('worker'), event.get('round')
        if (type(worker) is not int or not 0 <= worker < workers or
                type(turn) is not int or not 0 <= turn < ROUNDS or
                (worker, turn) in identities or event.get('status') != 'hit' or
                event.get('returned_status') != 'hit' or event.get('error') is not None):
            raise ValueError('invalid native terminal identity/status')
        identities.add((worker, turn))
        start, end = event.get('abi_started_ns'), event.get('abi_finished_ns')
        if type(start) is not int or type(end) is not int or not 0 < start < end:
            raise ValueError('missing native ABI timing')
        key = b'cold\0' + turn.to_bytes(8, 'big')
        expected_hash = hashlib.sha256(hashlib.shake_256(key).digest(SIZE)).hexdigest()
        if event.get('payload_sha256') != expected_hash:
            raise ValueError('payload hash mismatch')
        edges.extend(((start, 1), (end, -1)))
    active = peak = 0
    for _, change in sorted(edges):
        active += change
        peak = max(peak, active)
    if type(report.get('abi_peak_overlap')) is not int or report['abi_peak_overlap'] != peak:
        raise ValueError('ABI overlap summary mismatch')
    # W1 cannot have followers. Concurrent overlap alone never proves followers.
    return dict(native_get_attempts=wanted, seed_put_acks=ROUNDS, abi_peak_overlap=peak)


def check_quiescent(text):
    """Only exported operation leases must drain; pools may remain allocated."""
    for name in QUIESCENT_METRICS:
        values = runtime.mixed._rows(text, name)
        if not values or any(values.values()):
            raise ValueError('missing/nonquiescent operation gauge: ' + name)


def quiescent_snapshot(case, *, timeout=5):
    deadline = time.monotonic() + timeout
    index = 0
    while True:
        text = runtime.baseline._scrape(12010)
        (case / f'quiescent-{index:03d}.prom').write_text(text)
        index += 1
        try:
            check_quiescent(text)
            return text
        except ValueError:
            if time.monotonic() >= deadline:
                raise
        time.sleep(.1)


def check_metrics(before, after, row):
    check_quiescent(after)
    count = row['workers'] * ROUNDS
    expected = dict(dfkv_cache_put_total=ROUNDS, dfkv_bytes_written_total=ROUNDS * SIZE,
                    dfkv_rdma_pull_requests_dispatched_total=count,
                    dfkv_rdma_pull_requests_terminal_total=count,
                    dfkv_cache_hit_total=count, dfkv_cache_miss_total=0,
                    dfkv_slab_lifetime_read_success_total=count if row['policy'] == 'lifetime' else 0)
    deltas = {name: runtime._delta(before, after, name) for name in expected}
    if deltas != expected:
        raise ValueError('server/native terminal denominator mismatch')
    terminal = 'dfkv_rdma_pull_requests_terminal_total'
    old, new = (runtime.mixed._rows(text, terminal) for text in (before, after))
    if old.keys() != new.keys():
        raise ValueError('terminal labels changed')
    for label in old:
        wanted = count if 'path="uring"' in label and 'result="success_nonempty"' in label else 0
        if new[label] - old[label] != wanted:
            raise ValueError('unexpected RDMA terminal path/result')
    for name in ('dfkv_errors_total', 'dfkv_slab_metadata_ops_errors_total',
                 'dfkv_uring_init_fallbacks_total', 'dfkv_uring_inflight',
                 'dfkv_rdma_dynamic_get_mr_active'):
        values = runtime.mixed._rows(after, name)
        if not values or any(values.values()):
            raise ValueError('error/fallback/live dynamic MR: ' + name)
    for name in ('dfkv_storage_healthy', 'dfkv_slab_healthy'):
        if runtime.quick.total(after, name) != 1:
            raise ValueError('unhealthy storage')
    physical = runtime._delta(before, after, 'dfkv_uring_reads_total')
    if not 0 < physical <= count or physical != runtime._delta(before, after, 'dfkv_uring_completions_total'):
        raise ValueError('physical uring accounting mismatch')
    convoy = {name: runtime._delta(before, after, 'dfkv_' + name + '_total')
              for name in ('read_coalesced', 'read_coalesce_leaders',
                           'read_coalesce_timeouts', 'read_coalesce_recur')}
    # Subsequent-leader recurrence is a diagnostic, not an error or timeout.
    # Keep the observation without rejecting it.
    if (convoy['read_coalesce_timeouts'] or
            (not row['coalescer'] and any(convoy.values())) or
            (row['coalescer'] and convoy['read_coalesce_leaders'] <= 0)):
        raise ValueError('unexpected coalescing outcome')
    partitions = {}
    if row['policy'] == 'lifetime':
        for name, prefix, fields in [('source', 'source_', runtime.SOURCES),
                                     ('transport', 'transport_', runtime.TRANSPORTS),
                                     ('outcome', '', runtime.OUTCOMES)]:
            values = {suffix: runtime._delta(before, after,
                      'dfkv_slab_lifetime_read_' + prefix + suffix + '_total') for suffix in fields}
            if sum(values.values()) != count or any(value < 0 for value in values.values()):
                raise ValueError('logical heat partition mismatch')
            partitions[name] = values
        if (partitions['source']['transport_grant'] != count or
                partitions['transport']['unclassified'] or partitions['outcome']['applied'] != count):
            raise ValueError('unexpected logical heat attribution')
        transport = partitions['transport']
        fallback = {suffix: runtime._delta(before, after,
                    'dfkv_slab_lifetime_read_transport_fallback_' + suffix + '_total')
                    for suffix in runtime.FALLBACKS}
        ram_hits = runtime._delta(before, after, 'dfkv_ram_hit_total') if row['ram'] else 0
        # Copy followers use a legitimate synchronous fallback. Their reads
        # are not additional io_uring submissions. Published RAM followers
        # count as RAM hits, unlike independent direct-to-RAM disk leaders.
        if (any(value < 0 for value in fallback.values()) or fallback['unclassified'] or
                sum(fallback.values()) != transport['synchronous_fallback'] or
                transport['disk_staging'] + transport['disk_to_ram'] != physical or
                transport['ram_hit'] + transport['published_follower'] + fallback['ram_hit'] != ram_hits or
                transport['published_follower'] + fallback['copy_follower'] != convoy['read_coalesced']):
            raise ValueError('physical/RAM/follower transport partition mismatch')
        partitions['fallback'] = fallback
    return dict(logical=deltas, physical_reads=physical, convoy=convoy,
                followers_observed=convoy['read_coalesced'] > 0, logical_heat=partitions)


def sampling_summary(rows):
    starts = [row['started_monotonic_sec'] for row in rows]
    if (not starts or any(type(value) not in (int, float) or not math.isfinite(value) for value in starts) or
            any(end < start for start, end in zip(starts, starts[1:]))):
        raise ValueError('invalid sample timeline')
    gaps = [end - start for start, end in zip(starts, starts[1:])]
    return dict(samples=len(starts), observed_gaps_sec=gaps,
                max_observed_gap_sec=max(gaps) if gaps else None,
                scope='observations-not-continuous-peaks-or-guaranteed-sample-period')


def _tools():
    directory = Path(__file__).parent
    return dict(runtime._tools(), **runtime.mixed._hashes(
        [Path(__file__), directory / 'runtime_probe.py', directory / 'prefix_concurrent.py',
         directory.parents[1] / 'integration/common/src/dfkv_common/client_metrics.py']))


def run(build, roots, output, tag, *, workers=(1, 8, 16)):
    rows = plan(workers)
    if not isinstance(tag, str) or re.fullmatch(r'[A-Za-z0-9_-]{1,32}', tag) is None:
        raise ValueError('invalid tag')
    if any(',' in str(Path(root).resolve()) for root in roots):
        raise ValueError('comma in data root')
    roots, output = runtime.common.guest_paths(roots, output, 'stair-' + tag)
    build = Path(build).resolve(strict=True)
    binaries = [build / name for name in ('dfkv_server', 'libdfkv.so')]
    if any(not path.is_file() for path in binaries):
        raise ValueError('build must contain server and library')
    for row in rows:
        row['data_dirs'] = [str(root / f"sg-stair-{tag}-{row['case_id']:02d}") for root in roots]
        if any(os.path.lexists(path) for path in row['data_dirs']):
            raise ValueError('case data exists; use fresh tag')
        row['environment'] = {key: value for key, value in runtime.environment(row).items()
                              if key.startswith('DFKV_')}
    initial_space = runtime.preflight(roots)
    frozen_build, frozen_tools = runtime.mixed._hashes(binaries), _tools()
    output.mkdir()
    result = dict(model='resource-staircase-rdma-v1', passed=False, errors=[], cases=rows,
                  formal_ab=False, capacity_bytes=runtime.CAPACITY_BYTES, rounds=ROUNDS,
                  size=SIZE, client_timeout_sec=CLIENT_TIMEOUT_SEC, initial_space=initial_space,
                  sampler_target_interval_sec=SAMPLE_TARGET_SEC, owned_loop_sleep_sec=.2,
                  build_sha256=frozen_build, tools_sha256=frozen_tools,
                  retained_capacity_upper_bound_per_disk=len(rows) * runtime.CAPACITY_BYTES // 3,
                  space_scope='per-case-preflight-not-whole-matrix-reservation-no-cleanup',
                  host_safety='external-fresh-backing-proof-and-live-thermal-watchdog-required',
                  scope='cold-key-resources-not-throughput-prefix-benefit-full-MR-or-formal-AB')
    frozen_path = output / 'frozen-matrix.json'
    frozen_path.write_text(json.dumps(result, indent=2, allow_nan=False) + '\n')
    frozen_sha = runtime.baseline.file_sha(frozen_path)
    result['frozen_matrix_sha256'] = frozen_sha

    def check_frozen():
        if (runtime.mixed._hashes(binaries) != frozen_build or _tools() != frozen_tools or
                runtime.baseline.file_sha(frozen_path) != frozen_sha):
            raise ValueError('build/tools/matrix drift')

    try:
        for row in rows:
            check_frozen()
            runtime.quick.check_ports()
            row['space_preflight'] = runtime.preflight(roots)
            case = output / f"case-{row['case_id']:02d}-{row['policy']}"
            case.mkdir()
            for path in row['data_dirs']:
                Path(path).mkdir()
            command = [str(binaries[0]), '--dir', ','.join(row['data_dirs']), '--cap', str(runtime.CAPACITY_BYTES),
                       '--store-engine', 'slab', '--slab-write', 'buffered', '--slab-eviction-policy', row['policy'],
                       '--port', '12000', '--rdma-port', '12001', '--rdma-dev', 'rxe0', '--max-msg', '2097152',
                       '--metrics-port', '12010', '--metrics-bind', '127.0.0.1']
            client = [sys.executable, str(Path(__file__).with_name('runtime_probe.py')),
                      '--lib', str(binaries[1]), '--members', 'n=127.0.0.1:12001',
                      '--namespace', tag + '-p' + str(row['case_id']), '--output', str(case / 'client'),
                      '--workers', str(row['workers']), '--rounds', str(ROUNDS)]
            row.update(state='running', command=command, client_command=client, client_process={})
            server = None
            try:
                with (case / 'server.log').open('x') as log:
                    server = subprocess.Popen(command, env=runtime.environment(row), stdin=subprocess.DEVNULL,
                                              stdout=log, stderr=subprocess.STDOUT)
                    row['server_pid'] = server.pid
                    before = runtime.baseline._ready(server, 12010, case / 'server.log', row['policy'])
                    (case / 'before.prom').write_text(before)
                    runtime.check_startup((case / 'server.log').read_text(), row)
                    runtime.check_geometry(before, row['data_dirs'], initial=True)
                    row['registered_resources_before'] = runtime.matrix_resources.snapshot(before, ram_enabled=row['ram'])
                    sampler = runtime.Sampler(case, server.pid, row['client_process'], row['ram'])
                    previous_interval = runtime.mixed.SAMPLE_INTERVAL_SEC
                    try:
                        runtime.mixed.SAMPLE_INTERVAL_SEC = SAMPLE_TARGET_SEC
                        runtime.mixed.run_client(client, runtime.environment(row), case / 'client.log', sampler,
                                                 timeout=CLIENT_TIMEOUT_SEC, receipt=row['client_process'])
                    finally:
                        runtime.mixed.SAMPLE_INTERVAL_SEC = previous_interval
                    check_frozen()
                    after = quiescent_snapshot(case)
                    (case / 'after.prom').write_text(after)
                    runtime.check_geometry(after, row['data_dirs'])
                    report_path = case / 'client/report.json'
                    report = json.loads(report_path.read_text())
                    row['native'] = check_report(report, row)
                    row['server_delta'] = check_metrics(before, after, row)
                    row['registered_resources_after'] = runtime.matrix_resources.snapshot(after, ram_enabled=row['ram'])
                    row['resource_summary'] = runtime.resources.summarize(sampler.rows)
                    if any(not row['resource_summary']['roles'][role] for role in ('server', 'client')):
                        raise ValueError('both process resource observations required')
                    row['sampling'] = sampling_summary(sampler.metrics.rows)
                    row['client_resources'] = [dict(worker=handle['worker'],
                        before=runtime.matrix_resources.client_snapshot(handle['before']),
                        quiescent=runtime.matrix_resources.client_snapshot(handle['quiescent']))
                        for handle in report['handles']]
                    row.update(client_report_sha256=runtime.baseline.file_sha(report_path), state='passed')
            except BaseException as error:
                row.update(state='failed', error=f'{type(error).__name__}: {error}')
                raise
            finally:
                if server is not None:
                    try:
                        if server.poll() is not None:
                            raise RuntimeError('owned server exited before requested stop')
                        runtime.common.stop_owned(server)
                    except BaseException:
                        row['state'] = 'failed'
                        raise
                    finally:
                        row.update(server_exit=server.poll(), server_reaped=server.poll() is not None)
            runtime.quick.check_ports()
        check_frozen()
        result['passed'] = True
    except BaseException as error:
        result['errors'].append(f'{type(error).__name__}: {error}')
        if not isinstance(error, Exception):
            raise
    finally:
        (output / 'matrix.json').write_text(json.dumps(result, indent=2, allow_nan=False) + '\n')
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build', type=Path, required=True)
    parser.add_argument('--data-root', type=Path, action='append', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--tag', required=True)
    parser.add_argument('--workers', type=int, nargs='+', default=[1, 8, 16])
    args = parser.parse_args(argv)
    try:
        result = run(args.build, args.data_root, args.output, args.tag, workers=args.workers)
        print(json.dumps(dict(passed=result['passed'], output=str(args.output))))
        return 0 if result['passed'] else 1
    except (OSError, ValueError, TypeError) as error:
        print('resource staircase error: ' + str(error), file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
