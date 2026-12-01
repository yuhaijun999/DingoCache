#!/usr/bin/env python3
"""Guest-only RAM/coalescer RDMA diagnostics; not formal A/B or target-scale proof.

A fresh host backing proof and a live thermal guard are external prerequisites.
The serial prefix stream measures configuration paths, not convoy concurrency.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_boundary_validation as boundary
import matrix_resources

mixed, common, quick = boundary.mixed, boundary.common, boundary.quick
baseline, workload, resources = boundary.baseline, boundary.workload, boundary.resources
CAPACITY_BYTES = mixed.CAPACITY_BYTES
CAPACITIES = (CAPACITY_BYTES, 2 * CAPACITY_BYTES)
RAM_BYTES = 268435456
DISK_RESERVE_BYTES = 6 * 1073741824
MEMORY_REQUIRED_BYTES = 2 * 1073741824
MEMORY_RESERVE_BYTES = 2 * 1073741824
COMBINATIONS = ((False, False), (False, True), (True, False), (True, True))
SOURCES = ('unclassified', 'ram', 'disk', 'copy_leader', 'copy_follower', 'transport_grant')
TRANSPORTS = ('unclassified', 'ram_hit', 'disk_staging', 'disk_to_ram',
              'published_follower', 'synchronous_fallback')
FALLBACKS = ('unclassified', 'ram_hit', 'disk', 'copy_leader', 'copy_follower')
OUTCOMES = ('applied', 'no_binding', 'race_lost', 'clock_hard_exhausted', 'io_unhealthy', 'state_unavailable')


def plan(max_reads=(1, 2, 4, 63), combinations=COMBINATIONS, *, reverse=False):
    configs = boundary.plan(('class-pressure',), max_reads)
    if (type(reverse) is not bool or type(combinations) not in (tuple, list) or
            not combinations or any(type(pair) not in (tuple, list) or len(pair) != 2 or
            any(type(value) is not bool for value in pair) for pair in combinations) or
            len({tuple(pair) for pair in combinations}) != len(combinations)):
        raise ValueError('invalid RAM/coalescer combinations/order')
    rows = [dict(config, ram=ram, coalescer=coalescer) for ram, coalescer in combinations
            for config in (list(reversed(configs)) if reverse else configs)]
    for index, row in enumerate(rows):
        row['case_id'] = index
    return rows


def environment(row):
    if type(row.get('ram')) is not bool or type(row.get('coalescer')) is not bool:
        raise ValueError('RAM/coalescer must be booleans')
    env = boundary.environment('class-pressure', row['policy'], row['max_reads'])
    env.update(DFKV_RAM_TIER='on' if row['ram'] else 'off',
               DFKV_READ_COALESCE='1' if row['coalescer'] else '0',
               DFKV_RAM_WRITE_MODE='writearound', DFKV_RAM_TIER_BYTES=str(RAM_BYTES),
               DFKV_RAM_TIER_EXTENT_BYTES='67108864', DFKV_RAM_TIER_LARGE_RESERVE_BYTES='0',
               DFKV_RAM_TIER_SHARDS='1', DFKV_RAM_FLUSH_THREADS='1', DFKV_RAM_RECLAIM_MS='0')
    return env


def check_startup(text, row):
    env = environment(row)
    expected = dict(DFKV_PUT_ACK_MODE='disk', DFKV_SERVER_URING='on',
                    DFKV_RAM_TIER=env['DFKV_RAM_TIER'],
                    DFKV_READ_COALESCE='on' if row['coalescer'] else 'off',
                    DFKV_SLAB_RECLAIM_MS='0', DFKV_SLAB_EVICT_LOW_PCT='0',
                    DFKV_SLAB_EVICT_HIGH_PCT='0', disk_eviction_requested=row['policy'],
                    disk_eviction_effective=row['policy'])
    scores = dict(DFKV_SLAB_LIFE_BASE_SEC='604800', DFKV_SLAB_LIFE_READ_BONUS_SEC='302400',
                  DFKV_SLAB_LIFE_MAX_READS=str(row['max_reads']), DFKV_SLAB_PROTECT_SEC='180',
                  DFKV_SLAB_PROTECT_SLOWDOWN='4', DFKV_SLAB_KEEP_SCORE_SEC='475200',
                  DFKV_SLAB_BUCKET_SEC=str(boundary.BUCKET_SEC),
                  DFKV_SLAB_BUCKET_COUNT=str(boundary.BUCKET_COUNT),
                  DFKV_SLAB_PROTECT_BOOST_SEC=str(604800 + 302400 * (row['max_reads'] or 0)))
    expected.update({key: value if row['policy'] == 'lifetime' else 'inactive'
                     for key, value in scores.items()})
    if row['ram']:
        expected.update({key: env[key] for key in ('DFKV_RAM_WRITE_MODE', 'DFKV_RAM_TIER_BYTES',
                                                  'DFKV_RAM_TIER_EXTENT_BYTES',
                                                  'DFKV_RAM_TIER_LARGE_RESERVE_BYTES',
                                                  'DFKV_RAM_RECLAIM_MS', 'DFKV_RAM_TIER_SHARDS',
                                                  'DFKV_RAM_FLUSH_THREADS')})
    for key, value in expected.items():
        actual = re.findall(r'\b' + re.escape(key) + r'\s*=\s*(\S+)\s+\([^\n]*\)', text)
        if actual != [value]:
            raise ValueError('effective runtime startup mismatch: ' + key)


def _delta(before, after, name):
    if not mixed._rows(before, name) or not mixed._rows(after, name):
        raise ValueError('required metric absent: ' + name)
    return mixed._delta(before, after, name)


def check_capacity(capacity_bytes):
    if type(capacity_bytes) is not int or capacity_bytes not in CAPACITIES:
        raise ValueError('capacity must be exactly 12GiB or 24GiB')


def check_geometry(text, dirs, capacity_bytes=CAPACITY_BYTES, *, initial=False):
    """Read actual disk identities/capacities; never mutate another oracle."""
    check_capacity(capacity_bytes)
    if len(dirs) != 3 or len(set(map(str, dirs))) != 3:
        raise ValueError('three distinct disk identities required')
    objects = mixed._rows(text, 'dfkv_disk_objects')
    expected = {'{disk=' + json.dumps(str(path), ensure_ascii=False) + '}' for path in dirs}
    if set(objects) != expected or (initial and any(objects.values())):
        raise ValueError('disk identity or initial object count mismatch')
    labels = {'{disk=' + json.dumps(str(path), ensure_ascii=False) + ',disk_index="' + str(index) + '"}'
              for index, path in enumerate(dirs)}
    for suffix, wanted in [('capacity_bytes', capacity_bytes // 3), ('watermark_high_bytes', 0),
                           ('watermark_low_bytes', 0), ('reclaim_interval_ms', 0)]:
        rows = mixed._rows(text, 'dfkv_slab_disk_' + suffix)
        if set(rows) != labels or any(value != wanted for value in rows.values()):
            raise ValueError('actual geometry mismatch: ' + suffix)
    if initial:
        for name in ('dfkv_cache_put_total', 'dfkv_bytes_written_total', 'dfkv_evictions_total',
                     'dfkv_rdma_pull_requests_dispatched_total', 'dfkv_rdma_pull_requests_terminal_total',
                     'dfkv_uring_reads_total', 'dfkv_uring_completions_total',
                     'dfkv_slab_watermark_evictions_total', 'dfkv_slab_watermark_freed_slot_bytes_total',
                     'dfkv_slab_watermark_freed_payload_bytes_total',
                     'dfkv_slab_disk_watermark_high_observations_total'):
            if quick.total(text, name) != 0:
                raise ValueError('nonempty initial counter: ' + name)


def check_metrics(before, after, row, summary, dirs, *, capacity_bytes=CAPACITY_BYTES):
    """No substitution of logical heat, RAM hits, physical I/O or raw metrics."""
    check_geometry(before, dirs, capacity_bytes, initial=True)
    check_geometry(after, dirs, capacity_bytes)
    counts = summary.get('native')
    fields = {'get_hits', 'get_misses', 'get_errors', 'get_unknown', 'get_attempts',
              'put_acks', 'put_bytes', 'put_errors', 'put_unknown', 'put_attempts'}
    if (type(counts) is not dict or set(counts) != fields or
            any(type(value) is not int or value < 0 for value in counts.values()) or
            any(counts[key] for key in ('get_errors', 'get_unknown', 'put_errors', 'put_unknown')) or
            counts['get_attempts'] != counts['get_hits'] + counts['get_misses'] or
            counts['put_attempts'] != counts['put_acks'] or not counts['get_hits'] or not counts['put_acks']):
        raise ValueError('invalid native terminal denominator')
    expected = {'dfkv_cache_put_total': counts['put_acks'], 'dfkv_bytes_written_total': counts['put_bytes'],
                'dfkv_cache_hit_total': counts['get_hits'], 'dfkv_cache_miss_total': counts['get_misses'],
                'dfkv_rdma_pull_requests_dispatched_total': counts['get_attempts'],
                'dfkv_rdma_pull_requests_terminal_total': counts['get_attempts'],
                'dfkv_slab_lifetime_read_success_total': counts['get_hits'] if row['policy'] == 'lifetime' else 0}
    deltas = {name: _delta(before, after, name) for name in expected}
    if deltas != expected:
        raise ValueError('native/logical counter denominator mismatch')
    old, new = (mixed._rows(text, 'dfkv_rdma_pull_requests_terminal_total') for text in (before, after))
    for label, value in new.items():
        wanted = (counts['get_hits'] if label == '{path="uring",result="success_nonempty"}' else
                  counts['get_misses'] if label == '{path="uring",result="not_found"}' else 0)
        if value - old[label] != wanted:
            raise ValueError('unexpected RDMA terminal path/result')
    for label in ('{path="uring",result="success_nonempty"}', '{path="uring",result="not_found"}'):
        if label not in new:
            raise ValueError('missing RDMA terminal result identity')
    for name in ('dfkv_storage_healthy', 'dfkv_slab_healthy'):
        if mixed._rows(after, name) != {'': 1.0}:
            raise ValueError('unhealthy storage')
    for name in ('dfkv_errors_total', 'dfkv_slab_metadata_ops_errors_total',
                 'dfkv_uring_init_fallbacks_total', 'dfkv_uring_inflight',
                 'dfkv_rdma_pull_decided_responses_unposted_total'):
        if (not mixed._rows(before, name) or not mixed._rows(after, name)):
            raise ValueError('required error family absent')
        if any(value != 0 for text in (before, after) for value in mixed._rows(text, name).values()):
            raise ValueError('error, fallback, unsettled or unposted response')
    physical = _delta(before, after, 'dfkv_uring_reads_total')
    if physical != _delta(before, after, 'dfkv_uring_completions_total') or not 0 < physical <= counts['get_hits']:
        raise ValueError('invalid physical read completion denominator')
    ram_hits = _delta(before, after, 'dfkv_ram_hit_total') if row['ram'] else 0
    if physical + ram_hits != counts['get_hits']:
        raise ValueError('serial RAM/physical read partition mismatch')
    if row['ram']:
        for name, wanted in [('dfkv_ram_budget_bytes', RAM_BYTES), ('dfkv_ram_arena_bytes', RAM_BYTES),
                             ('dfkv_ram_healthy', 1), ('dfkv_ram_dirty_objects', 0),
                             ('dfkv_ram_flush_backlog', 0), ('dfkv_ram_large_budget_bytes', 0)]:
            if mixed._rows(after, name) != {'': float(wanted)}:
                raise ValueError('effective RAM gauge mismatch: ' + name)
        if not ram_hits or _delta(before, after, 'dfkv_ram_promoted_total') <= 0:
            raise ValueError('RAM enabled but no measured read promotion/hit')
    elif any(line.startswith('dfkv_ram_arena_bytes') for line in after.splitlines()):
        raise ValueError('RAM disabled but RAM metrics present')
    heat = {}
    if row['policy'] == 'lifetime':
        heat = {suffix: _delta(before, after, 'dfkv_slab_lifetime_read_source_' + suffix + '_total')
                for suffix in SOURCES}
        transport = {suffix: _delta(before, after, 'dfkv_slab_lifetime_read_transport_' + suffix + '_total')
                     for suffix in TRANSPORTS}
        fallback = {suffix: _delta(before, after, 'dfkv_slab_lifetime_read_transport_fallback_' + suffix + '_total')
                    for suffix in FALLBACKS}
        if (sum(heat.values()) != counts['get_hits'] or heat['transport_grant'] != counts['get_hits'] or
                sum(transport.values()) != counts['get_hits'] or sum(fallback.values()) != transport['synchronous_fallback'] or
                transport['unclassified'] or fallback['unclassified'] or
                transport['disk_staging'] + transport['disk_to_ram'] != physical or
                transport['ram_hit'] != ram_hits or transport['published_follower'] or transport['synchronous_fallback']):
            raise ValueError('logical heat source/transport partition mismatch')
        outcomes = {suffix: _delta(before, after, 'dfkv_slab_lifetime_read_' + suffix + '_total')
                    for suffix in OUTCOMES}
        if (sum(outcomes.values()) != counts['get_hits'] or not outcomes['applied'] or
                any(outcomes[name] for name in ('clock_hard_exhausted', 'io_unhealthy', 'state_unavailable'))):
            raise ValueError('heat outcome conservation or unavailable state')
        heat = dict(sources=heat, transport=transport, fallback=fallback, outcomes=outcomes)
    convoy = {suffix: _delta(before, after, 'dfkv_' + suffix + '_total') for suffix in
              ('read_coalesce_leaders', 'read_coalesced', 'read_coalesce_timeouts', 'read_coalesce_recur')}
    if not row['coalescer'] and any(convoy.values()):
        raise ValueError('disabled coalescer activity')
    if row['coalescer'] and convoy['read_coalesce_leaders'] <= 0:
        raise ValueError('enabled coalescer has no leader activity')
    routes = {name: _delta(before, after, name) for name in
              ('dfkv_evictions_total', 'dfkv_slab_watermark_evictions_total',
               'dfkv_slab_reclaimed_total', 'dfkv_slab_extent_steals_total')}
    if routes['dfkv_evictions_total'] <= 0 or routes['dfkv_slab_watermark_evictions_total'] or routes['dfkv_slab_reclaimed_total']:
        raise ValueError('class pressure absent or competing global reclaim')
    return dict(logical=deltas, physical_uring_reads=physical, ram_hits=ram_hits,
                logical_heat=heat, coalescer=convoy, routes=routes,
                scope='serial-config-paths-not-concurrent-convoy-or-production-benefit')


def check_admissions(before, after, document, report):
    """Every distinct immutable disk-ACK object was admitted at least once."""
    acks = mixed.put_classes(workload, document, report)
    distinct = mixed.put_classes(workload, document, report, distinct=True)
    old = mixed._rows(before, 'dfkv_slab_class_put_total')
    new = mixed._rows(after, 'dfkv_slab_class_put_total')
    if old.keys() != new.keys() or any(old.values()) or len(acks) < 2:
        raise ValueError('invalid initial/mixed class identities')
    admitted = {}
    for labels, value in new.items():
        match = re.fullmatch(r'\{slot_size="([0-9]+)"\}', labels)
        if match is None or not value.is_integer():
            raise ValueError('invalid class admission sample')
        slot = int(match[1])
        if not distinct.get(slot, 0) <= value <= acks.get(slot, 0):
            raise ValueError('admission outside distinct/upsert bounds')
        if slot in acks:
            admitted[str(slot)] = int(value)
    if set(map(int, admitted)) != set(acks):
        raise ValueError('mixed ACK size class absent')
    return dict(ack_upserts={str(key): value for key, value in acks.items()},
                distinct_objects={str(key): value for key, value in distinct.items()},
                allocator_admissions=admitted)


class Sampler(boundary.Sampler):
    """Retain overlapping MR/RAM gauge observations without summing them."""
    def __init__(self, directory, pid, receipt, ram_enabled, *,
                 isolate_metric_fetch_errors=False):
        if type(isolate_metric_fetch_errors) is not bool:
            raise ValueError('metric fetch isolation must be boolean')
        super().__init__(directory, pid, receipt)
        self.ram_enabled = ram_enabled
        self.gauges = []
        self.client_process = None
        self.isolate_metric_fetch_errors = isolate_metric_fetch_errors
        self.metric_gaps = []

    def set_client_process(self, child):
        if (not isinstance(child, subprocess.Popen) or self.client_process is not None or
                self.receipt.get('pid') != child.pid):
            raise ValueError('one matching owned client Popen required')
        self.client_process = child

    def _omit_client(self, child, begin, code, error):
        # An omitted interval is not zero usage or proof of corrupt resources.
        self.receipt.setdefault('resource_observation_omissions', []).append(dict(
            pid=child.pid, starttime_ticks=getattr(self.client, 'starttime_ticks', None),
            started_monotonic_sec=begin, finished_monotonic_sec=time.monotonic(),
            observed_exit=code, error=error,
            scope='owned-client-exited-during-resource-observation-not-zero-usage'))

    def sample(self):
        # Only the bounded HTTP fetch is isolated. Validation, identity checks,
        # resource reads and persistence stay outside the catch and fail closed.
        metric_available = True
        if self.isolate_metric_fetch_errors:
            begin = time.monotonic()
            try:
                text = baseline._scrape(12010)
            except baseline.MetricFetchError as error:
                metric_available = False
                self.metric_gaps.append(dict(
                    server_pid=self.metrics.pid,
                    started_monotonic_sec=begin,
                    finished_monotonic_sec=time.monotonic(),
                    reason=f'{type(error).__name__}: {error}', metrics=None,
                    scope='periodic-metric-fetch-gap-not-zero-or-health-proof'))
                (self.directory / 'metric-observation-gaps.json').write_text(
                    json.dumps(self.metric_gaps, indent=2) + '\n')
            if metric_available:
                self.metrics.sample(text=text, started_monotonic_sec=begin)
        else:
            self.metrics.sample()
        self.rows.append(self.server.sample())
        try:
            if self.receipt.get('state') == 'running':
                child = self.client_process
                if child is None or child.pid != self.receipt.get('pid'):
                    raise ValueError('owned client process handle not attached')
                begin = time.monotonic()
                code = child.poll()
                if code is not None:
                    self._omit_client(child, begin, code, 'owned client exited before resource observation')
                else:
                    try:
                        if self.client is None:
                            self.client = resources.ProcessSampler(child.pid, 'client')
                        observed = self.client.sample()
                    except (OSError, RuntimeError, ValueError) as error:
                        code = child.poll()
                        if code is None:
                            raise
                        self._omit_client(child, begin, code, f'{type(error).__name__}: {error}')
                    else:
                        # Exit can race a completed valid read. Conservatively
                        # retain client rows only while our Popen is still alive.
                        code = child.poll()
                        if code is None:
                            self.rows.append(observed)
                        else:
                            self._omit_client(child, begin, code, 'exit observed by postcheck; row conservatively omitted')
        finally:
            (self.directory / 'resource-samples.json').write_text(json.dumps(self.rows, indent=2) + '\n')
        if not metric_available:
            return  # Never relabel an earlier gauge snapshot as current.
        metric_row = self.metrics.rows[-1]
        observation = matrix_resources.snapshot(
            (self.directory / metric_row['file']).read_text(), ram_enabled=self.ram_enabled)
        observation['metrics_file'] = metric_row['file']
        observation['metrics_sha256'] = metric_row['sha256']
        self.gauges.append(observation)
        (self.directory / 'registered-resource-samples.json').write_text(json.dumps(self.gauges, indent=2) + '\n')


def preflight(roots, capacity_bytes=CAPACITY_BYTES):
    """Per-case check only; caller-sized budgets are not complete accounting."""
    check_capacity(capacity_bytes)
    result = matrix_resources.preflight(
        roots, memory_required_bytes=MEMORY_REQUIRED_BYTES,
        memory_reserve_bytes=MEMORY_RESERVE_BYTES,
        disk_required_bytes=capacity_bytes // 3, disk_reserve_bytes=DISK_RESERVE_BYTES)
    if result['passed'] is not True:
        raise ValueError('guest memory/disk reserve insufficient: ' + json.dumps(result, sort_keys=True))
    return result


def _tools():
    return dict(boundary._tools(), **mixed._hashes([Path(__file__), Path(__file__).with_name('matrix_resources.py')]))


def run(build, roots, output, tag, *, preset='smoke', steps=None, max_reads=(1, 2, 4, 63),
        combinations=COMBINATIONS, reverse=False, capacity_bytes=CAPACITY_BYTES):
    check_capacity(capacity_bytes)
    rows = plan(max_reads, combinations, reverse=reverse)
    if preset not in boundary.PRESETS:
        raise ValueError('unknown preset')
    default_steps, delays = boundary.PRESETS[preset]
    steps = default_steps if steps is None else steps
    if type(steps) is not int or not 1 <= steps <= 1800:
        raise ValueError('steps must be 1..1800')
    if not isinstance(tag, str) or re.fullmatch(r'[A-Za-z0-9_-]{1,32}', tag) is None:
        raise ValueError('invalid tag')
    if any(',' in str(Path(root).resolve()) for root in roots):
        raise ValueError('comma in data root')
    document = workload.generate(sizes=[4096, 1048577], steps=steps, arrival_batch=64,
                                 due_first=True, delays_sec=list(delays))
    workload.validate(document)
    roots, output = common.guest_paths(roots, output, 'runtime-' + tag)
    build = Path(build).resolve(strict=True)
    binaries = [build / name for name in ('dfkv_server', 'libdfkv.so')]
    if any(not path.is_file() for path in binaries):
        raise ValueError('build must contain dfkv_server and libdfkv.so')
    for row in rows:
        row['data_dirs'] = [str(root / f"sg-runtime-{tag}-{row['case_id']:02d}") for root in roots]
        if any(os.path.lexists(path) for path in row['data_dirs']):
            raise ValueError('case data exists; use fresh tag')
        row['environment'] = {key: value for key, value in environment(row).items() if key.startswith('DFKV_')}
    initial_space = preflight(roots, capacity_bytes)
    frozen_build, frozen_tools = mixed._hashes(binaries), _tools()
    output.mkdir()
    plan_path = output / 'plan.json'
    plan_path.write_text(json.dumps(document, sort_keys=True, allow_nan=False) + '\n')
    frozen_plan = baseline.file_sha(plan_path)
    result = dict(model='runtime-matrix-rdma-v1', formal_ab=False, passed=False, errors=[], cases=rows,
                  preset=preset, steps=steps, delays_sec=delays, capacity_bytes=capacity_bytes,
                  ram_budget_bytes=RAM_BYTES, initial_space=initial_space,
                  retained_capacity_upper_bound_per_disk=len(rows) * capacity_bytes // 3,
                  space_scope='per-case-check-not-whole-matrix-reservation-no-cleanup',
                  build_sha256=frozen_build, tools_sha256=frozen_tools, plan_sha256=frozen_plan,
                  plan_document_sha256=document['sha256'], gpu='excluded', inference_engine='excluded', ttft='excluded',
                  host_safety='external-fresh-backing-proof-and-live-thermal-watchdog-required',
                  scope='serial-writearound-diskACK-local-geometry-matrix-not-production-scale-or-formal-AB')
    matrix = output / 'frozen-matrix.json'
    matrix.write_text(json.dumps(result, indent=2) + '\n')
    frozen_matrix = baseline.file_sha(matrix)
    result['frozen_matrix_sha256'] = frozen_matrix

    def check_frozen():
        if (mixed._hashes(binaries) != frozen_build or _tools() != frozen_tools or
                baseline.file_sha(plan_path) != frozen_plan or baseline.file_sha(matrix) != frozen_matrix):
            raise ValueError('build/tools/plan/matrix drift')

    try:
        for row in rows:
            check_frozen()
            quick.check_ports()
            row['space_preflight'] = preflight(roots, capacity_bytes)
            case = output / f"case-{row['case_id']:02d}-{row['policy']}"
            case.mkdir()
            for path in row['data_dirs']:
                Path(path).mkdir()
            command = [str(binaries[0]), '--dir', ','.join(row['data_dirs']), '--cap', str(capacity_bytes),
                       '--store-engine', 'slab', '--slab-write', 'buffered', '--slab-eviction-policy', row['policy'],
                       '--port', '12000', '--rdma-port', '12001', '--rdma-dev', 'rxe0', '--max-msg', '2097152',
                       '--metrics-port', '12010', '--metrics-bind', '127.0.0.1']
            client = [sys.executable, str(Path(__file__).with_name('prefix_delayed.py')), 'run',
                      '--lib', str(binaries[1]), '--members', 'n=127.0.0.1:12001', '--plan', str(plan_path),
                      '--output', str(case / 'client')]
            env = environment(row)
            row.update(state='running', command=command, client_command=client,
                       client_timeout_sec=steps + 300, client_process={})
            server = None
            try:
                with (case / 'server.log').open('x') as log:
                    server = subprocess.Popen(command, env=env, stdin=subprocess.DEVNULL,
                                              stdout=log, stderr=subprocess.STDOUT)
                    row['server_pid'] = server.pid
                    before = baseline._ready(server, 12010, case / 'server.log', row['policy'])
                    (case / 'before.prom').write_text(before)
                    check_geometry(before, row['data_dirs'], capacity_bytes, initial=True)
                    check_startup((case / 'server.log').read_text(), row)
                    check_frozen()
                    row['registered_resources_before'] = matrix_resources.snapshot(before, ram_enabled=row['ram'])
                    sampler = Sampler(case, server.pid, row['client_process'], row['ram'])
                    mixed.run_client(client, env, case / 'client.log', sampler,
                                     timeout=steps + 300, receipt=row['client_process'])
                    check_frozen()
                    after = baseline._scrape(12010)
                    (case / 'after.prom').write_text(after)
                    row['registered_resources_after'] = matrix_resources.snapshot(after, ram_enabled=row['ram'])
                    report_path = case / 'client/report.json'
                    report = workload.load(report_path)
                    summary = workload.check(document, report)
                    if report.get('passed') is not True or report.get('transport') != 'rdma':
                        raise ValueError('passed real RDMA report required')
                    resource_summary = resources.summarize(sampler.rows)
                    if any(not resource_summary['roles'][role] for role in ('server', 'client')):
                        raise ValueError('both process resource observations required')
                    row['class_admissions'] = check_admissions(before, after, document, report)
                    row.update(summary=summary, server_delta=check_metrics(before, after, row, summary, row['data_dirs'], capacity_bytes=capacity_bytes),
                               resource_summary=resource_summary, sample_count=len(sampler.metrics.rows),
                               client_report_sha256=baseline.file_sha(report_path), state='passed')
            except BaseException as error:
                row.update(state='failed', error=f'{type(error).__name__}: {error}')
                try:
                    (case / 'failure.prom').write_text(baseline._scrape(12010))
                except Exception as scrape_error:
                    row['failure_scrape_error'] = str(scrape_error)
                raise
            finally:
                if server is not None:
                    try:
                        if server.poll() is not None:
                            raise RuntimeError('owned server exited before requested stop')
                        common.stop_owned(server)
                    except BaseException:
                        row['state'] = 'failed'
                        raise
                    finally:
                        row.update(server_exit=server.poll(), server_reaped=server.poll() is not None)
            quick.check_ports()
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
    parser.add_argument('--preset', choices=boundary.PRESETS, default='smoke')
    parser.add_argument('--steps', type=int)
    parser.add_argument('--capacity-bytes', type=int, choices=CAPACITIES, default=CAPACITY_BYTES)
    parser.add_argument('--max-reads', type=int, nargs='+', default=[1, 2, 4, 63])
    parser.add_argument('--combination', choices=['00', '01', '10', '11'], action='append')
    parser.add_argument('--reverse', action='store_true')
    args = parser.parse_args(argv)
    try:
        result = run(args.build, args.data_root, args.output, args.tag, preset=args.preset,
                     steps=args.steps, max_reads=args.max_reads, reverse=args.reverse, capacity_bytes=args.capacity_bytes,
                     combinations=[tuple(value == '1' for value in pair) for pair in args.combination]
                     if args.combination else COMBINATIONS)
        print(json.dumps(dict(passed=result['passed'], output=str(args.output))))
        return 0 if result['passed'] else 1
    except (OSError, ValueError, TypeError) as error:
        print('runtime matrix error: ' + str(error), file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
