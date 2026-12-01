"""Explicit default-score profiles for fixed-route diagnostic validation.

Historical matrix checks remain unchanged. These checks inspect original startup
and metric text; no canonicalization makes a new profile pass an old oracle.
"""
import json
import re

import run_runtime_matrix as runtime

PROFILES = ('class-default', 'watermark-default', 'combined-default')
SCORES = dict(DFKV_SLAB_LIFE_BASE_SEC='604800', DFKV_SLAB_LIFE_READ_BONUS_SEC='302400',
              DFKV_SLAB_LIFE_MAX_READS='2', DFKV_SLAB_PROTECT_SEC='180',
              DFKV_SLAB_PROTECT_SLOWDOWN='4', DFKV_SLAB_KEEP_SCORE_SEC='475200',
              DFKV_SLAB_BUCKET_SEC='43200', DFKV_SLAB_BUCKET_COUNT='24',
              DFKV_SLAB_PROTECT_BOOST_SEC='1209600')


def settings(row):
    profile = row.get('validation_profile')
    if profile not in PROFILES:
        raise ValueError('unknown explicit validation profile')
    if row.get('policy') not in ('legacy', 'lifetime') or row.get('max_reads') != (2 if row.get('policy') == 'lifetime' else None):
        raise ValueError('default-score profile requires explicit policy and MAX_READS=2')
    if row.get('ram') is not False or row.get('coalescer') is not False:
        raise ValueError('default-score profiles require RAM/coalescer OFF')
    if 'protect_sec' in row:
        raise ValueError('default-score profiles cannot override protection')
    return (0, 0, 0) if profile == 'class-default' else (88, 92, 50)


def environment(row):
    low, high, reclaim = settings(row)
    env = runtime.environment(row)
    env.update(SCORES)
    env.update(DFKV_SLAB_EVICT_LOW_PCT=str(low), DFKV_SLAB_EVICT_HIGH_PCT=str(high),
               DFKV_SLAB_RECLAIM_MS=str(reclaim), DFKV_DISK_HASH_WEIGHT='10',
               DFKV_SLAB_EVICT_MAX_VICTIMS_PER_TICK='256')
    return env


def check_startup(text, row):
    env = environment(row)
    expected = dict(DFKV_PUT_ACK_MODE='disk', DFKV_SERVER_URING='on',
                    DFKV_RAM_TIER='off', DFKV_READ_COALESCE='off',
                    disk_eviction_requested=row['policy'],
                    disk_eviction_effective=row['policy'], DFKV_DISK_HASH_WEIGHT='10')
    for name in ('DFKV_SLAB_EVICT_LOW_PCT', 'DFKV_SLAB_EVICT_HIGH_PCT', 'DFKV_SLAB_RECLAIM_MS',
                 'DFKV_SLAB_EVICT_MAX_VICTIMS_PER_TICK'):
        expected[name] = env[name]
    expected.update({name: value if row['policy'] == 'lifetime' else 'inactive'
                     for name, value in SCORES.items()})
    for name, value in expected.items():
        actual = re.findall(r'\b' + re.escape(name) + r'\s*=\s*(\S+)\s+\([^\n]*\)', text)
        if actual != [value]:
            raise ValueError('effective default-profile startup mismatch: ' + name)


def check_geometry(text, dirs, row, capacity_bytes=runtime.CAPACITY_BYTES, *, initial=False):
    """Read actual disk identities/capacities; never mutate another oracle."""
    runtime.check_capacity(capacity_bytes)
    if len(dirs) != 3 or len(set(map(str, dirs))) != 3:
        raise ValueError('three distinct disk identities required')
    objects = runtime.mixed._rows(text, 'dfkv_disk_objects')
    expected = {'{disk=' + json.dumps(str(path), ensure_ascii=False) + '}' for path in dirs}
    if set(objects) != expected or (initial and any(objects.values())):
        raise ValueError('disk identity or initial object count mismatch')
    labels = {'{disk=' + json.dumps(str(path), ensure_ascii=False) + ',disk_index="' + str(index) + '"}'
              for index, path in enumerate(dirs)}
    low, high, reclaim = settings(row)
    disk_bytes = capacity_bytes // 3
    for suffix, wanted in [('capacity_bytes', disk_bytes),
                           ('watermark_high_bytes', disk_bytes // 100 * high),
                           ('watermark_low_bytes', disk_bytes // 100 * low),
                           ('reclaim_interval_ms', reclaim)]:
        rows = runtime.mixed._rows(text, 'dfkv_slab_disk_' + suffix)
        if set(rows) != labels or any(value != wanted for value in rows.values()):
            raise ValueError('actual geometry mismatch: ' + suffix)
    if initial:
        for name in ('dfkv_cache_put_total', 'dfkv_bytes_written_total', 'dfkv_evictions_total',
                     'dfkv_rdma_pull_requests_dispatched_total', 'dfkv_rdma_pull_requests_terminal_total',
                     'dfkv_uring_reads_total', 'dfkv_uring_completions_total',
                     'dfkv_slab_watermark_evictions_total', 'dfkv_slab_watermark_freed_slot_bytes_total',
                     'dfkv_slab_watermark_freed_payload_bytes_total',
                     'dfkv_slab_disk_watermark_high_observations_total'):
            if runtime.quick.total(text, name) != 0:
                raise ValueError('nonempty initial counter: ' + name)

def check_metrics(before, after, row, summary, dirs, *, capacity_bytes=runtime.CAPACITY_BYTES):
    """No substitution of logical heat, RAM hits, physical I/O or raw metrics."""
    check_geometry(before, dirs, row, capacity_bytes, initial=True)
    check_geometry(after, dirs, row, capacity_bytes)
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
    deltas = {name: runtime._delta(before, after, name) for name in expected}
    if deltas != expected:
        raise ValueError('native/logical counter denominator mismatch')
    old, new = (runtime.mixed._rows(text, 'dfkv_rdma_pull_requests_terminal_total') for text in (before, after))
    for label, value in new.items():
        wanted = (counts['get_hits'] if label == '{path="uring",result="success_nonempty"}' else
                  counts['get_misses'] if label == '{path="uring",result="not_found"}' else 0)
        if value - old[label] != wanted:
            raise ValueError('unexpected RDMA terminal path/result')
    for label in ('{path="uring",result="success_nonempty"}', '{path="uring",result="not_found"}'):
        if label not in new:
            raise ValueError('missing RDMA terminal result identity')
    for name in ('dfkv_storage_healthy', 'dfkv_slab_healthy'):
        if runtime.mixed._rows(after, name) != {'': 1.0}:
            raise ValueError('unhealthy storage')
    for name in ('dfkv_errors_total', 'dfkv_slab_metadata_ops_errors_total',
                 'dfkv_uring_init_fallbacks_total', 'dfkv_uring_inflight',
                 'dfkv_rdma_pull_decided_responses_unposted_total'):
        if (not runtime.mixed._rows(before, name) or not runtime.mixed._rows(after, name)):
            raise ValueError('required error family absent')
        if any(value != 0 for text in (before, after) for value in runtime.mixed._rows(text, name).values()):
            raise ValueError('error, fallback, unsettled or unposted response')
    physical = runtime._delta(before, after, 'dfkv_uring_reads_total')
    if physical != runtime._delta(before, after, 'dfkv_uring_completions_total') or not 0 < physical <= counts['get_hits']:
        raise ValueError('invalid physical read completion denominator')
    ram_hits = runtime._delta(before, after, 'dfkv_ram_hit_total') if row['ram'] else 0
    if physical + ram_hits != counts['get_hits']:
        raise ValueError('serial RAM/physical read partition mismatch')
    if any(line.startswith('dfkv_ram_arena_bytes') for line in after.splitlines()):
        raise ValueError('RAM disabled but RAM metrics present')
    heat = {}
    if row['policy'] == 'lifetime':
        heat = {suffix: runtime._delta(before, after, 'dfkv_slab_lifetime_read_source_' + suffix + '_total')
                for suffix in runtime.SOURCES}
        transport = {suffix: runtime._delta(before, after, 'dfkv_slab_lifetime_read_transport_' + suffix + '_total')
                     for suffix in runtime.TRANSPORTS}
        fallback = {suffix: runtime._delta(before, after, 'dfkv_slab_lifetime_read_transport_fallback_' + suffix + '_total')
                    for suffix in runtime.FALLBACKS}
        if (sum(heat.values()) != counts['get_hits'] or heat['transport_grant'] != counts['get_hits'] or
                sum(transport.values()) != counts['get_hits'] or sum(fallback.values()) != transport['synchronous_fallback'] or
                transport['unclassified'] or fallback['unclassified'] or
                transport['disk_staging'] + transport['disk_to_ram'] != physical or
                transport['ram_hit'] != ram_hits or transport['published_follower'] or transport['synchronous_fallback']):
            raise ValueError('logical heat source/transport partition mismatch')
        outcomes = {suffix: runtime._delta(before, after, 'dfkv_slab_lifetime_read_' + suffix + '_total')
                    for suffix in runtime.OUTCOMES}
        if (sum(outcomes.values()) != counts['get_hits'] or not outcomes['applied'] or
                any(outcomes[name] for name in ('clock_hard_exhausted', 'io_unhealthy', 'state_unavailable'))):
            raise ValueError('heat outcome conservation or unavailable state')
        heat = dict(sources=heat, transport=transport, fallback=fallback, outcomes=outcomes)
    convoy = {suffix: runtime._delta(before, after, 'dfkv_' + suffix + '_total') for suffix in
              ('read_coalesce_leaders', 'read_coalesced', 'read_coalesce_timeouts', 'read_coalesce_recur')}
    if not row['coalescer'] and any(convoy.values()):
        raise ValueError('disabled coalescer activity')
    if row['coalescer'] and convoy['read_coalesce_leaders'] <= 0:
        raise ValueError('enabled coalescer has no leader activity')
    routes = {name: runtime._delta(before, after, name) for name in
              ('dfkv_evictions_total', 'dfkv_slab_watermark_evictions_total',
               'dfkv_slab_reclaimed_total', 'dfkv_slab_extent_steals_total')}
    required_missing = []
    if routes['dfkv_evictions_total'] <= 0:
        required_missing.append('any_eviction')
    water = routes['dfkv_slab_watermark_evictions_total']
    background = routes['dfkv_slab_reclaimed_total']
    donor = routes['dfkv_slab_extent_steals_total']
    if row['validation_profile'] == 'class-default':
        if water or background:
            raise ValueError('class-only profile has competing global/background reclaim')
    elif water <= 0:
        required_missing.append('watermark')
    # Configuration cannot disable just background class work while keeping
    # watermarks: the same reclaim thread runs both. Never claim isolation
    # from the requested profile name alone.
    class_victims = runtime._delta(before, after, 'dfkv_slab_lifetime_class_victims_total')
    branches = dict(watermark=water, background=background, donor_extents=donor,
                    lifetime_foreground_class=class_victims)
    isolation = ('not_observed' if not water else
                 'mixed' if background or donor or class_victims or
                 routes['dfkv_evictions_total'] != water else
                 'watermark_only_observed')
    return dict(logical=deltas, physical_uring_reads=physical, ram_hits=ram_hits,
                logical_heat=heat, coalescer=convoy, routes=routes,
                correctness_passed=True, coverage_passed=not required_missing,
                required_missing=required_missing,
                optional_missing=[name for name, value in (('donor',donor),('background',background)) if not value],
                observed_branches=branches, watermark_isolation=isolation,
                scope='serial-config-paths-not-concurrent-convoy-or-production-benefit')
