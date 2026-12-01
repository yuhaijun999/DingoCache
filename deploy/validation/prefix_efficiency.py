#!/usr/bin/env python3
"""Observed serial-replay costs, not pure eviction timing or saturation capacity."""
import math

import prefix_delayed as workload


def distribution(values):
    """Nearest-rank percentiles; empty observations are missing, never zero."""
    if not values:
        return dict(samples=0, total_ns=0, p50_ns=None, p95_ns=None,
                    p99_ns=None, max_ns=None)
    if any(type(value) is not int or value < 0 for value in values):
        raise ValueError('nonnegative integer nanoseconds required')
    values = sorted(values)
    return dict(samples=len(values), total_ns=sum(values),
                **{'p'+str(p)+'_ns': values[math.ceil(len(values)*p/100)-1]
                   for p in (50,95,99)}, max_ns=values[-1])


def summarize(plan, ledger):
    """Validate all payload/accounting first; retain unsuccessful work as errors.

    Operation duration is the existing backend-call interval, excluding payload
    preparation and post-call hashing; PUT duration is per batch, not per object.
    Prefix intervals include intermediate Python gaps, but exclude the first
    payload preparation and last post-call hash. Lookup stops at the first miss;
    refill-inclusive duration is separate. None is pure eviction timing.
    """
    summary = workload.check(plan, ledger)
    if ledger['passed'] is not True:
        raise ValueError('failed replay cannot be a successful cost sample')
    start, cutoff = ledger['measurement_started_ns'], ledger['cutoff_ns']
    events = ledger['events']
    operations, requests = {}, {}
    boundary_crossings = 0
    for event in events:
        if not start <= event['started_ns'] < cutoff:
            continue
        if event['finished_ns'] > cutoff:
            boundary_crossings += 1
        key = event['op']+':'+event['kind']+':'+event['status']
        operations.setdefault(key, []).append(event['finished_ns']-event['started_ns'])
    for row in ledger['requests']:
        if row['kind'] == 'warmup' or row['state'] != 'completed':
            continue
        selected = events[row['event_start']:row['event_end']]
        gets = [event for event in selected if event['op'] == 'get']
        if not gets:
            raise ValueError('completed prefix request has no GET')
        group = row['kind']+':'+('full' if row['usable_tokens'] == row['target_tokens'] else 'partial')
        observations = requests.setdefault(group, dict(lookup=[], including_refill=[]))
        observations['lookup'].append(gets[-1]['finished_ns']-gets[0]['started_ns'])
        observations['including_refill'].append(selected[-1]['finished_ns']-gets[0]['started_ns'])
    duration_ns = cutoff-start
    if duration_ns <= 0:
        raise ValueError('positive measurement window required')
    return dict(schema='dfkv-prefix-observed-efficiency-v1', formal_ab=False,
        plan_sha256=plan['sha256'], ledger_sha256=ledger['sha256'],
        measurement_duration_ns=duration_ns,
        operations={key: distribution(values) for key, values in sorted(operations.items())},
        prefix_requests={key: {name: distribution(values) for name, values in groups.items()}
                         for key, groups in sorted(requests.items())},
        operations_finishing_after_cutoff=boundary_crossings,
        business_completed_requests=summary['completed_requests'],
        limitations=['serial nonsaturating client, not peak concurrency or capacity',
                     'backend-call intervals include network/IO but exclude payload preparation and post-call hashing',
                     'prefix intervals exclude first preparation and final hash, include intermediate Python gaps',
                     'whole-request populations depend on outcomes; report their counts',
                     'no inference engine adoption or TTFT measurement'])
