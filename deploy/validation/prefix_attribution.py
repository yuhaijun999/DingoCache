#!/usr/bin/env python3
"""Offline first-break attribution; never reads a service or changes cache heat.

ACK history is not a resident-generation history. A first miss does not reveal
whether the unattempted suffix is resident. This tool deliberately emits no
per-victim score, causal eviction reason, or suffix-residency estimate.
"""
import argparse
from collections import Counter, deque
import hashlib
import json
from pathlib import Path

import prefix_delayed as workload
from eviction_trace import encode


def analyze(plan, report, *, window_sec=180):
    if type(window_sec) is not int or window_sec not in (15, 30, 60, 180):
        raise ValueError('analysis window must be 15, 30, 60 or 180 seconds')
    summary = workload.check(plan, report)
    if report.get('passed') is not True:
        raise ValueError('failed/unknown ledger is not an attribution sample')
    last_ack, last_hit, miss_counts = {}, {}, Counter()
    recent = deque()
    recent_objects = recent_bytes = 0
    misses = {}
    for event_index, event in enumerate(report['events']):
        cutoff = event['started_ns'] - window_sec * workload.NS
        while recent and recent[0][0] <= cutoff:
            _, objects, size = recent.popleft()
            recent_objects -= objects
            recent_bytes -= size
        if event['op'] == 'put':
            # check() and passed above exclude unknown/failed native terminals.
            size = sum(workload.object_for(plan, i)['length'] for i in event['ids'])
            recent.append((event['finished_ns'], len(event['ids']), size))
            recent_objects += len(event['ids'])
            recent_bytes += size
            for identity in event['ids']:
                last_ack[identity] = event
        elif event['status'] == 'hit':
            last_hit[event['ids'][0]] = event['finished_ns']
        else:
            identity = event['ids'][0]
            ack = last_ack.get(identity)
            if ack is None:
                raise ValueError('miss without a preceding acknowledged write')
            miss_counts[identity] += 1
            misses[event_index] = dict(
                object_id=identity,
                prior_successful_get=identity in last_hit,
                object_first_miss=miss_counts[identity] == 1,
                last_ack_kind=ack['kind'],
                # Both endpoints bound time since the last ACK call. They are
                # NOT time since NEW admission or since physical eviction.
                since_ack_call_ns_lower=event['started_ns'] - ack['finished_ns'],
                since_ack_call_ns_upper=event['finished_ns'] - ack['started_ns'],
                recent_logical_ack_objects=recent_objects,
                recent_logical_ack_payload_bytes=recent_bytes)
    groups = {}
    details = []
    planned_states = Counter()
    for request_index, request in enumerate(report['requests']):
        if request['kind'] == 'warmup':
            continue
        planned_states[request['state']] += 1
        if request['state'] != 'completed':
            continue
        group = request['kind'] + ':' + str(request.get('delay_sec'))
        counts = groups.setdefault(group, Counter())
        counts['completed'] += 1
        counts['target_tokens'] += request['target_tokens']
        counts['usable_tokens'] += request['usable_tokens']
        counts['refill_put_acks'] += request['refill_put_acks']
        counts['refill_payload_bytes'] += request['refill_payload_bytes']
        ids = request['object_ids']
        boundary = request['first_unconfirmed_block']
        if boundary == len(ids):
            counts['full_prefix'] += 1
            continue
        event_index = request['event_start'] + boundary
        witness = misses[event_index]
        if witness['object_id'] != ids[boundary]:
            raise ValueError('first-break event/object mismatch')
        first_tokens = workload.object_for(plan, ids[boundary])['tokens']
        suffix_tokens = sum(workload.object_for(plan, i)['tokens'] for i in ids[boundary + 1:])
        counts['first_misses'] += 1
        counts['first_misses_with_prior_hit'] += witness['prior_successful_get']
        counts['repeat_first_breaks'] += not witness['object_first_miss']
        counts['known_missing_block_tokens'] += first_tokens
        counts['unobserved_suffix_tokens'] += suffix_tokens
        counts['unobserved_suffix_objects'] += len(ids) - boundary - 1
        counts['break_position_' + str(boundary)] += 1
        if request['target_tokens'] - request['usable_tokens'] != first_tokens + suffix_tokens:
            raise ValueError('prefix loss partition mismatch')
        details.append(dict(request_index=request_index, group=group,
                            position=boundary, **witness))
    if sum(planned_states.values()) != summary['planned_requests']:
        raise ValueError('full planned denominator mismatch')
    return dict(schema='dfkv-prefix-first-break-attribution-v1',
                transport=report['transport'], formal_ab=False,
                plan_sha256=plan['sha256'],
                report_sha256=hashlib.sha256(encode(report)).hexdigest(),
                analysis_window_sec=window_sec,
                planned_states=dict(sorted(planned_states.items())),
                groups={key: dict(sorted(value.items())) for key, value in sorted(groups.items())},
                first_breaks=details,
                limits=[
                    'First miss is observed; exact eviction time/victim score/reason is unobserved.',
                    'Unattempted suffix residency is unknown, not wasted resident bytes.',
                    'Recent logical ACK traffic is not resident new-write protected occupancy.',
                    'ACK may keep an existing resident; no generation or NEW inference.',
                    'Changing P also changes early-read cutoff and read-window accounting.',
                    'No extra GET probes, production tuning, engine adoption or TTFT.'])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--window-sec', type=int, choices=(15, 30, 60, 180), default=180)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    result = analyze(workload.load(args.plan), workload.load(args.report), window_sec=args.window_sec)
    with args.output.open('x') as stream:
        json.dump(result, stream, indent=2, allow_nan=False)
        stream.write('\n')
    print(json.dumps(dict(output=str(args.output), first_breaks=len(result['first_breaks']))))


if __name__ == '__main__':
    main()
