#!/usr/bin/env python3
"""Validate matched-work allocator observations; never assert policy superiority."""
import argparse
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET

from prefix_efficiency import distribution


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON observation field')
        result[key] = value
    return result


def summarize(xml_bytes):
    root = ET.fromstring(xml_bytes)
    if any(node.tag in ('failure', 'error', 'skipped') for node in root.iter()):
        raise ValueError('failed XML cannot be cost evidence')
    for node in root.iter():
        if node.tag in ('testsuite', 'testsuites'):
            for key in ('failures', 'errors', 'disabled', 'skipped'):
                if key in node.attrib and int(node.get(key)) != 0:
                    raise ValueError('nonzero XML failure/disabled count')
            if ('tests' in node.attrib and
                    int(node.get('tests')) != len(node.findall('.//testcase'))):
                raise ValueError('XML test count mismatch')
    cases = root.findall('.//testcase')
    if (len(cases) != 4 or
            any(case.find(kind) is not None for case in cases
                for kind in ('failure', 'error', 'skipped'))):
        raise ValueError('four successful equal-work regression cases required')
    expected_cases = {'CounterbalancedCostMatrix', 'FloorStopsSecondMigration',
                      'AllDonorsPinnedForbidPersistence',
                      'FailedPersistenceKeepsEveryResident'}
    if ({case.get('name') for case in cases} != expected_cases or
            any(case.get('classname') != 'SlabDonorEqualWork' for case in cases)):
        raise ValueError('unexpected regression identity')
    if any(case.get('status') not in (None, 'run') or
           case.get('result') not in (None, 'completed') for case in cases):
        raise ValueError('unexecuted XML case')
    matrix = next(case for case in cases
                  if case.get('name') == 'CounterbalancedCostMatrix')
    properties = matrix.findall('./properties/property')
    if len(properties) != 48:
        raise ValueError('all 48 counterbalanced observations required')
    rows, seen = [], set()
    fields = {'policy', 'hot', 'pair', 'position', 'elapsed_ns', 'residents',
              'slot_bytes', 'payload_bytes', 'persistence_callbacks',
              'victim_id_sum', 'selected_extent', 'hot_retained'}
    expected_order = [(hot, pair, position) for hot in (0, 1)
                      for pair in range(12) for position in (0, 1)]
    for prop, expected_identity in zip(properties, expected_order):
        row = json.loads(prop.attrib['value'], object_pairs_hook=_unique_object)
        if (set(row) != fields or
                any(type(value) is not int for key, value in row.items()
                    if key != 'policy')):
            raise ValueError('invalid observation types/fields')
        hot, pair, position = row['hot'], row['pair'], row['position']
        identity = (hot, pair, position)
        policy = 'lifetime' if position ^ (pair & 1) else 'legacy'
        if (hot not in (0, 1) or not 0 <= pair < 12 or
                position not in (0, 1) or identity in seen or identity != expected_identity or
                prop.get('name') != f'sample_{hot}_{pair}_{position}' or
                row['policy'] != policy):
            raise ValueError('counterbalanced identity/order mismatch')
        seen.add(identity)
        extent = row['selected_extent']
        if (not 0 <= extent < 9 or row['elapsed_ns'] < 0 or
                row['residents'] != 1024 or row['slot_bytes'] != 2**30 or
                row['payload_bytes'] != 1024*4096 or
                row['persistence_callbacks'] != 1 or
                row['victim_id_sum'] != 1024*(extent*1024)+1023*1024//2 or
                row['hot_retained'] != (1024 if hot and extent != 0 else 0)):
            raise ValueError('equal-work or selected-resident conservation failed')
        rows.append(row)
    populations = {}
    for hot in (0, 1):
        groups = {}
        for policy in ('legacy', 'lifetime'):
            selected = [r for r in rows if r['hot'] == hot and
                        r['policy'] == policy]
            groups[policy] = dict(
                elapsed=distribution([r['elapsed_ns'] for r in selected]),
                hot_retained=sum(r['hot_retained'] for r in selected),
                initial_hot_residents=12*1024 if hot else 0,
                selected_extents=[r['selected_extent'] for r in selected])
        populations['mixed' if hot else 'cold'] = groups
    return dict(schema='dfkv-donor-equal-work-cost-v1', formal_ab=False,
                xml_sha256=hashlib.sha256(xml_bytes).hexdigest(),
                samples=len(rows), populations=populations, observations=rows,
                limitations=[
                    'synthetic restored allocator, fixed elapsed185s',
                    'inclusive operation wall time, not pure selection or CPU',
                    'successful no-op persistence, no actual disk or RDMA IO',
                    'identical occupancy/release counts, not identical victims',
                    'no production throughput or native prefix-benefit claim',
                    'budget fallback and saturation are not exercised'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--xml', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    result = summarize(args.xml.read_bytes())
    with args.output.open('x') as output:
        output.write(json.dumps(result, indent=2)+'\n')


if __name__ == '__main__':
    main()
