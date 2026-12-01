#!/usr/bin/env python3
"""Freeze actual C++ disk routes and qualify a small, separate RDMA PUT store.

This is a validation tool, not a server launcher or cleanup authority. The caller
owns a fresh disk-ACK server, thermal guard, process deadline and lifecycle audit.
Qualification performs no GET and contributes no measurement denominator.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import prefix_delayed as workload
import run_runtime_matrix as runtime


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def _paths(dirs):
    if (len(dirs) != 3 or len(set(map(str, dirs))) != 3 or
            any(not Path(p).is_absolute() or str(Path(p)) != str(p) or
                '..' in Path(p).parts or ',' in str(p) for p in dirs)):
        raise ValueError('three canonical absolute server-visible paths required')
    return list(map(str, dirs))


def freeze_routes(helper, plan, dirs, output, *, weights=(10, 10, 10)):
    """Archive all identities and the actual C++ oracle output before native IO."""
    config = workload.validate(plan)
    dirs = _paths(dirs)
    if (len(weights) != 3 or any(type(w) is not int or not 1 <= w <= 64 for w in weights)):
        raise ValueError('three bounded integer disk weights required')
    helper = Path(helper).resolve(strict=True)
    helper_sha = _sha(helper.read_bytes())
    output = Path(output)
    output.mkdir(exist_ok=False)
    count = config['prefill'] + config['steps'] * config['arrival_batch']
    objects = [workload.object_for(plan, i) for i in range(count)]
    identities = b''.join(_encode(obj) + b'\n' for obj in objects)
    (output / 'identities.jsonl').write_bytes(identities)
    oracle_input = ''.join(obj['namespace_hex'] + ' ' + obj['key_hex'] + '\n' for obj in objects)
    command = [str(helper)] + [v for path, weight in zip(dirs, weights) for v in (path, str(weight))]
    result = subprocess.run(command, input=oracle_input, text=True, capture_output=True,
                            timeout=60, check=False)
    (output / 'oracle.stdout').write_text(result.stdout)
    (output / 'oracle.stderr').write_text(result.stderr)
    if result.returncode != 0 or result.stderr or _sha(helper.read_bytes()) != helper_sha:
        raise ValueError('actual C++ oracle failed or changed')
    lines = result.stdout.splitlines()
    if len(lines) != count:
        raise ValueError('incomplete C++ route map')
    mapping = bytearray()
    selected = []
    quotas = [0, 0, 0]
    filenames = set()
    for obj, line in zip(objects, lines):
        match = re.fullmatch(r'([012]) ([0-9a-f]{48})', line)
        if match is None or match[2] in filenames:
            raise ValueError('invalid or duplicate C++ filename/route')
        filenames.add(match[2])
        index = int(match[1])
        mapping.append(index)
        # A tiny same-size resident set cannot reach capacity and evict a key.
        if obj['length'] == 4096 and quotas[index] < 3:
            selected.append(dict(obj, disk_index=index, filename=match[2]))
            quotas[index] += 1
    if quotas != [3, 3, 3]:
        raise ValueError('insufficient qualification keys on each logical disk')
    (output / 'routes.bin').write_bytes(mapping)
    contract = dict(schema='dfkv-fixed-disk-route-v1', server_visible_paths=dirs,
                    weights=list(weights), plan_sha256=plan['sha256'], object_count=count,
                    key_identity_sha256=_sha(identities), map_sha256=_sha(mapping),
                    oracle_stdout_sha256=_sha(result.stdout.encode()), helper_sha256=helper_sha,
                    key_contract='production-ToBlockKey-Filename-ConHash',
                    qualification_scope='separate-store-nine-PUTs-no-GET-no-business-denominator')
    manifest = dict(contract, per_disk_object_counts=[mapping.count(i) for i in range(3)],
                    qualification_objects=selected)
    manifest['route_fingerprint'] = _sha(_encode(manifest))
    (output / 'routes.json').write_bytes(_encode(manifest) + b'\n')
    return manifest


def validate_manifest(manifest):
    fields = {'schema', 'server_visible_paths', 'weights', 'plan_sha256', 'object_count',
              'key_identity_sha256', 'map_sha256', 'oracle_stdout_sha256', 'helper_sha256',
              'key_contract', 'qualification_scope', 'per_disk_object_counts',
              'qualification_objects', 'route_fingerprint'}
    if not isinstance(manifest, dict) or set(manifest) != fields:
        raise ValueError('incomplete or unknown route manifest fields')
    if (manifest['schema'] != 'dfkv-fixed-disk-route-v1' or
            manifest['key_contract'] != 'production-ToBlockKey-Filename-ConHash' or
            manifest['qualification_scope'] != 'separate-store-nine-PUTs-no-GET-no-business-denominator'):
        raise ValueError('unsupported route/key/qualification contract')
    _paths(manifest['server_visible_paths'])
    if (type(manifest['weights']) is not list or len(manifest['weights']) != 3 or
            any(type(w) is not int or not 1 <= w <= 64 for w in manifest['weights']) or
            type(manifest['object_count']) is not int or not 12 <= manifest['object_count'] <= 200000):
        raise ValueError('invalid route weights/object count')
    for name in ('plan_sha256', 'key_identity_sha256', 'map_sha256', 'oracle_stdout_sha256',
                 'helper_sha256', 'route_fingerprint'):
        if not isinstance(manifest[name], str) or re.fullmatch('[0-9a-f]{64}', manifest[name]) is None:
            raise ValueError('invalid route SHA: ' + name)
    counts = manifest['per_disk_object_counts']
    if (type(counts) is not list or len(counts) != 3 or
            any(type(n) is not int or n < 3 for n in counts) or sum(counts) != manifest['object_count']):
        raise ValueError('invalid per-disk route counts')
    selected = manifest['qualification_objects']
    quotas = [0, 0, 0]
    seen = set()
    if type(selected) is not list or len(selected) != 9:
        raise ValueError('exactly nine qualification keys required')
    for obj in selected:
        if (not isinstance(obj, dict) or set(obj) != {'object_id', 'namespace_hex', 'key_hex',
                'generation', 'tokens', 'length', 'disk_index', 'filename'} or
                type(obj['object_id']) is not int or not 0 <= obj['object_id'] < manifest['object_count'] or
                obj['object_id'] in seen or type(obj['disk_index']) is not int or
                not 0 <= obj['disk_index'] < 3 or type(obj['length']) is not int or obj['length'] != 4096 or
                type(obj['generation']) is not int or obj['generation'] != 0 or
                type(obj['tokens']) is not int or obj['tokens'] not in (8, 16, 24, 32) or
                not isinstance(obj['filename'], str) or re.fullmatch('[0-9a-f]{48}', obj['filename']) is None or
                any(not isinstance(obj[k], str) or re.fullmatch('(?:[0-9a-f]{2})+', obj[k]) is None
                    for k in ('namespace_hex', 'key_hex'))):
            raise ValueError('invalid or duplicate qualification key')
        seen.add(obj['object_id'])
        quotas[obj['disk_index']] += 1
    contract = {k: v for k, v in manifest.items() if k != 'route_fingerprint'}
    if quotas != [3, 3, 3] or _sha(_encode(contract)) != manifest['route_fingerprint']:
        raise ValueError('invalid frozen route fingerprint or qualification distribution')


def check_pair(left, right):
    """Reject changed paths, keys, weights, plan, oracle or mapping, not just totals."""
    validate_manifest(left)
    validate_manifest(right)
    if left != right:
        raise ValueError('route/key/plan contract differs; pair must be re-registered')


def verify_route_files(manifest, plan, directory, helper):
    """Bind the manifest to every archived identity/map row and the actual helper."""
    validate_manifest(manifest)
    config = workload.validate(plan)
    directory = Path(directory)
    if (plan['sha256'] != manifest['plan_sha256'] or
            manifest['object_count'] != config['prefill'] + config['steps'] * config['arrival_batch'] or
            _sha(Path(helper).read_bytes()) != manifest['helper_sha256'] or
            workload.load(directory / 'routes.json') != manifest):
        raise ValueError('route plan/manifest/helper changed')
    identity_bytes = (directory / 'identities.jsonl').read_bytes()
    mapping = (directory / 'routes.bin').read_bytes()
    oracle_bytes = (directory / 'oracle.stdout').read_bytes()
    if (_sha(identity_bytes) != manifest['key_identity_sha256'] or
            _sha(mapping) != manifest['map_sha256'] or
            _sha(oracle_bytes) != manifest['oracle_stdout_sha256'] or
            (directory / 'oracle.stderr').read_bytes()):
        raise ValueError('frozen route artifact changed')
    identities, oracle = identity_bytes.splitlines(), oracle_bytes.decode('ascii').splitlines()
    count = manifest['object_count']
    if len(identities) != count or len(mapping) != count or len(oracle) != count:
        raise ValueError('incomplete frozen route artifacts')
    selected = {obj['object_id']: obj for obj in manifest['qualification_objects']}
    counts = [0, 0, 0]
    inputs = []
    for index, line in enumerate(identities):
        obj = workload.object_for(plan, index)
        inputs.append(obj['namespace_hex'] + ' ' + obj['key_hex'] + '\n')
        match = re.fullmatch(r'([012]) ([0-9a-f]{48})', oracle[index])
        if line != _encode(obj) or match is None or mapping[index] != int(match[1]):
            raise ValueError('frozen key/map/oracle row disagrees')
        counts[mapping[index]] += 1
        if index in selected and selected[index] != dict(obj, disk_index=mapping[index], filename=match[2]):
            raise ValueError('qualification key is not in the complete frozen C++ map')
    if counts != manifest['per_disk_object_counts']:
        raise ValueError('frozen per-disk count mismatch')
    # Re-run the pinned production oracle, not merely a self-consistent JSON.
    command = [str(Path(helper).resolve(strict=True))] + [
        value for path, weight in zip(manifest['server_visible_paths'], manifest['weights'])
        for value in (path, str(weight))]
    checked = subprocess.run(command, input=''.join(inputs), text=True,
                             capture_output=True, timeout=60, check=False)
    if (checked.returncode != 0 or checked.stderr or checked.stdout.encode() != oracle_bytes or
            _sha(Path(helper).read_bytes()) != manifest['helper_sha256']):
        raise ValueError('complete frozen map disagrees with actual production oracle')


def check_put_route(before, after, dirs, expected_index, length):
    """A single ACK in a fresh, unevictable probe must add exactly one resident."""
    if type(expected_index) is not int or not 0 <= expected_index < 3:
        raise ValueError('invalid logical disk index')
    dirs = _paths(dirs)
    labels = ['{disk=' + json.dumps(path, ensure_ascii=False) + '}' for path in dirs]
    old = runtime.mixed._rows(before, 'dfkv_disk_objects')
    new = runtime.mixed._rows(after, 'dfkv_disk_objects')
    if set(old) != set(labels) or set(new) != set(labels):
        raise ValueError('per-disk resident identity missing')
    if any(new[label] - old[label] != (1 if i == expected_index else 0)
           for i, label in enumerate(labels)):
        raise ValueError('actual server route differs from C++ oracle')
    for name, delta in (('dfkv_cache_put_total', 1), ('dfkv_bytes_written_total', length),
                        ('dfkv_slab_lifetime_read_success_total', 0), ('dfkv_cache_hit_total', 0),
                        ('dfkv_cache_miss_total', 0), ('dfkv_rdma_pull_requests_dispatched_total', 0),
                        ('dfkv_rdma_pull_requests_terminal_total', 0), ('dfkv_uring_reads_total', 0)):
        if runtime._delta(before, after, name) != delta:
            raise ValueError('qualification PUT/bytes/read denominator mismatch: ' + name)
    for text in (before, after):
        for name, value in (('dfkv_storage_healthy', 1), ('dfkv_slab_healthy', 1)):
            if runtime.mixed._rows(text, name) != {'': float(value)}:
                raise ValueError('qualification health/error mismatch: ' + name)
        # Errors are three op/status counter series, not a scalar health gauge.
        errors = {'{op="put",status="io"}': 0.0,
                  '{op="get",status="io"}': 0.0,
                  '{op="any",status="invalid"}': 0.0}
        if runtime.mixed._rows(text, 'dfkv_errors_total') != errors:
            raise ValueError('qualification error series missing, changed or nonzero')


def qualify(lib, members, plan, manifest, output, *, routes_directory=None, backend_factory=None, scrape=None, geometry_check=None):
    """Caller verifies startup; the selected geometry is checked at every scrape.

    geometry_check defaults to the historical zero-watermark runtime contract.
    A profile caller supplies its explicit checker; raw metrics are unchanged.
    """
    output = Path(output)
    output.mkdir(exist_ok=False)
    report = dict(passed=False, formal_ab=False, transport='rdma', qualification_only=True,
                  business_requests=0, puts=[], route_fingerprint=(manifest.get('route_fingerprint')
                  if isinstance(manifest, dict) else None))
    backend = None
    try:
        if routes_directory is None:
            raise ValueError('complete frozen route directory required')
        verify_route_files(manifest, plan, routes_directory, Path(lib).parent / 'dfkv_disk_route_probe')
        if backend_factory is None:
            sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'integration/common/src'))
            from disk_scenarios import load_library
            library = load_library(str(lib))
            backend_factory = lambda namespace: workload.RdmaBackend(library, members, namespace)
        if scrape is None:
            scrape = lambda: runtime.baseline._scrape(12010)
        before = scrape()
        (output / 'before.prom').write_text(before)
        if geometry_check is None:
            geometry_check = runtime.check_geometry
        if not callable(geometry_check):
            raise ValueError('geometry checker must be callable')
        geometry_check(before, manifest['server_visible_paths'], initial=True)
        namespace = bytes.fromhex(workload.object_for(plan, 0)['namespace_hex'])
        backend = backend_factory(namespace)
        if backend.transport != 'rdma':
            raise ValueError('qualification requires observed RDMA, no fallback')
        for index, selected in enumerate(manifest['qualification_objects']):
            obj = workload.object_for(plan, selected['object_id'])
            row = dict(object_id=obj['object_id'], disk_index=selected['disk_index'],
                       terminal='not_attempted')
            report['puts'].append(row)
            row['terminal'] = 'unknown'
            if backend.put(obj, workload.payload(plan, obj)) != 'ack':
                raise ValueError('qualification PUT did not ACK')
            row['terminal'] = 'ack'
            after = scrape()
            name = f'put-{index:02d}.prom'
            (output / name).write_text(after)
            row.update(metrics_file=name, metrics_sha256=_sha(after.encode()))
            geometry_check(after, manifest['server_visible_paths'])
            check_put_route(before, after, manifest['server_visible_paths'], selected['disk_index'], obj['length'])
            row['route_checked'] = True
            before = after
        if len(report['puts']) != 9:
            raise ValueError('exactly nine qualification PUTs required')
        report['passed'] = True
    except BaseException as error:
        report['error'] = f'{type(error).__name__}: {error}'
        raise
    finally:
        try:
            if backend is not None:
                backend.close()
            report['client_closed'] = backend is not None
        except BaseException as error:
            report.update(passed=False, close_error=f'{type(error).__name__}: {error}')
            raise
        finally:
            (output / 'report.json').write_bytes(_encode(report) + b'\n')
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--helper', type=Path, required=True)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--dir', action='append', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    result = freeze_routes(args.helper, workload.load(args.plan), args.dir, args.output)
    print(json.dumps(dict(route_fingerprint=result['route_fingerprint'], objects=result['object_count'])))
    return 0


if __name__ == '__main__':
    sys.exit(main())
