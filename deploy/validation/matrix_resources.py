#!/usr/bin/env python3
"""Read-only resource observations and conservative caller-sized preflight.

These gauges are overlapping views, not an additive total-MR/allocation account.
A successful preflight is a point-in-time budget check, not a reservation or an
ownership, mount/backing, cgroup-limit, or thermal-safety proof.
"""
import os
from pathlib import Path
import re
import time

import boundary_resources

# All selected gauges are emitted as uint64_t by the current server/client.
SERVER_GAUGES = {
    'dfkv_rdma_recv_segment_bytes': ('bytes', 'Committed receive-pool backing, not all registered bytes.'),
    'dfkv_rdma_recv_segment_max_bytes': ('bytes', 'Receive-pool hard commit budget.'),
    'dfkv_rdma_recv_segment_chunks': ('count', 'Committed receive-pool chunks.'),
    'dfkv_rdma_recv_segment_used_bytes': ('bytes', 'Leases inside committed backing, including staging.'),
    'dfkv_rdma_recv_segment_free_bytes': ('bytes', 'Unleased committed backing, including staging reserve.'),
    'dfkv_rdma_recv_segment_staging_reserved_bytes': ('bytes', 'Staging subset of committed backing.'),
    'dfkv_rdma_recv_segment_staging_reserved_free_bytes': ('bytes', 'Free subset of staging reserve.'),
    'dfkv_rdma_recv_segment_registered_rails': ('count', 'Rails registering the initial chunk, not all MR count.'),
    'dfkv_rdma_rails_initialized': ('count', 'Initialized server rail anchors.'),
    'dfkv_rdma_dynamic_get_mr_active': ('count', 'Live exact dynamic READ registrations, not their bytes.'),
    'dfkv_rdma_dynamic_get_bytes_active': ('bytes', 'Receive-pool staging subset for dynamic GET.'),
    'dfkv_rdma_leaseput_bytes_active': ('bytes', 'Receive-pool staging subset for leased PUT.'),
    'dfkv_rdma_connection_bytes': ('bytes', 'Connection/staging lease views inside receive backing.'),
}
RAM_GAUGES = {
    'dfkv_ram_budget_bytes': ('bytes', 'Total arena plus dedicated RAM budget.'),
    'dfkv_ram_arena_bytes': ('bytes', 'Fixed arena reservation; startup registers this arena.'),
    'dfkv_ram_large_budget_bytes': ('bytes', 'Dedicated reserve inside total RAM budget.'),
    'dfkv_ram_used_bytes': ('bytes', 'Resident slot plus dedicated allocation bytes.'),
    'dfkv_ram_large_used_bytes': ('bytes', 'Dedicated allocation subset of RAM used bytes.'),
}
CLIENT_GAUGES = {
    'dfkv_rdma_client_mr_regions': ('count', 'Successfully published host-pool MR regions.'),
    'dfkv_rdma_client_mr_registered_bytes': ('bytes', 'Published host-pool declarations, not all active MR bytes.'),
    'dfkv_rdma_client_pool_mr_active_registrations': ('count', 'Live shared-PD pool MR generations.'),
    'dfkv_rdma_client_transient_user_mr_active': ('count', 'Live one-shot out-of-pool user registrations.'),
    'dfkv_rdma_client_registered_slot_bytes_budget': ('bytes', 'Endpoint receive/pull admission accounting, not MR total.'),
}
LIMITATIONS = [
    'Gauges overlap; do not sum receive backing, leases, RAM budget and used bytes.',
    'No complete server/client MR byte total is exported by these gauges.',
    'Published client host-pool declarations omit other MR classes and old generations.',
    'Registered rails cannot be multiplied by backing bytes to infer all live registrations.',
    'RSS and VmLck are process observations, not total registered-memory accounting.',
    'Separate process peaks are not simultaneous sums; samples can miss short-lived peaks.',
    'Prometheus fields are sequential observations, not an atomic resource transaction.',
]
_LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\\n]|\\[\\"n])*)"')


def _labels(raw):
    if not raw:
        return {}
    values, position = {}, 1
    while position < len(raw) - 1:
        match = _LABEL.match(raw, position)
        if match is None or match[1] in values:
            raise ValueError('invalid or duplicate metric label')
        values[match[1]] = match[2]  # Keep escaped label values; no lossy decoding.
        position = match.end()
        if position == len(raw) - 1:
            break
        if raw[position] != ',':
            raise ValueError('invalid metric label separator')
        position += 1
        if position == len(raw) - 1:
            raise ValueError('trailing metric label separator')
    if not values or raw[-1:] != '}':
        raise ValueError('empty or invalid metric labels')
    return values


def _observe(text, catalog, expected_labels):
    if not isinstance(text, str):
        raise ValueError('metric text required')
    observed = {}
    for name, (unit, meaning) in catalog.items():
        rows = []
        types = []
        for line in text.splitlines():
            if line.startswith('# TYPE ' + name + ' '):
                types.append(line)
            if not re.match(r'^' + re.escape(name) + r'(?=[{\s]|$)', line):
                continue
            match = re.fullmatch(re.escape(name) + r'(\{.*\})?[ \t]+([0-9]+)', line)
            if match is None:
                raise ValueError('nonintegral, negative, nonfinite or malformed gauge: ' + name)
            raw_labels, raw_value = match[1] or '', match[2]
            rows.append(dict(labels=raw_labels, label_values=_labels(raw_labels),
                             raw_value=raw_value, value=int(raw_value)))
        if types != ['# TYPE ' + name + ' gauge']:
            raise ValueError('missing, duplicate or nongauge TYPE: ' + name)
        labels = [row['labels'] for row in rows]
        if not rows or len(set(labels)) != len(labels):
            raise ValueError('missing or duplicate gauge: ' + name)
        if expected_labels is not None and name in expected_labels:
            if set(labels) != set(expected_labels[name]):
                raise ValueError('gauge label identity mismatch: ' + name)
        observed[name] = dict(unit=unit, meaning=meaning, samples=rows)
    return observed


def snapshot(text, *, ram_enabled, process_rows=None):
    """Strict current-binary server gauge contract; retain labels/raw integers.

    RAM-disabled metrics are absent, not zero. When RAM is enabled its five byte
    families must each have the same one node/group identity (or be unlabelled).
    Optional process rows use the existing exact PID/starttime /proc contract.
    """
    if type(ram_enabled) is not bool:
        raise ValueError('ram_enabled must be bool')
    expected = {name: ('',) for name in SERVER_GAUGES}
    expected['dfkv_rdma_connection_bytes'] = (
        '{class="data"}', '{class="control"}', '{class="lease_put_inflight"}')
    gauges = _observe(text, SERVER_GAUGES, expected)
    if ram_enabled:
        ram = _observe(text, RAM_GAUGES, None)
        identity = None
        for name, family in ram.items():
            if len(family['samples']) != 1:
                raise ValueError('one RAM node identity required: ' + name)
            row = family['samples'][0]
            if set(row['label_values']) not in (set(), {'node', 'group'}):
                raise ValueError('unexpected RAM identity labels: ' + name)
            if identity is not None and identity != row['labels']:
                raise ValueError('RAM node identity changed between gauges')
            identity = row['labels']
        gauges.update(ram)
    elif any(re.search(r'^' + re.escape(name) + r'(?=[{\s]|$)', text, re.MULTILINE)
             for name in RAM_GAUGES):
        raise ValueError('RAM byte gauges present while RAM disabled')
    result = dict(scope='server-observable-gauges-not-total-MR', ram_enabled=ram_enabled,
                  ram_metrics='measured' if ram_enabled else 'absent-by-disabled-contract',
                  gauges=gauges, total_mr_bytes=None, limitations=list(LIMITATIONS))
    if process_rows is not None:
        result['process_observations'] = boundary_resources.summarize(process_rows)
    return result


def client_snapshot(text):
    """Use the actual client C-ABI metrics snapshot, never server /metrics."""
    expected = {name: ('',) for name in CLIENT_GAUGES}
    expected['dfkv_rdma_client_registered_slot_bytes_budget'] = ('{kind="used"}', '{kind="limit"}')
    return dict(scope='client-observable-gauges-not-total-MR',
                gauges=_observe(text, CLIENT_GAUGES, expected), total_mr_bytes=None,
                limitations=list(LIMITATIONS))


def _bytes(name, value):
    if type(value) is not int or value < 0:
        raise ValueError(name + ' must be nonnegative integer bytes')
    return value


def preflight(roots, *, memory_required_bytes, memory_reserve_bytes,
              disk_required_bytes, disk_reserve_bytes, meminfo_path='/proc/meminfo'):
    """Read MemAvailable/statvfs only; caller must stop unless passed is true.

    disk_required_bytes is the additional requirement PER ROOT; roots sharing a
    st_dev share one free-space pool and one reserve. Caller estimates must cover
    payload, metadata, logs, archive growth and all concurrent processes. This
    helper cannot infer target requirements or reserve resources against races.
    """
    for name, value in (('memory_required_bytes', memory_required_bytes),
                        ('memory_reserve_bytes', memory_reserve_bytes),
                        ('disk_required_bytes', disk_required_bytes),
                        ('disk_reserve_bytes', disk_reserve_bytes)):
        _bytes(name, value)
    if not isinstance(roots, (list, tuple)) or not roots:
        raise ValueError('nonempty root sequence required')
    begin = time.monotonic()
    text = Path(meminfo_path).read_text()
    available = re.findall(r'^MemAvailable:[ \t]+([0-9]+) kB[ \t]*$', text, re.MULTILINE)
    if len(available) != 1:
        raise ValueError('missing, duplicate or invalid MemAvailable kB')
    memory_available = int(available[0]) * 1024
    filesystems, canonical = {}, set()
    for root in roots:
        path = Path(root).resolve(strict=True)
        if path in canonical or not path.is_dir():
            raise ValueError('distinct existing directory roots required')
        canonical.add(path)
        stat = path.stat()
        vfs = os.statvfs(path)
        if vfs.f_frsize <= 0 or vfs.f_bavail < 0:
            raise ValueError('invalid statvfs free bytes')
        free = vfs.f_bavail * vfs.f_frsize
        readonly = bool(vfs.f_flag & os.ST_RDONLY)
        group = filesystems.setdefault(stat.st_dev, dict(device=stat.st_dev, roots=[],
            available_bytes=free, required_bytes=0, reserve_bytes=disk_reserve_bytes, readonly=False))
        group['roots'].append(str(path))
        group['available_bytes'] = min(group['available_bytes'], free)
        group['required_bytes'] += disk_required_bytes
        group['readonly'] = group['readonly'] or readonly
    memory = dict(available_bytes=memory_available, required_bytes=memory_required_bytes,
                  reserve_bytes=memory_reserve_bytes,
                  passed=memory_available >= memory_required_bytes + memory_reserve_bytes)
    for group in filesystems.values():
        group['passed'] = (not group['readonly'] and group['available_bytes'] >=
                           group['required_bytes'] + group['reserve_bytes'])
    return dict(scope='point-in-time-caller-sized-preflight-not-reservation',
                started_monotonic_sec=begin, finished_monotonic_sec=time.monotonic(),
                passed=memory['passed'] and all(group['passed'] for group in filesystems.values()),
                memory=memory, filesystems=list(filesystems.values()),
                limitations=['MemAvailable is not a cgroup limit or guaranteed allocatable memory.',
                             'Free space and memory can change immediately after sampling.',
                             'No full allocation/MR accounting, thermal or backing-identity proof.'])
