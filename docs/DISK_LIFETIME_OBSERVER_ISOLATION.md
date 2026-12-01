# Resident-donor observation isolation and sync-tail validation

## Status and scope

Authorized follow-up to [resident-donor diagnostics](DISK_LIFETIME_RESIDENT_DONOR_VALIDATION.md).
Software implementation and final regression are complete. Native qualification
stopped on the third case: two of six passed, one failed, three were not run.
The ten conditional retention/prefix measurements were not started. This is
not a native pass, strategy-benefit result, formal A/B or rollout approval.
Production scoring, defaults, public ABI, disk format, mandatory durability and
the RDMA5000ms deadline are unchanged. No commit or push is automatic.

Only HOST `/mnt/disk2` backs this round; SMART only `/dev/nvme2`. HOST disk1
pressure/SMART and disk3 pressure are forbidden. Guest `/data/disk1` is the new
single virtual volume on HOST disk2. GPU, inference and TTFT are excluded;
24GiB remains deferred. No old stopped VM may be restarted.

## Change in observation policy

Only the single-store resident-donor runner explicitly enables
`Sampler(..., isolate_metric_fetch_errors=True)`. Other callers remain strict.
A typed bounded metrics transport/deadline error records
`metric-observation-gaps.json` with actual monotonic interval, server PID,
reason and `metrics:null`. A gap is unknown, not zero or healthy evidence.
Process resource sampling continues; no old Prom row is inserted again as a
fresh registered-resource sample.

The HTTP fetch child distinguishes transport I/O/incomplete-read from explicit
HTTP rejection, malformed protocol/content, oversized bodies and output errors.
Spawn, resource, identity, JSON and artifact-write failures remain fatal.
Successful fetches still undergo the original health/counter validation.

The client retains its independent total-process deadline and original transport
operation deadlines. A bounded synchronous fetch cannot be interrupted by this
loop: its existing whole-request bound is3s. The loop checks the actual
exit/deadline after returning; a zero exit first observed after the process
deadline is conservatively rejected, and nonzero exit remains primary. Receipt
facts retain actual exit/reap rather than fabricating a business result.

Before/after and every required client-phase snapshot, sealed report,
full accounting and independent gates remain mandatory. A final mandatory
failure is not excused by an earlier gap. Cost acceptance separately requires
at least two valid exact-identity process samples and two fresh Prom samples;
missing cost observations cannot become zero-cost claims.

## Tail attribution without changing the algorithm

Each completed mandatory client snapshot now saves a separate
`client/phase-<name>.json` containing the original Prom hash and actual fetch
interval, before the next business call starts. This preserves diagnostic
anchors if a later report cannot be written. Sidecars do not replace the full
ledger or prove ACKs by themselves.

`deploy/validation/donor_observation.py` reads the actual case, phase sidecars,
periodic samples, gaps and terminal report when available. It reports selection,
persistence, donor-sync and existing allocator/read-lock counter deltas alongside
client-call intervals. Missing counters/reports stay null; legacy-disabled
lifetime counters are not interpreted as measured zero cost.

Only nonoverlapping sequential client phases are compared for counter deltas.
Exactly one additional settled completion is labeled as an observation, not an
atomic trace or reconstructed operation start/finish: Prom counters are separate
loads, elapsed is published before completion, and scheduling/I/O waits are
included. Nested timers must not be added or called CPU or physical-media
latency. The tool always sets `release_approved:false` and never overrides the
independent workload/qualification checker.

## Execution gates

The same three plans, payloads, keys, default score parameters and class-only
watermark/reclaim overrides are frozen before native work. All six new PUT-only
qualifications must independently prove14336ACKs, zero GETs, four occupied donor
transfers,4096 released residents,4GiB occupied slots and16MiB useful payload.
Every case must stop/reap, archive, audit and precisely clean its registered
store before the next one. Earlier passes from stopped instances are not pooled.

After all six pass and independent review approves, run the original ten
retention/prefix cases: eight20-minute services in AB/BA order and two1-hour
services in one order, with actual185-second prewait. No writes follow the B
shift; these are retention/membership observations, not continuous rebalance.
All first-gap prefix denominators and late-hot drain accounting are retained.

On a real gate failure, stop downstream measurement, retain raw evidence, close
only owned processes and diagnose. Do not increase deadlines, replay unknown
PUTs, silently omit cases or repeatedly start new VMs to select a passing run.

## Software rerun

From the repository root, with the existing configured build:

```bash
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^python_(observer_isolation|donor_observation|resident_donor|runtime_matrix|prefix_mixed_runner)'
```

These selected tests exclude old cache-TCP native smoke methods. HTTP fixtures
exercise only the metrics transport classifier, not a cache-TCP benchmark.
For an archived case, generate a new diagnostic output, never overwrite raw data:

```bash
python3 deploy/validation/donor_observation.py /path/to/archived/case \
  --output /path/to/new-observation.json
```

Current evidence pointer: `.omx/evidence/observer-isolation-current-path.txt`.
## Actual outcome — 2026-12-01

Evidence directory (relative to repository root):
`.omx/evidence/observer-isolation/20261201T062144Z-83ec4aee/`.
Baseline HEAD remains `83ec4aeef179537a5f753fcb41e9b349aa91c28c`.
The frozen389 source files were rechecked unchanged after execution.

### Software evidence

- Fresh HOST CTest:756/756 passed, no failures or skips (535.49s).
- Fresh isolated guest CTest:759/759 passed, no failures or skips (CTest XML625s;
  watched build/test stage638.01s).
  These are initial software tests, not successful native qualification or final
  guest tests. The guest used verified retained build artifacts and incremental
  build; this was not a clean full rebuild.
- Final HOST build and selected CTest:12/12 passed, no failures or skips (20.63s).
- Independent raw-auditor extension:25 tests passed. Source review found two
  issues (successful fetch interval and resource-error classification); both
  received failing regressions before correction and fresh passing review.
  A separate fake-server readiness race was fixed in the test fixture only.
- Original failed/superseded runs remain under `recovery/`; passing counts above
  do not erase those failures or combine overlapping test sets.

Final regression command:

```bash
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(SlabDonorEqualWork|python_(donor_cost_summary|donor_observation|observer_isolation|resident_donor|runtime_matrix|prefix_mixed_runner|fixed_route_case))'
```

Exact names, XML hashes and source check:
`tests/host-final-verification.json`; full initial HOST/guest XMLs are retained
under `tests/` and `initial-tests/` respectively.

### Native qualification and bounded attribution

Cold-short legacy and lifetime each passed archive, independent raw audit and
exact store cleanup:14,336 PUT ACKs, zero GETs, four occupied donor transfers,
4096 released residents,4GiB occupied slots and16MiB useful payload.
Each had six fresh periodic samples and zero transport gaps. Therefore the
classifier/isolation behavior is regression-tested, but this native run did
not exercise successful continuation through a real recorded observation gap.

Mixed-short legacy failed with the business child exiting1 and a complete
report preserved:13,568 PUT ACKs,64 unknown PUT results,13,632 attempts and
zero GETs. The native client counter records one completion timeout. Unknown
PUTs are not proven unwritten and must not be replayed as failures. This was
not the previous parent metrics-error SIGTERM/report-loss failure.

The failed batch followed phase `b_1280`, with an observed client-call duration
of8.364s; it was not an occupied donor boundary. From that last saved phase to
`failure.prom`, donor-sync attempts/completions/elapsed did not change
(3/3,0.471314s cumulative). Table-sync moved55/54 to58/57
attempts/completions, with cumulative completed elapsed increasing11.882989s
and one operation still in flight at each sampled endpoint. These are separate
cumulative Prom loads, not an atomic per-call trace: they support investigating
table persistence/shared-lock/scheduling stalls, **not a proved causal chain,
physical-media latency, or a lifetime-scoring defect**. The failed policy was
legacy; no comparative strategy winner can be inferred.

The stopped image was read only with debugfs (no mount or journal replay):
21 files/1,695,359 bytes,45 reader children exited0/reaped, source image stat
unchanged. Full report/client counters and only the last four phase pairs were
recovered. This partial recovery is not a complete archived case and was not
submitted to the full-case acceptance tool as if complete. The gap JSON was
absent, not fabricated as a zero-count ledger. Original raw counter summary:
`environment/retention/mixed-short-legacy-readonly/raw-counter-summary.json`.

### Safety closure and next boundary

The owned QEMU, guardian, watchdog and rootless processes are absent; guardian
exit1 was actually reaped. This was a forced safety stop, **not normal shutdown
or final guest-test success**. No post-stop SSH, restart or new instance was
attempted. Qualification is2/6, measurements0/10; the remaining work is blocked
by the original native gate, not waived by green unit tests.

Only HOST disk2 was used.177 nvme2-only health samples reached at most41°C;
no new critical/media/error-log/kernel errors were observed. Retained runtime:
`/mnt/disk2/dfkv-validation/observer-isolation-20261201T062144Z-83ec4aee/`.
No automatic deletion of retained failure evidence or commit/push was performed.

Next recommended work is a separately bounded table-sync/shared-lock and
completion-deadline diagnostic plan, preserving durability and the5000ms RDMA
deadline. Do not restart the failed instance, pool older qualification passes,
launch the ten long measurements, or alter production strategy to force green.

Follow-up: [table-sync/shared-lock attribution](DISK_LIFETIME_TABLE_SYNC_ATTRIBUTION.md)
separates background synchronization from inline allocator persistence; it does
not change this failed native qualification into a pass.
