# Table-sync, shared locks and completion deadlines

## Scope and status

Follow-up to [observation isolation](DISK_LIFETIME_OBSERVER_ISOLATION.md), baseline
`45048291308398af6a8c17b0f91ac76b9de7793a`. This round diagnoses mechanisms using
retained raw evidence, the real store implementation and test-local syscall
barriers. It is not a native timeout reproduction, a repaired production bug,
a strategy-benefit result or rollout approval. Previous native qualification
remains2/6; the ten conditional measurements remain unstarted.

No new VM, cache-TCP test, RDMA network test, old-image restart or long pressure
is part of this round. Small temporary disk fixtures use HOST disk2 only.
Production scoring, defaults, syscall behavior, disk format, ABI, durability and
the5000ms completion deadline remain unchanged. No production test hook is added.

## First finding: distinguish three different waits

`D` below means the DiskSlabStore mutex; `A` the allocator mutex; `M` the server
mutation-key lock. These names do not imply a single global lock across disks.

| Path | Actual ownership at the delayed syscall | Consequence supported by source |
|---|---|---|
| Background `table_sync` | No D/A; even `sync_mu_` is unlocked | Cannot directly block PUT by owning D/A. Kernel/filesystem/resource contention remains possible. |
| Inline extent bind/donor persistence | D then A | Can block other operations needing either lock, including metrics. |
| Ordinary PUT payload/record write | Outside D/A; caller may still own M | Can delay that PUT and its reply without blocking independent store calls through D/A. |

Source anchors, unchanged this round:

- `src/cache/disk_slab_store.cc:832–846`: the background thread unlocks its
  condition-variable mutex before `SyncTable`; it does not acquire D/A there.
- `:1591–1652`: bind/donor and ordinary sync share the table fd, but have
  different call sites and ownership. Metadata counters are separate relaxed
  atomic loads, not an atomic operation trace.
- `:1929–2018`: scalar admission/allocation under D, payload and record I/O
  outside D, then commit under D. `WriteRecord` does not call `fdatasync`.
- `src/cache/slab_allocator.cc:1507–1521`: donor persistence runs under A
  before the prior residents can be forgotten.
- `DiskSlabStore::GetStats` reads atomics, then calls allocator snapshot methods
  acquiring A and later takes D (`disk_slab_store.cc:3379–3490`). Therefore
  even the metrics endpoint is not an independent lock-wait observer.

The incorrect shortcut **“background table-sync holds the shared lock, so it
caused the timeout” is rejected**. A slow table sync can still coincide with
foreground I/O waiting on kernel writeback, inode/filesystem resources or CPU
scheduling; current retained evidence cannot distinguish these alternatives.

## Server-to-client propagation is possible, not historical proof

`dfkv_server_main.cc:472–476` registers the scalar direct-PUT callback.
`KvNodeServer::CacheDirectForKey` takes M and calls the disk group synchronously
(`kv_node_server.cc:2766–2806`). `rdma_server.cc:1550–1554` invokes that callback
before encoding the status. In the io_uring Serve loop the synchronous fallback
still calls `build_reply` before `post_reply` (`:1993–2011`). Enabling io_uring
for GET does not make this PUT callback asynchronous.

The client network batch does not demonstrate use of the disk-store batch API.
`RdmaTransport::CacheMany` posts a completion window and calls `ReapPosted`;
that function uses one absolute deadline for local send/write and remote reply
completions (`rdma_transport.cc:246–288,2667–2678,2798–2808`). Partial CQ progress
does not reset that deadline. A slow server operation can therefore delay its
status beyond the deadline. Source flow alone does not identify which stage,
thread or completion delayed the retained failed call.

## Re-read of the retained failure

Original immutable evidence:
`.omx/evidence/observer-isolation/20261201T062144Z-83ec4aee/`.
Read-only recovered files:
`environment/retention/mixed-short-legacy-readonly/files/`.

The full client report records13,568 ACKs,64 unknown outcomes,13,632 attempts,
zero GETs and one native completion timeout. No unknown PUT was replayed.
Comparing the verified `phase-b_1280.prom` with the later `failure.prom`:

| Counter group | Attempts/completions delta | Completed elapsed delta |
|---|---:|---:|
| Ordinary table sync | +3 / +3 | +11.882988683s |
| Initial bind sync | 0 / 0 | 0 |
| Donor sync | 0 / 0 | 0 |
| Ordinary record writes | +28 / +28 | +0.000719730s |

Both table-sync endpoints show one operation in flight. These deltas span
several completions, can include operations begun before the first snapshot,
and are not one11.883-second syscall, a maximum, or physical-device latency.
Both record-write endpoints show attempts equal to completions; that does not
prove there was never an intervening blocked write, nor observe payload I/O.
Legacy lifetime-only lock counters stay unknown, not measured zero wait.
Service PUT progress is not a replacement for client ACK accounting.

The failed client batch lasted8.364095348s in total. That duration is not the
same measurement as a5000ms completion window. The native counter establishes
one deadline exhaustion but does not supply exact per-window start/finish or
server stacks. Bind/donor counter deltas do not support blaming a new inline
bind/donor operation for this interval.

`donor_observation.py` now reports table-sync, bind-sync and record-write
counters as well as donor-sync. All remain cumulative observations. Missing
counters stay null, malformed/duplicate counters are rejected, and the tool
never grants qualification or release approval. The existing
`one_settled_completion_observed` flag refers only to donor-sync; it does not
assert that table-sync, bind-sync or record writes were settled. Partial recovery is not fed
to the complete-case analyzer as if all phase sidecars were present.

## Deterministic mechanism tests

The dedicated `disk_sync_wait_test` executable uses GNU-linker `--wrap` only
for its own syscall references. No server/library preload or production hook
is installed. A selected table-fd syscall is paused before entering the kernel,
then the original real syscall is forwarded after release. Thus these tests
isolate userspace lock ownership; they do **not** simulate actual kernel
writeback, a five-second RDMA failure or NVMe latency.

Four cases exercise the actual store: background table sync; first extent
bind; a full256-resident extent donated by an ordinary larger PUT; and an
ordinary record write. The first and last allow cached reads, same-class PUTs
and stats to finish while the selected call remains paused. Inline bind and
donation keep dependent stats pending until release. A failed `try_lock` alone
is not ownership proof (spurious failure is allowed); the tests combine source
critical-section placement, entered-call handshake, a pending dependent call,
and successful post-release completion.

Final all-target HOST build succeeded; selected CTest passed103/103, with
zero failures/skips (24.88s). Exact names and XML hash are in
`tests/final-verification.json` under the current evidence directory.

The four tests passed25 shuffled repetitions (100 case executions) in the root
verification, in addition to the selected CTest run. A child verification
separately ran20 repetitions/80 cases; these are repeatability checks, not180
independent workloads or native runs. Every barrier remained within its bound.
Initial fixture runs each passed3/4: a two-extent fixture eagerly bound both
extents through striping, contradicting its assumed one-sync count. Those logs
are retained; the fixture now uses one extent and a baseline counter delta.
The production allocator and lock assertions were not changed to force green.

Counter-analyzer regression:7 tests passed, including3 new methods. Before the
counter extension, these tests genuinely failed (3 failing subcases and2
errors); original RED and subsequent GREEN logs are retained. Reprocessing the
two complete archived cold cases produced43 snapshots and36 phase intervals
each; this adds diagnostics only and does not rerun native qualification.

Re-run from the repository root (use an owned directory on an allowed disk):

```bash
mkdir -p /mnt/disk2/dfkv-validation/table-sync-attribution-local-tmp
export TMPDIR=/mnt/disk2/dfkv-validation/table-sync-attribution-local-tmp
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(DiskSyncWaitTest|DiskSlab|python_(donor_observation|observer_isolation|resident_donor|runtime_matrix|prefix_mixed_runner|fixed_route_case|donor_cost_summary))'
```

The new C++ file passes clang-format and clang-tidy17.0.6 using the actual
`build-test/compile_commands.json` (GCC13, RDMA/io_uring OFF). Only mandated
GNU `__real_`/`__wrap_` spellings receive narrowly justified reserved-identifier
suppressions. No test logic checks are disabled. This does not prove full Google
style compliance or native ON/hardware behavior. TSan, sanitizers and an ON
build were not run this round; no production concurrency logic was modified.

No new native causal reproduction or production fix is claimed. Current round
evidence pointer: `.omx/evidence/table-sync-attribution-current-path.txt`.
Final build/test XML, receipts and exact changed-file hashes are retained there.

## Next native evidence needed, not executed here

A separately bounded native diagnostic should sample the exact owned server's
threads independently of HTTP metrics, covering the client window and the
terminal failure. At minimum retain:

1. Per-thread identity/name and monotonic timestamps; syscall entry/exit for
   table `fdatasync` and foreground payload/table `pwrite`, with fd-to-inode
   identities. A counter delta alone cannot identify overlapping operations.
2. Bounded thread wait evidence (`wchan`/syscall/stacks where permissions allow)
   and scheduling progress, preserving permission-denied/missing observations.
   Sampling alone may miss short waits; syscall traces perturb scheduling.
3. The unchanged client operation/window deadline and completion counters,
   exact attempt IDs, status posting/completion progress, and original sealed
   terminal report. No replay of unknown PUTs.
4. A shared monotonic alignment for guest client/server observations. Do not
   subtract HOST and guest clocks or infer device latency from server wall time.

Stop after the first real failure, retain evidence and reap owned processes.
Do not restart a failed image, pool qualification passes, disable persistence,
raise deadlines or begin the ten conditional measurements to manufacture green.
