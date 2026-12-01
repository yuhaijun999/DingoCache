# Native timeout targeted capture

## Scope

This is a bounded follow-up to
[table-sync/shared-lock diagnostics](DISK_LIFETIME_TABLE_SYNC_ATTRIBUTION.md).
Baseline: `6f3b16e60f12ac0d00f0aedcb7ef651c5615047e`.
The user authorized one fresh isolated RDMA/RXE + io_uring diagnostic case,
not an algorithm change, qualification retry loop or formal A/B.

Only HOST `/mnt/disk2` backs the new environment; SMART queries only target
`/dev/nvme2`. HOST disk1 pressure/SMART and disk3 pressure remain forbidden.
Guest `/data/disk1` is a virtual disk backed by HOST disk2. No failed or stopped
old VM is restarted. A proven normally shut-down R4 snapshot may be cloned
read only into independent fresh assets, with source stat and semantic checks.
GPU, inference, TTFT and24GiB validation remain excluded/deferred.

## Unchanged workload and safety boundaries

Exactly one `diagnostic-mixed-short-legacy` case reuses the fixed mixed-short
plan:12,288 A objects of4096 useful bytes in1MiB slots, then2048 B objects of
1,048,577 useful bytes in2MiB slots. There is one12GiB store, default scoring
parameters, class-only reclaim/watermark0/0/0 overrides, no185-second prewait,
and zero business GETs. `--qualification` selects that PUT-only replay mode;
it does **not** enroll this traced case in the earlier six-case gate.

No production C++ changes, weakened persistence, new disk format/ABI or relaxed
5000ms transport deadline are involved. No unknown PUT is replayed. Earlier
qualification remains2/6 and its ten conditional measurements remain unstarted,
regardless of the diagnostic's outcome.

The new VM budget is14,400 host-monotonic seconds:12,300 seconds of declared
phase caps/reserve plus2100 explicit slack. The source/control/env inputs must
be frozen and independently reviewed before the sole boot. Fresh guest ON-build
and actual tests/XML, exact tools/debug-symbol readiness and full14336-object
route verification are required before a separate native admission gate.

Stop on the first real health, identity, observer or workload failure. If the
remote case naturally finishes, archive its full output before the outer watch
performs a failure safety-stop. An SSH timeout does not prove remote cleanup;
that path does not archive a possibly mutating case as if terminal. No retry or
replacement VM follows a failed gate.

## Opt-in validation interface

`run_resident_donor_case.py --capture` is restricted to explicit legacy,
PUT-only diagnostic execution. Ordinary invocations remain untraced.
Capture configuration is frozen into the initial case and both observer scripts
are included in the tool hash contract.

The client creates its C ABI handle first, then waits at a fresh-token barrier
before any replay business call. The observer validates process PID/starttime,
loaded `libdfkv.so`, source/debug arguments and resolved breakpoint locations
before releasing that barrier. Startup/attachment has its own bounded deadline:
the existing600-second client process timer starts only after sampler attachment
returns. This preparation is not a changed transport-operation deadline.

Server observation uses an external syscall trace plus independent bounded
`/proc` thread snapshots. File descriptor paths distinguish table and extent
I/O; sample records preserve identities, clock anchors and read failures.
Permission-denied, absent, truncated or unsampled fields are unknown—not healthy
or measured zero waits. Initial attach readiness must cover all current threads,
not merely the main PID; new threads are followed by the tracer.

Client window tracing uses debugger-controlled entry/return observations of the
actual `ReapPosted` implementation. This observer is explicitly specialized to
Linux x86-64 SysV, unoptimized Debug symbols and the tested GCC vector layout.
The actual guest transport compile command and flags must be inspected before
business admission; optimized/inlined or unreadable layouts are not approved by
the current fixtures. It validates
return-PC, caller-stack and thread fingerprints, rejects recursive/unmatched
windows, and treats unreadable reply slots as incomplete capture. Breakpoint
callbacks do not create/delete breakpoints or resume execution; those operations
occur in the outer debugger command loop. No inferior function calls are used.

All observer output is bounded by per-file/aggregate byte, duration, thread and
event limits. The parent owns observer processes and records actual waits/reaps;
missing receipts, failed detach, stale progress or an unexpected tracer exit
cannot become successful capture. Workload outcome and capture completeness
remain separate. A correctly captured failed PUT is still a failed PUT.

## Perturbation and attribution limits

This is **not non-invasive observation**. All-stop breakpoints pause every
client thread. Requests are posted before entry to `ReapPosted`, whereas its
completion deadline is constructed inside that function. An entry pause can
therefore give the server extra processing time and **mask** a timeout; later
stops can also introduce delays. Do not subtract estimated debugger overhead
or compare traced elapsed time as production performance.

A forced debugger death can leave software breakpoints and terminate a tracee
with SIGTRAP. That is observer-induced failure/incomplete evidence, not an
independent disk/RDMA finding. Graceful detach and forced observer failure are
verified separately; neither is assumed to leave the workload unaffected.

Use guest monotonic observations together with guest wall/monotonic anchor
pairs for syscall alignment, retaining uncertainty and clock jumps. Never
subtract HOST monotonic timestamps from guest timestamps. A long `fdatasync`
alone is not a demonstrated cause of a client timeout. Kernel `stack`, `wchan`
or futex addresses alone do not identify a user-space mutex owner.

Relevant debugger contracts:
[breakpoint callbacks](https://sourceware.org/gdb/current/onlinedocs/gdb.html/Breakpoints-In-Python.html),
[all-stop mode](https://sourceware.org/gdb/current/onlinedocs/gdb.html/All_002dStop-Mode.html).

## Execution record

Current evidence pointer:
`.omx/evidence/native-timeout-capture-current-path.txt`.
### Actual outcome — preparation failed before native replay

Evidence: `.omx/evidence/native-timeout-capture/20261201T081549Z-6f3b16e6/`.
**No guest build/test or native business case ran.** The planned764 guest tests
remain unexecuted; the diagnostic case is0/1 attempted. No new native completion-window
or server wait evidence was captured. The earlier native timeout remains
unexplained; no strategy or performance conclusion follows.

The sole fresh VM booted with RXE ACTIVE and an actual io_uring setup check.
The verified normal-R4 cache was checked before393 source files were delivered.
GDB was absent, then successfully installed **inside this new guest only**;
no HOST packages or sysctls were changed.

The preparation helper `control/guest-tools.py` then asserted that a transport
source had exactly one compile-database record. This was **my validator defect**:
CMake compiles the same source for `dfkv_core` (static) and `dfkv` (shared).
The helper failed before writing its diagnostic JSON. The stage watcher stopped
the exact owned VM as declared. ROOT incorrectly attempted the dependent build
next; the existing safety alarm blocked it **before any command was spawned**.
That orchestration error and both original stage receipts are retained. No build,
second stop, restart, replacement VM or business retry occurred.

### Verified correction, not deployed to the stopped VM

Read-only recovery retrieved the actual compile database and CMake cache:
202 compile entries, including **two transport entries**, one per production
target. Both use `-g`, RDMA/URING definitions and no optimization flag; shared
also uses `-fPIC`. There was no evidence of an unsupported optimized build.
The originally requested tool report is explicitly absent.

`native_build_contract.py` now selects and records one entry for **each target**,
not one entry per source. Missing/duplicate/unknown targets fail with errors.
It checks source/output consistency, full-debug/unoptimized flags and rejects
uninspected response files or unsupported command forms instead of guessing.
The public runner applies this gate only for `--capture`, before opening a case
or starting a server; ordinary untraced runs need no compile database.
The corrected prospective control helper writes its compile report before
rejecting the flag contract.

Actual recovered transport records pass the corrected checker. This is compile
metadata compatibility, **not a guest build, debugger/symbol check or native
success**. The original393-source packet,77-input preboot freeze, failed helper
and failed logs remain unchanged. The post-failure corrected395-source candidate
is frozen separately under `corrected-source/` and was never delivered to that
stopped guest.

Regression evidence includes the original one-record assertion failing against
two legitimate records, seven checker test methods (including a real local
CMake database), and five additional review-triggered false-approval cases
(response file, wrong input, debug override, duplicate output and aliased output)
that were first observed RED then fixed. A separate first direct test run picked
an unrelated root-level compile-database symlink; it is retained, and the test
now selects a database matching the current source rather than assuming its
location proves provenance.

### Software validation

- Initial393 candidate: all-target HOST `build-test` build passed; selected
  CTest **761/761 passed,0 failures/skips**,575.96s. This was not all repository
  CTests and did not establish guest ON behavior.
- Observer tool suite: **22/22 passed,0 skipped**, including retained real
  local multi-thread C++/GDB positive and negative fixtures. These are not RDMA
  or native-cache tests. The exposed GDB/completeness/cleanup failures and
  corrections remain in the evidence tree rather than being erased.
- Corrected candidate: fresh build and selected post-failure results are listed
  in `tests/postfailure-verification.json` (actual XML/names/source hashes).
  The fresh selected run passed105/105,0 failures/skips,49.25s, including
  the22 observer methods,7 compile-checker methods and13 runner methods.
  These method counts overlap the CTest entries and must not be added to105.

For the selected rerun from the repository root:

```bash
ulimit -c 0
export TMPDIR=/mnt/disk2/dfkv-validation/native-timeout-capture-20261201T081549Z-6f3b16e6/artifacts/tmp
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(DiskSyncWaitTest|DiskSlab|python_(native_wait_capture|native_build_contract|donor_observation|observer_isolation|resident_donor|runtime_matrix|prefix_mixed_runner|fixed_route_case|donor_cost_summary))'
```

Core dumps are disabled for these owned test/helper descendants, not by changing
a HOST sysctl. No new production C++ was changed. TSan/ASan, actual guest build,
guest observer fixtures and native replay are unexecuted verification gaps.

### Forced safety closure and retained files

Guardian99165 exited1 and was actually reaped. QEMU, guardian, watchdog and
rootless process identities are absent with no remaining owned FDs. This is
**forced safety closure, not normal shutdown or final guest-test success**.
The closure receipt is `environment/retention/forced-terminal-receipt.json`.
VM health recorded74 nvme2-only samples, maximum41°C, no new critical/media/
error-log/kernel errors.

Read-only stopped-root forensics extracted2 files/116,478 bytes; its owner and
all9 reader/conversion children exited0/reaped. Overlay/base stats were unchanged.
The disposable raw conversion was deleted after verification; no mount, journal
replay, NBD device, SSH or VM boot was used. Its24 nvme2 samples reached42°C
without new errors. Receipt: `environment/retention/compile-db-readonly/`.

Retained runtime:
`/mnt/disk2/dfkv-validation/native-timeout-capture-20261201T081549Z-6f3b16e6/`.
Original failed assets are preserved. ROOT does not automatically delete that
folder or commit/push code. No pressure or SMART query targeted HOST disk1;
HOST disk3 was not pressure-tested.

### Next boundary

The next authorized round should use the corrected two-target gate and strict
sequential exit checks, then obtain actual guest ON-build/XML/tool-fixture and
symbol readiness before one new diagnostic attempt. Do not restart this failed
instance. This round did not reach that native-admission gate and does not
resolve the historical timeout or advance the old six-case qualification.
