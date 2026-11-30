# Disk lifetime: new-chain sustained repeated reuse (diagnostic)

## Status

Measured 2026-11-30: 6 qualifications and all12 measured services completed, individually archived/audited/cleaned. **Post-measurement final-test orchestration failed and the VM was safety-stopped; this is not a clean normal shutdown.** Business results have an independently frozen blind calculation and a completed exact author-output comparison. Readonly recovery did not recover finalJUnit. The diagnostic records are verified within the limitations below; post-measurement orchestration/clean closure are **not passed**. This is not formal A/B approval or a production default change. GPU, actual inference-engine adoption and TTFT are excluded; 24 GiB target-capacity comparison is deferred.

## Question and frozen workload

Does the **same newly arrived logical KV prefix chain** retain a useful complete prefix over multiple subsequent requests, including after a miss/refill? Earlier pressure experiments read each new chain only once and cannot answer this question.

- Original batch disk ACK + 45/185/600 seconds: first request.
- Repeated cohort: original first due + 30/120/300 seconds: subsequent requests, four total. Absolute scheduling never resets after a refill.
- Even arrival cohorts repeat; odd cohorts request once. This is a simultaneous workload mix, not a randomized causal experiment. Both keep the same namespace/key/payload, not a promise of the same physical resident generation.
- Continuous batch64 arrivals (24 chain blocks +40 cold), existing hot prefixes every5 seconds, mixed4096/1048577-byte payloads. Default1 MiB granularity means1/2 MiB slots, so12 GiB slot capacity is not12 GiB useful payload.
- Near/high arrivals every4/2 seconds,450/900 batches over1800 real seconds. No accelerated production clocks. RAM/coalescer off, write-around/disk ACK, buffered disk writes, foreground class pressure, background/global watermarks disabled.
- Compare legacy, lifetime P180 reference (default **P only**) and P15 sensitivity (not a production recommendation); other parameters match the previous diagnostic: M2, BASE604800, BONUS302400, BOOST1209600, SLOW4, KEEP475200, B64/G400000. This is **not the complete default production parameter combination** (B/G and disabled watermarks/reclaim are diagnostic settings). P also changes first-early-read cutoff, not only a protection timer.
- Two cells × three profiles × two opposite orders =12 fresh30-minute services (6h measurement), plus6 separate9-PUT/no-GET route qualifications. These are not a continuous6-hour resident or7-day natural-aging test.

## Metrics and accounting

Primary: usable contiguous prefix tokens **before refill**, complete-prefix requests, logical suffix-refill ACKs and payload bytes by first delay, round, single/repeated cohort, and existinghot. All planned rounds are retained with censored/unattempted/failed states; late work fails rather than silently dropping/catching up. Within-cell policies compare full planned/terminal identities, not survivor/hit intersections.

Additionally select complete-four-round cohorts using **last planned due <= cutoff**, independent of hit/refill outcomes; report each round and all-four-full/ever-refill/multiple-refill counts. Later-round aggregate denominators differ naturally, so use the fixed cohort view for cross-round trends. Earlier-refill conditional views describe observed workloads and are not policy-causal comparisons because membership may differ by policy.

GET stops at first miss, then suffix refill, with no verification GET/heating probe. Unread suffix residency stays unknown. Logical refill history is not physical generation/survival evidence. Logical payload amplification is not NAND write amplification. No token-hit-to-TTFT conversion or real business weighting is assumed.

## Environment and evidence

Only HOST `/mnt/disk2` (`/dev/nvme2n1`) may carry native pressure. Three guest images are on **one physical disk**, not three physical devices. Do not pressure `/mnt/disk1` or `/mnt/disk3`; no disk1 SMART. SMART guard reads only `/dev/nvme2`, stops at>=65 C/critical warning/new relevant I/O errors/stale health; minimum free-space128 GiB. Independent watchdog and exact PID/start/UID/namespace/image ownership bounds apply.

A fresh isolated QEMU Ubuntu environment (not a Docker userspace emulation of a missing host kernel module) provides software RXE and actual io_uring. No old failed/closed VM is restarted. Source/build/control/plans/fullC++routes must be frozen and actually delivered/read back before native execution, all archives independently audited before cleanup/advance. Final actual process reaping and normal shutdown are required.

Evidence pointer: `.omx/evidence/repeated-reuse-current-path.txt`.
Native data root: `/mnt/disk2/dfkv-validation/repeated-reuse-20261130T012943Z-4361447`.
Do not delete retained images while active or use these paths as permission for broad cleanup.

## Reproduction and validation

Run from the repository root (HOST optional-feature-OFF selected tests; no native disk load):

```bash
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(python_prefix_delayed|python_fixed_route_case)$'
```

Actual broader HOST validation used the same build followed by:

```bash
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(python_disk_route_probe|python_fixed_route_|python_matrix_resources|python_runtime_|python_resource_staircase|python_boundary|python_prefix_|SlabLifetime|SlabAllocator|DiskLifetime|DiskSlab|SharedLifetimeClockTest|DiskGroupTest|DiskEviction|RamTier|ReadCoalescer|LifetimeSuccessReadTest)'
```

HOST RelWithDebInfo/RDMA OFF/io_uring OFF: initial746/746(143.74s), final746/746(142.72s), no failure/error/skip. Guest Debug/RDMA ON/io_uring ON: initial749/749 with actualJUnit(170.19s); final log independently accounts749Passed entries(163.84s), but **no final JUnit was recovered**. Readonly offline extraction yielded bytes identical to the initial XML, not final evidence. No fresh full-repository CTest, sanitizer, physical HCA or GPU validation is claimed. Python AST/compile/diff checks passed; no C++ code changed, so no new clang-format/clang-tidy result is claimed. The49prefix/18entry unit methods are inside selected CTest entries, not additional CTest counts. CMake increased only this expanded prefix-suite timeout60->120; native2s lateness and deadlines were not relaxed.

Native reproduction requires a **fresh independent environment/tag/assets**, same source/build freeze, exact plans/maps, isolated qualifications, archive/audit/cleanup gates and matching completion sentinels. Never rerun old pipeline/launch/shutdown commands against this stopped instance. New environment first compiles/tests RXE+io_uring, checks effective configuration, uploads/readbacks every actual source/control/plan, validates both completeC++route maps, then6qual→independentgate→12cases→archive/rawaudit→finaltests→normalshutdown. Whole-run eligible populations must be checked rather than assumed equal; canonical full identity sets, not execution-list order or hit intersections, define matching populations. Final-test wrapper must emit matching success only after checked child success.

Unrun checks are not passed. No production algorithm/default/ABI/disk-format change is part of this round.

## Observed results (independently cross-checked; forced-stop limitation)

The fixed complete-four-round population matches exactly: **460 chains near,918 high** in every policy/order. This population is selected by the original scheduled last due<=cutoff, not by earlier hit survival.

|Case|All four requests fully hit / chains|Usable prefix tokens over four rounds|Target tokens|Logical refill ACKs|Chains refilled in multiple rounds|
|---|---:|---:|---:|---:|---:|
|near-ab-legacy|119/460|229024|294400|2985|132|
|near-ab-p180|0/460|52744|294400|11070|460|
|near-ab-p15|88/460|124968|294400|7772|268|
|high-ab-legacy|0/918|279056|587520|14231|760|
|high-ab-p180|0/918|54384|587520|24648|918|
|high-ab-p15|73/918|110904|587520|22062|776|
|high-ba-p15|73/918|110808|587520|22065|777|
|high-ba-p180|0/918|53600|587520|24686|918|
|high-ba-legacy|0/918|276160|587520|14365|765|
|near-ba-p15|88/460|125304|294400|7757|267|
|near-ba-p180|0/460|53752|294400|11022|460|
|near-ba-legacy|119/460|229104|294400|2981|132|

**Partial sustained-reuse evidence, not overall superiority:** under high pressure P15 retains73/918 chains fully across all4 requests in bothorders; legacy0/918, P180reference0/918. High final-round P15 usable31248/31216 vslegacy7344, but P15's first three rounds and combined four-round usable tokens remain lower. Near P15 all4full88/460 vslegacy119/460. DefaultP180's all4full count is0 in bothpressure cells, and its aggregate reuse is lower thanlegacy. These are diagnostic observations, not a recommendation to change defaults.

Existinghot total prefix: legacy/P15 both123840/123840 percase; P180 loses part of this. Newly repeated chains and existinghot must be reported separately, not merged into a favorable selected subset. First-round misses followed by refills do not imply the original physical residents survived.

### Exact denominator exception

All planned identities are equal, but whole-run eligible/terminal populations are **not identical**. For high-ab-legacy, single-read identity `(cohort807, first-delay185, round0)` has actual ACK-relative due at1800.022138564s and is censored; other highcases are due just before cutoff and complete it. Thus high-ab-legacy whole-run target984320tokens, others984480. No request is dropped or converted to a miss. Whole-run percentages there are descriptive, not a strict same-population causal delta. The predefined complete4 cohort population is checked separately and matches exactly. Near whole-run targets all554560tokens.

The first author summary intentionally failed on this equality assumption; its error is retained. The corrected final summary reports planned-equality and terminal-mismatch separately and verifies canonically sorted full scheduled complete4 population identity. An intermediate analysis-only run was deliberately stopped after review found execution-list order was not an identity invariant; its code/log/stop receipt remain. Two actual fake-backend regressions cover cutoff crossing and ACK-order changes; no native workload was rerun or favorable request intersection taken. A real fake-backend timing regression exercises this crossing rather than fabricating ledger edits. This is an actual-ACK cutoff effect, not proof of a storage/eviction failure.

## Post-measurement orchestration incident

After all12 measured services had exited and been archived/audited/cleaned, HOST final746tests passed. Guest finalCTest log records749/749passed and `COMPLETE_fixed_build`, but the parent named the watched stage `final_guest`, which required `COMPLETE_final_guest`. Missing exact sentinel correctly triggered the configured safety stop. Root cause is the parent command/sentinel mismatch, **not a test failure** and not an excuse to weaken the supervisor.

The failed stopped instance is never restarted. Final recovery attempted readonly private root copies only: standard filesystem reads rejected bitmap checksums; checksum-disabled readonly extraction returned only the old initial XML. No journal replay or filesystem repair was attempted, and no filesystem-health or successful finalXML recovery claim is made. No later poweroff/unmount command is replayed; forced-stop logs and process receipts are retained. This does not retroactively erase archived measurements, but it **does prevent claiming clean normal closure**. FinalJUnit recovery was attempted readonly offline with source image stats protected; recovered initial evidence is never called a post-recovery rerun or final test XML.

For future **new** environments, run the existing guest-build script inside a wrapper which prints `COMPLETE_final_guest` only after the checked child exits0. The wrapper is tested with actual local child processes: original mismatch must fail; successful wrapper must pass; failed child must not emit success. Do not rename old receipts, retroactively insert a sentinel or retry this failed VM. Evidence: `recovery/guest-final-tests.py`, `tests/final-marker-regression.log` (3tests), `final_guest-watch.json` and `environment/retention/forced-terminal-receipt.json`.

## Final evidence and retention

- Native pipeline:12×1800s=6h measurement;23722.844635s (~6h35m23s) including per-case setup/replay/archive/audit/cleanup.6qual separate,54ACK/221184B/0GET/0business.
- Independent full review:18archives/2506ordinaryfiles/54cleanV3CRCs/18uniqueinstances/2cleanupchains/72watchedstages and raw payload/schedule/history/heat/I/O partitions checked. This validates archived diagnostic records, **not post-measurement orchestration or normal closure**.
- Full planned identities match; final eligible/terminal identities must not be assumed to match. One actual cutoff crossing is disclosed above; fixed complete4 populations match exactly without filtering by outcomes.
- Evidence root: `/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/repeated-reuse/20261130T012943Z-4361447`.
- Final author summary: `repeated-summary.json` (`tools/summarize-repeated-v3.py`, actual tool2998 exited0/reaped). Independent author comparison checked all12cases and8268canonical full-cohort chain sequences against previously frozen blind calculations: `reviewer/round-results-review-author-comparison.json`.
- Main independent records: `reviewer/blind-round-calculations.json`, `reviewer/round-results-review-all18.json`, `reviewer/round-results-review-final-tests-terminal.json`; parent incident: `orchestration-incident.json`. First failed summary/stop logs are preserved, not overwritten with later success.
- Forced terminal and latest readonly recovery/retention records: `environment/retention/forced-terminal-receipt.json` and `environment/retention/offline-extraction-attempt-receipt.json`.
- Four owned environment processes are absent/FD0; launchtool3373 actually exited1/reaped. No normal poweroff is claimed. Runtime nvme2 max42°C; readonly recovery max43°C; no new relevant nvme2 kernel errors observed. No disk1 SMART/pressure or disk3 pressure.
- Native images, archives and private offline copies remain under `/mnt/disk2/dfkv-validation/repeated-reuse-20261130T012943Z-4361447`, approximately68.94GiB including~32GiB recoverycopies. No retained HOST images/archives/recovery copies deleted; guest store cleanup does not mean HOST sparse blocks were reclaimed.
- No commit/push performed in this execution round; unrelated user edits remain untouched.
