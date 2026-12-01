# Default scoring, turnover, prefix value and observed costs


## 本轮结论摘要

- **执行正确性闭环完成**：10次新资格＋14场真实RDMA测量，最终HOST747／guest750相关测试全过；报告已实际取回，环境正常关闭并回收。
- **不是只看单KV命中率**：完整默认组合2小时对照，连续前缀token复用为legacy65.484%、lifetime30.386%；完整请求11313/17137对4007/17137；逻辑回填字节约24.33GB对49.18GB。185秒首次复用子组存在小幅局部收益，但未抵消整体下降；本负载没有显示默认lifetime的总体前缀业务优势，不推广成全局算法结论。
- **成本确有取舍，但未证明纯淘汰加速**：该2小时对照采样server CPU253.48→248.44秒、client2334.01→2096.27秒，同时实际GET93852→59266，且server峰RSS38152→48764KiB。少读后续前缀也会降低CPU，不能把它直接归因为选择算法更快；其他配置的CPU方向并非全部一致。
- **粗略跨class抢占的关键边界**：有候选粗扫，但7场lifetime实际donor释放resident/bytes均0。不能把本轮前缀损失直接解释成“有居民粗略抢占的代价”，也未证明该路径比legacy更快。
- **不改生产算法／默认值**。仍需另冻有居民跨class迁出负载、代表性业务权重／复用分布、等工作量与高并发成本，以及正式A/B门槛。24GiB对照仍延期；GPU、真实推理引擎与TTFT按约定排除。

## Status and scope

Native execution, fresh final regressions, normal closure and author/blind
business reconciliation are complete. Cost outputs and direct raw arithmetic
checks are complete; final independent publication review is recorded below.
No formal A/B or production-release approval.

The first main qualification attempt completed four class-profile qualifications,
then the combined-profile child was rejected by its nested legacy zero-watermark
geometry oracle before PUT. This validator handoff defect was reproduced by a
real Python child/qualifier/C++ route helper test, then repaired with explicit
profile/policy forwarding and raw before/after-ACK geometry checks. No threshold
or workload was relaxed. The failed environment was safety-stopped/reaped and
never restarted. The new independent r2 repeated **all ten** qualifications;
the original four were not counted toward its gate.

This diagnostic follows the repeated-reuse study and includes a separate fresh
closure smoke before a separate fresh long-running environment. It does not
restart a stopped or failed VM. Production code, policy defaults, disk format
and public ABI are unchanged. No formal A/B, inference adoption or TTFT claim.

HOST `/mnt/disk2` is the only pressure/backing location. Guest `/data/disk1`,
`/data/disk2`, `/data/disk3` are three images on that same physical host disk,
not three independent physical disks. HOST disk1 pressure/SMART and disk3
pressure are forbidden. Stop at temperature >=65 C, nonzero SMART critical
warning, new relevant nvme2 I/O errors, stale health sampling or <128 GiB free.

## Questions

1. How do the policies trade new-write protection, contiguous usable prefix
   tokens, full chains, repeated reuse, existing-hot loss and refill traffic?
2. What CPU, process memory, observed backend-call/prefix latency and reclaim progress are
   observed under the same offered workload?
3. Do default watermark/background behavior and sustained turnover remain
   healthy? Which actual branches were exercised?

Object hit rate is not the sole objective. Prefix reuse is a business proxy,
not real inference benefit. No policy is presumed superior. A fast selection
claim requires cost evidence, not merely fewer scanned candidates or a lower
hit rate described as an intentional tradeoff.

## Frozen profiles and matrix

Scoring: BASE604800, BONUS302400, MAX_READS2, P180, SLOW4,
BOOST1209600, KEEP475200, B24, G43200. Counts beyond MAX_READS remain actual
business reads; the scoring count alone saturates.

- `class-default`: default scoring but explicit LOW/HIGH/reclaim = 0/0/0.
  This is branch isolation, **not the complete default combination**.
- `combined-default`: LOW88/HIGH92/reclaim50ms, victims-per-tick256,
  alongside all default scoring inputs. Other test transport/RAM/hash/capacity
  settings are explicitly frozen validation settings, not all server defaults.
- No imaginary independent watermark switch: one ReclaimTick thread runs
  watermark and background class work. Real-service branch counters describe
  contributions, not pure-watermark causal isolation.

| Group | Cases | Duration per fresh service |
|---|---:|---:|
| class near/high, legacy/lifetime, AB/BA | 8 | 1800s |
| combined near AB and high BA | 4 | 1800s |
| combined near sustained, legacy then lifetime | 2 | 7200s |

Total measurement budget: 10 hours; preparation/build/review/report time is
additional. Long cases each use one continuing service, not four restarts.
Each cell/policy first has a separate fresh route qualification (10 total,
9 PUTs and zero business GETs each). Long order is not counterbalanced and
cannot establish long-run order robustness.

12 GiB occupied-slot capacity, three fixed server paths, RAM/coalescer OFF,
write-around/disk ACK, buffered writes, actual RXE + io_uring. Payload sizes
4096/1048577 alternate. Prefill12288, arrival batches64, interval4 near/2 high,
first reuse45/185/600s, later offsets0/30/120/300s. Even arrival cohorts repeat;
odd cohorts are single-read controls. Hot schedules remain every5 actual
seconds. Namespace/key/generation do not depend on artifact tags.

The executable study, source, build, full routes and control manifests under
`.omx/evidence/defaults-turnover-current-path.txt` are the exact execution
contract. Changes after observed results require a new explicitly recorded
study, not a silent oracle relaxation.

## Timing, denominators and coverage

Ages are monotonic and relative to the original actual ACK. Refills do not
reset original due times and do not prove physical resident survival. Retain
all planned requests, censored work and failures. ACK cutoff eligibility may
differ across cases: report it, never replace censoring with misses or retain
only favorable intersections. Four-round cohorts use the predefined original
last-due cutoff and full canonical identity comparison, not success filtering.

A two-hour run covers P180 and repeated capacity turnover, not the natural
12-hour bucket width or seven-day baseline aging. Capacity shrinkage speeds
pressure but is not target-scale validation. Correctness and branch coverage are separate verdicts. Branch counters use
empty startup to replay exit, including prefill and warmup. Prefill itself can
exceed rounded-slot capacity: coverage_passed therefore proves only observed
whole-service branch activity, not measurement-only branch activity. Exact
business-phase counter alignment is a remaining gap, not inferred from enabled
configuration or from whole-service totals. A healthy, fully accounted
case with no watermark event may be archived and the frozen remaining cases
continued, but records coverage_passed=false and required_missing, never a
watermark pass. Errors, unknown status, unhealthy storage, drift or violated
class isolation remain hard failures. Actual foreground, watermark,
background and donor progress are reported separately. Enabled configuration
or a passed case does not establish an untriggered branch's performance.

## Cost interpretation

`prefix_efficiency.py` validates the original ledger before computing observed
GET and **batch** PUT backend-call latency distributions. These exclude payload
preparation before each call and hashing after each call. Prefix intervals
exclude first-call preparation and the final hash, but include intermediate
Python work; they are not complete application end-to-end latency. CPU
observations include these preparation/accounting costs. Prefix lookup through first miss
and refill-inclusive duration are separate. Percentiles use nearest rank;
missing observations are null, not zero. Report populations alongside values.

Common comparisons: actual CPU/RSS samples, client operations/requests,
I/O and metadata writes, shared watermark scans/freed objects/tick timings.
Process resource sampling includes initialization/warmup unless stage alignment
is independently proven; process-elapsed windows are not business stage windows.
Watermark last/max tick values include store locking and cannot reconstruct a
complete tick latency distribution.

Lifetime-only scan/read-notification/lock/donor counters and timing explain
that strategy internally. Legacy zeros do not mean zero CPU or zero locking.
There is no symmetric pure foreground-class eviction timer in this study.
Serial fixed-arrival replay does not prove saturation throughput, high-
concurrency timestamp contention or production-scale cost. These remain gaps,
not implicit wins for either policy.

## Reliability gate and validation

Before long runs: test success/failure/sentinel/timeout/stale-XML/fetch failures
with actual child processes, then prove a fresh environment can build, perform
bounded native I/O, produce separately named final JUnit/summary, deliver them
to HOST with identities/timestamp/SHA checked, sync/unmount once, power off
normally and actually reap all owned guardians. A failed environment is not
restarted. Each measured case must archive, independently audit and exactly
clean its registered stores before another begins.

New v4 plans opt into `extended_duration_sec=7200`, require mixed repeated mode,
and retain step<=1800, interval<=8, payload/batch/file bounds. Historical v1/v2/v3
plans retain the 1800s cap and schema/hash behavior. Unit-test time budgets are
not native reuse-lateness allowances; native lateness stays2 seconds.

Result tables, exact commands, fresh test counts, retained paths and limitations
will be filled from actual evidence after execution, never from this plan.

## Completed execution and closure evidence

- 10 fresh qualifications: 90 ACK / 368640 payload bytes, zero GET/business
  requests; qualification is not included in measured business denominators.
- 14 measured services: 12x1800s plus 2x7200s = 36000s (10h) measurement.
  Pipeline elapsed39320.470s includes serial setup/archive/audit/cleanup; it
  does not mean the same resident survived for10h. Each long case is one
  continuing service for2h.
- All24 cases independently checked:24unique UUIDs,72clean V3 header CRCs,
  96watched stages,5registration cleanup chains, complete archive inventories,
  ACK/read/heat/I/O accounting and frozen routes/source/controls.
- HOST incremental RDMA/OFF+io_uring/OFF related tests: initial747/747
  (529.79s), final747/747 (522.37s), no failures/errors/skips.
- Guest incremental RDMA/ON+io_uring/ON related tests: initial750/750
  (583.98s), final750/750; no failures/errors/skips. Counts are CTest entries,
  not the sum of all contained Python unittest methods; these are not full-repo
  or new sanitizer/hardware-HCA claims.
- Final guest XML/summary were actually fetched to HOST and checked for fresh
  nonce, source manifest, three binary identities, XML hash/mtime/count and
  exact completion sentinel **before** shutdown.
- Normal closure: exactly one sync/unmount of3guest filesystems and poweroff;
  teardown63043 and guardian16585 actually exited0/reaped; original QEMU,
  guardian, watchdog and rootlesskit absent/FD0; no alarm/fallback/forced stop.
- 4283only-nvme2 health samples, maximum42 C, largest gap12.411s, no new
  relevant nvme2 kernel records. No HOST disk1 SMART/pressure or disk3 pressure.
- No production algorithm/default/ABI/disk-format changes, commit or push.

The first smoke's missing proof argument, the first main qualification handoff
defect, and the initial full-plan fake check's1200s tool-budget timeout are
retained as failed attempts. They are not storage/algorithm failures or
retroactively passed runs. A fresh smoke-r2 independently proved final-report
fetch and normal closure before this fresh main-r2. The full fake plan's
second attempt passed replay/check/encode and corrupted-payload rejection in
1491.77s; its42,385,297-byte ledger only proves bounded tool accounting, not
real residence or algorithm performance.

## Simple software regression commands

From any working directory, set the existing build directory explicitly:

```bash
BUILD=/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/build-test
cmake --build "$BUILD" -j2
ctest --test-dir "$BUILD" --output-on-failure \
  -R '^python_(fixed_route_case|disk_route_probe|prefix_delayed|prefix_efficiency)$'
```

The maximum7200s fake-clock unit is intentionally CPU-heavy (minutes), not a
real2h service test. For the broader exact initial/final selections, use the
commands recorded in the evidence logs. Do not sum subset methods again into
the CTest totals.

For native reruns use a **new qualified disposable environment**, fresh source/
binaries/routes/registration, thermal supervision and new artifact tag. Never
reboot any old failed or closed VM. The fixed-route procedure is documented in
[fixed-route validation](DISK_LIFETIME_FIXED_ROUTE_VALIDATION.md); add explicit
`--validation-profile class-default` or `combined-default` to the existing
`run_fixed_route_case.py` invocation. Each profile first requires its own
put-only qualification; the runner now forwards the identical profile/policy
to that child. Keep scores/time/denominators fixed before outcomes are seen.

## Observed prefix value and refill results

Author full payload/accounting checks and the previously frozen independent
blind calculation agree on110384 integer fields across all14 cases, including
per-chain four-round histories. All five cells have identical planned,
actual-cutoff terminal and complete-four canonical identity populations.
No favorable intersection or hit-based selection was used. This is diagnostic
reconciliation, not a statistical production A/B verdict.

`usable/target` counts contiguous prefix tokens through the first miss; it is
not individual-object hit rate. Full requests include all eligible business
requests. `all4` uses only the predefined original-ACK last-due<=cutoff cohort,
independent of outcomes; it does not prove physical resident-generation survival.
Refill GiB is logical acknowledged payload, not SSD physical write amplification.
All rows use default scoring; class rows explicitly disable watermark/background.

| Case | Usable / target tokens | Reuse % | Full requests / completed | New all4 / cohorts | Hot reusable % | Refill ACKs | Refill GiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| class-near-ab-legacy | 424328/554560 | 76.516 | 2871/3772 | 117/460 | 100.000 | 5971 | 3.365 |
| class-near-ab-lifetime | 134368/554560 | 24.230 | 563/3772 | 0/460 | 48.023 | 19225 | 10.985 |
| class-high-ab-legacy | 493104/984480 | 50.088 | 2986/6459 | 0/918 | 100.000 | 22845 | 12.596 |
| class-high-ab-lifetime | 140664/984480 | 14.288 | 489/6459 | 0/918 | 47.642 | 39123 | 21.789 |
| class-high-ba-lifetime | 139272/984480 | 14.147 | 491/6459 | 0/918 | 47.061 | 39190 | 21.819 |
| class-high-ba-legacy | 493392/984480 | 50.117 | 2990/6459 | 0/918 | 100.000 | 22833 | 12.588 |
| class-near-ba-lifetime | 135480/554560 | 24.430 | 573/3772 | 0/460 | 48.056 | 19173 | 10.954 |
| class-near-ba-legacy | 424568/554560 | 76.559 | 2871/3772 | 119/460 | 100.000 | 5959 | 3.359 |
| combined-near-ab-legacy | 389728/554560 | 70.277 | 2671/3772 | 38/460 | 100.000 | 7581 | 4.252 |
| combined-near-ab-lifetime | 141472/554560 | 25.511 | 645/3772 | 0/460 | 46.150 | 18891 | 10.781 |
| combined-high-ba-lifetime | 178680/984480 | 18.150 | 711/6459 | 0/918 | 44.561 | 37320 | 20.785 |
| combined-high-ba-legacy | 389504/984480 | 39.564 | 2511/6459 | 0/918 | 100.000 | 27740 | 15.226 |
| combined-long-single-legacy | 1667272/2546080 | 65.484 | 11313/17137 | 38/2485 | 100.000 | 40446 | 22.659 |
| combined-long-single-lifetime | 773664/2546080 | 30.386 | 4007/17137 | 0/2485 | 45.662 | 82332 | 45.802 |

For the one-service2h complete-default comparison:

- Legacy:1667272/2546080 usable tokens (65.484%);11313/17137 full requests.
- Lifetime:773664/2546080 usable tokens (30.386%);4007/17137 full requests.
- Logical refill payload:24329734751 vs49179252394 bytes (legacy vs lifetime).
- Fixed four-round all-full chains:38/2485 vs0/2485.
- Existing-hot usable tokens:495360/495360 vs226192/495360.

This does **not** show default lifetime winning the prefix business proxy under
this frozen workload. The class-only AB and BA directions also agree: lifetime
has lower contiguous-prefix reuse and more refill. This is not proof of global
algorithm failure or of a software correctness bug, nor proof about a much larger
production capacity or natural multi-day residency. Both CPU/cost and business
value must be reported; a faster miss or shorter partial prefix cannot be counted
as better useful work. The long order has only one instance per policy and is not
counterbalanced; no confidence interval or production adoption is asserted.

The2h run continuously introduces cohorts, but each new chain has at most four
requests within its first900s. Fixed existing-hot chains continue throughout.
It is not a proof that each new physical resident survives2h or seven days.

## First reuse: default protection must be checked separately

The long case's round0 population is fixed independently of later hits/refills.
It includes repeated and single-read cohorts; the following are **first reuse**
results, not all-round aggregates or resident-generation proofs.

| First delay | Eligible chains | Legacy usable / target | Lifetime usable / target | Legacy full / eligible | Lifetime full / eligible |
|---|---:|---:|---:|---:|---:|
| 45s | 1789 | 286240/286240 | 187456/286240 | 1789/1789 | 1012/1789 |
| 185s | 1754 | 14032/280640 | 17496/280640 | 0/1754 | 11/1754 |
| 600s | 1650 | 13200/264000 | 6776/264000 | 0/1650 | 1/1650 |

The185s subgroup has a local lifetime gain (+3464 usable tokens and11 complete
prefixes versus0);600s also has1 complete prefix versus0, despite fewer usable
tokens overall. These local outcomes are retained, not hidden. They do not offset
the aggregate loss, and45s first reuse is not better merely because lifetime has
write protection. P180 is a scoring/protection window, not an absolute guarantee
against capacity/background eviction. Foreground/global/background work and
refills compete under pressure; these results do not isolate a causal parameter
or justify changing production settings. Per-delay/per-round details remain in
the full author and independent reports.

## Cross-class coarse selection: what was and was not exercised

Do not conflate foreground eviction **inside a class** with cross-class extent
donor selection. Independent raw counters for all seven lifetime cases show:

| Lifetime case | Coarse extent visits | Precise extent visits | Inspected residents | Actual donor released residents | Selection wall ms |
|---|---:|---:|---:|---:|---:|
| class-near-ab-lifetime | 315508 | 12 | 3 | 0 | 59.698059 |
| class-high-ab-lifetime | 657484 | 12 | 3 | 0 | 127.061489 |
| class-high-ba-lifetime | 657956 | 12 | 3 | 0 | 124.193978 |
| class-near-ba-lifetime | 314940 | 12 | 3 | 0 | 59.754776 |
| combined-near-ab-lifetime | 24 | 12 | 3 | 0 | 0.055505 |
| combined-high-ba-lifetime | 24 | 12 | 3 | 0 | 0.053016 |
| combined-long-single-lifetime | 24 | 12 | 3 | 0 | 0.055130 |

Every case records3extent steals, but donor released-resident, freed-slot-byte,
freed-payload-byte and protected-victim totals are all0. Some resident candidates
were inspected; it would be incorrect to say every candidate was empty. These
observations exercise candidate scanning and rebinding, **not successful
resident-bearing cross-class reclamation**. No legacy symmetric selection timer
exists, and these lifetime wall-time totals are not CPU measurements.

Thus the present prefix loss cannot simply be attributed to coarse resident-
bearing class stealing, and this study does not establish that this approximation
is faster than legacy at that work. A future separately frozen size-demand-shift
load must actually reclaim occupied donor extents and compare equal work before
making that claim. No such extra native workload or algorithm change is silently
added to this round.

## Observed costs: separate dimensions, not hit-rate-only judging

These are first-to-last **sampled** process CPU deltas and independently sampled
RSS peaks, including workload prefill/warmup. They omit unsampled endpoints and
are not complete lifecycle CPU, pure eviction CPU, exact measurement-phase cost
or hardware MR accounting. Do not sum independent process RSS peaks.
Metadata bytes below sum successful callback bytes across the9named paths; they
exclude filesystem/device amplification. Tick gauges and elapsed_ns are wall
time, may overlap/nest, and must not be added as CPU.

| Case | Server sampled CPU s | Client sampled CPU s | Server peak RSS MiB | Client peak RSS MiB | Watermark victims | Watermark visits | Metadata callback MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| class-near-ab-legacy | 63.67 | 525.56 | 28.637 | 113.367 | 0 | 0 | 5.686 |
| class-near-ab-lifetime | 56.67 | 505.75 | 29.301 | 114.480 | 0 | 0 | 6.408 |
| class-high-ab-legacy | 96.36 | 878.16 | 28.598 | 129.777 | 0 | 0 | 10.554 |
| class-high-ab-lifetime | 92.42 | 873.72 | 29.309 | 118.359 | 0 | 0 | 11.626 |
| class-high-ba-lifetime | 94.00 | 851.94 | 29.309 | 120.668 | 0 | 0 | 11.633 |
| class-high-ba-legacy | 96.97 | 851.06 | 38.184 | 132.086 | 0 | 0 | 10.557 |
| class-near-ba-lifetime | 55.50 | 485.14 | 29.289 | 115.488 | 0 | 0 | 6.399 |
| class-near-ba-legacy | 60.73 | 532.72 | 28.699 | 115.734 | 0 | 0 | 5.686 |
| combined-near-ab-legacy | 68.05 | 534.17 | 38.008 | 112.477 | 12445 | 12445 | 5.893 |
| combined-near-ab-lifetime | 65.81 | 504.32 | 38.711 | 115.148 | 13360 | 40080 | 6.468 |
| combined-high-ba-lifetime | 103.69 | 877.45 | 29.230 | 126.863 | 32658 | 96791 | 11.566 |
| combined-high-ba-legacy | 103.02 | 836.87 | 28.512 | 128.895 | 29251 | 29251 | 11.057 |
| combined-long-single-legacy | 253.48 | 2334.01 | 37.258 | 188.953 | 55657 | 55657 | 18.708 |
| combined-long-single-lifetime | 248.44 | 2096.27 | 47.621 | 175.730 | 77590 | 209944 | 21.664 |

The2h default-combination observation does include a cost tradeoff: sampled
server CPU253.48→248.44s and client CPU2334.01→2096.27s (legacy→lifetime), while
server sampled RSS peak38152→48764KiB and metadata callback bytes19617216→22716032.
This is **not a universal CPU win**: combined-high has server103.02→103.69s and
client836.87→877.45s. These are descriptive single-run/limited-repeat observations,
not statistical significance or static metadata overhead estimates.

Crucially, actual long-run GET attempts also change93852→59266 and hits88028→46134:
a first miss stops subsequent prefix GETs. Lower CPU or a faster partial/miss
therefore does not demonstrate an equal-work eviction acceleration. The same
business request/target populations return substantially less useful prefix
and require more refill, as shown above. No unapproved weighting is introduced
to turn these different objectives into a favorable combined score.

Shared watermark visit/victim ratios are1.000 for legacy versus roughly2.706–3.000
for lifetime in these cases. Visits are work counts, not nanoseconds or CPU;
they cannot alone prove slower/faster selection. Lifetime donor/read/lock timers
remain internal; legacy disabled values are reported asNone, never zero cost.

Per-operation and prefix-interval nearest-rank P50/P95/P99/max with sample counts,
separated by kind/outcome, are retained in each `costs/<case>.json`. Backend-call
intervals exclude payload preparation and post-call hashing. Full versus partial
prefix intervals have different outcomes and may have different size/key
populations; a shorter failed prefix is not a latency win. Prefix first-to-last
GET and refill-inclusive intervals are separate. They are not full application
latency or TTFT. No saturated throughput/concurrency conclusion follows from
this serial fixed-arrival trace.

Process-elapsed1800s resource/metric windows are retained for the2h runs and use
each observation stream's first sample, not a fabricated business-clock alignment.
Missing/single-sample CPU windows remain unknown, not0. Raw sampling, memory/MR
limitations and initialization contamination remain visible. No memory-leak or
production resource-SLO verdict is asserted from sample peaks alone.

## Evidence navigation and retained locations

All paths below are absolute; no hidden build-pointer expansion is required for
the simple software commands above. Do not reboot retained images. Guest-store
cleanup is not host sparse-image deletion or TRIM.

- Current main evidence:
  `/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/defaults-turnover/20261130T100344Z-3bcefaa-r2`
- Current main archives, raw case records and closed VM assets:
  `/mnt/disk2/dfkv-validation/defaults-turnover-20261130T100344Z-3bcefaa-r2`
  (unique allocated43426222080B, about40.44GiB; host free807202746368B at closure).
- Earlier failed main and separate failed/closed smoke assets remain, not reused:
  `/mnt/disk2/dfkv-validation/defaults-turnover-20261130T100344Z-3bcefaa`
  `/mnt/disk2/dfkv-validation/defaults-turnover-20261130T100344Z-3bcefaa-smoke`
  `/mnt/disk2/dfkv-validation/defaults-turnover-20261130T100344Z-3bcefaa-smoke-r2`
- Fake full-shape accounting ledger, not native data:
  `/mnt/disk2/dfkv-validation/defaults-turnover-20261130T100344Z-3bcefaa-offline/fullshape-attempt2-ledger.json`

Within the current evidence root:

| Artifact | Role |
|---|---|
| `control/frozen-study.json`, `source-freeze.json`, `control-freeze.json` | Exact frozen workloads/order/defaults/source/build/control contract |
| `qualification-gate.json`, `runtime-status-long.json`, `archive-*.json`, `cleanup-*.json` | 10 qualifications and14 measurements, archive/cleanup provenance |
| `reviewer/audit-*.json`, `reviewer/all24-conservation-independent-review.json` | Independent per-case and all24 raw accounting/CRC/UUID checks |
| `reviewer/blind-business-results.json`, `repeated-summary.json`, `reviewer/blind-author-reconciliation.json` | Blind-before-author exact business reconciliation |
| `costs/index.json`, `costs/basic-cost-table.json` / `costs/basic-cost-table.csv`, `costs/<case>.json` |14 full cost reports, samples/percentiles/windows, path-separated metadata |
| `costs/readiness.json`, `costs/raw-arithmetic-verification.json` | Input/output hashes, real child exits/reaps and direct arithmetic verification |
| `tests/host-ctest-{initial,final}.xml`, `guest-ctest.xml`, `final-tests/final-ctest.xml` | Fresh actual related test runs; do not confuse initial and final XML |
| `final-tests/final-fetch-receipt.json`, `final_guest-watch.json` | Actual finalHOST delivery/freshness/source/bin/sentinel gate |
| `environment/retention/normal-owner-terminal-receipt.json`, `reviewer/normal-closure-independent-review.json` | Normal shutdown, actual guardian reap, process absence, safety and retained-space proof |
| `unchanged-proof-reuse.json`, `previous-failed-evidence-path.txt` | Explicit unchanged workload/fake/smoke reuse and failed-attempt provenance |

Full planned/terminal/complete-four populations match in this round; this is an
observed equality check, not an assumption to impose on future ACK-cutoff data.
A future mismatch must be disclosed with original identities and denominators,
never fixed by favorable intersections or replacing censored requests with misses.

Final publication fingerprints are `task-files.json`, `raw-input-hashes.json`,
`reviewer/independent-final-review.json` and `completion.json`. Their exact SHA
values and final open limitations are machine-recorded there rather than copied
into a self-referential document hash. There is no production rollout/default
switch, formal business acceptance, or commit/push in this diagnostic execution.
