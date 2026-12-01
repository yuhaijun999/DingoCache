# Resident-bearing cross-class donation and matched-work costs

## Status

Authorized diagnostic, **qualification incomplete; long measurements not started**.
Two cold-population qualifications proved occupied donations, but a subsequent
legacy qualification returned 64 unconfirmed PUT results and stopped the VM.
This is not a result or release approval. Production policy, defaults, public
ABI and disk format are unchanged.

### Qualification incident and bounded follow-up

Attempt `20261201T013820Z-4c789b4-r2` completed independent archive, audit and
exact cleanup for `qualification-cold-short-legacy` and
`qualification-cold-short-lifetime`. Each observed four occupied extent
transfers, 4096 released A residents, 4 GiB of occupied slots and 16 MiB of
useful payload. These PUT-only qualifications contain no GETs and establish
neither prefix benefit nor retention performance.

`qualification-mixed-short-legacy` stopped at event208, global object
IDs13312–13375 (B indices1024–1087). The call took5.0956 seconds; the client
logged the unchanged default RDMA operation deadline5000ms. C ABI `rc=0`
means the batch call returned, not that its writes succeeded. Its64 zero
success slots remain **unknown**: neither64 confirmed ACKs nor64 proven
non-writes. Do not retry them and relabel subsequent ACKs as the original
attempt. This qualification had no hot reads despite its cell name.

The latest phase snapshot was before this batch, and the last periodic
metrics observation was earlier still. No post-failure sample exists in
this attempt. A five-second completion deadline is a plausible explanation,
not a proven diagnosis; slow persistence, scheduling and RXE completion
issues cannot be distinguished from these observations. Server normal exit
only proves its later controlled termination. The VM was safety-stopped;
its exact processes were reaped and its image was read only using `debugfs`,
without mounting, journal replay or restart. Host disk2 peaked at41°C.

Follow-up attempt `20261201T013820Z-4c789b4-r3` added only validation-side
failure evidence: a bounded client metric snapshot before closing its handle,
a bounded server scrape before stopping the owned service, and bounded log
tails before guest sync. Snapshot failures cannot replace the original
workload result or turn unknown PUTs into ACKs. The plans, keys, requests,
score parameters and5000ms deadline are unchanged. It uses a fresh independent
clone; no qualifications from the stopped attempt count toward its six-case
gate. All six must pass before starting the ten retention measurements.
Its source packet is separately frozen; earlier failures remain retained.

Evidence pointers (repository relative):

- `.omx/evidence/resident-donor-current-path.txt`: current attempt directory.
- `.omx/evidence/resident-donor/20261201T013820Z-4c789b4-r2/`:
  qualification receipts, forced-terminal receipt and read-only recovery.
- `recovery/mixed-short-legacy-readonly/` within that directory: original
  client report/log, server log, case receipt and bounded metric/resource
  extraction with unchanged-image proofs.

These artifacts are diagnostics, not a full native qualification pass or a
reason to change the production default.

## Observed result: qualification blocked, not a strategy acceptance

The follow-up is finished without another automatic retry. Its legacy cold
qualification passed archive/audit/cleanup; the following lifetime cold
qualification failed because the **parent metric sampler exceeded its
three-second whole-request HTTP deadline**. The parent then terminated and
reaped the client (`exit=-15`). This is not evidence that the earlier five-second
RDMA failure was reproduced, nor proof that lifetime chose the wrong victim.
No attempt completed the six-case gate. The ten native prefix/retention
measurements were **not started**; passes from different attempts are not pooled.

Read-only recovery of the stopped r3 image provided stronger persistence
observations:

- `client/phase-b_512.prom`: donor-sync attempts/completions1/1,
  cumulative elapsed9,378,338ns.
- `failure.prom`: donor-sync attempts/completions2/2, errors0,
  cumulative elapsed16,138,706,475ns.
- Thus **one additional completed donor-sync interval took16.129328137s**.
  Over the same snapshots donor-selection time increased by4.022966ms.
  The larger persistence timer contains nested work; do not add these timers
  together or label them CPU usage.
- The failure scrape observed two occupied transfers,2048 released residents,
  2 GiB occupied slots and8 MiB useful payload. It also observed12804 service
  PUT commits and healthy status with zero metadata I/O errors. Server commit
  counts are **not** the missing client ACK ledger.
- `client/report.json` does not exist. `client/client-metrics.prom` exists but
  has zero bytes: it is an incomplete diagnostic, **not zero client errors**.
  The successful failure scrape does not retroactively complete the workload.

The donor-sync timer includes elapsed virtualized/OS scheduling and I/O wait;
it is not a measurement of physical NVMe latency alone. A possible blocking
path exists: metrics query allocator state under its mutex while extent
rebinding holds that mutex across durable wiping/sync. However, no thread stack
was captured. The scraper also has an inner one-second socket timeout and an
outer three-second process deadline including interpreter startup/scheduling.
Consequently the precise cause of this HTTP timeout remains unproven. A slow
sync was observed; its exact causal relationship to the sampler timeout must
not be promoted from inference to proof.

### Matched-work software observation

The fresh r3 RelWithDebInfo HOST allocator run passed all four regressions and
recorded all48 observations, with no failed observation removed. P50 inclusive
operation wall times were:

| Restored population | legacy | lifetime |
| --- | ---: | ---: |
| Cold |0.171003ms|0.607110ms|
| Mixed/hot extent0 |0.172277ms|0.557331ms|

Every measured operation released1024 residents,1 GiB occupied slots and4 MiB
useful payload with one successful no-op persistence callback. These results
include allocator bookkeeping but exclude disk/RDMA and are not pure selector
CPU cost, production throughput or physical-disk performance. They do not show
lifetime cheaper than legacy in this fixture; approximate scoring is not a
promise of being cheaper than a simpler legacy policy.

In the deliberately restored mixed fixture, each run begins with1024 hot
residents in extent0. Legacy retained all1024; lifetime retained none (12 runs
per policy). Default binary KEEP protection can put both new and hot extents
in the same protected category. This is an explained controlled tradeoff,
**not a native prefix-benefit result** or an overall policy ranking. Full
native contiguous-prefix cost remains unmeasured in this round.

### Verification, closure and retained files

- Fresh HOST build and related CTest:754/754,0 skipped; not the full repository.
- Fresh initial isolated-guest CTest:757/757,0 skipped, actual XML/summary
  fetched and checked on HOST. The normal-closed build cache was verified and
  incrementally rebuilt; this was not claimed to be a clean full recompile.
- After stopping the failed workload, HOST build and focused CTest:9/9,
  14.62s. No validation source changed after its source freeze.
- New guest final tests and normal shutdown were **not completed**: the failed
  instance was safety-stopped instead. Guardian78033 actually exited1 and was
  reaped; its four original processes are absent with zero FDs. Only nvme2 was
  monitored (126 samples, maximum41°C, no new relevant kernel errors).
- 13 failed-case files were recovered read only,1,088,819 bytes. Image stat
  matched before/after; no mounting, journal replay, VM restart or second
  shutdown was performed. Earlier stopped instances remain untouched.

The current attempt contains `results.json`, `costs/host-allocator-summary.json`,
`tests/`, `initial-tests/`, `environment/retention/forced-terminal-receipt.json`
and `recovery/cold-short-lifetime-readonly/`. Original failed measurements and
incomplete files are retained, not silently replaced with successful results.

HOST runtime data is retained only under these disk2 directories:

```text
/mnt/disk2/dfkv-validation/resident-donor-20261201T013820Z-4c789b4
/mnt/disk2/dfkv-validation/resident-donor-20261201T013820Z-4c789b4-smoke
/mnt/disk2/dfkv-validation/resident-donor-20261201T013820Z-4c789b4-r2
/mnt/disk2/dfkv-validation/resident-donor-20261201T013820Z-4c789b4-r3
```

Together these occupy about67.08 GiB of allocated host space (sparse logical
sizes are larger); exact per-directory bytes are in `retained-runtime-bytes.txt`.
They are retained for diagnosis, not automatically deleted. No live instance
remains from this round. No commit or push was performed.

### Recommended next bounded change

First separate **observer failure** from **workload failure** in the validation
controller: record bounded periodic-sampling gaps rather than immediately
turning a transient observer timeout into client termination. Mandatory phase
snapshots, final accounting and the independent qualification gate must still
fail closed when missing; missing data must never become zero or a pass.
Preserve the client's own deadline, incomplete/unknown PUT semantics and
reaping guarantees. Test slow metrics, continued client execution, missing
mandatory evidence and process deadlines before another fresh native attempt.

Also isolate durable donor-sync elapsed time from selection cost and capture
sufficient scheduling/I/O evidence before changing persistence or lock scope.
Do not remove required syncs or widen deadlines just to make validation pass.
Only after all six fresh qualifications pass should the frozen prefix matrix
resume. No production algorithm/default change is recommended from this
incomplete comparison alone.

This follows
[default-parameter turnover validation](DISK_LIFETIME_DEFAULTS_TURNOVER_VALIDATION.md).
That study observed coarse donor scans but zero donor resident/byte releases;
its prefix losses cannot establish the cost of resident-bearing donation.

## Questions and boundaries

1. Does a real RDMA/RXE + io_uring service migrate an occupied donor extent,
   actually releasing residents, occupied slot bytes and useful payload bytes?
2. With identical resident occupancy and successful persistence-callback counts,
   what is the inclusive allocator operation cost for each policy?
3. What contiguous-prefix membership is lost when size demand shifts, including
   when donor residents have already been read? Object hits alone are not the
   business objective. Full-block diagnostic probes are not real inference,
   application stop-at-first-miss behavior, adoption or TTFT measurements.

HOST `/mnt/disk2` is the only pressure/backing filesystem. Guest `/data/disk1`
is one virtual volume backed by that host disk, **not HOST `/mnt/disk1`**.
HOST disk1 pressure/SMART and disk3 pressure remain forbidden. The 24 GiB
comparison is deferred. GPU, inference-engine adoption and TTFT are excluded.

## Source-grounded workload gate

Default extent size is 1 GiB. Foreground bootstrap and background GROW use the
striping floor eight. A newly active size class prebinds additional free
extents when its free-extent rotation falls below eight; writing past the
initial eight extents can therefore bind all four remaining extents, not just
one. A presumed naturally constructed nine-donor/three-target topology is
insufficient without observations.

The proposed native qualification fills all twelve one-MiB-slot donor extents
with 12288 small payloads, then shifts to two-MiB slots. The expected four
bootstrap donations (12→11→10→9→8 donor extents) are a hypothesis to verify,
not a qualification assertion based only on configuration. Every candidate
extent must have occupants; generic steal counters or allocated extent counts
alone do not prove resident release. Fixed payload/slot geometry is explicitly
a fragmentation-pressure diagnostic, not twelve GiB of useful KV payload.

The eight-extent floor is **not universal**: cold-steal and last-resort paths
can use floor zero. Report their counters separately; a fixed-floor test does
not prove these paths cannot migrate additional extents. Fresh repeated
services are independent repetitions, not continuous migration in one service.

A long-run gate requires healthy status, exact workload/accounting identities,
actual resident-bearing transfer and positive lifetime donor released-resident,
slot-byte and payload-byte counters. If no occupied donor transfer happens,
stop before long runs and fix or explicitly reject the workload hypothesis.
Never relabel empty rebinding as resident-bearing donation.

`class-default` retains default score parameters but disables watermark and
background reclaim; it is branch isolation, not the complete default
combination. Full default watermarks can reclaim donor slots before capacity
is filled. Any combined-profile observation must retain that behavior rather
than silently disabling it to obtain the desired transfer.

Real monotonic waiting and ACK ages will be recorded for native cases. Default
P=180 seconds is a soft scoring window, not an absolute eviction prohibition.
With BASE604800 and KEEP475200, an unread object after BOOST withdrawal still
needs about 36 hours to reach KEEP. A short experiment cannot claim natural
seven-day aging, twelve-hour coarse-bucket expiry or approximate-versus-exact
score error merely because a donor was migrated.

## Equal-work allocator instrument

`test/cache/slab_donor_cost_test.cc` restores an explicit full nine/three
allocator topology: 1 GiB extents, 1 MiB alignment, 9216 donor residents with
4096-byte useful payloads and 1536 target residents with 1048577-byte payloads.
This is controlled **in-memory setup**, not a native nine/three admission path.
Lifetime NEW state starts at zero; an injected clock holds elapsed age at185
seconds. The timing excludes setup, synthetic heat application and assertions.

The measured operation is `StealFromResult` through the existing test peer,
with floor eight. The interval includes its mutex/selection, one successful
no-op persistence callback, resident release and rebinding. It excludes disk,
metadata sync, RDMA and application processing. It is inclusive wall time, not
pure candidate-selection time, CPU consumption or production throughput.

Twelve fresh AB/BA pairs for each of two initial populations produce 48 raw
samples. The mixed population reads every resident of donor extent zero twice
before measurement; both policies receive the same GETs. Lifetime receives
its real internal logical-read update through the existing peer. The selected
extent, complete unique victim identity set and every pre-existing target
resident are checked. Victim count1024, freed occupied slot bytes1 GiB, useful
payload bytes4 MiB and persistence-callback count1 must match in every sample.
Hot retention is an observation, not a requirement that either policy wins.

Default KEEP uses a binary protected predicate. A higher numerical score need
not cause an already-protected hot extent to outrank another protected extent.
Consequently the mixed fixture intentionally places the hot extent within the
initial candidate set; it does not assume a successful hot/cold discriminator.
This controlled example is not native business-outcome evidence.

No sample exercises the >8192-resident fallback merely by running longer.
Scoring/clock overhead and lifetime bookkeeping are part of the measured
strategy; legacy disabled telemetry is never interpreted as zero cost.

Separate deterministic regressions require all pinned donors to forbid any
persistence attempt, failed persistence to preserve every resident, and a
second fixed-floor migration to stop at eight. Those regressions do not claim
a native pin timing or actual device failure was injected.

## Planned native matrix, still subject to qualification freeze

- One store, 12 GiB occupied-slot capacity; one host disk2-backed volume.
- Default lifetime scoring, explicit class-isolation profile first.
- Cold and mixed-read donor populations; legacy/lifetime in AB and BA order.
- Six separate PUT-only mechanism qualifications, one per cell/policy.
- Eight fresh 20-minute services, then one hour per policy for read/membership
  stability; there are no further PUTs after the size shift. This is not a
  sustained-write/backpressure or continuing-migration test.
- Probe offsets45/185/600/final are relative to the last **B ACK**, not
  original A writes. The first A probe age is already at least185+45 seconds;
  mixed hot keys have also been read beforehand. These are post-migration
  probes, not first-reuse45/185/600-second experiments.
- Fixed block membership probes can derive contiguous prefix tokens at the
  first miss while still reading every scheduled block. The four full-A
  probes have a fixed 49152-GET budget. Extra 5-second hot obligations can differ with actual B-shift duration; retain those original
  denominators rather than intersecting favorable samples. This is not
  a stop-at-first-miss client.
- Miss-driven refill is deliberately a separate, out-of-scope business arm;
  existing refill results are not merged into this population.
- Only actually observed occupied donations count. Long retention after four
  migrations is not evidence of continuous rebalancing.

Identical offered key/batch order does not establish identical concurrent
within-batch admission or per-key extent placement. Native missing-key sets
are observations. The explicit restored allocator fixture has known placement;
do not silently transfer that placement or its exact victim identities to a
native case without a corresponding resident-to-extent observation.

Freeze the exact plans, keys, payloads, probe and hot schedules, source,
configuration, build and single-store route manifest before measurements.
The two-second limit is scheduled-entry control lateness, not an independent
SLO for every one of the 49152 backend GETs. All four full-A probe windows must
finish no later than the retention cutoff. Hot groups whose scheduled due time
is before the cutoff may finish draining afterward; retain per-request overflow
and the exact terminal count. Separate admitted, actually started/finished in
the window, and drained-after-cutoff populations. Never present all terminal
hot work as if it occurred inside the measurement window.

Actual eligibility, terminal work and failures remain in the denominator;
never select only successful chains or favorable intersections.

## Native cost interpretation

All native cases use buffered slab I/O. Confirmed io_uring file-read requests
and completions are not evidence that every read reached NVMe media: guest
page cache can serve them. The materialized useful payload is far smaller than
the 12 GiB occupied-slot budget. No cache-dropping or direct-I/O configuration
is silently substituted to obtain a device-latency result.

Metadata callback bytes are not physical SSD write amplification. Native
backend-call intervals include status/value comparison but exclude preceding
payload generation and following hash calculation. Full membership-probe
intervals can include interleaved hot work and are not stop-at-first-miss
application latency or TTFT. CPU is the first-to-last observed process-sample delta after server readiness;
it includes dataset initialization, warming, waiting, B writes and probes, not
necessarily server startup or exit. Metadata deltas run from the ready baseline
to client completion, before server stop; they exclude earlier startup and later
close activity. Sampled VmRSS peaks, kernel-reported VmHWM up to a live sample,
and complete process-lifetime memory are different scopes. These are not pure
allocator costs. Unsupported client MR and per-call
metadata maximum timing remain unknown, not zero.

## Execution and closure gates

Use a new independent clone of the proven normally closed R4 snapshot. Never
boot a closed or failed old instance. The new single-volume environment must
prove all four assets, process identity, only nvme2 health sampling, no unsafe
path redirection, bounded child processes and exact completion sentinels.

Stop at temperature >=65 C, SMART critical warning, new relevant nvme2 I/O
errors, stale health sampling or host free space below128 GiB. Every service
must stop/reap, archive and independently audit before exact registered-store
cleanup and the next service. Do not run compiles or bulk hashing concurrently
with native measurement and then attribute interference to policy costs.

Fresh final build/tests and separately named final guest JUnit/summary must be
actually fetched to HOST with nonce/source/binary/timestamp/hash verification
before normal filesystem sync/unmount and one normal shutdown. A printed test
summary without the fetched XML is not sufficient. Reap every owned guardian;
record fail-stop or forced closure honestly rather than claiming normal closure.

Evidence pointer: `.omx/evidence/resident-donor-current-path.txt`.
The observations above come from retained raw evidence; the planned native
retention/prefix comparison remains unexecuted. No automatic commit or push is authorized
by this validation request.

## Small software rerun from any directory

These commands do not boot a VM or pressure a physical data disk. Use the
existing configured build; a new build still needs the documented dependencies.

```bash
ROOT=/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1
BUILD="$ROOT/build-test"
cmake --build "$BUILD" -j2
ctest --test-dir "$BUILD" --output-on-failure \
  -R '^(SlabDonorEqualWork|python_(donor_cost_summary|resident_donor|resident_donor_case|fixed_route_lifecycle|disk_route_probe))'
OUT="$(mktemp -d /tmp/dfkv-donor-cost.XXXXXX)"
"$BUILD/slab_donor_cost_test" --gtest_output="xml:$OUT/cost.xml"
python3 "$ROOT/deploy/validation/donor_cost_summary.py" \
  --xml "$OUT/cost.xml" --output "$OUT/summary.json"
```

Native reruns require a **new** evidence/runtime tag and a new independent
normal-closed-R4 clone, source/control/route registration, qualification and
health/cleanup gates. Do not rerun saved commands against any closed VM.
