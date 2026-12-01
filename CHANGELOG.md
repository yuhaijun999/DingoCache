# Changelog

## Unreleased

- Add opt-in bounded native timeout capture for resident-donor diagnostics,
  retaining separate workload and observer outcomes without changing eviction;
  validate separate static/shared compile records before capture startup.

- Add test-only table-sync/shared-lock stall diagnostics and expose separate
  table, bind and record-write observations without changing production I/O.

- Isolate opt-in resident-donor periodic metric transport gaps from client
  termination; preserve strict mandatory evidence, process deadlines and
  conservative sync-tail diagnostics without changing production policy.

- Add bounded single-store resident-donor diagnostics, matched-work allocator
  observations and complete prefix membership accounting; preserve production
  policy/defaults and keep isolated mechanism evidence separate from formal A/B.

- Add explicit default-score validation profiles and an opt-in two-hour prefix
  replay with observed client-cost accounting; diagnostic only, production
  defaults unchanged.

- Add opt-in repeated new-prefix diagnostics with absolute per-round schedules,
  single-read controls, refill-history accounting and complete planned-round
  denominators; preserve existing default traces and production eviction rules.

- Extend prefix diagnostics with bounded sparse arrivals, independent one-second
  reuse/five-second hot scheduling and an explicit P30 comparison; preserve
  existing default traces and budget client timeouts by actual duration.

- Add offline prefix first-break attribution, controlled allocator victim tests
  and explicit bounded protection-window diagnostics; distinguish observed
  misses from unobserved suffix residency and keep production rules unchanged.

- Add opt-in fixed-path RDMA route qualification and serial fresh-store validation,
  using the production C++ key/ring oracle, complete route fingerprints and
  fail-closed archive/audit/cleanup gates; keep production policies unchanged.

- Add a bounded RDMA independent-client resource staircase with raw terminal,
  operation-drain and process-lifecycle checks; document disk2-only diagnostics
  separately from earlier two-physical-disk runs; flag directory-dependent
  routing as a blocker for strict causal A/B comparisons.

- Add bounded RDMA RAM/coalescer configuration and local capacity diagnostics,
  independent cold-key concurrency probes and observable memory/MR budgets;
  retain explicit resource-sampling omissions when an owned client exits.

- Add RDMA MAX_READS/bucket-boundary diagnostics, identity-bound server/client
  resource sampling and fail-closed startup rejection checks, with unit tests
  and explicit limits on synthetic stability and resource-accounting claims.

- Add opt-in RDMA prefix recovery diagnostics for clean and dirty restarts,
  bidirectional eviction-policy switches and repeated recovery under pressure;
  distinguish warm-cache preservation from intentional dirty cold reset.

- Add independent-worker RDMA prefix-chain diagnostics with privately owned
  handles, fixed per-worker schedules, checked first-gap/refill accounting and
  explicit C-ABI overlap evidence; preserve production scoring and distinguish
  paced concurrent streams from a global open-loop performance benchmark.

- Add opt-in mixed-size prefix-chain diagnostics with explicit global-watermark
  evidence, periodic resource samples and long-duration alternating policy pairs;
  retain default scoring and distinguish donor/background activity from watermark
  victims and continuous-prefix proxies from inference-engine benefits. Preserve
  earlier ledger ordering and add explicit opt-in due-first scheduling without
  relaxing timing guards.

- Add ACK-aged RDMA prefix-chain delay and continuous capacity-turnover diagnostics,
  with hot-prefix refill, explicit censoring and alternating fresh-policy pairs;
  preserve scoring defaults and exclude inference-engine adoption and TTFT.

- Add bounded real-RDMA prefix-chain replay and fresh legacy/lifetime correctness
  pairs, with checked payloads, separate refill costs and complete raw accounting;
  report usable-prefix proxies rather than inference-engine adoption or formal A/B.

- Add a bounded stateful FIFO fake for shared-prefix reuse, suffix refill and
  serial capacity competition, with raw transition audits and full-denominator
  accounting; do not model production lifetime/legacy or threaded concurrency.

- Add bounded synthetic prefix-chain traces, separate scripted fake lookup/load
  replay and raw-ledger business accounting with fixed request denominators;
  keep production policies unchanged and distinguish prefix reuse from key hits.

- Add opt-in continuous delayed-reuse streams to RDMA arrival/hot-set diagnostics,
  with ACK-aged eligibility, explicit right-censoring and complete refill/native
  accounting; retain production scoring and policy defaults.

- Add explicit long-window reversed RDMA pressure diagnostics and offline
  business-cost sensitivity with fully specified hypothetical weights; retain
  production scoring and policy defaults.

- Add opt-in bounded RDMA pressure/P diagnostics and actual C++ score-order
  regressions; preserve production scoring and policy defaults.

- Document a tested but unadopted lifetime candidate-retention prototype and
  retain cross-path selection diagnostics; preserve production eviction behavior
  after default-profile RDMA results failed to establish a benefit.

- Add opt-in hot-miss refill to RDMA residence diagnostics with per-key loss,
  refill and subsequent-hit accounting, plus bounded candidate-selection tests;
  keep existing request defaults and production eviction behavior unchanged.

- Add RDMA-only long-residence and delayed-first-reuse diagnostics with distinct
  hot/cooled/unread cohorts, explicit accelerated score parameters, ACK-aged
  first outcomes, separate refill accounting and alternating fresh-policy runs;
  retain production defaults and distinguish diagnostics from formal A/B.

- Add explicit RDMA fixed-arrival replay and a repeatable guest-only two-policy
  matrix with strict transport, full-denominator and io_uring metric audits;
  add isolated class-pressure checks and independently owned replay configs;
  retain production defaults and separate diagnostic coverage from formal A/B.

- Connect real scalar TCP clients to the bounded fixed-arrival scheduler, with
  worker-owned handles, staged logical-state proofs and guarded raw-ledger
  audits; add opt-in legacy-only collection without changing production defaults
  or authorizing formal A/B sampling.

- Add immutable A/B preparation bundles, supervised fake-run evidence audits and
  repeatable two-policy TCP/slab correctness smoke; keep formal sampling blocked,
  GPU excluded and production defaults unchanged.

- Account runtime slab metadata writes, partial progress, failures and syncs by
  operation/eviction origin, and expose scoped lifetime allocator lock timing;
  preserve existing metric meanings, eviction decisions and production defaults.
- Add explicit-lifetime RXE Serve regressions for grant-before-client-read,
  duplicate release, failed preparation and queued cancellation; separate O5
  functional closeout from unfulfilled formal acceptance and GPU exclusions.

- Add opt-in cross-process CPU dedup runtime validation for controlled sharing,
  owner failure and dead-owner recovery; document the separate proposed GPU
  status contract without changing production APIs or defaults.

- Add repeatable guest-only CPU dedup RXE/io_uring validation, controlled native
  waiter/fallback tests and same-handle stopped-service TTL checks, with frozen
  byte/status/metric oracles and explicit retained-resource/safety boundaries.

- Expose explicit CPU-deduplicated batch GET statuses through additive C and
  validation Python APIs and opt-in guarded smoke reports, with observed
  enablement, isolated backend namespaces and no direct-API fallback/change.

- Add an explicit C++ CPU-deduplicated batch GET status API with successful
  payload reuse, bounded authoritative fallback on failure, claim cleanup and
  once-only logical metrics; retain direct-only C/Python APIs and shm layout.

- Add bounded SG C ABI probes and a guest-only two-policy RXE/io_uring matrix
  with strict per-item byte/status verification, owned-process cleanup and
  repeatable reports; retain the diagnosed TCP zero-capacity limitation.

- Add direct-only, single-pass SG batch GET status APIs in C++ and C, preserving
  per-item failures and lengths without changing legacy SG retry/dedup behavior;
  keep Python SG, dedup status propagation and formal A/B as separate work.

- Document rebuilt RXE/io_uring batch GET C/Python/report validation, including
  mixed outcomes, legacy-symbol fallback and stopped-service failure ledgers;
  retain separate server-grant metrics and unchanged formal A/B/default gates.

- Connect optional batch GET C status results through the validation Python
  client to opt-in namespace-batched smoke reports; retain legacy no-hit as
  unresolved, preserve strict gates and add explicit TCP correctness mode.

- Add a compatible direct-only batch GET C status API with stable per-item
  results and fail-closed call-level errors; keep legacy symbols unchanged and
  leave Python, SG and dedup status integration for separate steps.

- Add a direct-only status-preserving C++ batch GET API with shared legacy bool
  projection, safe response-shape checks and retained parallel/sharded reads;
  leave batch C ABI/Python, SG and dedup status integration for separate steps.

- Document rebuilt RXE/io_uring scalar GET status validation, including explicit
  misses, capacity errors and stopped-service failure reports for both policies;
  keep client outcomes separate from server grants and formal A/B gates.

- Add an independent status-preserving scalar GET C API and optional Python
  trace-client support; distinguish explicit absence from failures while keeping
  legacy-library no-hit unresolved and strict smoke gates unchanged.

- Add a status-preserving C++ scalar GET API with compatible bool wrappers,
  safe response validation and regression tests; leave C ABI/Python integration
  for separate steps.

- Add bounded loopback real-client smoke with exact-child timeout supervision,
  strict ACK/hit gates and failure ledgers; validate small RXE/io_uring cases
  without starting formal A/B or changing eviction defaults.

- Add a minimal namespace-bound trace adapter over the existing C ABI client,
  with byte validation, unresolved no-hit results and lifecycle tests; real-service smoke
  and formal A/B remain pending.

- Add opt-in staged fake replay with drained initialization/warmup/measurement
  gates, exact payload-state checks and separate planned/offered phase accounting.

- Supervise threaded fake replay in an owned child process with bounded TERM/KILL
  escalation, exit/result consistency checks and persistent unknown-outcome failure reports.

- Add monotonic-clock threaded fake replay with bounded admission, no catch-up
  bursts and separate timeout observation/late-completion accounting; no real services.

- Add offline virtual-time fake replay with bounded queues, arrival-based deadlines
  and late-completion accounting; keep real service execution and formal A/B pending.

- Add a bounded offline synthetic eviction trace generator and strict plan/checksum
  validation with hardware-free tests; do not connect to services or start formal A/B.

- Document the formal eviction A/B protocol and explicit freeze prerequisites;
  keep numeric thresholds, independent approval and formal sampling pending.

- Add a bounded quick-eviction smoke with prefill, interleaved hot/cold reads,
  byte-exact validation and actual eviction/terminal checks, without shortening
  lifetime timing defaults or treating synthetic results as performance A/B.
  Support bounded pre-pressure waits, phase evidence and fixed fresh store paths
  for default-BOOST-window diagnostics. Add a fixed paced hot/cold retention
  scenario with real continuity gates and per-step evidence for repeated comparisons.
  Allow explicit lifetime-only P presets for isolated window screening; keep
  production defaults and scoring unchanged. Add delayed first-reuse cohorts
  with filler-only warmup, actual write-to-probe ages and complete read denominators.
  Add a mixed retention scenario separating repeated hot reads from three once-only
  delayed first-reuse cohorts under paced cold writes. Add sustained-arrival
  first-reuse sampling with automated cohort identity, ACK-relative age and
  complete read-denominator checks. Add opt-in sampled-miss refill driver
  diagnostics separating first outcomes, attempted/acknowledged payload writes
  and verification reads. Validate per-object refill chronology and reconcile
  verification GETs and acknowledged logical PUT/payload denominators in the
  opt-in eviction supervisor. Add a compact two-class pressure diagnostic with
  separate per-size admission, calibration, recurring-probe and scan accounting;
  retain legitimate early donor losses rather than assuming strict hot residency.
  Add an explicit multi-size 40/50-percent watermark diagnostic preset with
  pre-write effective-threshold checks and a required real watermark victim count;
  keep the original compact profile and production defaults unchanged.
  Add a bounded independent-reader pressure diagnostic with eight private reader
  handles, C ABI call intervals, variable complete-read accounting and verified
  watermark activity during the read/write stage; retain normal miss outcomes.

- Enforce RDMA connection idle deadlines while pending receives or reply SENDs
  require short CQ waits. Preserve disabled idle reclamation and disk-read drain
  ownership; cover real stalled SENDs and FIFO-close recovery.

- Add isolated Docker/QEMU disk diagnostics with deterministic byte-exact
  synthetic workloads and explicit real-RXE, kernel-io_uring and controlled-CQE
  validation boundaries. Keep formal acceptance and deployment separate.

- Consolidate lifetime operation and compatibility guidance: dual score indexes,
  numeric bounds, ACK migration, budget backpressure, controlled restart and
  explicit-legacy rollback. Keep hardware and formal acceptance gates open.

- Track decoded PULL requests through sync/async Serve with once-only logical
  outcomes and separate decided-but-unposted responses. Keep grant success
  independent of READY delivery and retain existing cleanup and wire behavior.

- Expose final RAM flush settlements, foreground RAM waiter returns and Store
  PUT follower completion counters as separate bounded cohorts. Preserve retry,
  ACK and write behavior; do not treat attempts as completed writes.

- Expose lifetime scan checks, eligible candidates and pin skips by scoring
  band and foreground/background/watermark path, per disk and in aggregate.
  Preserve eviction order, budgets and existing queue-population metrics.

- Add a critical, no-extra-delay alert for acknowledged RAM data dropped after
  terminal flush failure, with pinned Prometheus rule tests. Preserve generic
  health alerts and document scrape timing, restart resets and external routing.

- Export accepted lifetime read application intervals as per-disk and aggregate
  first/repeat histograms, keeping unknown recovered first reads separate.
  These are application-order observations, not read latency or total demand.

- Count final results from the two synchronous Node read APIs independently of
  eviction history, separating nonempty/empty success, misses, invalid calls,
  other failures and admission refusals without claiming all-path coverage.

- Export per-disk ghost key-membership windows from owner-start, loss and current
  settlement-prefix bounds. Distinguish valid empty windows from unavailable
  time; enabled snapshots now sample the shared lifetime clock.

- Track internal eviction-history loss boundaries for capacity truncation and
  failed recording, distinguishing unknown-time gaps without changing eviction
  or claiming a complete observation window.

- Associate final misses from the two synchronous Node read APIs with retained
  eviction evidence captured before reading. Export per-disk cohort coverage
  and snapshot-age sums without attributing causality or including PULL setup.

- Add explicit per-disk eviction ghost capacity via server flag/environment,
  defaulting to disabled. Reject malformed input and unsupported owners before
  opening storage; entry limits are not a validated memory budget.

- Expose opt-in eviction ghost history per disk, including retained capacity,
  recording gaps, truncation and settlement bounds. Keep recording disabled by
  default and reject unsupported owners before opening storage; history alone
  is not evidence of an eviction-caused miss.

- Carry sampled PULL grant completion through the lifetime observer, measuring
  dispatch and accepted owner update without backdating heat. Preserve legacy
  callback adapters, once-only grants and disabled-mode sampling behavior.

- Sample synchronous logical-read completion to successful lifetime application
  under the allocator lock. Export separate missing, unselected, rejected and
  invalid coverage; legacy notification callers remain explicitly unmeasured.

- Export recovery-origin eviction boot ages across foreground, background,
  watermark and donor paths. Reuse final pre-wipe timestamps without treating
  current-run tenure as pre-restart history or a complete survival curve.

- Export per-disk logical read-class estimates with availability, sampled time,
  bounded expiry resolution and R-ring backing bytes. Omit unavailable
  populations rather than presenting them as empty caches.

- Track allocator-retained logical read-class estimates with bounded NEW-window
  expiry lag and an internal Store observation API. Keep scoring queues separate;
  per-disk metric export exposes availability separately.

- Export successful foreground/background lifetime class scores as separate
  nonnegative and absolute-negative distributions. Reuse the existing final
  pre-wipe time and settle each call without cumulative floating subtraction.

- Export successful foreground/background lifetime class eviction ages, keeping
  unknown recovered history separate and avoiding cross-piece double counting.
  Add a final pre-invalidation clock check; refuse not-yet-started class wipes
  past the hard clock bound while preserving completed work.

- Export successful lifetime watermark scores as separate nonnegative and
  absolute-negative distributions. Reuse the final pre-wipe protection score
  without changing selection, budgets or invalidation rules.

- Export successful lifetime watermark eviction ages using the existing final
  pre-wipe timestamp. Separate unknown recovered history, including after reads,
  without changing victim selection, scan budgets or invalidation rules.

- Correct lifetime watermark protected-victim counts to use the final pre-wipe
  timestamp rather than earlier selection scores. Preserve victim selection,
  scan budgets and success-only accounting; expose the existing per-disk counts.

- Export successful lifetime donor scores as separate nonnegative and absolute
  negative distributions. Reuse the existing pre-wipe score and use floating
  sums to avoid large legal scores overflowing integer histogram totals.

- Export successful lifetime donor eviction ages using the existing pre-wipe
  timestamp. Separate unknown recovered history and failed invalidation from
  known-age samples without changing eviction selection or release rules.

- Export commit-map-visible recovered and unread populations separately from
  allocator-retained residents. Account for deferred Remove and failed
  invalidation without changing heat, visibility or physical release rules.

- Export sampled read-notification lock-held intervals paired with acquisition
  samples. Reuse timing state without changing heat rules; exclude the new
  ledger update and actual mutex unlock from the measured interval.

- Export sampled Store-lock acquisition wall time for lifetime read notifications,
  using thread-local sampling without a shared atomic counter. Keep existing
  processing-body timing and heat behavior unchanged.

- Sample one in 64 lifetime read-notification processing bodies and export the
  sample count, elapsed nanoseconds and sampled maximum. Preserve heat rules;
  exclude Store lock wait and end-to-end notification latency.

- Split rejected lifetime read notifications into identity scope, visibility,
  resident generation and allocator-guard reasons. Preserve the existing
  race-lost total, outcome partition and heat application rules.

- Export retained class rotation and per-extent free-slot vector backing bytes
  globally and per slab disk, including empty retained capacity. Preserve
  allocation/eviction behavior and keep map/heap overhead outside these gauges.

- Export PULL read-notification once-boundary outcomes: observer invocation,
  suppressed duplicate, empty payload and absent observer. Preserve existing
  authorization, notification timing and once-only behavior.

- Attribute participating io_uring payload completions to their owning slab
  disk, including partial/error and drain results. Export global and per-disk
  counters separately from synchronous reads, publishing at lease release.

- Add owner-thread io_uring reader completion diagnostics, including residual
  reads and discarded drain completions. Keep them separate from logical reads,
  synchronous Store I/O and exported per-disk metrics.

- Export Store-owned synchronous slab payload pread calls, returned bytes,
  negative results and short reads globally and per disk. Exclude metadata,
  recovery and externally executed prepared I/O; retain completed I/O accounting
  even when final-pin invalidation changes the GET result to an error.

- Subdivide synchronous PULL fallback grants by actual RAM, independent disk,
  copy leader and copied-follower routes, retaining an unknown category for
  legacy handlers. Preserve the coarse fallback total and existing grant timing.

- Subdivide PULL grant notifications by preparation path while preserving the
  coarse transport total. Carry RAM, staged disk, disk-to-RAM and publication
  wait provenance through moves and staging; keep synchronous fallback explicit
  and preserve the legacy success observer API.

- Export retained slot, extent, class and key-index array backing bytes,
  globally and per slab disk, including legacy mode. Keep base capacity distinct
  from lifetime-only storage, nested allocations, complete memory and RSS.

- Export conservative protection-bucket resident estimates, availability and
  retained summary-ring bytes globally and per disk. Preserve current-time
  expiry semantics and omit unavailable estimates instead of reporting zero.

- Export retained resident populations in global and class-local lifetime score
  queues, by disk and scoring band. Keep physical bands distinct from logical
  read classes, scores and protection; preserve counts until physical release.

- Export retained resident-identity, lifetime-state, dual-link, score-queue and
  class-version vector backing bytes, globally and per disk. Measure allocated
  capacity across deletion and recovery, not live objects or total process RSS.

- Export current recovered lifetime residents and their real-unread subset,
  globally and per disk. Rebuild the gauges on recovery and retain hidden pinned
  residents until allocator release; virtual reads do not consume the subset.

- Classify lifetime logical read notifications by RAM, independent storage,
  copy leader/follower and transport-grant completion paths. Keep coalescer
  fallbacks distinct from copied followers, with per-disk and aggregate counters.

- Export per-disk lifetime read-notification outcomes using existing counters.
  Preserve logical-read attribution and distinguish routed notifications from
  physical disk I/O; recovery virtual reads do not count as business reads.

- Export lifetime expiry bucket entry counts and retained bucket/token vector
  backing bytes, globally and per disk. Include empty extents and distinguish
  retained capacity from active protection registrations or total process RSS.

- Expose allocator-resident useful bytes and slot slack separately from visible
  committed payload, including per-disk allocation gauges. Preserve the existing
  allocated-minus-visible gap metric and distinguish pinned/in-flight payload.

- Export donor victims and payload bytes still scoring above KEEP, alongside
  unscored-victim counts, globally and per disk. Count successful releases only;
  valid recovered scoring state remains distinct from missing state.

- Export lifetime extent-donor payload and occupied-slot bytes, with aggregate
  and per-disk released-resident counts. Keep donor accounting separate from
  class and watermark reclaim; empty or failed donors add no victim bytes.

- Expose foreground lifetime class payload and slot bytes using successful
  class-event snapshots, excluding donor victims. Preserve completed eviction
  accounting when the incoming write fails, with aggregate and per-disk series.

- Export successful lifetime background class victims, payload bytes and slot
  bytes separately, both per disk and in aggregate. Preserve successful work
  before later invalidation failure; exclude watermark and donor reclamation.

- Include successful slab watermark evictions in evicted payload-byte totals.
  Export separate aggregate and per-disk watermark payload counters, distinct
  from freed slot capacity; skipped pins and failed invalidations add no bytes.

- Enable explicit lifetime eviction on real slab stores via CLI or environment,
  with strict startup numeric validation and pre-open disk-ACK enforcement for
  RAM write-back. Keep unspecified policy staged on legacy and reject explicit
  lifetime on the file backend. Clean recovery seeds virtual read count two
  with unknown history; dirty recovery retains its existing reset behavior.
  See [R45 configuration](docs/DISK_LIFETIME_R45.md). Earlier entries below record
  the preceding internally gated implementation steps.

- Unify internally enabled lifetime extent-donor selection across foreground,
  cold-steal and background growth. Scan the full pool, bound exact inspection
  to eight extents/8192 residents, and stop immediately after selected-donor
  persistence failure. Export separate selection and release-work counters.

- Track internally enabled lifetime protection in per-extent expiry buckets.
  Bind registration tokens to physical residents, preserve accounting after
  failed invalidation, and avoid stale-page debits during reads or slot reuse.
  Donor ranking and public lifetime readiness remain unchanged.

- Connect internally gated lifetime eviction through disk groups and node
  write-back. Require explicit disk-ACK for this internal RAM write-back path
  before opening any disk; retain typed budget backpressure and legacy ACK
  behavior. Public lifetime activation remains gated.

- Add internally gated lifetime watermark eviction with fair per-band cursors,
  per-victim score merging and one shared tick visit budget. Keep existing
  pressure-latch semantics, clear only successful slot records, and export
  budget/no-candidate/pin/soft-protection counters. Public policy stays gated.

- Add internally gated lifetime background class reclaim with 1024-visit lock
  slices and shared per-class tick budgets. Resume pending headroom on quiet
  ticks while keeping legacy watermarks/donors out of this staged path.

- Add internally gated foreground lifetime class selection with 1024-visit
  slices and per-PUT cumulative budgets, shared by single and batched writes.
  Preserve typed budget backpressure through finite RAM flush retries without
  misclassifying it as I/O failure. Public policy and background eviction stay gated.

- Maintain staged class-local and disk-wide lifetime score indexes with
  configurable read bands, atomic read migration and safe removal cursors.
  These are shadow indexes only; legacy eviction and public policy gates remain.

- Notify staged lifetime heat when a valid PULL grant becomes publishable,
  preserving disk/RAM source provenance through synchronous fallback.
  Keep grant accounting separate from RELEASE and retain legacy range handlers.

- Apply staged lifetime heat once per successful nonempty synchronous request,
  including RAM hits and coalesced followers, using original resident provenance.
  Keep PULL preparation deferred until grant success and preserve legacy behavior.

- Initialize staged lifetime resident metadata with physical identity ownership,
  and expose hard-clock initialization skips without failing committed writes.
  Public lifetime policy selection remains gated; legacy victim rules stay intact.

- Keep disk-read provenance with coalesced payloads across TCP, direct and
  asynchronous reads. Shared RAM promotions retain the original resident
  identity; failed, empty and fallback reads cannot inherit an older source.

- Finalize asynchronous disk leases before reporting read success. Deferred
  invalidation failures now reach prepared-read results and prevent RAM/READY
  publication. Validate byte provenance on release, and revoke failed grant
  registrations before freeing their source buffers.

- Defer RDMA io_uring-path mutations behind local disk reads and preserve the
  resulting request-order barrier while allowing grant releases to progress.
  Failed registered reads now finish their hidden RAM writer before the queued
  read owner is destroyed; successful SEND-source lifetimes are unchanged.

- Run RAM backing-index probes outside the RAM shard lock, preserving first-PUT
  ownership with a separate admission gate. RAM reads, SEND releases and prior
  flush completions can progress during the probe. Best-effort read promotion
  declines a busy gate instead of waiting under the publication fence.

- Preserve cross-tier ownership for direct batch PUTs: retire stale durable RAM
  copies, fence late read promotion, and wait for existing dirty PUT results
  without writing conflicting payloads. Batches remain disk-complete even when
  single PUTs use RAM ACK; new keys retain grouped disk writes and per-item
  engine/quota errors without new RAM admission.

- Retire obsolete durable RAM copies before foreground single PUTs, preserving
  dirty PUT ownership and dirty-watermark rejection. Old SEND pins retain their
  bytes; canceled read promotions cannot stand in for a new PUT or republish late.
  An old durable pin may cause disk fallback without waiting for SEND. Existing
  disk values still keep the first payload.

- Fence disk-read RAM publication and coalescing across Remove, including reads
  whose reservation or staging completion arrives late. Registered reservations
  retain their existing cancellation and SEND-pin lifetime protocol.

- Serialize foreground PUT and Remove across RAM and disk in every write mode,
  including direct batches with ordered, deduplicated key-stripe locking. A new
  PUT cannot enter Remove's gap between the two tiers. Background flushes remain
  independent so disk-ACK waiters can finish.

- Keep allocator persistence callbacks fail-closed after a disk metadata error.
  Reclaim work admitted before a deferred Remove's final invalidation fails can
  no longer clear/release that resident or rebind its extent after isolation.
  Logical removal accounting stays hidden while physical occupancy is retained;
  healthy legacy victim order and the existing dirty-restart contract are unchanged.

- Report requested/effective disk eviction policy, engine, staging and actual
  flag/env/API/default provenance through the existing startup config dump.
  All nine lifetime-only parameters are explicitly inactive in staged legacy,
  explicit legacy and file mode; configured values are shown as ignored, without
  validation. Explicit lifetime remains unavailable until stage 4.5.
- Log the first disk-group startup failure at ERROR. Invalid hash weight and
  slab write/granularity/sync/reclaim values now include the parameter, raw input
  and constraint before opening stores instead of only a generic startup error.

- Preflight interrupted-initialization directory whitelists before opening any
  disk. Reject resume roots that are symlinks, unexpected root entries and
  noncanonical/out-of-range extent names using the same rules as normal startup.
  Ordinary stores and stale initialization markers retain their existing rules.

- Preflight missing `slab_meta` layouts before opening any disk: reject existing
  state or unmarked nonempty directories without recreating metadata. Fresh
  directories remain supported; marked interrupted initialization still checks
  table/extent contents and geometry even when metadata has not been created.

- Preflight expected extent files read-only for stores with existing slab
  metadata, before opening any disk. Reject missing, non-regular or incorrectly
  sized extents; interrupted first initialization may still create missing ones.
  Share type/size validation with normal startup and avoid blocking on FIFOs.

- Check resume tables for nonzero bytes during all-disk read-only preflight
  when slab metadata exists. A marker without an epoch cannot authorize recovery
  of populated tables; normal and pre-epoch migration tables retain their data.

- Preflight `slots.tbl` size/type for stores with existing slab metadata before
  opening any disk. Missing tables are rejected except during interrupted first
  initialization; fresh stores remain supported. Share the shape check with
  normal startup and reject non-regular tables without blocking on FIFOs.

- Preflight existing slab epoch records before opening any disk. Corrupt,
  invalid-state or exhausted epochs are rejected read-only; missing epoch
  records still use the existing cold-migration path. Reject exhausted dirty
  epochs before recovery can clear their slot tables.

- Check every real slab store's existing `slab_meta` header read-only before
  opening the first store, so a later disk's incompatible persisted geometry
  cannot trigger recovery or epoch changes on earlier disks. Initialization markers are also checked read-only. Full layout preflight is not yet implemented.

- Validate all real slab stores' requested capacity and slot geometry before
  constructing the first disk store. Existing on-disk layout checks still run
  when each store opens; this is not a transactional startup guarantee.

- Validate disk eviction policy options and `DFKV_SLAB_EVICTION_POLICY` before
  constructing disk stores. Explicit `legacy` remains available; explicit
  `lifetime` is rejected until the implementation is ready. An unspecified
  policy preserves legacy behavior. `--slab-eviction-policy` overrides the
  environment without treating an explicit empty value as missing.

- Save vLLM connector recurrent-state (Mamba) objects only from the blocks
  the engine hands off for committed boundaries (`kv_connector_block_state`),
  instead of locating them by position in an append-only mirror of the
  block table. With MTP the engine's last cacheable boundary backs off one
  block, so a prompt's final chunk can cross a boundary while its slot still
  holds the running state; the positional save then published that running
  state under the boundary's key and a cross-instance load decoded garbage
  (reproduced on GLM-5.3-Flash at the default 8192-token budget with 2.33.1).
  Engines without the hand-off keep 2.33.2's fail-closed rule; with the
  hand-off this also restores the external hits 2.33.2 lost for prompts
  prefilled in one step.

- Fail closed on vLLM connector recurrent-state (Mamba) SAVEs whose
  boundary was not computed in the current step. The connector locates
  state blocks by position in an append-only mirror of vLLM's block table,
  which vLLM align mode does not keep append-only; such a SAVE now skips
  the state objects (logging a warning) so the prefix is never admitted,
  instead of possibly publishing another position's state.

- Make vLLM connector KV events survive cross-worker aggregation. Each
  BlockStored event now chains to its predecessor in the request instead
  of to the previous chunk this rank stored, so all ranks emit identical
  events. Replicated (MLA) payloads are striped across TP ranks, so one
  report per block now suffices for those groups while TP-sharded state
  still needs every rank; workers with no events still count toward the
  quorum. Previously, striped MLA events at TP > 1 were almost all dropped.

- Make vLLM connector lookup probe every key coordinate that the TP x PCP
  workers of a pipeline stage write, instead of only the lookup rank's own
  PCP/DCP coordinate. Under MLA with DCP, a prefix missing another DCP
  rank's shard was admitted and then failed to load; under GQA with DCP the
  lookup probed coordinates nobody writes and never reported a hit.

- vLLM connector fixes carried over from upstream MooncakeStore and
  vllm-ascend: skip pending loads that MultiConnector assigned to another
  connector (no SAVE from blocks it is filling); refuse sleep mode, whose
  page remap invalidates GPUDirect registrations; key the lookup IPC path
  by the global DP index so colocated external-LB engines do not share it;
  and derive the PP stage with PCP in vLLM's rank layout.

- Track cached prefill progress from vLLM's computed token position even
  when a step allocates no new block. Previously the connector skipped the
  update, so one sub-block prefill chunk permanently desynchronized the
  request tracker; a later SAVE could then select a retired source page
  and publish bytes that did not match the key. Keep the tracker's token
  IDs in step with that position for KV events, skip zero-token steps
  without an allocation, and resynchronize a lagging tracker with a
  warning.

- Preserve an initial, hard-budgeted receive chunk for dynamic GET and
  leased-PUT staging when enough connection capacity remains. Connection
  leases cannot fragment that chunk; pressure recovery reclaims only
  quiescent, aged QPs and never revokes pending replies, disk reads, or
  client READ grants. Truly exhausted pools still report backpressure.
  Separate connection-eligible and staging-reserved free-space gauges.
- Resume a marked interrupted first slab initialization only when its
  geometry, empty table, and existing extents prove an unpopulated layout.
  Preserve unknown or populated stores, and report the original startup
  syscall errno (including soft file-descriptor exhaustion) instead of
  silently creating missing data.
- Add local and peer QP identities to failed server CQ diagnostics without
  suppressing completion errors. The historical intermittent retry-exceeded
  failure has not yet been attributed to a particular peer lifecycle.

- Keep reply buffers behind their SEND fence while queueing early incoming
  requests in a depth-bounded FIFO. Control/PUT receives are ready before the
  reply is posted; receive-backed data sources retain their existing fence.
  This avoids both depth-one reply-buffer races and receiver-not-ready stalls
  in synchronous and io_uring loops, without timeout or retry changes.
- Reuse RDMA capability observations only within a known peer publication;
  invalidate them on endpoint failure, forced recovery and topology changes.
  Anonymous/static peers retain fresh-QP negotiation.
- Retain a bounded burst of idle data endpoints, retire excess endpoints after
  application inactivity, and keep explicit `DFKV_RDMA_POOL_MAX` limits exact.
  Keepalives no longer extend burst retention.
- Serve arena-resident dynamic-pull GETs through exact READ grants while keeping
  their arena pins until grant revocation. Account successful pull reads at
  release without double-counting fallback probes.
  Preserve the storage-handler latency boundary independently of client grant
  hold time.
- Apply the existing foreground PUT admission limit before RAM or disk work.
  Preserve admitted RAM first-writer completion ownership across conflicting
  duplicates, cancellation and remove/reinsert; do not bypass on a timer.
  At a positive RAM-ACK dirty watermark, reject only new keys before admission;
  this rejection never falls through to direct persistence. Zero watermark
  retains its explicit disk-ACK behavior.
  Keep admission and the first arena reservation under the same shard lock.
- Preserve the authoritative backing value after RAM eviction. A conflicting
  duplicate cannot create a RAM copy that differs from an existing disk key
  and then misinterpret an idempotent disk write as persistence of those bytes.
  Serialize foreground same-key PUTs across RAM admission and synchronous
  capacity bypass, so an in-flight disk owner cannot race a new RAM generation.
- Add per-phase connection diagnostics and optional registered PUT-source
  benchmarking. PUT and GET stall timing uses a monotonic clock and is disabled
  when not requested.

- Add a read-only native `dfkv_max_block_bytes` query and startup layout checks
  for HiCache host pools and vLLM cache groups. Undersized effective object
  bounds fail before cache traffic instead of only surfacing as runtime misses.
  Explicit limits and runtime transport rejection remain unchanged. Updated
  connectors require the matching native library export.

### v2.27.2 — Legacy and native vLLM compatibility

- Restore one connector package for engines with the legacy `get_finished`
  lifecycle and engines with native `get_transfer_results` support.
- On legacy V1 engines, carry failed request identities through supported
  worker metadata and enter the existing scheduler recovery/error path only
  after all participating workers finish. No fabricated block IDs or installed
  engine source-file patches are used.
- Preserve originating-child routing through nested `MultiConnector` metadata;
  do not retain or replay other connectors' historical metadata.
- Register the external connector's canonical name so MultiConnector can
  reconstruct cross-process statistics without terminating API output handling.
  Preserve an operator's existing registration of the same class.
- Keep serialized hybrid loads parked and fenced, quarantine failed external
  hits, and preserve cancellation/deferred-free ownership. Native engines
  continue to use their native request-failure protocol.
- Register CPU connector and worker lifecycle regressions in CTest, and cover
  old/native scheduler and executor behavior in their actual engine runtimes.
- Correct v2.27.1's native-only connector compatibility restriction. Legacy
  support requires the V1 worker-metadata, completion aggregation and scheduler
  recovery hooks; arbitrary V0 engines or partial protocol backports are not
  implied. No functional C++ changes, ABI/wire changes or stored-key migration.

### v2.27.1 — Request-level hybrid KV load recovery

- Adopt vLLM's native `KVConnectorTransferResults` protocol for hybrid and
  multi-group loads instead of reporting ambiguous, group-less block IDs.
- Publish paired receive completion/failure only after native writes and the
  owning CUDA device are fenced; cover misses, malformed results, exceptions,
  queue rejection and cancellation without losing or duplicating outcomes.
- Keep `load_async=false` I/O serialized on the model thread while parking
  hybrid requests until receive completion. Explicit device synchronization
  also handles runners that defer the load hook until after a forward pass.
- Bypass failed external hits for the rest of a request and rebuild retry
  metadata from fresh allocations, including resumed MRV1 and MRV2 requests.
- Remove the obsolete hybrid invalid-block scheduler patch. This connector
  requires native `get_transfer_results` / `failed_recving` support throughout
  the vLLM runner, executor and scheduler; older runtimes need an engine upgrade.
- Preserve single full-attention block-level recovery and stored-key layout.
  No functional C++/server, native ABI or wire-format changes.

### v2.27.0 — Runtime RDMA providers and native hybrid-state integration

- Include `ibverbs-providers` in the runtime image; exposing RDMA devices does
  not make them discoverable when the userspace hardware plugins are absent.
- Exercise real RDMA PUT/GET through the built runtime image when the CI
  hardware probe succeeds, rather than relying on version or TCP-only checks.
- Refresh the shipped SGLang hybrid Mamba/DSA patch for the pinned native
  GLM-5.3-Flash image, preserving indexer sidecars and actual scaled-MLA host
  geometry with the current allocator API.
- Add a bounded real-GPU offload/poison/restore regression for KV, indexer,
  temporal and convolution state, without model weights.
- Ship a targeted native vLLM GLM-5.3-Flash V2-runner patch: exclude the
  single-block kpool tail from generic position-indexed slot mapping, retaining
  the dedicated circular metadata builder and existing allocation policy.
- Document strict patch applicability and fresh cache generations. Native
  client/server wire formats and connector runtime code are unchanged.

### v2.26.4 — SGLang DeepSeek-V4.1 HiCache deployment guidance

- Add the verified preview-image HiCache/L3 recipe and physical side-pool
  requirements, including separate DSpark layout isolation.
- Correct the object-bound configuration: the payload ceiling does not raise
  the default 4 MiB RDMA object declaration. Explicitly select the data fabric.
- Correct HiCache size units and distinguish GPU/host write-through from
  asynchronous L3 backup, and local cache salt from L3 key isolation.
- Document paired cold/GET-backed hot verification and workload-dependent
  cache benefits. No connector runtime or functional C++ changes.

### v2.26.3 — vLLM acceptance coverage

- Replace the forwarding-only preemption test with a source-lifetime regression:
  block reuse must wait for the old SAVE, which must retain the original bytes.
- Cover consumer MRV1 synchronous/asynchronous recovery, prior-step/same-step
  preemption, continued prefill, decode and completion without duplicate LOAD
  or unauthorized SAVE.
- Clarify that compatible object layouts do not validate old cache contents.
  This release changes tests and documentation, not connector runtime behavior.

### vLLM preemption safety

- Fence cancelled receive work and in-flight SAVE sources through vLLM's
  pre-forward `handle_preemptions` hook, before recycled blocks can be
  overwritten. Synchronous LOAD submission remains in `start_load_kv`.
- Preserve LOAD metadata for consumer-only MRV1 requests resumed through the
  cached-request path while continuing to suppress SAVE work for that role.

### vLLM stable hybrid and speculative cache restoration

- Separate stable SAVE masks from LOAD requirements; exclude volatile draft
  state and validate required objects at each shortened lookup boundary.
- Bind full effective cache-spec geometry, including wrapped/DCP-adjusted
  specs, into the `vllm-multiwr-v4` identity. Earlier Python layouts cold-miss;
  the native C ABI and server wire protocol are unchanged.
- Reject unallocated LOAD destinations and incomplete source chunks instead
  of reading or publishing invalid cache state.
- Drain mutable/windowed SAVE sources before the next model step can overwrite
  them, while retaining overlap for immutable full-attention sources.
- Fence asynchronous GET completion on the owning CUDA device captured from
  the model thread, rather than the receive thread's default device.
- Preserve fresh allocation and LOAD state when preemption and resumption
  happen in the same scheduler step; clear the resume marker when MRV2
  introduces the request again.
- Restore MRV1 resumed requests from the complete allocated block table,
  including asynchronously loaded blocks, rather than the step's delta.
- Keep resumed SAVE completion accounting until finished GPU blocks can be
  released; invalidate old SAVE generations before reuse so queued or cancelled
  work cannot revive or decrement a new generation's counter.

### Operation-scoped RDMA staging

- Large scalar and scatter/gather PUTs negotiate exact operation-scoped
  staging leases. Successful STORE revokes the remote MR before recycling
  storage; failed connections keep storage until QP/MR teardown completes.
- Direct scalar/SG GETs negotiate dynamic pull descriptors and explicitly
  acknowledge release after local READ completions. Supported endpoints no
  longer reserve a connection-lifetime pull arena.
- `DFKV_RDMA_MAX_BLOCK_BYTES` remains the common PUT/GET object ceiling.
  `DFKV_RDMA_INLINE_PUT_MAX_BYTES` defaults to 4 MiB (0 disables leased PUT);
  `DFKV_RDMA_DYNAMIC_PULL` defaults to enabled (0 retains legacy pull).
  Both capabilities are optional and negotiated before connection sizing.
- Preserve mixed-batch invalid results and first-write-wins ordering; reuse
  pooled legacy endpoints without repeated capability-probe/QP churn.
  Insufficient GET capacity returns `kInvalid` without cooling a healthy peer.
- Add delayed-DMA, MR/chunk reclamation, pressure, generation, old-peer and
  posted-READ abandonment regressions. Hardware CI invokes the lease suites
  in SYNC/io_uring and TSan modes and distinguishes skipped hardware probes.
- Replace the in-process memory benchmark with an external-server client:
  retain clients during idle sampling, record sampled server RSS/committed/
  leased peaks, and validate every successful PUT with byte-exact GET.
  Samples are not exact hardware high-water counters.

### Hybrid inference cache correctness

- Revalidate vLLM's length-dependent state mask after shortening a lookup
  prefix, and reserve the sampling tail before lookup rather than truncating
  an already validated hit.
- Preserve each cache group's effective physical block coverage instead of
  treating a small attention block as a whole scheduler-LCM region. Respect
  nonpersistent scratch pools without forcing them into the hash geometry.
- Store every TP-sharded recurrent checkpoint under its physical rank in the
  `mamba` pool; retain attention replica striping without eliding required
  state-shard clients. Old collapsed state keys and affected underfilled
  heterogeneous layouts cold-miss after the identity correction; native wire,
  raw payload and C ABI formats remain compatible.
- Include the tested SGLang engine patch registering the missing DSA indexer
  sidecar in hybrid Mamba stacks. Correct recurrent bytes alone do not make a
  complete DSA cache; the indexer must survive the same fresh-process reload.

### GPUDirect load memory ordering

- Fence device-direct GET completions with a post-batch device
  synchronization so kernels launched after the load observe the RDMA BAR
  writes; arming `CU_POINTER_ATTRIBUTE_SYNC_MEMOPS` at registration where the
  driver accepts it (VMM/cuMemMap pools reject it with a one-shot warning).
  Observed live as exact-hit loads whose generation degraded into empty
  reasoning until reordered. `DFKV_GPU_LOAD_FENCE=0` disables the fence.


### SGLang Prefill-CP storage identity and physical rail affinity

- Fixed SGLang DP-attention rail affinity to use the world-group node-local
  process rank instead of TP/PCP coordinates. Eight TP-of-1 schedulers no
  longer collapse onto rail 0; missing physical rank now fails startup.
- Added the explicit `prefill_cp_storage_layout=replicated` contract for
  rank-replicated MLA Prefill-CP. All CP readers retain the deployed CP size but
  address the elected writer's `pcp_rank=0` key. DCP, DSA cache-layer split,
  sharded, and ambiguous layouts fail closed.
- Added HiCache parallel-identity and contiguous-prefix existence metrics, plus
  native per-rail successful logical PUT/GET operation and payload-byte
  counters.
- Fixed three latent device-direct backup branches that referenced an
  uninitialized page count/component count, and refreshed the CPU-only vLLM
  test shims for the current world-group and asynchronous-load contracts.

### RDMA receive-pool default capacity

- Raised the default `DFKV_RDMA_RECV_SEGMENT_SIZE` hard budget from 16 GiB to
  128 GiB. The receive pool remains lazy: startup commits only the initial
  256 MiB chunk, so the larger default expands the growth ceiling without
  eagerly pinning or registering 128 GiB. Explicit operator overrides are
  unchanged.

### vLLM long-context node-dedup load windows

- Added opt-in `load_window_keys` and `load_window_min_keys` connector settings.
  Large replicated loads can now publish bounded native GET results before the
  same-host GPU dedup wait deadline, while short requests retain one native GET.
- Defaults remain disabled. Values are validated at startup, preserve key/result
  order, and retain one outer connector metric for the logical load.
- On xb01-0064, a 1,000,000-token TP8 GLM-5.3 hot load with 128-key windows
  reduced TTFT from 39.35 s to 22.92 s and reduced native remote fetches from
  approximately eight copies to one, with zero dedup fallback. A 4,096-key
  threshold kept the 65,536-token/C10 path unwindowed at 35,622 total tok/s.

### Adaptive RDMA receive capacity and bounded high-water reclaim

- Replaced the eagerly committed monolithic RDMA receive segment with a lazy
  chunk pool. `DFKV_RDMA_RECV_SEGMENT_SIZE` remains the hard process budget;
  `DFKV_RDMA_RECV_CHUNK_BYTES` (default 256 MiB) controls incremental commits.
  Each connection publishes and registers only the chunk containing its lease.
- Decoupled `DFKV_RDMA_MAX_BLOCK_BYTES` from physical connection geometry. It
  remains the logical safety ceiling, while data QPs now negotiate a
  power-of-two class sized to the current operation, with
  `DFKV_RDMA_CONNECTION_MIN_BLOCK_BYTES` (default 256 KiB) as the floor.
- Idle endpoint reuse selects the smallest sufficient class, and a full idle
  pool prefers a smaller returning QP over its largest retained QP.
- Extended adaptive geometry to QP depth: scalar operations open depth-1 QPs,
  while batched operations select the smallest sufficient power-of-two depth.
  Pool reuse and resource accounting now match both block and depth classes,
  with bounded per-class opened/active/idle metrics.
- Replaced per-connection pull-read MR registration with type-2 Memory Windows
  over shared per-PD chunk MRs. Hardware without Memory Window support retains
  the exact-range MR fallback and exposes which path each connection used.
- Affinitized growth chunks to their first rail/NUMA node, and added idle
  shrinking for empty non-initial chunks (`DFKV_RDMA_RECV_CHUNK_IDLE_MS`,
  default 60 s). The initial shared chunk is never released.
- Changed watermark eviction to a persistent high/low hysteresis drain bounded
  by `DFKV_SLAB_EVICT_MAX_EXTENTS_PER_TICK` (default one). Whole extents clear
  `slots.tbl` in one contiguous write instead of one 64-byte pwrite per slot.
- Added receive-pool growth/shrink/budget, pull Memory Window/fallback,
  adaptive connection-class, and watermark active/tick/duration/clear metrics.
- Reused one preallocated zero-record buffer for extent metadata clears,
  removing allocation and repeated zero-fill work from the watermark lock.
- Completed vLLM replicated-MLA rank convergence: converged client-rank mode
  automatically enables native same-host GPU rendezvous, so one rank performs
  each remote GET and CUDA IPC publishes identical bytes to TP followers.
- On xb01-0064, 80 live 1 MiB data QPs under a 64 MiB logical ceiling used
  674 MiB across three lazy chunks and completed 10,000/10,000 PUTs; v2.23.3's
  fixed geometry exhausted an 8 GiB segment at roughly 15 such QPs. Sustained
  64 GiB high-water PUT improved from 5.39 to 6.71 GB/s, p99 from 63.8 to
  24.1 ms, and max latency from 496.8 to 50.8 ms.

### vLLM hybrid state and explicit TCP staging

- Accepted align-mode hybrid cache groups whose Mamba block size differs from
  the attention cache block size. The connector already resolves the scheduler
  LCM and preserves each group's physical block geometry; the old equality
  gate incorrectly rejected Qwen3.8-Flash-Next (`400` vs `4`) at startup.
- Added opt-in `require_rdma=false` for the vLLM connector. The default remains
  fail-closed GPUDirect RDMA; the opt-in path uses libdfkv's bounded host
  staging plus final CUDA publication and enables a correctness-first fallback
  when a platform's inbound GPUDirect GET path is unusable.

### LMCache rank-local rail affinity

- Added opt-in `rail_affinity` and `rail_affinity_fallbacks` plugin settings to
  the in-process LMCache dfkv connector. Each worker now uses LMCache's explicit
  per-host `local_worker_id` to apply the shared primary/fallback policy before
  opening the native client; missing or invalid local metadata fails closed.
- Kept the MP-server L2 adapter unchanged because it owns one shared dfkv
  client and has no single physical GPU rank at construction.

### vLLM rank-local rail affinity

- Added `rail_affinity` and `rail_affinity_fallbacks` to
  `DfkvStoreConnector`. Before opening the native client, each vLLM worker now
  maps its world-group local rank to one primary plus a bounded ordered
  fallback set, then sets `DFKV_RDMA_DEV`, `DFKV_RDMA_PRIMARY_DEV`, and
  `DFKV_RDMA_NUMA=0`.
- Moved the rail-list parsing, fallback bounds, duplicate rejection, and
  environment update contract into `dfkv-common`; SGLang HiCache and vLLM now
  share one implementation while retaining their framework-specific physical
  rank resolution.

### RDMA connection capacity

- Unified scalar and scatter-gather data operations on one exclusive-ownership
  endpoint pool. Control operations remain isolated. Ring autoscaling now sizes
  `nodes × 2 pools × max(pool limit, rails) × 1.25`.
- Lowered the per-peer/pool idle default from 16 to 8: seven process-wide read
  workers plus one warm spare avoid reconnect churn, while a cap of four is
  proven to reopen three endpoints under a seven-way concurrent wave.
- With 4 MiB blocks and depth four, one pull data connection leases
  33,587,200 bytes. The xb01 14×TP8, per-pool-limit-8 envelope is 896 data plus
  896 smaller control connections per server. Including 25% churn consumes
  37,984,665,600 bytes (35.4 GiB), so xb01's 64 GiB setting remains sufficient;
  increasing it to 128 GiB is unnecessary.
- On xb01-gpu-200b-0064, 64 GiB and 128 GiB segments both registered on
  `ib7s400p6` with zero allocation failures. Readiness took 21 s and 43 s
  respectively, so 128 GiB doubles the pinned MR and adds 22 s startup latency
  without serving the current capacity envelope.
- Added client idle/active pool gauges by operation lane and rail, live
  connection gauges by peer and local rail, and the pool limit. Added server
  receive-segment used/free/largest-range, allocation-failure, pull/legacy
  connection, and data/control leased-byte metrics.
- `rail_affinity=true` now assigns each rank one primary plus one ordered
  neighboring fallback HCA by default. `rail_affinity_fallbacks=0` restores
  strict one-rank/one-rail binding; larger values remain bounded by the
  configured HCA list.

### Metrics HTTP clean close

- Consume the complete HTTP request-head section, bounded to 32 KiB and by the
  existing accept-time absolute deadline, before rendering server or MDS
  metrics. Closing no longer leaves unread Prometheus headers that force Linux
  to send a TCP RST and truncate large remote scrapes.
- Preserve the existing one-request connection model, connection cap,
  slow-drip protection, health/readiness semantics, and send timeout. Successful
  responses now finish with an explicit write-side shutdown and clean EOF.
- Add realistic Prometheus headers, a 256 KiB byte-exact response, clean-EOF,
  split-header, header-drip, and oversized unterminated-header regressions.

### CUDA GET pinned publication pool

- Replaced per-operation CUDA host registration for GET publication with a
  process-wide, bounded, reusable portable-pinned bounce pool. Slots are fixed
  size, allocated and pinned/registered once on first use, exclusively leased,
  and returned only after the stream-ordered host-to-device copy synchronizes.
- Added `DFKV_CUDA_PINNED_POOL_BYTES` (default 67108864, 64 MiB; maximum
  4 GiB) and `DFKV_CUDA_PINNED_SLOT_BYTES` (default 4194304, 4 MiB; accepted
  range 4 KiB–64 MiB). Values are positive decimal byte counts; the budget
  rounds down to whole slots with at least one and at most 4096 slots. Invalid
  sizing warns and falls back to both defaults. Allocation is lazy, so
  pinned-memory and memlock consumption grows only to the concurrent high-water
  and remains bounded by that rounded per-process budget.
- When every slot is leased and the budget is exhausted, CUDA GET publication
  blocks until a slot is returned rather than allocating beyond the bound.
  Payloads larger than one slot are published in fixed-size chunks.
- Kept RDMA retry data in operation-owned pageable staging. Only the final
  winning attempt is copied through the pinned pool to caller CUDA memory, so a
  failed rail cannot partially publish into the caller buffer. Direct
  GPUDirect GET would violate that retry fence; GPUDirect PUT remains unchanged.
- CUDA context preservation, multi-device publication, byte-exact mixed
  scatter-gather behavior, synchronous completion, fail-closed CUDA errors,
  parent-process teardown, and fail-closed post-fork child behavior are
  preserved. A slot whose stream synchronization fails is quarantined and kept
  pinned until process exit rather than risking release while the driver may
  still reference it. Deployments must provision `RLIMIT_MEMLOCK` for the
  pool's lazy high-water plus other locked memory.

## 2.33.0

- Reclaim globally by bounded slot-level read/write recency instead of dropping
  whole extents at the disk high watermark. New admissions and successful reads
  move behind the scan cursor; pins and metadata-invalidation failures still
  prevent reuse. Successful new writes can renew recent pressure below high,
  but inactive pressure history expires after 128 completed quiet observations.
- Replace `DFKV_SLAB_EVICT_MAX_EXTENTS_PER_TICK` with
  `DFKV_SLAB_EVICT_MAX_VICTIMS_PER_TICK` (default 256 slots; scan cap four times
  the victim cap). Watermark eviction counts now measure objects; the obsolete
  max-extents gauge is replaced with victim/visit gauges.
- Read logical HiCache anchor markers through native GET on consumption,
  refreshing their recency and propagating missing markers rather than
  reporting unconditional success. Existence probes remain non-promoting.
- No wire protocol, native client ABI, namespace or persisted-format change.
  Existing compatible clients may continue to connect; logical-anchor HiCache
  users should update the Python connector for marker recency/miss handling.
  The vLLM and LMCache connector versions follow the release, without a new
  compatibility requirement from this change.
- PUT tail-latency overhead and cross-workload/long-term stability remain
  qualification risks; bounded reclamation does not guarantee zero overhead.

## 2.32.0

- Skip synchronous disk-follower queue scans when a connection has no deferred
  follower. Pinned-RAM dynamic GET and RELEASE replies keep the existing ordered
  queue, exact READ grants, revocation, and SEND-buffer fences.
- Cover duplicate sliced disk reads, missing keys, and out-of-order disk
  completions in one real-RDMA `RangeMany` window with coalescing enabled.
- Document matched dynamic-GET performance comparisons. Controlled public
  2.30/2.31 runs did not reproduce a previously observed small-object slowdown;
  the queue-scan optimization reduces CPU work but does not establish a material
  end-to-end throughput gain. Protocol and v2.28 default-client compatibility
  are unchanged.

## 2.31.0

- Make every RDMA GET, including string `Range`/`RangeMany`, use dynamic
  one-sided READ grants with explicit RELEASE/ACK. Remove responder-WRITE GET,
  fixed pull arenas, writer cancellation/CQ-drain ownership and the
  `DFKV_RDMA_DYNAMIC_PULL` escape hatch. PUT WRITE operations remain.
- Give new clients a dynamic-only handshake and token-free 25-byte readiness.
  Servers retain a bounded v2.28 default-client adapter: legacy dynamic
  bootstrap gets its original 33-byte readiness and a real live-connection
  token. Retirement proofs validate that connection and the invariant that
  this server never issues GET WRITE; unknown/closed tokens fail.
- Upgrade servers first, then clients. New clients reject old servers;
  v2.28 clients with dynamic pull disabled and historical WRITE GET APIs are
  not supported. Do not roll a server back after activating new clients
  without restoring matching clients.
- Promote disk reads into the RAM tier only when the returned bytes contain
  the complete object. Cold slices can no longer replace the whole cached
  value. Keep offset, full stored length and returned slice length distinct.
- Preserve io_uring preparation and source ownership for dynamic GET,
  depth-windowed string batches, whole-object capacity rejection and
  explicit release of empty EOF grants. Remove retired GET-WRITE/fixed-pull
  metric series rather than exposing misleading zero aliases.

## v2.19.0 — 2026-08-13

### CUDA GET correctness

- Fixed a `RangeInto`/`RangeIntoMulti` failure in which the host publication
  path could call `memcpy` with a CUDA device destination and terminate the
  process with `SIGSEGV`.
- Added an explicit destination kind to range reads. CUDA GETs now receive RDMA
  data into operation-owned pinned host staging and publish it with asynchronous
  host-to-device copies only after the final healthy rail attempt succeeds.
  Completion remains synchronous: the call returns success only after the CUDA
  stream has completed publication.
- Applied the same publication and retry fence to contiguous ranges, mixed
  host/CUDA scatter-gather ranges, and rail retry, so a failed attempt cannot
  publish partial CUDA data before a later attempt succeeds.
- PUT and memory-registration behavior are unchanged and remain GPUDirect.
  CUDA GET adds temporary pinned host memory, a host-to-device copy, stream
  synchronization, and associated allocation/registration overhead. This is a
  known performance tradeoff pending safe direct-GPU retry fencing; deployments
  should validate pinned-memory and memlock capacity for their concurrent GET
  payload.

## v2.11.1 — 2026-08-10

### Release

- Corrected the tag workflow to keep the generic no-HCA release runner from
  executing hardware-only `RdmaLoopback.*` tests. RDMA remains gated by the
  dedicated compile and probe-gated Soft-RoCE CI jobs and by qualification on
  real RDMA hardware.
- Require every release tag commit to be reachable from `origin/main`.
- The immutable `v2.11.0` tag published no release assets because its generic
  runner attempted those hardware-only tests; v2.11.1 supersedes that failed
  publication attempt without data-path behavior changes.

## v2.11.0 — 2026-08-09

### Observability

- Added one bounded native `KVClient` snapshot covering operation, peer health,
  ring/MDS, RDMA rail/CQ/MR/timeout, TCP pool, and same-host dedup state.
- Mirrored the same native allowlist into SGLang HiCache and vLLM Prometheus
  endpoints without adding work to the transfer request path.
- Added opt-in connector-fleet OTLP push for SGLang HiCache, LMCache, and vLLM,
  with stable connector, host, rank, model, deployment, connector-package, and
  native-library identity.
- Added explicit last-good poll health (`success`, failure count, last-success
  time) so snapshot failures cannot masquerade as healthy zero traffic.
- Added MDS per-operation etcd request/error/latency metrics, MDS readiness,
  consumer counts, group capacity/hit/version/stats aggregates, and server
  startup/readiness/health gauges.
- Added bounded per-rail server and client traffic/error series, receive-segment
  capacity, io_uring activation/fallback, storage engine, RAM-tier, slab
  allocator/rebuild, and TCP pool/backoff diagnostics.
- Expanded the provisioned Grafana connector and cluster dashboards with
  readiness, poll freshness, empty-ring/MDS state, dedup, transport failures,
  receive-segment, rail bandwidth/errors, group capacity/hit ratio, and etcd
  latency views.
- Added Prometheus alert rules for server/MDS readiness, storage health, etcd
  errors, version skew, missing heartbeat stats, RDMA failures/capacity,
  connector poll staleness, empty rings, MDS reachability, TCP backoff, and
  dedup rendezvous timeouts.
- Corrected the default zero-dependency exporter contract: it sends OTLP/HTTP
  JSON to the HTTP receiver (normally port 4318); port 4317 is only for an
  explicitly selected OpenTelemetry SDK gRPC exporter.
- Made connector telemetry lifecycle-safe: process-shared recorders are reference
  counted, final metrics/traces flush on the last close, failed exports preserve
  window maxima and uncommitted native counter deltas, and constructor failures
  release native handles and telemetry acquisitions.
- Made one scrape-time MDS group range serve both readiness and aggregation;
  scrape traffic is separately labeled `op="metrics_range"`, and latency
  histograms now resolve bounded failures through 60 seconds.
- Added explicit missing-scrape/missing-connector alerts, bounded dashboard
  resource variables, and canonical `slot_size` slab labels.

### Operations and release

- Added `dfkvctl stat --all` health classification from stable server gauges,
  explicit handling for legacy metrics, and all-group MDS discovery/stat views.
- Added atomic operational artifacts for membership audit, load regression,
  tenant quota, and node-replacement workflows, plus GPU same-host dedup
  reproduction.
- Added a least-privilege, tag-gated GitHub Release workflow. It reruns tests,
  validates observability configuration, builds portable RDMA/io_uring binaries
  and all three connector wheels, emits SHA-256 checksums, and publishes assets
  once through a draft-to-immutable release transition.
- Made root `VERSION`, C++ binaries, and Python connector package versions a
  CI-enforced release contract.
- Tightened the install/package manifest so generated caches and local build
  artifacts are excluded while supported sources, deployment files, tests, and
  documentation remain available in the release archive.
- Hardened `dfkv_bench` as a regression gate: GET uses one up-front registered
  MR arena, setup fails closed instead of falling back to ad-hoc registration,
  goodput excludes failed operations, diagnostics expose control-plane and RDMA
  availability/errors, and both current and legacy output remain parseable.
- Release and CI now validate the runtime container end to end, preserve and
  verify versioned `libdfkv.so` SONAME symlinks, smoke-import the shipped SGLang
  and vLLM packages under Python 3.12, and verify installed wheel metadata and
  vendored telemetry contents.
- Fixed signed-integer overflow in the etcd Base64 decode accumulator; long
  membership values now remain defined under UBSan and decode byte-exactly.
- Made the RAM flush-backlog gauge include dequeued in-flight writes, closing a
  false-zero readiness window that could race the background reclaimer.
- Pinned release Actions, runtime/CI base images, and the bundled observability
  stack to reviewed immutable digests; Grafana now fails closed unless the
  operator supplies a non-default administrator password.

### Compatibility

- No data-format migration is required.
- Metrics and tracing remain opt-in. Existing deployments that do not enable a
  metrics port or connector telemetry retain their prior data-path behavior.
- Dashboards and alert rules target the v2.11.0 metric contract; missing series
  on older nodes indicate rollout state, not a numeric zero.
