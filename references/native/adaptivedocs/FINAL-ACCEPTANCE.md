# Adaptive V1 final native closure specification

Preregistered12December2026, before any final-profile PostgreSQL results. Component remains OPEN/UNSEALED. No isolation, invariants, retry budgets or deadlines change. A passing final campaign plus independent source/state/model review closes this scoped correctness prototype; it does not establish general correctness or production readiness. New defects must be repaired, not suppressed. This is not a performance campaign.

## Fixed final native matrix per toolchain

| Group | Leaves | Accepted work items | Required purpose |
|---|---:|---:|---|
| Previously reviewed expanded cases | 18 | 188 | Six smoke cells, two sparse transitions, six interruptions, two duplicate/tenant domains, two catalog races |
| Previously reviewed real COMMIT cuts | 12 | 24 | Fixed policies/admissions, retained unknown, reconciliation and explicit same-identity resumption |
| Original read-guard regression | 12 | 192 | Both admissions × three initial policies × seeds20261209/1, sixteen clients |
| Separate OS processes | 4 | 36 | Both admissions × real cross-process contention/owned child termination |
| Actual multiworker phase transition | 2 | 34 | Four configured workers, at least two native lock waiters in both relevant epochs, indexed→pairwise |
| Adaptive pending quarantine | 12 | 108 | Both admissions × three initial policies × both real COMMIT cuts, queued cancellation and backpressure |
| Total | 60 | 582 | Fresh fixtures, all native leaves required |

BothGo1.23.12/currenttoolchains:120nativeleaves and1,164accepted work items. In addition, each toolchain has60asserted failed Submit attempts:24backpressure and36closed-ingress rejections. These are not silently dropped; they are distinct from accepted work and native business attempts. Local lifecycle tests execute separately under race detection before the native matrix.

Expected result accounting per toolchain, **not observed results**:100committed,310rejected,36replayed,3activecanceled,3precommitinfrastructure,18localcanceled-before-start,2stale,24executionUnknown,2owned-process-lost/unresolved,84localclosed-before-start. The process-lost classification is not an API-confirmed abort. Expected final SQL state across60fixtures:112committed/320accepted identity records and112reservations;46counter rows (28at49,12at8,6at50). The independent row oracle reconstructs effects from stored canonical identity/plan bytes and initial fixture state. Any mismatch fails, including missing outcomes or rowsets.

## Mandatory gate correspondence

| Obligation | Existing/new validation |
|---|---|
| Independent process safety | ClosureProcesses uses the same raced test binary in another OS process; result PID must differ; parent+child contend on one physical resource |
| Process termination and durable admission | Owned child killed only after native advisory wait; accepted identity survives; no business effects; reconciliationUnknown; explicit same-identity resumption commits once |
| Multiple workers during transitions | ClosureMultiworker config4workers; partial hot batch preserves density; actual pg_stat_activity gate waits>=2before release in epoch2and3; source-order identities/epoch ownership and quiescent indexed→pairwise switch asserted |
| Original strict progress | Canonical contract digest78562148140ca809474f941c0570bd237ca369295ef8bc9fc1a4fcd90671dae8 pinned; exact read+reserve, unused parameters and two historical seeds; one commit/fifteen23P01rejections, unchanged counter8 |
| Queued and active cancellation | Existing actual gate cancellation/connection-termination cells; new pending cancel inside an unresolved epoch |
| No transition or release after unknown | ClosureQuarantine retains eight charged items until observed Unknown; canceled item is replaced; overflow rejected; after Unknown all remaining ingress closes without SQL; one quarantined owner/epoch/backend remains |
| Fairness under arrivals | Local ContinuousArrivalCohorts injects newer work while older cohorts are held, asserting sequence1–9 over five bounded cohorts; bounded FIFO model and sealed oldest-eligible backends remain relevant |
| Duplicate identities/tenants | Expanded duplicate/changed-payload/cross-tenant tests plus true process contention and unchanged native request locks |
| Catalog fencing/stale plans | Expanded actual lock-graph publication/stale token cases rerun |
| Worker panic/Goexit/unavailable | Existing deterministic lifecycle regressions and broken formal controls, native backend termination and actual OS-process termination |
| Atomicity/invariants/receipts | Full rowsets and per-case independent SQL checks, finite-model correspondence, native check/exclusion constraints unchanged |
| Memory/backpressure/hygiene | MaxOutstanding includes quarantined owners; charged bytes bounded, explicit overflow/closed results, all owned child processes waited/cleaned, proxy and engine shutdown checked |
| Models, fuzz/race, provenance | Existing17TLCconfigs, unit/property/fuzz/race/vet, inherited source/seal checks, canonical source inventories |

## Semantics and bounds

The original direct regression is run through serial_direct when that wrapper policy is selected; it is not an unscheduled16-worker direct performance comparator. Supported corrected protocol combinations are AdmissionV1/V2+ResourcePrelockV1 with fixedserial_direct/pairwise/indexed or adaptive initial selection of those policies. Historical legacy locking remains separately executable with its documented progress limitation and is outside this corrected candidate acceptance. No adaptive throughput claim follows.

Configured bounds remain workers1–32, cohort1–64, outstanding<=1024, chargedbytes<=128MiB and existing footprint limits. Native transition observations cover1/2/4workers, not every allowable value or total RSS. The finite formal epoch model bounds active requests at2; four-worker native behavior is not itself represented by that state-space. All guarantees rely on truthful contracts, complete verified footprints, trusted catalog/schema/privileges, eventual native outcomes under stated conditions and PostgreSQL authority. Conditional/unknown conflicts remain conservative.

The scheduler is process-local. Cross-process tests demonstrate native correctness under independent schedulers; they do not establish distributed admission coordination or global fairness. A returned Unknown is never retried or cleared automatically. A fresh owner lifecycle can explicitly resume the identical bound intention using native identity/receipt locking. Recovery observations never grant replay permission. PostgreSQL server restart durability remains the existing sealed executor boundary and the independent owned-recovery validation; no new scheduler WAL protocol is introduced.

## Reuse and execution

Prior expanded and uncertainty evidence remains valid for its recorded source snapshot. New test-only files are not accepted by those snapshots. Final profile reruns all prior30nativeleaves with the new sources, rather than silently pooling incompatible evidence. All required leaves, raw histories, cleanup snapshots, source-before/after manifests and artifact hashes must exist. No skipped/cached test or parent-only PASS is sufficient.

Single command: `morning.py --run adaptive-final` (absolute form in root runbook). Inner commands keep the existing180scommand timeout, use regular output files and own process sessions; timeout/interruption kills only their owned process group and fails. A timeout can leave fixture resources requiring inspection; it is never success or proof of rollback. No PostgreSQL restart occurs in this profile.

After a successful run, independently review every group, model correspondence, actual outcomes and this fixed manifest before sealing a content-addressed reference. If native execution is blocked, do not seal. Scope limitations above are explicit assumptions, not an excuse to remove failing tests or relax acceptance thresholds.
