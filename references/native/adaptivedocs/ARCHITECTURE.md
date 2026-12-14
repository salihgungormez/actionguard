# Adaptive V1 architecture and critical review

Status: REVIEWED PROVISIONAL DESIGN; parent indexed composition acceptance pending independent review. No source from any reference is modified. This is a simple process-local safety reference, not a proposed performance winner.

## Research positioning

Primary sources inspected 2026-12-11:
- Calvin, SIGMOD 2012, author paper https://dsf.berkeley.edu/cs286/papers/calvin-sigmod2012.pdf (search retrieved primary paper fragments; direct PDF fetch failed). Established deterministic ordering/locking does not imply this wrapper implements Calvin or global consensus.
- Tu et al., Silo, SOSP 2013, https://people.csail.mit.edu/stephentu/papers/silo.pdf — native optimistic commit validation/epoch recovery; its internal database protocol is not adopted or replaced here. Application epochs below are unrelated to Silo durability epochs.
- Netflix's maintained implementation https://github.com/Netflix/concurrency-limits — measured latency/queue feedback and bounded admission are established techniques. That system does not establish business-invariant scheduling correctness.
- Zhou et al., ATCC arXiv:2603.13906v1 https://arxiv.org/html/2603.13906v1 — primary 2026 preprint dynamically chooses optimistic/pessimistic native transaction execution with learned policy. Its workload/performance claims are not imported; ActionGuard keeps PostgreSQL isolation fixed and uses no learned controller.

Adaptive control, epoch draining, hysteresis and feedback admission are established ideas. Potential ActionGuard benefits remain hypotheses; H1–H5 UNTESTED. No novel algorithm or statistically supported threshold is claimed.

## Decision

One bounded FIFO ingress owns every submitted request until terminal completion or quarantine. One finite backend cohort/epoch at a time; never two backend schedulers coexist. On epoch start move at most BatchSize oldest noncanceled ingress requests into the backend. Requests arriving later stay in FIFO ingress until this finite epoch ends. This provides a bounded drain even under continuous arrivals: newer accepted requests cannot extend the current epoch or bypass older accepted ingress.

Distinguish ingress acceptance (wrapper Submit, sequence/charge linearized under mutex) from backend admission (existing scheduler Submit, native database admission later). FIFO cohort membership preserves older ingress priority. Within pairwise/indexed cohorts retain oldest-eligible scheduler semantics. Policy changes cannot reorder requests already backend-admitted, release resources, change native deadlines/retries, or bypass conditional/unknown conflicts.

Choices: serial_direct (one native executor at a time; **not** unrestricted unscheduled direct baseline); pairwise (unchanged Scheduler V1); indexed (unchanged indexed scheduler). Pairwise/indexed Workers are bounded by config. A quiescent epoch boundary is required to change strategy. Serial direct intentionally sacrifices concurrency for a defensible reference; do not claim the low-contention 5% overhead target follows.

Fixed mode and fixed manual strategy remain selectable. Adaptive mode makes decisions only at completed, nonquarantined epoch boundaries using deterministic bounded metrics. Proposed exploratory rules: n<=2 with no retry pressure => serial_direct; sampled conflict density>=25%, unsupported index footprint kind, or retry pressure>=one extra attempt per prior call => pairwise; otherwise n>=8 => indexed; otherwise pairwise. Sample at most first8 adjacent action pairs via unchanged classifier. Unknown/conditional count as conflict; metrics are **heuristics, never safety certificates**. Index only supports add_counter/reserve_interval: read guards force conservative pairwise recommendation. Require two consecutive identical recommendations and at least two completed epochs since last change. No wall-clock/random adaptive decisions. Thresholds are unqualified exploratory constants.

## Lifecycle and outcome barriers

Context cancellation wakes the ingress controller even while the backend has no progress (bounded context.AfterFunc registrations, stopped when request completes). Canceling a queued request finishes it before backend SQL. Backend admitted work receives the original derived context and uses unchanged native cancellation semantics. Wait(ctx) only stops waiting; explicit Cancel or submitted context cancellation affects work.

On **returned Unknown** or worker failure/no Result: stop new admission, cancel remaining ingress, keep logical ownership/charge quarantined, close current backend and never start another epoch. Native transactions may remain live; local cancellation is not evidence of rollback. Shutdown failure or interrupted Shutdown never authorizes a replacement backend. ErrUnresolved is sticky; no public clear flag, missing-receipt shortcut or automatic replay. Reconcile is an external native API operation; a caller may build a new engine only after appropriate independent resolution. No blanket ability to recover the same wrapper is promised.

Worker panic/Goexit in serial_direct is caught as unavailable outcome; pairwise/indexed preserve their existing quarantine semantics. Returned infrastructure/canceled/known-abort results remain explicit; native SQL is authoritative. No additional automatic execution retries are added.

## Memory/complexity

MaxOutstanding includes FIFO ingress plus current cohort plus quarantined entries. MaxChargedBytes and MaxFootprints cover logical request references; preparation performed by producers, Go allocator overhead, native pool and fixed copied plan/program objects are outside strict RSS bounds. BatchSize<=64, workers<=32, MaxOutstanding<=1024, max128MiB charged. No unbounded history list: policy event ring bounded256, sequence monotonic with overflow fail-closed. Completion channel size BatchSize prevents worker event deadlock. At most BatchSize waiter goroutines plus existing bounded backend workers/monitor, one controller and bounded cancellation callbacks. Serial direct launches at most one live native operation, no per-key map.

FIFO cohort extraction O(B), bounded metric sample O(min(B,8)*C), eligibility complexity inherited pairwise/indexed; no claim improved asymptotics. Completion accounting and cancellation O(MaxOutstanding) scan worst case. Epoch shutdown/start and duplicated preparation can outweigh savings. Dense index overhead remains a known limitation.

## Independent critical review / repaired defects

1. Rejected per-request routing to concurrent independent schedulers: bypasses pending/active conflicts and fairness.
2. Rejected switch-on-queue-depth while old work still runs: new strategy could dispatch conflicting work. Only quiescence can publish a new epoch.
3. Rejected waiting for naturally empty scheduler with unlimited new admission: continuous arrivals can prevent switching. Freeze finite cohort membership.
4. Rejected treating returned Unknown as ordinary completion permitting switch: remote transaction may be live. Sticky uncertainty barrier.
5. Rejected serial-direct policy with multiple workers and no classifier: would permit conflicting concurrent dispatch under this scheduler's own safety property. Explicit one-worker reference.
6. Rejected public arbitrary executor callback: native operation remains closed, verified protocol dispatch; private test seam only.
7. No reliance on hash metrics, retry counts or density to prove independence. Existing classifier/index/native correctness remain authoritative.
8. Shutdown cancellation cannot clear retained epoch or quarantine; a new scheduler is never created after unsuccessful shutdown.

## Gates

Before implementation: root independent architecture review. Before acceptance: positive and deliberately broken models; both-Go race/property/fuzz/lifecycle regressions; deterministic switching/cancellation/quarantine tests; real PostgreSQL focused campaign including strict original progress and policy transitions; independent states/receipts; frozen provenance checks. Native socket block means provisional/open, never sealed.

Phase4A FAILED OPEN UNSEALED. H1–H5 UNTESTED. No performance qualification or production readiness claim.

Root independent review accepted scoped provisional implementation. Safety is over Go invocation ownership and finite cohort state. Even successful backend Shutdown or a known non-Unknown result (including precommit Infrastructure) does not prove every remote PostgreSQL transaction has terminated. Do not infer no concurrently live remote conflicts. Native constraints, request locks, catalog fences and reservation gates remain authoritative for lingering remote transactions. Include a private-seam regression where Infrastructure returns while an independently modeled remote latch stays set; switching may proceed only under the documented Go-ownership boundary, not a claim of remote termination.

Independent adversarial review refinement: nil Result with Local=canceled_before_start or closed_before_start is a legitimate no-native-execution outcome and must uncharge/complete normally; do not quarantine it. Only unexpected missing result/unavailable worker or returned Unknown invokes sticky uncertainty. TLC Dwell abstraction counts completed invocations and switch events, not the implementation's completed-cohort count or two recommendation streak. Therefore it checks a weaker bounded switching abstraction; deterministic Go tests are required for exact two-cohort/two-streak hysteresis. Fairness model is a separate abstract FIFO service model, not a proof of native/backend fairness. Failed parser/incomplete-successor debugging logs are retained and not acceptance evidence.

## Implementation checkpoint — 12 December

The agent session stopped before native adapters/tests were complete. Root implemented them afterward and retained all prior model-debug evidence. Pairwise/indexed adapters can use up to **two** waiter goroutines per cohort request (at most128 for BatchSize64), plus bounded backend workers/monitor/controller and ingress cancellation callbacks. This corrects the earlier one-waiter estimate; no unbounded producer/key map is added.

Local backend termination is not proof that every remote PostgreSQL transaction has ended. Native precommit transport failure can leave transient native ownership; PG locks/constraints remain authoritative. Wrapper admission closes when its controller observes Unknown/unavailable; already backend-admitted work may have started before that observation and is then canceled/drained. No next epoch is created. Only serial_direct can synchronously stop its sole worker on Unknown before invoking another job.

Code-review repairs: serial-worker panic/Goexit uses a returned sentinel and drains never-invoked jobs; explicit canceled_before_start/closed_before_start are terminal local cancellations rather than missing-result quarantine; hysteresis streak saturates at2, completed epoch counters are uint64, sequence overflow fails closed, and the256-decision diagnostic ring reports evictions. No public clear/replay callback is introduced.

Native initial smoke currently covers fixed/adaptive modes ×3 strategies with sixteen overlapping mixed transactions and independent final SQL/receipt checks. It is **not sufficient to seal**: original read-guard exact workload, real switching phase changes, cancellation transitions, unknown commit injection, cross-process cases and restart/quarantine recovery evidence still need a reviewed expanded native campaign. Component models abstract those states; they do not replace real tests.
