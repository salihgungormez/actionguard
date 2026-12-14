# Core V1.1: scheduled uncertainty ownership

12 December 2026. Status: implemented experimental correction; native acceptance pending.

## Demonstrated failure

External campaign194638 ran all36Go1.23native leaves:28passed,8failed at the pairwise/indexed quarantine assertion. The eight calls already returned native Unknown with admission/business attempts1/1 and correctly passed separate-reader reconciliation and initial counter assertions. They failed before explicit resumption. Current-Go core-native, final core SQL oracles and owned restart were never reached. All failed evidence remains immutable. Eight failed tests did not save full SQL rows; their complete state cannot be retrospectively reconstructed after fixture cleanup.

Frozen pairwise/indexed invoke removes active ownership whenever the executor returns normally, including a Result with statusUnknown. It quarantines a nonreturn/panic/Goexit, which is a different event. Adaptive's accepted outer controller separately retains returned Unknown. Thus Core's raw backend selection did not meet its own stronger scheduled-uncertainty lifecycle promise. This is a Core composition defect and an evidence-capture defect; not demonstrated frozen-executor SQL, receipt or invariant corruption. Separate observation has no reference to the old scheduler and did not cause the release.

## Decision

Use the unchanged accepted finite-cohort controller for every scheduled Core choice. Pairwise=Fixed+Pairwise, Indexed=Fixed+Indexed, Adaptive=Adaptive+selectedInitial. Direct stays direct. All retain independently selected AdmissionV1/V2, ResourcePrelockV1, workers, capacity and original retry/deadline configuration. Native classifier, SQL, fencing, payload identity, receipts and reconciliation remain unchanged. No source under any sealed reference changes.

Returned Unknown or unavailable execution outcome closes controller admission, retains charged unresolved ownership and rejects new Submit and next-cohort dispatch once the controller consumes uncertainty. Already admitted/running current-cohort calls may return and are not presumed rolled back. A new, explicit owner may validate/resubmit the identical durable intention via native identity/receipt locks; this does not clear the original owner's quarantine. Observation never invokes Execute. No automatic replay, abort inference, timeout-based release or strategy replacement is introduced. Native PostgreSQL remains authoritative. Direct has no scheduler quarantine and forwards Unknown without authorizing automatic retry.

This deliberately adds finite cohort boundaries to Core pairwise/indexed dispatch. It is not the unwrapped global pairwise reference. Fixed means no strategy switching, not zero lifecycle overhead. FIFO across finite cohorts and oldest-eligible semantics within a selected backend are preserved; cross-cohort bypass is intentionally prevented. Historical unwrapped references remain independently executable. Comparative performance must label the controller wrapper and its extra preparation/admission/queue overhead; no superiority claim follows.

Preparation now uses the accepted controller's common bound:64footprints and256KiB combined canonical preparation representation, in addition to existing source/input limits. Larger scheduled requests reject explicitly; Direct remains native. This narrows experimental supported preparation scope without weakening invariants. The original workload matrix, retries and deadlines are unchanged.

Rejected: change tests to accept zero quarantine (would waive Core's promise); mutate sealed schedulers; add an outer check after Wait (too late to stop an underlying dispatch race); duplicate two entire schedulers with a subtle lifecycle patch; automatically clear quarantine on receipt observation.

## Evidence requirements

All16COMMIT-cut cells must retain native Unknown classification, verify real cuts and1/1attempts, reconstruct before/after state and preserve scheduled quarantine through observation AND separate explicit resumption. Every uncertainty leaf writes cleanup evidence even if an assertion fails. All36native leaves per toolchain remain mandatory. Additional read-only Go overlay tests append deterministic controller probes to an unchanged existing sealed test file: eight fixed/adaptive×pairwise/indexed×unknown/unavailable cells with pending work; no physical reference mutation or vet disabling. Core configuration tests verify exact selection and budgets. These overlay runs are extra probes, not a redefinition of the sealed baseline.

A bounded Guard model explicitly separates returned Unknown from native completion and receipt observation; a missing-retention control must produce UncertaintyHeld counterexample. The existing recovery models remain required. Neither bounded models nor mocked controller probes establish PostgreSQL implementation correctness. Full external acceptance still includes process recovery, owned restart, HTTP and actual Node SDK.
