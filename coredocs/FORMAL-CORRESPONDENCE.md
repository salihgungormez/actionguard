# Core recovery model correspondence and scope

Experimental, 12 December 2026. Recovery.tla checks bounded safety, not a general implementation proof or automatic execution-recovery protocol. Two actor processes, one durable identity, two payloads (or the same payload), two catalog generations, one possible committed business effect. Atomic database receipt/effect publication abstracts the accepted native PostgreSQL protocol; process crashes do not imply native abort.

| Model transition / property | Implementation obligation | Native or local coverage |
|---|---|---|
| Save stages0→1→2 / PersistBeforeDispatch | intent.Save synchronizes file and directory before Bind returns; retry of a complete existing visible record must repeat both barriers | File/directory fsync injected-error regressions; actual owned crash pending |
| Request / NoAutoReplay | caller explicitly invokes Execute; Page and Observe never execute | Local API separation, broken-auto TLC; native snapshot before/after observer pending |
| Admit / PayloadBound | immutable tenant/key/fingerprint binding in native admission; bound plans and inputs compared | Both admissions in all new native cells pending |
| Begin / SingleOwner, CoveredNative | native request FOR UPDATE and catalog fence held through business transaction; no file-lock execution ownership | Same-identity resumption and actual process termination pending |
| Commit / AtomicReceipt | native receipt and business effects publish together | Actual before-send/after-commit wire cuts and independent SQL oracle pending |
| Abort | native rollback releases ownership and no business effects | Cancellation and owned uncommitted crash pending |
| Crash and native-live preservation | host/client termination cannot be interpreted as server rollback; quarantined scheduler ownership retained | Existing accepted Adaptive evidence; new core process/COMMIT tests pending |
| Observe / NoFalseAbort | absent/accepted receipt remains Unknown; committed receipt replay only | Observation worker and SDK tests; new native cells pending |
| Catalog / NoStale | native fence excludes catalog change until completion; stale bound plan rejected | New catalog cases pending |

Positive configs `same.cfg` and `different.cfg`; negative controls intentionally violate absence-as-abort, automatic replay, missing persistence, overlapping owner, payload substitution, premature release and stale-plan fencing. Each expected violation is matched to its named property and TLC exit code, not merely accepted as a nonzero subprocess. `models.py` preserves raw outputs and actual state counts.

A failed fsync may leave a complete visible record; the model's stage2 means both persistence barriers actually succeeded. Store.Load/Page only describe data and are not proof of stage2. Every explicit resumption revalidates and re-saves before execution. Existing records and an existing store root repeat synchronization barriers on retry. This repairs implementation compliance with the original persistence obligation; no sealed native protocol changed.

Excluded: arbitrary filesystem corruption/power failure, malicious same-account mutation, multiple identities/resources beyond native-protocol abstraction, clock/lease expiry, process-exclusive durable leases, liveness under nonreturning backends, arbitrary networking and driver state. No token checked outside a transaction is treated as stale-process fencing. No automatic accepted/unknown replay, background takeover, reset or quarantine clearing exists. New core native tests are compile-only until the external campaign actually passes and is independently reviewed.

## Core V1.1 scheduled-outcome correction

The first native campaign falsified the Core assumption that raw pairwise/indexed backends retain a normally returned Unknown. They retain nonreturn ownership; the accepted outer controller separately retains returned uncertainty. Core now selects that same unchanged controller in fixed mode for pairwise/indexed, and adaptive mode for adaptive. Direct remains unscheduled. This changes Core dispatch cohort boundaries, not SQL/identity/receipt semantics. See ADR-CORE-0002. Fixed policies reject oversized preparation under the common accepted controller bounds; no policy silently falls back.

Guard.tla adds explicit running/returned uncertainty, server commit after client uncertainty, sticky ownership through receipt observation, and pending-dispatch gates. Two positive fixed/adaptive configurations and deliberately broken missing-retention and dispatch-bypass configurations are required. The mode parameter selects the common lifecycle obligation, not a detailed model of either backend classifier. The model cannot prove dispatch implementation or networking behavior; deterministic overlay controller probes and48native leaves/toolchain are separate evidence obligations. The original9recovery configurations remain unchanged and mandatory. Native histories now record failed uncertainty scenarios during cleanup, not only successful leaves.

Guard ReturnUnknown is the controller's result-consumption/publication linearization point, not the raw driver return or physical COMMIT instant. Its dispatch count represents cohorts. Pending means controller-pending future work; already admitted current-cohort backend calls and cancellation races are abstracted and may complete in the implementation. No claim of immediate global rollback or interruption at database uncertainty is made. Native PostgreSQL constraints/identity locks remain authoritative for those calls.
