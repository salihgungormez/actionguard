# Recovery V1 — bounded durable-outcome observation

Status: architecture accepted for an independently reviewable provisional experiment; native correctness acceptance BLOCKED, OPEN, UNSEALED. It depends only on the sealed Admission V2/Resource Prelock V1 public Reconcile method, not adaptive execution or an unaccepted scheduler.

## Existing state and trust boundary

Inspected admission_v2.go, prelock_execute.go, prelock_business.go, execute.go/Reconcile, schema.go, catalog fence/attestation, prior unresolved-COMMIT tests, receipt crash test and Phase2A/2B semantics. Existing PostgreSQL request rows have exactly accepted/committed states. Business data plus committed status publish atomically. Reconcile acquires SERIALIZABLE transaction/shared catalog fence/request FOR UPDATE, validates stored identity/plan digests, checks caller fingerprint, attests current authority and returns Replayed only after acknowledging its read transaction. Missing row, accepted row, unavailable/uncertain reconciliation remain Unknown.

**Absence of a committed receipt never establishes that an operation aborted.** A live or delayed business COMMIT may still succeed. No observer result authorizes automatic execution/replay. A historical business rejection is not durably terminal in the current schema: accepted can remain after rejection. No new code invents a terminal rejection, aborted state, reset, lease expiry or recovery ownership.

## Architecture decision / critical review

Implement a bounded process-local pool that observes caller-supplied stable identities using Reconcile. Do not scan arbitrary database tables, add an ownership table, SQL lease, recovery epoch, durable queue or new migration. Existing native request/fence locks provide consistency for each observation. Two recovery processes may observe the same identity: this is redundant reads, not duplicate business execution; exclusive observer ownership would add unnecessary durable coordination.

A queued observation is volatile; Submit success is not durable admission. The owner retains identities (already in durable ActionGuard records/application intent storage) and can resubmit observation after restart. There is no guaranteed complete discovery of abandoned intents. The prototype is an **observation/reconciliation worker**, not an automatic execution-recovery engine.

Public constructor accepts only a native *postgres.DB; its stored capability is Reconcile, with no execution method. Tests use a private fake reconciliation function for deterministic scheduling/failure controls, explicitly not a substitute for PostgreSQL. No public arbitrary SQL/mutation callback is exposed.

States: queued → observing → {confirmed_committed,unknown,identity_mismatch}. Confirmed committed requires exact Replayed/acknowledged/fingerprint match, with no retry flag. Every other native status/error/panic is fail-closed Unknown except the explicit identity-mismatch diagnostic. A mismatch is relative to the supplied fingerprint, not proof of terminal rejection of the original operation. Confirmed aborted/retryable/terminal rejection cannot be reconstructed from this API and are intentionally not emitted.

The durable linearization point is inherited from Reconcile's locked committed-row read and acknowledged read transaction, not queue admission, local timer, cache, receipt absence or Shutdown return. Current catalog version changes may coexist with historical committed replay under native attestation. An authority mismatch, unavailable DB, stale/corrupt record or uncertain read COMMIT cannot become a confirmed outcome.

## Lifecycle and bounds

One fixed worker cohort, 1–32 workers; 1–1024 queued jobs; per-observation context 1ms–30s; identities limited to parent ID grammar, 256 UTF-8 bytes per tenant/key and canonical sha256 fingerprint. Submit nonblocking returns explicit backpressure when full, accepts no producers that wait off-queue, and charges only retained queued/active jobs. Handle/result retention by callers and underlying DB pool/runtime allocations are outside this queue bound. No persistent map by identity.

Close atomically stops submissions, cancels active observation contexts and drains queued work into Unknown. Shutdown waits for the same cohort, subject to caller context; timeout does not mean native calls stopped. Canceling Wait affects only waiting; Handle.Cancel explicitly cancels that observation, without claiming transaction abort or business rollback. Context cancellation cannot turn Unknown into aborted. A panic in the observer capability produces Unknown and closes admission; no replacement cohort is spawned. Native locking lifetime remains PostgreSQL's, not pool bookkeeping.

Fairness: FIFO channel placement; completion can reorder. Eventual local completion requires native Reconcile to respect contexts/eventually return and runtime worker scheduling. No unbounded progress/fairness proof. Cross-process workers share native catalog/request locks; there is no distributed work ownership or exactly-once observation claim.

## Rejected alternatives

Automatic retry of unresolved actions; absent-row=aborted; delete/reset accepted identities; timeout-driven refund; new SQL lease before a demonstrated execution-recovery need; claiming scheduler quarantine release from a local observation; caching a committed outcome across database identity/history restoration; durable recovery queue duplicating request persistence; global scans with unbounded receipt retention; treating malformed/identity mismatch as terminal original-business failure.

## Primary sources / interpretation

- PostgreSQL 18 reliability/WAL: https://www.postgresql.org/docs/18/wal-reliability.html — committed-data durability depends on configured I/O and storage assumptions; this prototype does not improve PostgreSQL durability.
- PostgreSQL 18 explicit locking: https://www.postgresql.org/docs/18/explicit-locking.html — native transaction locks and cooperative lifecycle remain authoritative.
- PostgreSQL 18 connection status: https://www.postgresql.org/docs/18/libpq-status.html — transport/session status alone is not a durable business receipt.
- Existing ActionGuard formal semantics and receipt protocols remain the contract; no novel recovery algorithm claim.

Security: runtime credentials/application identities are trusted as in the sealed executor. This package does not authenticate tenants or accept end-user-selected database/schema names. Fingerprint probes may reveal identity mismatch to a trusted operator; do not expose this interface without application authorization. Code does not log identity, payload or high-cardinality metric labels. Receipt retention, database restore/history fork, superuser corruption, general autonomous re-execution and production operations remain unsupported and require separate protocols.
