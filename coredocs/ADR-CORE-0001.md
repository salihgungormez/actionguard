# Experimental core composition and explicit recovery

12December2026. Adaptive V1 scoped native correctness is accepted/sealed. This new core module is an isolated **unaccepted** composition and transport candidate, not a sealed executor modification. Go1.23, one Go host, PostgreSQL18 authoritative. No automatic execution recovery or new distributed coordinator.

## Ownership and fencing decision

Native request rows durably bind tenant/key to immutable payload/plan. The business transaction acquires the catalog shared fence and request FOR UPDATE and holds them through native completion. The committed receipt and all business effects publish atomically. That is live transaction ownership over a durable identity; it is **not a durable process lease**. An old client can lose contact while native work continues. A missing/accepted receipt cannot prove abort. Explicit caller resumption of the identical intention uses the same native locks and receipt checks; new payloads or stale catalog plans fail closed. Native SSI can still abort/retry within the original budgets.

Do not add a recovery ownership-token table and check it before calling an unmodified executor: that check is outside the business transaction and cannot fence a stale process. A genuine process-lease takeover protocol would require executor-side token validation in the same transaction and a new independently validated executor candidate. It is rejected here because supported effects are database-only, immutable-intention serialization already exists and no automatic recovery execution is permitted.

New recovery engineering consists of a bounded private durable intention store, receipt observation, explicit validated owner resumption interfaces, native process/crash/uncertainty/identity/fence campaigns and safe lifecycle. The file store is not the business correctness authority or a queue to replay. Persist before dispatch; sync file and directory; detect corruption; never execute during discovery or observation. Store separate complete intentions by tenant/key/fingerprint so a pre-admission bind does not silently reserve a native key against other payloads. PostgreSQL decides the winning immutable binding.

File root/OS user are trusted and private. Bounded POSIX cooperating-writer flock only serializes file publication, not execution ownership. No time-based stealing, expiry, auto-refund, reset/delete accepted row, observer-driven quarantine release or external effects. Native server WAL/storage assumptions remain. A stale plan after catalog change may be observable as committed but cannot resume accepted work under an incompatible plan. This liveness limit is intentional.

## Core and transport

Closed, independently selectable admission V1/V2, prelockV1, direct/pairwise/indexed/adaptive choices. Legacy locking is explicitly unsupported in this corrected composition. Source registry is bounded and runtime can compile only already privileged-registered contracts. No arbitrary SQL/IR/callbacks. Fresh opaque binds compare plan/fingerprint before execution. No background unknown replay.

Single-process net/http experimental transport. Bounded bodies/requests and fixed source registry; static high-entropy bearer credentials map to server-side tenant and allowed plan digests. Tenant never comes from a body/header claim. HTTP bind returns a pre-dispatch fingerprint; execute rebinds/compares it; reconciliation cannot execute. TLS required except explicitly enabled loopback development. No service launched by engineering tools. No OAuth/JWT infrastructure, gRPC or extra service. Tokens/inputs/fingerprints are not metric labels or logs. Interfaces remain experimental.

Independent native validation is mandatory for this composition, including actual HTTP+PostgreSQL and cross-tenant authorization. Unit fake gateways validate parser/auth edges only. Underlying sealed source is hash-verified; Go main-module replacements resolve the same actionguard.dev/actionguard type identity to the sealed adaptive source (including the byte-compatible native prelock compiler/executor). Dependency replacements are not a new storage protocol.

Primary references: PostgreSQL18 explicit locking https://www.postgresql.org/docs/18/explicit-locking.html and isolation https://www.postgresql.org/docs/18/transaction-iso.html; Go net/http https://pkg.go.dev/net/http. These mechanisms are prior art; no novel recovery/ownership claim.
