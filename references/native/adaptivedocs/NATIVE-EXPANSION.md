# Adaptive native correctness expansion — preregistered coverage

12 December 2026. Candidate remains provisional. No production protocol, sealed reference, deadline or retry budget changes. Tests use the existing RetryPolicy{MaxAttempts:20, Backoff:1ms}, 30-second executor bound and 90-second owned fixture context. New cases are not statistical performance measurements.

## Required leaf manifest per Go toolchain

| Group | Leaves | Submitted calls | Expected terminal results |
|---|---:|---:|---|
| Existing fixed/adaptive × three-policy smoke | 6 | 96 | 6 committed, 90 exclusion rejections |
| Native finite-epoch switch, admission V1/V2 | 2 | 34 | 34 committed, third epoch actually selects indexed |
| Advisory-gate cancellation/owned backend termination × three policies | 6 | 18 | 6 later commits; 3 canceled active calls; 3 infrastructure failures before commit; 6 canceled before ingress dispatch |
| Two independent engines, duplicate identity/payload mismatch/tenant separation, V1/V2 | 2 | 36 | 4 committed, 30 replays, 2 identity mismatch rejections |
| Catalog fencing and stale bound plan, V1/V2 | 2 | 4 | 2 committed, 2 stale |
| Total | 18 | 188 | 52 committed, 92 rejected, 30 replayed, 3 canceled, 3 infrastructure, 6 local canceled, 2 stale |

These are expected counts, not observed PostgreSQL results. Both toolchains would execute 36 native leaves and submit 376 calls. Required resulting rows across the independent fixtures per toolchain: 52 reservation rows, 52 committed receipt rows, 96 accepted rows; the six mixed smoke fixtures each retain counter49. Duplicate calls intentionally share durable request rows. No queued-canceled or stale operation may create a new record. A parent PASS never substitutes for per-leaf histories and assertions.

`expected-tests.json` is written before PostgreSQL preflight. The runner fails missing required leaves, individual skips, cached output or nonzero test exit. Four new manifest unit tests ensure suite count/uniqueness, regex coverage and fail-closed unsupported selections.

## Synchronization and fault fidelity

The epoch switch test runs real transactions with one worker and reservation-only sparse resources to isolate deterministic policy recommendation from unrelated admission contention. A test-only wrapper holds completion notification after native execution. While the first outcome is held, sixteen later requests enter FIFO ingress; eight then eight form fixed cohorts. Third-epoch indexed selection requires two recommendations and completed dwell. Holding completion notification is a controlled lifecycle barrier, **not** network fault injection. It does not measure concurrent throughput or demonstrate multiworker transition performance.

The interruption test owns a transaction-scoped reservation gate, waits for an actual PostgreSQL pg_blocking_pids edge and advisory query from the fixture's unique runtime role, then either cancels the active context or terminates exactly that role's observed backend. It also cancels a pending ingress call. It verifies accepted-but-uncommitted receipt, absent business mutation, Unknown reconciliation, later successful execution on the existing engine/pool, and no retained runtime lock wait or idle transaction. The held gate is released explicitly. Cancellation is never interpreted as commit uncertainty resolution.

The catalog test establishes a two-edge lock dependency: runtime waits for the owned gate while holding its shared catalog fence, and catalog publication waits for that runtime. Only then is the gate released. An explicit 40001 owner publication abort may retry up to three times, as in the existing reference test; business/admission retry policy is unchanged. Stale operation must not create another admission record.

The duplicate-domain test uses two independently constructed schedulers in **one OS process**, sharing PostgreSQL authority. This is not actual cross-process evidence. Sixteen identical payloads must cause exactly one business mutation and fifteen receipt replays. A later mismatched payload cannot replay, and a different tenant's same key remains independent. Concurrent conflicting-payload winners and actual OS-process tests remain separate missing gates.

## Oracle and model correspondence

Direct SQL checks independently count durable states and reconstruct overlapping intervals using tenant/key tuple and `&&`, rather than production mutation logic. Each expected receipt is queried for exact status/fingerprint; full rowsets and outcomes are persisted. Physical gate IDs are obtained through the existing diagnostic API only to control a lock wait; this is not an independent gate-hashing oracle.

The metadata unit test executes with the postgres build tag but no database, proving only that the proposed reservation workload can recommend indexed mode and that canonical adjacent half-open intervals omit an edge. All native mutation guarantees require actual PostgreSQL execution.

No TLA+ semantics changed because no production state transition changed. Epoch Return/Switch/Cancel/ownership properties correspond to the new lifecycle tests. Catalog, identity, atomic receipt and SQL failure behavior remain delegated to executor models and native tests. Existing four positive and thirteen broken-control configurations are rerun locally. They do not prove these SQL tests or general scheduling correctness.

## Acceptance remains open

Even a passing expanded suite does not seal Adaptive V1. Remaining gates include true OS-process contention, realistic post-dispatch commit-response loss with sticky quarantine/reconciliation, repeated native multiworker transitions under changing load, strict original read-guard executor progress composition and complete standalone candidate review. The owned recovery restart check is separate and never targets this shared dedicated instance. TypeScript static checking and authenticated API service also remain outside this native suite.
