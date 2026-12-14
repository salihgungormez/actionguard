# Native COMMIT uncertainty closure — prepared, not accepted

12 December 2026. This is a new test-only continuation after the18-leaf expanded campaign. No native execution has occurred in the sandbox. Retry policy,30-second executor bound and original production sources remain unchanged. Existing accepted finite-model Unknown/covered-invocation/early-release controls are relevant abstractions, not a proof of the real proxy behavior.

Matrix: admissionV1/V2 × serial_direct/pairwise/indexed × before_send/after_commit =12required native leaves per toolchain,24across both. Each leaf performs one real uncertain execution and one explicit same-identity owner resumption in another engine. Expected24submitted calls per toolchain:12Unknown initial executions,6Committed resumptions and6Replayed resumptions. These are expected results only.

The test helper is copied from the accepted composition test package; source hash and exact transformations are in COMMIT-PROXY-PROVENANCE.json. It binds an owned loopback TCP proxy to an ephemeral port and forwards actual PostgreSQL traffic to the dedicated Unix-socket instance. It intercepts the second real COMMIT (business transaction after durable admission), either closing before delivery or observing the actual server CommandComplete and withholding the response. It fabricates no SQL result and does not kill PostgreSQL. This is actual transport loss, not an injected postgres.Result. No proxy is a production endpoint.

Required assertions per leaf:

1. Initial result Unknown, retry flagfalse, admission1/business1; no blind retry despite unchanged20attempt budget.
2. Actual server COMMIT observation equals the cut type.
3. Shutdown returns ErrUnresolved; exactly one quarantined/outstanding request retains positive charge, epoch1and closed ingress; submission failsclosed.
4. Before_send: committed business effects absent, accepted record retained, counter50and range0, reconciliationUnknown. After_commit: counter49/range1/committed receipt and reconciliationReplayed.
5. Observing either result never clears the original quarantine.
6. Explicit caller resumption in a different engine either commits once or replays, endingcounter49/range1/onecommitted identity record. The original engine remains closed; observation never authorizes automatic execution.
7. Raw outcome, configuration, actual server observation, quarantine snapshot, reconciliation, resumed result and independent SQL rowsets are preserved.

Fixed modes are tested for safety with every backend. Native multiworker changing-load transitions, actual OS-process composition and exact original readguard progress remain distinct acceptance gates. Passing this targeted suite alone does not seal AdaptiveV1. No deferred performance work is run.
