# Core V1.1 mandatory native correctness matrix

Candidate remains UNSEALED. No acceptance from local/compile-only/parent PASS. The existing36cells are unchanged;12pending-quarantine cells are added. All48leaves/toolchain must run exactly once without skips/cache, pass assertions, preserve source hashes and satisfy the independent SQL/intention/quarantine oracle.

| Native family | Leaves / Go | Obligations |
|---|---:|---|
| TestCoreCommitUncertainty |16| V1/V2 × direct/pairwise/indexed/adaptive × actual before-send/after-commit cut; native Unknown1/1attempts; receipt/state observation; identical explicit resumption; scheduled ownership retained through both |
| TestCorePendingQuarantine |12| V1/V2 × pairwise/indexed/adaptive × two cuts; observed native counter-row wait, pending queue barrier, closed-before-start pending result with0/0attempts, no pending admission; sticky original owner |
| TestCoreProcessRecovery |2| V1/V2 owned OS process termination, durable intention discovery, observation Unknown, explicit resumption, fresh separate-process committed observation |
| TestCoreCatalogFencing |2| Both admissions; stale plans rejected, durable accepted identity preserved |
| TestCoreHTTPPostgres |8| All admission/policy combinations; actual Node SDK over authenticated HTTP, credits/reservations, cross-tenant denial, mixed rollback, adjacent intervals, real response loss and reconciliation |
| TestCoreNativeCancellation |8| All admission/policy combinations; actual native lock barrier, cancellation, shutdown/no live transaction, unchanged state |

Independent legacy recovery/API regressions run on both toolchains first. Owned-only PostgreSQL crash/restart prepare+observe then runs per toolchain, preserving committed/accepted records and synchronized intentions, rolling back an observed open private mutation and confirming STOPPED cleanup. Only the owned runner may execute the destructive fixture; never restart the existing dedicated test server.

Native errors do not skip the other toolchain: both core-native invocations are attempted sequentially. Missing histories or failed assertions fail acceptance. Owned restart remains gated if either native family/oracle fails. Capture all partial failure evidence; never manufacture rowsets from assertions or infer abort from Unknown.

Local preconditions: both Go versions/race/vet, short fuzz/property tests,14+runner controls as actually reported, all13core model configurations and8existing recovery configurations,8additional controller probes perGo, SDK strict/static/runtime controls, all frozen reference verifiers before/after. The exact manifest is executable `expected_native()`; this prose does not replace raw events and independently checked artifacts. Source/configuration/version compatibility must be checked before reusing any old native result. Historical eight failed leaves lack complete SQL rowsets and are not retroactively repaired by this campaign.
