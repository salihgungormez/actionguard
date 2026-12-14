# Independent critical architecture review before acceptance

Decision: accept observe-only architecture for a provisional correctness prototype. No native acceptance yet.

1. **Goexit defect repaired during implementation review.** A simple worker defer would decrement worker count but strand its active Handle and queued observations if the native capability terminated the goroutine without returning. Add an exactly-once job completion defer; terminate admission; publish Unknown; cancel all remaining observations. The last exiting worker drains the bounded closed channel without calling the database. Do not spawn a replacement cohort or call Execute. Tests must specifically call runtime.Goexit as well as panic.
2. Shutdown timeout cannot be treated as proof of remote/native completion. Keep Worker state/handles until actual return; no ownership token expires. Return the caller's timeout while the native observer may still run. An intentionally context-ignoring fake must demonstrate that Shutdown timeout does not complete its active handle or emit success.
3. Missing rows and accepted rows remain Unknown even when no local executor exists. Database processes can outlive local worker state; observation has no authority to replay an intent.
4. Concurrent observer duplicates do not need durable leases: no business mutation is scheduled. Native Reconcile's catalog/request locks and hashes remain the consistency authority. Multi-process observation fairness is not promised; canceled unavailable calls remain Unknown.
5. Observation fingerprints must be exact canonical sha256 and native Replayed fingerprint must match the requested identity. Do not classify arbitrary Committed/Rejected/Aborted statuses as durable outcome proof.
6. No automatic scanning/deletion/retention change: callers supply bounded identities from their durable source. Submit is process-local/volatile. Recovery after restart is resubmission of **observation**, never automatic business execution.
7. A read transaction's ambiguous commit can make reconciliation unavailable even when underlying business commit is durable. Conservatively Unknown; a later explicit observation may prove it. This is not a regression of original receipt semantics.
8. No scheduler quarantine reset method is exposed. A confirmed committed receipt is evidence for an external operator's investigation, not automatic instruction to clear guards belonging to another component.
9. Tests use a private fake capability only to explore Go lifecycle/classification. Native tests remain required and cannot be replaced by these deterministic simulations or finite models.

## Fixture correction —12December2026

Found before native execution: observation smoke passed schema=rec_PID but descriptor.ID=rec_PID, contradicting native Bootstrap's exact schema=ag_+ID guard. This is a test harness defect, not a weakened invariant or production executor defect. Corrected fixture naming to stableIDrec_PID, schemaag_rec_PID and distinct runtime rolerec_PID_rt, with an untagged namespace regression used by the native test. Owned-disposable restart already used matchingIDrecovery_owned/schemaag_recovery_owned and is unchanged. Native observation acceptance remains open until the corrected test actually runs.
