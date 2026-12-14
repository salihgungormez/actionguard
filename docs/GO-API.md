# Experimental native Go API

Import `actionguard.dev/experimental-core/core` in this local module. API names and module paths remain experimental; there is no compatibility promise for a published v1 package.

```go
cfg := core.Config{
    DSN: runtimeDSN, Schema: "ag_dev", Admission: postgres.AdmissionV2,
    Policy: core.Indexed, Workers: 4, Capacity: 32,
    Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond},
    Store: privateIntentionStore,
}
host, err := core.Open(ctx, cfg)
// Handle err. The owner must already have registered this contract.
plan, err := host.Compile(ctx, source)
request, err := host.Bind(ctx, plan, inputJSON, tenantFromAuthorization, durableRequestKey)
result, err := host.Execute(ctx, request)
```

Handle every error; the compact excerpt is not complete error handling. `Explain(plan)` returns deterministic native metadata. `Request.Fingerprint`, `PlanDigest`, `Intention` provide defensive values. `Observe` cannot execute. `BindIntention` only validates/prepares an explicitly chosen complete saved intention; caller must explicitly invoke Execute. Do not turn Unknown observation into an automatic resumption loop.

Policies direct/pairwise/indexed/adaptive combine with admissionsv1/v2. Pairwise/indexed are fixed finite-cohort policies. Adaptive requires an explicit initial accepted policy. Legacy locking, unknown modes and non-adaptive initial settings reject. Scheduled preparation limits64footprints/256KiBcombined; source/input256KiB, registry16, capacity8..128, workers1..32. Direct workers do not impose a scheduling queue; foreground capacity and native pool are its limits.

`Metrics` is a copied9-status counter array ordered committed,replayed,rejected,stale,aborted,exhausted,infrastructure,unknown,canceled; `MetricsSaturated` reports saturation. `SchedulingSnapshot` is bounded operator metadata, not execution authority. For embedded HTTP use `transport.LimitListener` and `ListenerStats`; bare `transport.Server` alone limits headers/handlers/timeouts, not total accepted sockets. The release CLI applies a128connection limit.

Call `Shutdown(ctx)` and handle unresolved/deadline errors. Deadline/cancellation is not proof that business work aborted. The service uses one35second shutdown budget instead of repeating a second deferred35second wait. Ownership can remain unresolved intentionally; no automatic replay or process-lease takeover is available.
