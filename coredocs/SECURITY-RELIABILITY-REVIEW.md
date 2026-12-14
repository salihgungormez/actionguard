# Experimental Core V1.1 security/reliability review

12 December 2026. Static and local correctness review completed; native correction acceptance and production security acceptance are OPEN. This document records concrete boundaries, not a certification.

## Reviewed paths

- HTTP authentication hashes configured secrets and compares all principals in constant time; server-side tenant/plan mapping, explicit tenant-wide observation permission, no forwarded-header or body-tenant trust. Static entropy generation/provisioning is an operator responsibility; format validation does not establish randomness. Tokens must stay server-side in the initial Inkwise integration.
- No runtime migration, arbitrary SQL, dynamic identifier or arbitrary contract-registration endpoint. SQL mappings, PostgreSQL ownership/migration authority and runtime credentials remain trusted. Runtime DSN credentials are not a tenant authentication mechanism and must not be exposed to clients.
- Strict bounded JSON validation rejects duplicate/unknown/null fields and malformed scalar inputs. Handler capacity1..128, body256KiB, header16KiB, header/read/write/idle timeouts5/15/35/30seconds. Actual handler deadline30seconds. Status arrays and HTTP metrics saturate explicitly and have no request/tenant/fingerprint labels. Remote metrics endpoint does not exist; Go operator interfaces expose bounded copies.
- Core source/input256KiB, compiled registry16plans, foreground capacity8..128, native pool limits inherited unchanged, scheduled workers1..32, cohort8 and prepared action limits64footprints/256KiBcombined; global charged budget128MiB. These do not prove a total RSS bound. PostgreSQL remains responsible for transactional invariants.
- Intention store requires a private trusted POSIX directory, bounded complete records, O_NOFOLLOW, checksums, cooperating flock and file/directory/parent fsync barriers. Failed saves never authorize dispatch. Repeated visible-record saves repeat barriers. No automatic discovery-to-execution, GC or quota stealing. Same-account adversaries and hardware power-loss guarantees are outside scope.
- Core request contexts are canceled on shutdown but original deadlines/retry budgets are unchanged. Wait cancellation never proves rollback. Scheduled Unknown/unavailable outcomes remain charged in the fixed/adaptive accepted controller; shutdown reports unresolved. Direct has no scheduler quarantine. Explicit separate-owner resumption always goes through unchanged durable native identity/fencing/receipt SQL.

## Remaining production blockers and coverage limits

1. Corrected48native leaves/toolchain and owned restart must actually pass and be independently reviewed. Compile-only PostgreSQL checks are not acceptance. Native correction has no new live evidence at review time.
2. No process-exclusive durable lease, automatic failover, automatic unknown replay, quarantine-release protocol, external effects, multi-process scheduler or distributed correctness claim. Native row locks are transaction ownership, not process lease takeover.
3. TCP listener connection count is not explicitly capped by the provisional entrypoint; handler limits do not bound all idle connections or server goroutines. Idle/read deadlines help but do not establish a total network/RSS bound. Exposure to untrusted public traffic requires an independently tested connection limiter or deployment boundary. No such protection is claimed here.
4. No credential rotation, OAuth, production tenant provisioning, per-tenant durable-store quotas or retention/GC. A valid credential can exhaust shared bounded capacity; fail-closed behavior is implemented, tenant fairness/anti-abuse policy is not.
5. Native HTTP suite uses actual authenticated loopback HTTP and a real Node process; remote TLS deployment, certificate operations and hostile network load are not validated by it. TLS requirement and spoofed-proxy rejection have local tests. Do not infer deployed security from parser tests.
6. Existing live Core-host pool recovery through PostgreSQL restart is not covered by the fresh-host owned restart fixture. The accepted native foundation has separate recovery evidence; that does not automatically prove every new host composition.
7. Rejected business operations leave accepted durable identity rows under the inherited protocol. Reconciliation may remain Unknown, rather than reconstruct a lost business-rejection response. This limitation must be represented in Inkwise UX and operator workflows.
8. Remote telemetry/export, operational alerts, capacity sizing, dependency vulnerability audit at release and real end-to-end shutdown under deployment termination remain separate release obligations. No speculative performance target has passed.

No sealed reference source, database constraint, isolation level, native budget or historical evidence was modified for this review. Phase4A remains FAILED/OPEN/UNSEALED; H1–H5 UNTESTED.
