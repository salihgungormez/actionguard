# Supported limits and nonclaims

Only bounded counters and half-open reservations; no arbitrary SQL/callbacks/invariant analysis, reschedule/delete/saga/external effect execution, distributed scheduling, automatic unknown replay or exactly-once claim. Admission identities/receipts are authoritative in PostgreSQL; local intentions are not execution ownership. Rejected business work can leave accepted identity records, and a lost rejection response may reconcile Unknown.

CoreV1.1 is an immutable scoped reference. This relocated V1.2 package adds operational code and must independently pass native/TLS/container verification. Unit/race/fuzz/model success does not substitute for those checks. Finite model checking is not a general proof. No production readiness, novelty or performance superiority is claimed.

Remaining production/release gates: native112leaf executions, actual Docker image/build/volume/TLS smoke, secret rotation/provisioning, per-tenant anti-abuse quotas and intention retention/GC policy, maintained dependency scan, immutable CI/image pins, owner license/contact authorization, deployed shutdown and monitoring validation, and application-specific migration/authorization review. There is no destructive automatic repair or cleanup protocol.

Phase4Astatisticalqualification remainsFAILED/OPEN/UNSEALED. All H1–H5 remainUNTESTED. The full benchmark design is intentionally not executable until independent adapters, capacity, environment qualification and owner authorization are satisfied.
