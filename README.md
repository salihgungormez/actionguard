# ActionGuard — experimental execution engine

Go/PostgreSQL invariant-driven execution for restricted business actions. The accepted Core V1.1 reference is sealed with 96 real native scenarios and two owned restart scenarios. **This repository is a separately versioned V1.2 release candidate**, with bounded inbound connections, secret-file configuration, authenticated remote database transport checks and relocated packaging. It is not yet natively accepted or production ready.

Supported invariants: bounded non-negative int64 counters and non-overlapping UTC microsecond `[start,end)` reservations. Declarative mutations only; no arbitrary SQL, callbacks, developer commutativity assertions or universal invariant analysis. PostgreSQL SERIALIZABLE, native constraints and catalog/request fencing remain authoritative. No distributed scheduler, external effects, automatic unknown replay or exactly-once claim.

See [installation](docs/INSTALLATION.md), [Go API](docs/GO-API.md), [SDK](docs/SDK.md), [architecture](docs/ARCHITECTURE.md), [operations](docs/OPERATIONS.md), [tests](docs/TESTING.md), [release checklist](docs/RELEASE-CHECKLIST.md), [limitations](docs/LIMITATIONS.md) and [security](SECURITY.md). Example contracts are in `contracts/`; credit/appointment/ambiguous-outcome examples are in `examples/`.

No Go/npm package has been published yet. The local module path is experimental. Licensed under the Apache License, Version 2.0. Imported accepted source provenance is in `provenance/IMPORTED-SOURCES.json`. Native references and recovery are separate local Go modules; main-module replace paths resolve them without a custom database or extra coordination service.

Phase4A remains **FAILED, OPEN, UNSEALED**. H1–H5 remain **UNTESTED**. `python3 scripts/benchmark_plan.py plan` prepares a budgeted design space; execution is deliberately blocked by the existing statistical and adapter gates. No long-running campaign was launched.
