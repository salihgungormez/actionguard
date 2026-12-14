# Installation and local deployment

Requirements: Go1.23 compatibility (tested1.23.12 and1.27.5), PostgreSQL18 with btree_gist, Node with native TypeScript stripping for executable examples, TypeScript6.0.3 for strict checks, Python3 and Java plus the exact reviewed TLA JAR for formal tests. Linux/Darwin only for the current intention/secret file implementation. No Redis, Kubernetes or gRPC.

From this repository root:

```sh
go mod download
go test -race -count=1 ./...
go build -o actionguard ./cmd/actionguard-experimental
```

This does not bootstrap any catalog. A trusted owner must provision the catalog/resources and register the two contracts; runtime must use a separate restricted role. Plan digests are database/catalog-specific. No public package/version has been released.

For the existing Mac validation setup use the exact native command in the project runbook. Portable testing supports `scripts/check.py --go PATH` repeated for each toolchain, plus explicit Node/TSC/TLA paths. Production builds should use a maintained toolchain; minimum-language compatibility is not a recommendation to deploy an unsupported compiler.

## Docker local development — prepared, not yet executed here

Docker/Compose and OpenSSL must be installed. Image tags currently default to golang1.27.5-bookworm, postgres18.7 and debianbookworm-slim; their pulls/builds are **unverified in the sandbox**. Pin reviewed immutable digests via the build argument/AG_POSTGRES_IMAGE before release. The Go image is selected by Dockerfile GO_IMAGE build argument. No cloud deployment is performed.

```sh
python3 scripts/dev.py init
python3 scripts/dev.py up
python3 scripts/dev.py example
python3 scripts/dev.py down
```

`init` is one-shot for a fresh project: generates private local-only secrets and a7-day localhost certificate, starts only its hashed-path Compose project database, creates fresh schema ag_dev and restricted role, seeds demo credits100 and registers contracts. It refuses an existing secrets directory/schema; inspect failures instead of deleting production state. `up` starts the nonroot, read-only-filesystem engine with a named intention volume; `down` preserves all volumes. Nothing restarts the existing dedicated test server. Do not overlap Docker testing and another PostgreSQL campaign. Wait for the configured-plan log before the example if startup is still in progress.

Local secret files are0444 for container UID access inside a0700 host directory; these are generated development secrets only, not production credentials. App port binds to host127.0.0.1:8443 with TLS. Database is not published to the host. The explicit trusted private Docker database-network bypass is local-only; remote production PostgreSQL requires sslmode=verify-full. Docker filesystem/volume permissions, TLS and image availability must pass the external smoke before acceptance.
