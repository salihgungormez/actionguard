# Reproducible correctness checks

From repository root, local compile/race/vet/reference regressions, fuzzing, strict SDK, exact21TLCconfigs and the isolated resource probe:

```sh
python3 scripts/check.py --profile local --go /path/to/go1.23.12 --go /path/to/current-go --node /path/to/node --tsc /path/to/typescript/lib/tsc.js --tla /path/to/tla2tools.jar
```

The TLA JAR must match tools/TLA-SHA256. No tool is silently downloaded. Missing requested tools are blocked/failing, never credited. `go mod download` must populate dependencies first. Use `--offline` for the pinned local cache. Actual Mac commands are in the delivery runbook. Raw logs, exact argv, integer monotonic durations, source-before/after and hashes are under evidence/; that directory is a separate data module, not application source. Native source files stay in core/transport and are never excluded from required manifests.

For a dedicated PostgreSQL18 database named actionguard_test with btree_gist and synchronous_commit=on:

```sh
python3 scripts/check.py --profile native --allow-dedicated-db --dsn 'host=... user=... dbname=actionguard_test sslmode=...' --go /path/to/go1.23.12 --go /path/to/current-go --node /path/to/node --tsc /path/to/tsc.js --tla /path/to/tla2tools.jar
```

This runs56native leaves/toolchain:48accepted-Core-family scenarios reexecuted against the relocated candidate plus8actual TLS/listener/auth/commit/observation scenarios. Both toolchains are attempted sequentially. Independent scripts/oracle.py validates exact histories and SQL state/receipts. Node SDK native HTTP processes remain distinct from isolated mocked-fetch SDK tests. TLS and Docker native gates have not executed in the sandbox. No existing server is restarted by this runner. Owned storage crash evidence belongs to the exact accepted CoreV1.1 source; changed storage protocols would require new owned restart validation.

CI is prepared but has not run remotely. Configure TLA_TOOLS_URL to the exact pinned binary, review/pin immutable action and image digests, choose license/security contact, and authorize publication first. CI has read-only repository permissions, no persisted checkout credential and no production secrets. Native history/raw events upload even on failure. No benchmark is run by CI.
