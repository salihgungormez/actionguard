# Strict experimental TypeScript SDK

Source is `sdk/client.ts`; fetch/AbortSignal runtime is required. No npm package is published. The client validates request/response shape and scoped plan/key/fingerprint, rejects ambiguous/duplicate/malformed JSON, and never automatically retries execute. Native Node example needs TypeScript-stripping support; other environments can compile TypeScript normally.

```ts
import { ActionGuardClient, TransportUncertainError } from "../sdk/client.ts";
const client = new ActionGuardClient({ baseURL: "https://engine.example", bearerToken });
const intention = { plan_digest: creditPlan, request_key: persistedKey,
                    inputs: { account: accountId, amount: "1" } };
const bound = await client.bind(intention, signal);
// Persist the full intention and bound.fingerprint before execute.
const reply = await client.execute({ ...intention, fingerprint: bound.fingerprint }, signal);
```

Map credentials/tenant at the trusted backend; never ship these static bearer secrets to a browser. The HTTP body has no tenant override. `reconcile({request_key,fingerprint})` observes only and requires explicit tenant-wide permission. `NotSentError` means this SDK invocation did not dispatch; TransportUncertainError means no authoritative response, not abort. Preserve identity and explicitly reconcile; do not refund, generate a new key or retry blindly.

The accepted Core native campaign ran16actual Node→HTTP→PostgreSQL processes separately from13isolated mocked-fetch runtime tests. The relocated V1.2 release candidate adds8real HTTPS/native leaves/toolchain and has not passed that external campaign yet. Native HTTP and production deployment TLS are distinct claims.

`node --experimental-strip-types sdk/native-example.mjs` consumes AG_CORE_HTTP_URL,AG_CORE_TOKEN,AG_CORE_CREDIT_PLAN,AG_CORE_APPOINTMENT_PLAN. It demonstrates debit/replay/observation, reservation and equivalent timezone binding. `scripts/dev.py example` supplies generated dev secrets and fresh demo identities/resources. This is a new demo operation per invocation, not an automatic retry workflow. Use the ambiguous-outcome example for real uncertainty handling.
