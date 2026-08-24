# Milestone 9: Vercel and Cloudflare adapters

## Shared contract

Both packages implement the unchanged core `ExecutionAdapter`. They send only a
workflow execution identifier to the bounded executor route. PostgreSQL remains
the authority for READY state, leases, attempts, and completion.

The portable Web handler exported by `@durable-engine/executor-http` performs
constant-time bearer-token authentication, extracts the execution identifier,
calls `executeNext()` once, and returns. The provider packages re-export this as
`createVercelExecutionHandler` and `createCloudflareExecutionHandler`.

## Vercel

`VercelExecutionAdapter` targets a Vercel deployment URL. Protected deployments
may supply `protectionBypassSecret`; the adapter adds the documented
`x-vercel-protection-bypass` header while retaining the engine's own internal
bearer token.

`apps/vercel-example` contains a Vercel Node Function and rewrite for the shared
executor URL. It creates a small PostgreSQL pool, reconstructs the workflow
registry, runs one step, and returns. `maxDuration` is explicitly set to 30
seconds. The value should stay below the selected Vercel plan's current limit and
above the application's bounded step timeout.

Required environment variables are `DATABASE_URL` and `INTERNAL_API_TOKEN`.
Migrations are an explicit deployment step and are never run inside the executor
function.

## Cloudflare

`CloudflareExecutionAdapter` supports:

- Public Worker URL with the engine bearer token.
- Public Worker behind Cloudflare Access with both
  `CF-Access-Client-Id` and `CF-Access-Client-Secret`.
- Private Worker-to-Worker dispatch through a service binding.

`apps/cloudflare-example` contains a module Worker. It uses the Hyperdrive
binding's PostgreSQL connection string with `pg`, which Cloudflare currently
documents as its recommended JavaScript PostgreSQL driver. The example's
compatibility date enables the required Node.js APIs without adding core runtime
dependencies on Cloudflare.

Replace the placeholder Hyperdrive ID and store `INTERNAL_API_TOKEN` as a Worker
secret. Do not put it in plaintext `vars`. Migrations run outside the Worker.

## Capability differences

| Capability | Vercel | Cloudflare |
| --- | --- | --- |
| Invocation | HTTPS Function request | HTTPS Worker request or private service binding |
| Platform access layer | Optional Vercel automation bypass | Optional Access service-token pair |
| PostgreSQL example | Direct `DATABASE_URL` | Hyperdrive binding connection string |
| Receiver runtime | Node.js Function | Module Worker with current Node compatibility |
| Durable waits | Persist and return immediately | Persist and return immediately |

Neither adapter uses platform memory as durable state. Neither holds a function
open for timers, retries, or external events.

## Verification scope

The shared conformance suite verifies minimal authenticated requests, encoded
identifiers, delivery errors, and invalid identifiers for both providers.
Provider tests cover the Vercel bypass header, Cloudflare Access headers, and
private service bindings. PostgreSQL integration tests run the same three-step
workflow through each adapter without changing core or workflow code.

These checks validate code and provider contracts locally. A live deployment was
not claimed because provider accounts, deployed PostgreSQL, Hyperdrive IDs, and
secrets were not supplied.
