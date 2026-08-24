# Cloudflare execution adapter

`CloudflareExecutionAdapter` supports a public Worker URL, optionally protected
by Cloudflare Access service-token headers, and a private Worker-to-Worker service
binding using `env.BINDING.fetch()`.

```typescript
const publicAdapter = new CloudflareExecutionAdapter({
  workerUrl: "https://durable-engine.example.workers.dev",
  internalApiToken: env.INTERNAL_API_TOKEN,
  accessClientId: env.CF_ACCESS_CLIENT_ID,
  accessClientSecret: env.CF_ACCESS_CLIENT_SECRET
});

const privateAdapter = new CloudflareExecutionAdapter({
  serviceBinding: env.DURABLE_ENGINE,
  internalApiToken: env.INTERNAL_API_TOKEN
});
```

The deployable Worker example is in `apps/cloudflare-example`. Replace the
Hyperdrive ID in `wrangler.jsonc`, store `INTERNAL_API_TOKEN` with
`wrangler secret put`, and run migrations separately before deployment.

Current platform references:

- https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/
- https://developers.cloudflare.com/cloudflare-one/access-controls/service-credentials/service-tokens/
- https://developers.cloudflare.com/hyperdrive/examples/connect-to-postgres/
- https://developers.cloudflare.com/workers/configuration/secrets/
