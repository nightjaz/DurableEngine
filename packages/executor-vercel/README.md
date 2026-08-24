# Vercel execution adapter

`VercelExecutionAdapter` invokes one bounded executor function over HTTPS. It
sends the internal bearer token and, when configured, Vercel's official
`x-vercel-protection-bypass` automation header.

```typescript
const adapter = new VercelExecutionAdapter({
  deploymentUrl: "https://durable-engine.example.vercel.app",
  internalApiToken: process.env.INTERNAL_API_TOKEN,
  protectionBypassSecret: process.env.VERCEL_AUTOMATION_BYPASS_SECRET
});
```

The deployable Node Function example is in `apps/vercel-example`. Configure
`DATABASE_URL` and a random `INTERNAL_API_TOKEN` of at least 32 characters. Use
`VERCEL_AUTOMATION_BYPASS_SECRET` on the dispatching service only when the target
deployment uses Vercel Deployment Protection.

Run database migrations separately before deployment. The function does not run
migrations, poll, sleep, or keep authoritative process-local state. Its
`vercel.json` caps each execution at 30 seconds.

Current platform references:

- https://vercel.com/docs/functions/runtimes/node-js
- https://vercel.com/docs/functions/configuring-functions/duration
- https://vercel.com/docs/deployment-protection/methods-to-bypass-deployment-protection/protection-bypass-automation
