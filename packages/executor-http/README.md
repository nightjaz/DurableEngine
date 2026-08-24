# HTTP executor adapter

Posts a workflow execution identifier to the authenticated bounded executor
endpoint. The receiver still claims READY work from PostgreSQL using a lease;
the HTTP request is only a duplicate-safe wake-up hint.

```typescript
const adapter = new HttpExecutionAdapter({
  baseUrl: "https://engine.example.com",
  bearerToken: process.env.INTERNAL_API_TOKEN
});

await adapter.dispatch({ workflowExecutionId });
```

Non-2xx responses and timeouts reject the delivery promise. They never change
workflow state, so a later dispatch-ready scan can safely retry.
