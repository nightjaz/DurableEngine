# Workflow SDK

The typed SDK builds an explicit sequential definition. It does not serialize an
arbitrary async JavaScript continuation.

```typescript
const approval = defineWorkflow({
  name: "document-approval",
  version: 1,
  inputSchema: jsonSchema("approval-input-v1", parseApprovalInput),
  outputSchema: jsonSchema("approval-output-v1", parseApprovalOutput),
  steps: [
    run("prepare", prepareDocument, { revision: "1" }),
    waitForEvent("approval", "manager.approved"),
    run("publish", publishDocument, {
      revision: "1",
      retry: exponentialRetry({
        maxAttempts: 3,
        initialDelay: "1s",
        maxDelay: "30s"
      })
    })
  ]
});
```

Adjacent inputs and outputs are checked by TypeScript. Workflow input and final
output schemas run at execution boundaries. Each schema needs a stable ID.

Every `run` step requires an explicit revision. Bump it whenever handler
semantics or captured configuration changes. The definition fingerprint includes
ordered names, kinds, revisions, sleep durations, event names, retry policies,
and schema IDs. Registering changed metadata under the same workflow version
fails with `CONFLICT`; intentionally changed definitions should normally receive
a new workflow version.

`sleep()` and `waitForEvent()` persist explicit commands and end the current
invocation. They are not ordinary promises that resume the same JavaScript stack.

## API client

```typescript
const client = new DurableClient({ baseUrl: "https://engine.example.com" });
const execution = await client.start(approval, input, {
  idempotencyKey: "approval-request-123"
});
await client.publishEvent(
  execution.id,
  "manager.approved",
  { approvedBy: "Maya" },
  "manager-delivery-456"
);
```

The client also provides `getExecution()`, `listSteps()`, and cursor-based
`listHistory()`, converts timestamps
to `Date`, and throws `DurableClientError` for structured API failures.

Legacy `workflow()`, `step()`, `sleepStep()`, and `waitForEventStep()` helpers
remain supported for existing definitions.
