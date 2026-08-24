# Failure-injection tests

`crash-recovery.test.ts` injects abrupt worker death after claim, during handler
execution, after an external side effect, after handler return but before result
commit, and after result commit but before acknowledgement.

These tests deliberately leave RUNNING leases rather than reporting handler
failure, expire those leases using database state, and verify persisted recovery
invariants. The side-effect test demonstrates that a non-idempotent external
effect can occur twice under at-least-once execution.

`adversarial-correctness.test.ts` exercises the complete V1 journey across
fresh engine instances: successful work, an executor disappearing during step
B, lease recovery, a second attempt, a durable one-minute timer, duplicate
scheduler calls, an external approval event, duplicate delivery, final
completion, paginated history, and a simulated PostgreSQL client outage.

`invariants.ts` is a reusable cross-table auditor. It verifies contiguous
attempt history, one live attempt per RUNNING step, sequential dependency
ordering, workflow/step status agreement, one completion event per completed
step, one claim event per attempt, and event-consumer ownership.

## Adversarial matrix

| Failure | Expected invariant | Regression coverage |
| --- | --- | --- |
| Worker dies before task execution | Lease expiry returns the same step to READY; the dead attempt becomes ABANDONED | `crash-recovery.test.ts` |
| Worker dies during execution | No uncommitted result is visible; a fenced replacement can retry | `crash-recovery.test.ts`, `adversarial-correctness.test.ts` |
| Worker dies after side effect | At-least-once execution may repeat an unmanaged effect; `recordEffect` deduplicates managed effects | `crash-recovery.test.ts`, `idempotency.test.ts` |
| Worker dies after database commit | The committed step is never recomputed | `crash-recovery.test.ts` |
| Two workers compete for one task | Exactly one lease token owns each attempt | `concurrent-claiming.test.ts` |
| Duplicate workflow request | A caller-stable key resolves to one execution and rejects changed input | `idempotency.test.ts` |
| Duplicate external event | One delivery is persisted/consumed and later identical deliveries are marked reused | `external-events.test.ts`, `adversarial-correctness.test.ts` |
| Scheduler executes twice | A due retry or timer transitions exactly once | `retries.test.ts`, `timers.test.ts`, `adversarial-correctness.test.ts` |
| Task lease expires | Only one recovery invocation abandons and requeues the attempt | `recovery-invocation.test.ts`, `adversarial-correctness.test.ts` |
| PostgreSQL temporarily unavailable | Committed state survives client loss and another invocation resumes from it | `adversarial-correctness.test.ts`, `postgres-transaction.test.ts` |
| Malformed workflow input | Validation rejects the start before durable execution is created | `sdk.test.ts` |
| Retry exhaustion | The step and workflow become terminally FAILED with complete attempt history | `retries.test.ts` |

These tests validate durable **at-least-once** execution. They do not claim that
a handler physically runs exactly once; external side effects still require an
idempotency key or another domain-specific deduplication mechanism.
