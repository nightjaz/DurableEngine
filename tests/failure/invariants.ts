import type { Pool } from "pg";

export interface InvariantViolation {
  invariant: string;
  entityId: string;
}

/**
 * Audits invariants that span tables and therefore cannot be expressed as a
 * PostgreSQL CHECK constraint. An empty result is the safety condition.
 */
export async function findInvariantViolations(
  pool: Pool,
  workflowExecutionId?: string
): Promise<InvariantViolation[]> {
  const result = await pool.query(
    `WITH target_steps AS (
       SELECT se.*
       FROM step_executions se
       WHERE $1::uuid IS NULL OR se.workflow_execution_id = $1::uuid
     ),
     target_workflows AS (
       SELECT we.*
       FROM workflow_executions we
       WHERE $1::uuid IS NULL OR we.id = $1::uuid
     ),
     attempt_summary AS (
       SELECT ts.id, ts.attempt, ts.status,
              count(sa.*)::integer AS attempt_count,
              count(sa.*) FILTER (WHERE sa.status = 'RUNNING')::integer AS running_attempts,
              COALESCE(max(sa.attempt), 0)::integer AS maximum_attempt
       FROM target_steps ts
       LEFT JOIN step_attempts sa ON sa.step_execution_id = ts.id
       GROUP BY ts.id, ts.attempt, ts.status
     ),
     workflow_summary AS (
       SELECT tw.id, tw.status,
              count(ts.*) FILTER (WHERE ts.status IN ('READY', 'RUNNING', 'RETRY_SCHEDULED'))::integer AS runnable,
              count(ts.*) FILTER (WHERE ts.status = 'WAITING')::integer AS waiting,
              count(ts.*) FILTER (WHERE ts.status = 'FAILED')::integer AS failed,
              count(ts.*) FILTER (WHERE ts.status <> 'COMPLETED')::integer AS incomplete
       FROM target_workflows tw
       LEFT JOIN target_steps ts ON ts.workflow_execution_id = tw.id
       GROUP BY tw.id, tw.status
     )
     SELECT 'attempt-history-is-contiguous' AS invariant, id::text AS entity_id
     FROM attempt_summary
     WHERE attempt_count <> attempt OR maximum_attempt <> attempt

     UNION ALL
     SELECT 'running-step-has-one-running-attempt', id::text
     FROM attempt_summary
     WHERE (status = 'RUNNING' AND running_attempts <> 1)
        OR (status <> 'RUNNING' AND running_attempts <> 0)

     UNION ALL
     SELECT 'successor-requires-completed-predecessors', later.id::text
     FROM target_steps later
     WHERE later.status <> 'PENDING'
       AND EXISTS (
         SELECT 1 FROM step_execution_dependencies dependency
         JOIN target_steps predecessor ON predecessor.id = dependency.predecessor_step_execution_id
         WHERE dependency.step_execution_id = later.id
           AND predecessor.status <> 'COMPLETED'
       )

     UNION ALL
     SELECT 'workflow-status-matches-live-step', id::text
     FROM workflow_summary
     WHERE (status = 'RUNNING' AND (runnable < 1 OR failed <> 0))
        OR (status = 'WAITING' AND (waiting < 1 OR runnable <> 0 OR failed <> 0))
        OR (status = 'COMPLETED' AND incomplete <> 0)
        OR (status = 'FAILED' AND failed < 1)

     UNION ALL
     SELECT 'completed-step-has-one-completion-event', ts.id::text
     FROM target_steps ts
     LEFT JOIN workflow_events event
       ON event.step_execution_id = ts.id AND event.event_type = 'STEP_COMPLETED'
     GROUP BY ts.id, ts.status
     HAVING (ts.status = 'COMPLETED' AND count(event.*) <> 1)
         OR (ts.status <> 'COMPLETED' AND count(event.*) <> 0)

     UNION ALL
     SELECT 'attempt-has-one-claim-event', ts.id::text
     FROM target_steps ts
     LEFT JOIN step_attempts attempt ON attempt.step_execution_id = ts.id
     LEFT JOIN workflow_events event
       ON event.step_execution_id = ts.id AND event.event_type = 'STEP_CLAIMED'
     GROUP BY ts.id
     HAVING count(DISTINCT attempt.id) <> count(DISTINCT event.id)

     UNION ALL
     SELECT 'event-consumer-belongs-to-same-workflow', event.id::text
     FROM external_events event
     JOIN target_steps consumer ON consumer.id = event.consumed_by_step_execution_id
     WHERE event.workflow_execution_id <> consumer.workflow_execution_id

     ORDER BY invariant, entity_id`,
    [workflowExecutionId ?? null]
  );
  return result.rows.map((row) => ({
    invariant: row.invariant as string,
    entityId: row.entity_id as string
  }));
}
