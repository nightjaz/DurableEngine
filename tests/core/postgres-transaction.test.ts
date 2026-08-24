import { PostgresExecutionStore } from "@durable-engine/postgres";
import { describe, expect, it, vi } from "vitest";

describe("PostgreSQL transaction failure handling", () => {
  it("preserves the original database error when rollback also fails", async () => {
    const original = new Error("database connection disappeared");
    const release = vi.fn();
    const query = vi.fn(async (sql: string) => {
      if (sql === "BEGIN") throw original;
      if (sql === "ROLLBACK") throw new Error("rollback connection failure");
      throw new Error(`Unexpected query: ${sql}`);
    });
    const pool = { connect: vi.fn(async () => ({ query, release })) };
    const store = new PostgresExecutionStore(pool as never);

    await expect(store.startExecution({
      workflowName: "unreachable",
      input: null
    })).rejects.toBe(original);
    expect(query.mock.calls.map(([sql]) => sql)).toEqual(["BEGIN", "ROLLBACK"]);
    expect(release).toHaveBeenCalledOnce();
  });
});
