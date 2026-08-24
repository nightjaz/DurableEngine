import type { Pool } from "pg";
import { migrations } from "./migrations.js";

export async function migrate(pool: Pool): Promise<void> {
  const client = await pool.connect();
  try {
    await client.query("SELECT pg_advisory_lock(hashtext('durable_engine_migrations'))");
    await client.query(`
      CREATE TABLE IF NOT EXISTS durable_engine_migrations (
        version integer PRIMARY KEY,
        name text NOT NULL,
        applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
      )
    `);

    for (const migration of migrations) {
      await client.query("BEGIN");
      try {
        const existing = await client.query(
          "SELECT 1 FROM durable_engine_migrations WHERE version = $1",
          [migration.version]
        );
        if (existing.rowCount === 0) {
          await client.query(migration.sql);
          await client.query(
            "INSERT INTO durable_engine_migrations (version, name) VALUES ($1, $2)",
            [migration.version, migration.name]
          );
        }
        await client.query("COMMIT");
      } catch (error) {
        try {
          await client.query("ROLLBACK");
        } catch {
          // Do not replace the migration failure with a secondary cleanup error.
        }
        throw error;
      }
    }
  } finally {
    try {
      await client.query("SELECT pg_advisory_unlock(hashtext('durable_engine_migrations'))");
    } catch {
      // Session loss releases advisory locks automatically.
    }
    client.release();
  }
}
