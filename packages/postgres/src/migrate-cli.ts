import { Pool } from "pg";
import { migrate } from "./migrate.js";

const connectionString = process.env.DATABASE_URL;
if (!connectionString) throw new Error("DATABASE_URL is required");

const pool = new Pool({ connectionString });
try {
  await migrate(pool);
  console.log("Database migrations applied");
} finally {
  await pool.end();
}
