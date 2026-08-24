import { defineConfig } from "vitest/config";
import { fileURLToPath } from "node:url";

const fromRoot = (path: string) => fileURLToPath(new URL(path, import.meta.url));

export default defineConfig({
  resolve: {
    alias: {
      "@durable-engine/core": fromRoot("./packages/core/src/index.ts"),
      "@durable-engine/sdk": fromRoot("./packages/sdk/src/index.ts"),
      "@durable-engine/postgres": fromRoot("./packages/postgres/src/index.ts"),
      "@durable-engine/executor-http": fromRoot("./packages/executor-http/src/index.ts"),
      "@durable-engine/executor-vercel": fromRoot("./packages/executor-vercel/src/index.ts"),
      "@durable-engine/executor-cloudflare": fromRoot("./packages/executor-cloudflare/src/index.ts"),
      "@durable-engine/examples": fromRoot("./apps/examples/src/index.ts")
    }
  },
  test: {
    testTimeout: 30_000,
    hookTimeout: 30_000,
    fileParallelism: false,
    sequence: { concurrent: false }
  }
});
