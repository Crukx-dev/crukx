import { defineConfig } from "vitest/config";

/**
 * The resilience suite alone: crashes, corruption, contention, store parity (docs/resilience.md).
 * Runs on every pull request with the other tests, and on every release with many more chaos
 * iterations (.github/workflows/resilience.yml); `npm publish` runs it first (prepublishOnly).
 */
export default defineConfig({
  test: {
    include: ["tests/resilience/**/*.test.ts"],
    fileParallelism: false,
    testTimeout: 300_000,
    coverage: { enabled: false },
  },
});
